"""`read_log`: each form of a log, and the rows it refuses."""

import gzip
import json
from datetime import datetime, timezone
from zoneinfo import ZoneInfo

import pytest

from desflow import SimulationContext
from desflow.mining import Columns, compare_logs, read_log


def at(text, zone=timezone.utc):
    return datetime.fromisoformat(text).replace(tzinfo=zone).timestamp()


@pytest.fixture
def write(tmp_path):
    def written(name, text):
        path = tmp_path / name
        path.write_text(text)
        return path

    return written


CSV = """case_id,activity,start_time,end_time,resource,tier
7,Pack,2026-03-02T09:05:00,2026-03-02T09:10:00,Ann,gold
7,Pick,2026-03-02T09:00:00,2026-03-02T09:04:00,,gold
8,Pick,2026-03-02T09:30:00,,Ann,basic
"""


def test_a_csv_with_the_default_names(write):
    log = read_log(write("log.csv", CSV))
    pick, pack = log.activities  # in the order they began
    assert (pick.name, pick.case, pick.resource) == ("Pick", "7", None)
    assert (pack.start, pack.end) == (
        at("2026-03-02T09:05:00"),
        at("2026-03-02T09:10:00"),
    )
    assert pack.resource == "Ann" and pack.data == {"tier": "gold"}
    assert log.left_out == {"without an end time": 1}


def test_columns_and_a_zone_can_be_named(write):
    path = write("log.csv", "order,step,done\n1,pack,2026-03-02 09:00\n")
    zone = ZoneInfo("Australia/Sydney")
    log = read_log(path, Columns(case="order", activity="step", end="done"), zone)
    assert log.activities[0].end == at("2026-03-02T09:00", zone)
    assert not log.has_starts


HEAD = "case_id,activity,start_time,end_time\n"


@pytest.mark.parametrize(
    "text, message",
    [
        (
            "order,activity,end_time\n1,a,2026-03-02\n",
            "no column case_id; it has order",
        ),
        (HEAD + "1,a,,2026-03-02\n1,b,,noon\n1,c,,x\n", r"2 row\(s\).*line 3: 'noon'"),
        (HEAD + ",a,,2026-03-02\n", "line 2: no case_id"),
        (HEAD + "1,,,2026-03-02\n", "line 2: no activity"),
        (HEAD + "1,a,2026-03-03,2026-03-02\n", "line 2: it starts at 2026-03-03"),
        (HEAD + "1,a,,2026-03-02T09:00Z\n1,b,,2026-03-02T10:00\n", "has no time zone"),
        (HEAD + "1,a,,2026-03-02,x,y\n", "line 2 has more cells than the header"),
        (HEAD + "1,a,2026-03-02,\n", r"no activity that ended \(1 without an end"),
        ("", "log.csv has no rows"),
        (HEAD, "log.csv has no rows"),
        (HEAD + "1," + "a" * 200_000 + ",,\n", "line 2: field larger"),
    ],
)
def test_a_wrong_csv_names_the_row(write, text, message):
    with pytest.raises(ValueError, match=message):
        read_log(write("log.csv", text))


def test_the_time_at_which_it_could_have_started(write):
    head = "case_id, activity, enabled_time, start_time, end_time\n"
    row = "1,a,2026-03-02T09:00,2026-03-02T09:{},2026-03-02T09:30\n"
    log = read_log(write("LOG.CSV", head + row.format(10)))
    assert log.activities[0].enabled == at("2026-03-02T09:00")
    with pytest.raises(ValueError, match="enabled at 2026-03-02T09:00, after its s"):
        read_log(write("log.csv", head + row.format("10").replace("09:10", "08:10")))


def test_the_hour_that_comes_twice_when_the_clocks_go_back(write):
    path = write("log.csv", HEAD + "1,a,2026-04-05T02:50,2026-04-05T02:10\n")
    (only,) = read_log(path, zone=ZoneInfo("Australia/Sydney")).activities
    assert only.end - only.began == 20 * 60
    with pytest.raises(ValueError, match="after its end"):
        read_log(path)


def test_a_file_in_another_encoding_is_named(tmp_path):
    path = tmp_path / "log.csv"
    path.write_bytes((HEAD + "1,caf\u00e9,,2026-03-02\n").encode("latin-1"))
    with pytest.raises(ValueError, match="log.csv is not text in UTF-8"):
        read_log(path)


def test_an_optional_column_that_is_named_must_exist(write):
    with pytest.raises(ValueError, match="no column worker"):
        read_log(write("log.csv", CSV), Columns(resource="worker"))


def test_other_files_are_refused(write, tmp_path):
    with pytest.raises(ValueError, match="log.txt is not a .csv"):
        read_log(write("log.txt", "x"))
    (tmp_path / "empty").mkdir()
    with pytest.raises(ValueError, match="has no .parquet or .jsonl file"):
        read_log(tmp_path / "empty")
    with pytest.raises(ValueError, match="line 2"):
        read_log(write("log.jsonl", '{"a": 1}\n{"a": \n'))


def test_parquet_with_times_as_timestamps(tmp_path):
    pa = pytest.importorskip("pyarrow")
    import pyarrow.parquet as pq

    end = datetime(2026, 3, 2, 9, tzinfo=timezone.utc)
    rows = [{"case_id": 1, "activity": b"a", "end_time": end}]
    pq.write_table(pa.Table.from_pylist(rows), tmp_path / "log.parquet")
    log = read_log(tmp_path / "log.parquet")
    assert log.activities[0].case == "1" and log.activities[0].name == "a"
    assert log.activities[0].end == end.timestamp()


def event(name, time, step=None, worker=None):
    lines = [
        f'<string key="concept:name" value="{name}"/>',
        f'<date key="time:timestamp" value="2026-03-02T{time}:00+00:00"/>',
    ]
    if step:
        lines.append(f'<string key="lifecycle:transition" value="{step}"/>')
    if worker:
        lines.append(f'<string key="org:resource" value="{worker}"/>')
    return f"<event>{''.join(lines)}</event>"


def xes(*events, case='<string key="concept:name" value="7"/>'):
    return (
        '<?xml version="1.0"?><log xmlns="http://www.xes-standard.org/">'
        '<global scope="event"><string key="concept:name" value="none"/></global>'
        f'<trace>{case}<string key="tier" value="gold"/>{"".join(events)}</trace></log>'
    )


def test_xes_pairs_each_start_with_the_next_complete(write, tmp_path):
    text = xes(
        event("Pick", "09:00", "schedule"),
        event("Pick", "09:01", "start", "Ann"),
        event("Pick", "09:02", "START", "Bob"),
        event("Pick", "09:03", "complete"),
        event("Pick", "09:05", "complete"),
        event("Pack", "09:06"),
        event("Ship", "09:07", "start"),
    )
    log = read_log(write("log.xes", text))
    spans = [
        (each.name, each.start and (each.end - each.start) / 60, each.resource)
        for each in log.activities
    ]
    assert spans == [("Pick", 2, "Ann"), ("Pick", 3, "Bob"), ("Pack", None, None)]
    assert log.activities[0].data["tier"] == "gold"
    assert log.left_out == {
        "with the transition schedule": 1,
        "without an end time": 1,
    }
    packed = tmp_path / "log.xes.gz"
    packed.write_bytes(gzip.compress(text.encode()))
    assert read_log(packed).activities == log.activities


@pytest.mark.parametrize(
    "text, message",
    [
        (xes(event("Pick", "9 o'clock")), "trace 7, event 1: .* is not an ISO 8601"),
        (xes("<event/>"), "trace 7, event 1: no concept:name"),
        (xes(event("Pick", "09:00"), case=""), "trace 1 has no concept:name"),
        ("<log><trace>", "cannot be read as XES"),
        (xes(event(" ", "09:00")), "trace 7, event 1: no concept:name"),
    ],
)
def test_a_wrong_xes_names_the_event(write, text, message):
    with pytest.raises(ValueError, match=message):
        read_log(write("log.xes", text))


def test_a_damaged_xes_gz_is_refused(tmp_path):
    packed = bytearray(gzip.compress(xes(event("Pick", "09:00")).encode()))
    packed[20:40] = bytes(20)
    (tmp_path / "log.xes.gz").write_bytes(packed)
    with pytest.raises(ValueError, match="cannot be read as XES"):
        read_log(tmp_path / "log.xes.gz")


MODEL = """
simulation: {sim_id: Kinds, factor: 0, logical_start_time: 2026-03-02T00:00:00Z}
run: {until: 1000}
egress:
  - {type: Jsonl, config: {default_path: '%s'}}
services:
  short: {dist: constant, value: 10}
  long: {dist: constant, value: 30}
resources:
  clerks: {current_cap: 1}
arrivals:
  orders: {dist: constant, value: 20, max_events: 2, spawn: serve}
tasks:
  serve:
    service: long
    resource: clerks
    payload: {activity: Serve, resource: clerks}
    next: wrap
  wrap: {service: short, payload: {status: started}, next: route}
  route: {payload: null, next: note}
  note: {payload: {status: shipped}}
"""


@pytest.fixture
def records(tmp_path):
    """The records of a run with one task of each kind."""
    path = tmp_path / "events.jsonl"
    blueprint = tmp_path / "model.yaml"
    blueprint.write_text(MODEL % path)
    SimulationContext.from_yaml(str(blueprint)).run()
    return tmp_path


def test_each_kind_of_task_of_a_run(records, tmp_path):
    folder = tmp_path / "chunks"
    folder.mkdir()
    for each in tmp_path.glob("events*.jsonl"):
        each.rename(folder / each.name)
    log = read_log(folder)
    zero = at("2026-03-02T00:00:00")
    case = log.cases()["orders-2"]
    found = [
        (each.name, each.arrived - zero, each.began - zero, each.end - zero)
        for each in case
    ]
    # The second order arrives at 40 and waits until 50 for the clerk
    assert found == [("Serve", 40, 50, 80), ("wrap", 80, 80, 90), ("note", 90, 90, 90)]
    assert case[0].resource == "clerks" and case[1].resource is None
    # A payload can hold a `status` of its own
    assert case[1].data == {"status": "started"}
    assert case[2].data == {"status": "shipped"}
    assert all(row.distance == 0 for row in compare_logs(log, log).measures)


def record(status, sim_ts, **more):
    row = {
        "stream_type": "event",
        "sim_ts": sim_ts,
        "timestamp": f"2026-03-02T00:00:{sim_ts:02d}+00:00",
        "key": "orders-1",
        "task": "pack",
        "instance": 0,
    }
    path = {} if status is None else {"path_id": "Shop.service.pack", "status": status}
    return {**row, "value": {**path, **more}}


@pytest.fixture
def as_log(write):
    def read(*rows):
        return read_log(write("log.jsonl", "\n".join(map(json.dumps, rows))))

    return read


def test_the_time_of_an_interruption_is_a_pause(as_log):
    log = as_log(
        record("queued", 0),
        record("started", 5),
        record("preempted", 8, resource="packers"),
        record("resumed", 12),
        record(None, 20, order=1),
    )
    (only,) = log.activities
    assert only.enabled is not None and only.start is not None
    assert only.start - only.enabled == 5
    assert [b - a for a, b in only.pauses] == [4]
    # The resource of the preempted record is not the activity's
    assert only.resource is None and only.data == {"order": 1}


def test_records_can_come_in_any_order_and_as_text(write):
    rows = [record("started", 9), record("queued", 5), record(None, 10)]
    rows += [record("queued", 11, reason=""), {**record("queued", 12), "instance": 1}]
    names = ["key", "task", "instance", "sim_ts", "timestamp", "path_id", "status"]
    flat = [{**row, **row["value"]} for row in rows]
    lines = [names, *([row.get(name, "") for name in names] for row in flat)]
    text = "\n".join(",".join(map(str, line)) for line in lines)
    log = read_log(write("records.csv", text))
    (only,) = log.activities
    assert only.start is not None and only.enabled is not None
    assert (only.start - only.enabled, only.end - only.start) == (4, 1)
    assert only.data == {} and log.left_out == {"not finished": 1}


def test_an_interruption_in_the_queue_is_no_pause(as_log):
    log = as_log(
        record("queued", 0),
        record("interrupted", 3),
        record("started", 5),
        record("preempted", 20),
        record("resumed", 25),
        record(None, 30),
    )
    zero = at("2026-03-02T00:00:00")
    (only,) = log.activities
    assert [(a - zero, b - zero) for a, b in only.pauses] == [(20, 25)]


def test_two_runs_in_one_folder_are_refused(tmp_path):
    for name in ("one", "two"):
        rows = [record("queued", 0), record(None, 5)]
        path = tmp_path / f"{name}.jsonl"
        path.write_text("\n".join(map(json.dumps, rows)))
    with pytest.raises(ValueError, match="more than one run"):
        read_log(tmp_path)


def test_files_are_read_in_the_order_of_their_times(tmp_path):
    # Two tasks of one moment, of which the second is in the file that sorts first
    for name, task, first in (("a", "second", 5), ("b", "first", 0)):
        other = {**record(None, first), "key": f"orders-{name}"}
        rows = [other, {**record(None, 5), "task": task}]
        path = tmp_path / f"{name}.jsonl"
        path.write_text("\n".join(map(json.dumps, rows)))
    names = [each.name for each in read_log(tmp_path).cases()["orders-1"]]
    assert names == ["first", "second"]


def test_a_payload_with_a_failed_status_is_an_activity(as_log):
    row = {**record(None, 5), "value": {"status": "failed"}}
    assert as_log(row).activities[0].data == {"status": "failed"}
    with pytest.raises(ValueError, match=r"\(1 failed\)"):
        as_log({**row, "value": {"status": "failed", "reason": "no stock"}})


def test_a_payload_whose_status_is_a_list_is_an_activity(as_log):
    row = {**record(None, 5), "value": {"status": ["paid", "sent"]}}
    assert as_log(row).activities[0].data == {"status": ["paid", "sent"]}


@pytest.mark.parametrize("status", ["balked", "reneged", "failed"])
def test_a_run_that_was_not_served_is_counted(as_log, status):
    with pytest.raises(ValueError, match=rf"no activity that ended \(1 {status}\)"):
        as_log(record("queued", 0), record(status, 5))


def test_records_without_an_envelope_are_refused(write):
    row = {"order": 1, "timestamp": "2026-03-02T00:00:00"}
    with pytest.raises(ValueError, match="envelope: false"):
        read_log(write("log.jsonl", json.dumps(row)))
