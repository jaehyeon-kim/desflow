"""A blueprint that starts with the cases which are open in the log at a time."""

import csv
import random
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest
import yaml
from typer.testing import CliRunner

from desflow.cli import app
from desflow.mining import Columns, read_log
from desflow.mining.blueprint import simulate
from desflow.mining.discover import discover
from desflow.mining.open_cases import OpenCases, with_ends
from desflow.mining.report import report
from desflow.mining.settings import Settings

START = datetime(2026, 3, 2, tzinfo=timezone.utc)
CUT = 59_137
HEADER = [
    "case_id",
    "activity",
    "enabled_time",
    "start_time",
    "end_time",
    "resource",
    "tier",
]


def shop(count=300, seed=1):
    """The rows of a shop. Orders are picked by two pickers, checked and invoiced at the
    same time, then shipped or, one in five, held first."""
    rng = random.Random(seed)
    free = {"picker": [0.0, 0.0], "clerk": [0.0], "packer": [0.0]}
    rows = []

    def serve(pool, ready, mean):
        unit = min(range(len(free[pool])), key=lambda n: free[pool][n])
        start = max(ready, free[pool][unit])
        free[pool][unit] = end = start + rng.gammavariate(4, mean / 4)
        return start, end, f"{pool}_{unit}"

    now, picked, ready = 0.0, [], []
    for n in range(count):
        now += rng.expovariate(1 / 300)
        start, end, who = serve("picker", now, 480)
        rows.append((n, "pick", now, start, end, who))
        picked.append((end, n))
    for end, n in sorted(picked):
        start, checked, who = serve("clerk", end, 200)
        rows.append((n, "check credit", end, start, checked, who))
        printed = end + rng.uniform(100, 400)
        rows.append((n, "print invoice", end, end, printed, ""))
        done = max(checked, printed)
        if rng.random() < 0.2:
            held = done + rng.expovariate(1 / 1800)
            rows.append((n, "hold", done, done, held, ""))
            done = held
        ready.append((done, n))
    for end, n in sorted(ready):
        start, packed, who = serve("packer", end, 230)
        rows.append((n, "ship", end, start, packed, who))
    tier = [rng.choice(["gold", "plain"]) for _ in range(count)]
    return [(f"o{n}", *rest, tier[n]) for n, *rest in rows]


def write(path: Path, rows, until=None):
    """Writes the rows as a file that was made at a time, or that has everything."""
    with path.open("w", newline="") as handle:
        out = csv.writer(handle)
        out.writerow(HEADER)
        for case, name, *times, who, tier in rows:
            if until is not None and times[0] > until:
                continue
            known = [None if until is not None and t > until else t for t in times]
            cells = [
                "" if t is None else (START + timedelta(seconds=t)).isoformat()
                for t in known
            ]
            out.writerow([case, name, *cells, "" if known[1] is None else who, tier])
    return path


def found_at(path, cut=CUT, **options):
    log = read_log(path, Columns())
    return discover(log, open_at=START.timestamp() + cut, **options)


@pytest.fixture(scope="module")
def rows():
    return shop()


@pytest.fixture(scope="module")
def whole(rows, tmp_path_factory):
    return write(tmp_path_factory.mktemp("open") / "log.csv", rows)


def expected(rows, cut):
    """The state of each case that is open, from what the shop did."""
    begun, last = {}, {}
    for case, name, enabled, start, end, *_ in rows:
        last[case] = max(last.get(case, 0), end)
        if enabled <= cut < end:
            state = (
                ("in_service", cut - start)
                if start <= cut
                else ("waiting", cut - enabled)
            )
            task = name.replace(" ", "_")
            begun.setdefault(case, {})[task] = (state[0], round(state[1], 3))
    return begun


def states(entity):
    if "branches" not in entity:
        found = [entity]
    else:
        found = [each for each in entity["branches"].values() if each != "done"]
    return {
        each["task"]: next(
            ((key, each[key]) for key in ("in_service", "waiting") if key in each), None
        )
        for each in found
    }


def test_each_open_case_is_where_the_log_has_it(rows, whole):
    found = found_at(whole, run=False)
    entities = found.blueprint["start_state"]["entities"]
    got = {each["key"]: states(each) for each in entities}
    want = expected(rows, CUT)
    assert got.keys() == want.keys() and len(want) > 5
    for case, tasks in want.items():
        assert got[case].keys() == tasks.keys()
        for task, (state, seconds) in tasks.items():
            assert got[case][task][0] == state
            assert got[case][task][1] == pytest.approx(seconds, abs=0.01)
    assert found.opened.misfits == found.opened.quiet == 0
    moment = START + timedelta(seconds=CUT)
    start = found.blueprint["simulation"]["logical_start_time"]
    assert start == moment.replace(tzinfo=None).isoformat()


def test_a_file_that_was_made_at_the_time_gives_the_same_start(rows, whole, tmp_path):
    """Rows without an end or a start stand for what is under way and what waits."""
    then = found_at(write(tmp_path / "then.csv", rows, until=CUT), run=False)
    later = found_at(whole, run=False)
    without = [
        [
            {k: v for k, v in each.items() if k != "attributes"}
            for each in one.opened.entities
        ]
        for one in (then, later)
    ]
    assert without[0] == without[1]
    assert then.blueprint["services"] == later.blueprint["services"]
    # Such a file knows the tier of an order whose first activity goes on
    assert all("tier" in each["attributes"] for each in then.opened.entities)
    # What was used is not reported as left out
    assert not any(then.left_out.values())


def test_the_runs_give_the_end_of_each_case(rows, whole):
    found = found_at(whole)
    ends = found.opened.ends
    real = {}
    for case, *_, end, _, _ in rows:
        real[case] = max(real.get(case, 0), START.timestamp() + end)
    assert all(len(each) == 10 for each in ends.values())
    near = [min(e) - 600 <= real[case] <= max(e) + 600 for case, e in ends.items()]
    assert sum(near) >= 0.8 * len(near)
    text = report(found)
    assert f"The run starts with {len(ends)} open cases." in text
    assert "| Case | At | Expected End | Earliest | Latest |" in text
    assert "the names and the values of the open cases" in text
    assert found.comparison is not None  # the past is compared as well


def log_of(path, cases, columns="case_id,activity,start_time,end_time,resource"):
    """A log from `(activity, start, end, resource)` rows, in minutes."""

    def text(minutes):
        if minutes is None:
            return ""
        return (START + timedelta(minutes=minutes)).isoformat()

    lines = [columns]
    for case, group in cases.items():
        for name, start, end, who in group:
            lines.append(f"{case},{name},{text(start)},{text(end)},{who}")
    path.write_text("\n".join(lines) + "\n")
    return path


def line(count=40):
    """Cases of `a` then `b`, one of each in ten minutes, by one worker each."""
    return {
        f"c{n}": [
            ("a", 10 * n, 10 * n + 4, "ann"),
            ("b", 10 * n + 5, 10 * n + 9, "bob"),
        ]
        for n in range(count)
    }


def test_a_case_with_nothing_under_way_is_open_when_others_went_on(tmp_path):
    cases = line()
    cases["quiet"] = [("a", 400, 404, "ann")]
    path = log_of(tmp_path / "log.csv", cases)
    found = found_at(path, cut=404.5 * 60, run=False)
    assert found.opened.entities == (
        {"key": "quiet", "task": "delay_b", "in_service": 30},
    )
    # One that waited for much longer than the others did has ended
    cases["old"] = [("a", 100, 101, "ann")]
    path = log_of(tmp_path / "log.csv", cases)
    found = found_at(path, cut=404.5 * 60, run=False)
    assert [each["key"] for each in found.opened.entities] == ["quiet"]
    assert found.opened.quiet == 1
    assert "1 of them have no activity under way" in report(found)


def test_more_in_service_than_the_hour_has_starts_with_as_many(tmp_path):
    cases = line(200)
    # Two at once for one worker, which happens too seldom to be the capacity
    cases["x"] = [("a", 2001, None, "ann")]
    cases["y"] = [("a", 2002, None, "ann")]
    path = log_of(tmp_path / "log.csv", cases)
    found = found_at(path, cut=2003 * 60, run=False)
    pool = found.pools.of["a"]
    assert found.blueprint["resources"][pool] == {"current_cap": 2, "max_cap": 2}
    step = {
        "at": 0,
        "path": f"Discovered.resources.{pool}.current_cap",
        "value": 1,
    }
    assert found.blueprint["scenario"] == [step]
    text = tmp_path / "found.yaml"
    text.write_text(found.text)
    from desflow import SimulationContext

    SimulationContext.from_yaml(str(text))


def test_a_case_that_came_by_another_way_is_counted(tmp_path):
    cases = line()
    cases["odd"] = [("b", 400, 401, "bob"), ("a", 402, None, "ann")]
    path = log_of(tmp_path / "log.csv", cases)
    found = found_at(path, cut=403 * 60, run=False)
    assert found.opened.entities == ({"key": "odd", "task": "a", "in_service": 60},)
    assert found.opened.misfits == 1


def test_the_next_step_is_chosen_in_the_run_when_the_log_does_not_say(tmp_path):
    cases = {}
    for n in range(60):
        after = "b" if n % 3 else "c"
        who = "bob" if n % 3 else "cat"
        cases[f"c{n}"] = [
            ("a", 10 * n, 10 * n + 4, "ann"),
            (after, 10 * n + 5, 10 * n + 9, who),
        ]
    cases["last"] = [("a", 600, 604, "ann")]
    path = log_of(tmp_path / "log.csv", cases)
    found = found_at(path, cut=604.5 * 60, run=False)
    assert found.opened.entities == ({"key": "last", "task": "after_a"},)
    tasks = found.blueprint["tasks"]
    assert tasks["after_a"] == {"payload": None, "next": tasks["a"]["next"]}


def test_a_named_worker_goes_on_with_the_case(tmp_path):
    rng = random.Random(3)
    cases, free = {}, {"slow": 0.0, "fast": 0.0}
    for n in range(300):
        who = min(free, key=lambda name: free[name])
        start = max(free[who], 3.0 * n)
        free[who] = start + rng.gammavariate(8, 1) * (1.0 if who == "slow" else 0.4)
        cases[f"c{n}"] = [("serve", start, free[who], who)]
    path = log_of(tmp_path / "log.csv", cases)
    cut = cases["c200"][0][1] * 60 + 30
    found = found_at(
        path, cut=cut, run=False, payloads=False, settings=Settings(workers_differ=True)
    )
    here = {each["key"]: each.get("unit") for each in found.opened.entities}
    assert here["c200"] == cases["c200"][0][3]


def test_xes_and_records_say_what_is_under_way(tmp_path):
    def event(name, step, minute):
        when = (START + timedelta(minutes=minute)).isoformat()
        return (
            f'<event><string key="concept:name" value="{name}"/>'
            f'<string key="lifecycle:transition" value="{step}"/>'
            f'<date key="time:timestamp" value="{when}"/></event>'
        )

    traces = "".join(
        f'<trace><string key="concept:name" value="t{n}"/>'
        + event("a", "start", n * 10)
        + (event("a", "complete", n * 10 + 5) if n < 20 else "")
        + "</trace>"
        for n in range(21)
    )
    path = tmp_path / "log.xes"
    path.write_text(f"<log>{traces}</log>")
    log = read_log(path)
    assert [(each.case, each.name) for each in log.unended] == [("t20", "a")]
    found = discover(log, open_at=START.timestamp() + 203 * 60, run=False)
    assert found.opened.entities == ({"key": "t20", "task": "a", "in_service": 180},)


def test_what_cannot_be_opened_is_refused(tmp_path, whole):
    with pytest.raises(ValueError, match="no activity of the log had ended"):
        found_at(whole, cut=-10)
    log = str(whole)
    run = CliRunner().invoke
    time = "2026-03-02T11:08:57"
    for options, message in (
        (["--open-at", "noon"], "--open-at: 'noon' is not an ISO 8601 time"),
        (["--open-at", time, "--tune"], "it takes no --tune"),
    ):
        result = run(
            app, ["discover", log, "--out", str(tmp_path / "x.yaml"), *options]
        )
        assert result.exit_code != 0
        assert message in " ".join(result.output.replace("│", " ").split())


def test_the_command_writes_the_start_state(tmp_path, whole):
    out = tmp_path / "open.yaml"
    time = (START + timedelta(seconds=CUT)).isoformat()
    options = ["--open-at", time, "--no-run", "--out", str(out)]
    result = CliRunner().invoke(app, ["discover", str(whole), *options])
    assert result.exit_code == 0, result.output
    assert yaml.safe_load(out.read_text())["start_state"]["entities"]


def test_a_case_that_never_began_in_a_run_has_no_end():
    cases = [{"key": key, "task": "approve", "waiting": 60} for key in "abcd"]
    model = {
        "simulation": {
            "sim_id": "Shop",
            "factor": 0,
            "logical_start_time": START.isoformat(),
        },
        "resources": {"clerks": {"current_cap": 1}},
        "arrivals": {"orders": {"gap": 1_000_000, "spawn": "approve"}},
        "start_state": {"entities": cases},
        "tasks": {
            "approve": {
                "resource": "clerks",
                "service_time": 600,
                "payload": {"activity": "Approve"},
            }
        },
        "run": {"until": "25 min"},
    }
    runs = [simulate(yaml.safe_dump(model), timezone.utc, 1)]
    begin = START.timestamp()
    ends = with_ends(OpenCases(begin, timezone.utc, tuple(cases)), runs).ends
    assert ends == {"a": (begin + 600,), "b": (begin + 1200,), "c": (), "d": ()}


def test_a_service_under_way_counts_neither_its_pauses_nor_the_closed_hours():
    from desflow.mining import Activity, EventLog
    from desflow.mining.open_cases import cut

    begin = START.timestamp()
    done = Activity("1", "a", begin + 60, start=begin)
    paused = Activity(
        "2", "a", begin + 9000, start=begin, pauses=((begin + 600, begin + 1800),)
    )
    left = cut(EventLog((done, paused)), begin + 3600).done.activities
    [open_one] = [each for each in left if each.case == "2"]
    assert open_one.pauses == ((begin + 600, begin + 1800),)
    # A later pause was not known then, and one under way had only begun
    [begun] = [
        each
        for each in cut(EventLog((done, paused)), begin + 900).done.activities
        if each.case == "2"
    ]
    assert begun.pauses == ((begin + 600, begin + 900),)
