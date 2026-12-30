import asyncio
import json
import logging
import queue
import subprocess
import sys
import threading
import time

import pytest

from desflow.connectors.egress.local import ConsoleEgress
from desflow.connectors.ingress.file import FileIngress
from desflow.connectors.ingress.local import LocalIngress


async def _until(done, seconds=20.0):
    """Waits until `done()` is true, and fails when it is not in `seconds`."""
    deadline = asyncio.get_running_loop().time() + seconds
    while not done():
        assert asyncio.get_running_loop().time() < deadline, "the wait took too long"
        await asyncio.sleep(0.005)


@pytest.mark.asyncio
async def test_local_ingress():
    """Verify LocalIngress accurately schedules and queues updates."""
    ingress_queue = queue.Queue()
    schedule = [(0.01, "Shop.packers.capacity", 5), (0.02, "Shop.packers.capacity", 10)]
    ingress = LocalIngress(schedule)

    await ingress.run(ingress_queue)

    assert ingress_queue.qsize() == 2
    assert ingress_queue.get_nowait() == ("Shop.packers.capacity", 5)
    assert ingress_queue.get_nowait() == ("Shop.packers.capacity", 10)


@pytest.mark.asyncio
async def test_console_egress(caplog):
    """ConsoleEgress logs each batch in one call, a line per record."""
    caplog.set_level(logging.INFO)
    egress_queue = queue.Queue()
    egress = ConsoleEgress()

    batch = [
        {"stream_type": "telemetry", "path_id": "test", "value": 1},
        {"stream_type": "event", "key": "task-1", "value": {"status": "ok"}},
    ]
    egress_queue.put(batch)

    task = asyncio.create_task(egress.run(egress_queue))
    await _until(lambda: "[EVT]" in caplog.text)
    task.cancel()
    await asyncio.gather(task, return_exceptions=True)

    # One log call for the batch, one line per record
    messages = [
        r.getMessage() for r in caplog.records if r.name.endswith("egress.local")
    ]
    assert messages == [
        "[TEL] {'path_id': 'test', 'value': 1}\n"
        "[EVT] {'key': 'task-1', 'value': {'status': 'ok'}}"
    ]

    # Every egress provider receives the same dictionaries, so printing must not
    # take stream_type away from another sink attached to the same simulation.
    assert batch[0]["stream_type"] == "telemetry"
    assert batch[1]["stream_type"] == "event"


@pytest.mark.asyncio
async def test_console_egress_drops_reserved_keys(caplog):
    """The console prints no reserved payload key, and warns once per key."""
    caplog.set_level(logging.INFO)
    egress_queue = queue.Queue()
    record = {"stream_type": "event", "key": "orders-1", "value": {"__x__": 1, "n": 2}}
    egress_queue.put([record, record])
    task = asyncio.create_task(ConsoleEgress().run(egress_queue))
    await _until(lambda: "drops the payload key '__x__'" in caplog.text)
    await _until(egress_queue.empty)
    task.cancel()
    await asyncio.gather(task, return_exceptions=True)
    assert "[EVT] {'key': 'orders-1', 'value': {'n': 2}}" in caplog.text
    assert caplog.text.count("drops the payload key '__x__'") == 1


@pytest.mark.asyncio
async def test_console_json_writes_one_line_per_record_at_any_log_level(capsys):
    """The json format writes each record as published, stream_type and all, to
    stdout, drops reserved keys as the log format does, and does not depend on the
    log level, because it is output."""
    import orjson

    logging.getLogger("desflow.connectors.egress.local").setLevel(logging.WARNING)
    egress_queue = queue.Queue()
    batch = [
        {"stream_type": "telemetry", "path_id": "test", "value": 1},
        {"stream_type": "event", "key": "orders-1", "value": {"__x__": 1, "n": 2}},
    ]
    egress_queue.put(batch)
    task = asyncio.create_task(ConsoleEgress(format="json").run(egress_queue))
    lines: list = []
    await _until(
        lambda: lines.extend(capsys.readouterr().out.splitlines()) or len(lines) >= 2
    )
    task.cancel()
    await asyncio.gather(task, return_exceptions=True)
    logging.getLogger("desflow.connectors.egress.local").setLevel(logging.NOTSET)
    assert [orjson.loads(line) for line in lines] == [
        {"stream_type": "telemetry", "path_id": "test", "value": 1},
        {"stream_type": "event", "key": "orders-1", "value": {"n": 2}},
    ]


@pytest.mark.asyncio
async def test_a_closed_stdout_pipe_does_not_stop_the_sink(monkeypatch, caplog):
    """A reader such as `head` closes the pipe. The sink goes on taking batches, so
    the queue drains, and it logs no error."""

    class ClosedPipe:
        def write(self, text):
            raise BrokenPipeError(32, "Broken pipe")

        def flush(self):
            pass

    monkeypatch.setattr(sys, "stdout", ClosedPipe())
    egress_queue = queue.Queue()
    for number in range(3):
        egress_queue.put([{"stream_type": "event", "key": "k", "value": number}])
    task = asyncio.create_task(ConsoleEgress(format="json").run(egress_queue))
    await _until(egress_queue.empty)
    await asyncio.sleep(0.05)
    assert not task.done()
    task.cancel()
    await asyncio.gather(task, return_exceptions=True)
    assert "Broken pipe" not in caplog.text


@pytest.mark.asyncio
async def test_a_stopped_console_leaves_the_batches_that_wait(monkeypatch):
    """A reader that pauses holds the first batch when the sink is stopped. The thread
    writes that one to its end and takes no other, so the end of the run can count what
    is left in the queue as lost."""
    entered, goes_on = threading.Event(), threading.Event()
    written = []

    class PausedReader:
        def write(self, text):
            entered.set()
            goes_on.wait(5)
            written.append(text)

        def flush(self):
            pass

    monkeypatch.setattr(sys, "stdout", PausedReader())
    sink, egress_queue = ConsoleEgress(format="json"), queue.Queue()
    for number in range(3):
        egress_queue.put([{"stream_type": "event", "key": "k", "value": number}])
    task = asyncio.create_task(sink.run(egress_queue))
    await _until(entered.is_set)
    assert sink.active_tasks == 1
    task.cancel()
    await asyncio.gather(task, return_exceptions=True)
    goes_on.set()
    await _until(lambda: len(written) == 1)
    await asyncio.sleep(0.05)
    assert (len(written), egress_queue.qsize()) == (1, 2)


@pytest.mark.asyncio
async def test_two_consoles_write_in_the_order_of_the_sinks(capsys, monkeypatch):
    """Each writes in a thread. The first sink stays the first when its write is slow,
    so a run with one seed prints the same lines each time."""
    first, second = ConsoleEgress(format="json"), ConsoleEgress(format="json")
    encode = first._json

    def slowly(batch):
        time.sleep(0.2)
        return encode(batch)

    monkeypatch.setattr(first, "_json", slowly)
    queues = [queue.Queue(), queue.Queue()]
    for name, waiting in zip(("event", "label"), queues, strict=True):
        waiting.put([{"stream_type": name}])
    tasks = [
        asyncio.create_task(sink.run(waiting))
        for sink, waiting in zip((first, second), queues, strict=True)
    ]
    printed = []

    def both():
        printed.extend(capsys.readouterr().out.splitlines())
        return len(printed) == 2

    await _until(both)
    for task in tasks:
        task.cancel()
    assert [json.loads(line)["stream_type"] for line in printed] == ["event", "label"]


@pytest.mark.asyncio
async def test_console_json_logs_a_batch_it_cannot_encode_and_goes_on(capsys, caplog):
    """A batch with a value JSON cannot hold, a set, is logged at ERROR and the next
    batch is still printed."""
    egress_queue = queue.Queue()
    egress_queue.put([{"stream_type": "event", "key": "a", "value": {"x": {1, 2}}}])
    egress_queue.put([{"stream_type": "event", "key": "b", "value": {"x": 1}}])
    with caplog.at_level(logging.ERROR, logger="desflow.connectors.egress.local"):
        task = asyncio.create_task(ConsoleEgress(format="json").run(egress_queue))
        printed: list = []
        await _until(lambda: printed.append(capsys.readouterr().out) or any(printed))
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
    assert "".join(printed) == '{"stream_type":"event","key":"b","value":{"x":1}}\n'
    assert "Console: batch not printed" in caplog.text


_CONSOLE_BLUEPRINT = """\
simulation: {{sim_id: Shop, factor: 0{level}}}
egress: [{{type: Console{config}}}]
arrivals: {{orders: {{dist: constant, value: 1, spawn: t}}}}
tasks: {{t: {{payload: {{x: 1}}}}}}
run: {{until: 2}}
"""

_SCRIPT = """\
import logging
import logging.config

from desflow import SimulationContext

{setup}
SimulationContext.from_yaml("shop.yaml").run()
"""

_INFO = "logging.basicConfig(level=logging.INFO)"
_DICT_CONFIG = (
    'logging.config.dictConfig({{"version": 1{keep}, '
    '"handlers": {{"h": {{"class": "logging.StreamHandler"}}}}, '
    '"root": {{"level": "INFO", "handlers": ["h"]}}}})'
)
_CLI = ["-c", "from desflow.cli import app; app(prog_name='desflow')", "run"]


@pytest.mark.parametrize(
    "level, json, setup, cli, shows",
    [
        # python FILE on a script that loads the blueprint
        (None, False, "", None, False),
        ("debug", False, "", None, False),
        ("warning", False, "", None, False),
        ("warning", False, _INFO, None, False),
        ("debug", False, _INFO, None, True),
        (None, True, "", None, True),
        (None, False, f"{_INFO}\nlogging.disable(logging.INFO)", None, False),
        (None, False, _DICT_CONFIG.format(keep=""), None, False),
        (
            None,
            False,
            _DICT_CONFIG.format(keep=', "disable_existing_loggers": False'),
            None,
            True,
        ),
        # desflow run on the blueprint
        (None, False, "", [], True),
        ("warning", False, "", [], False),
        ("info", False, "", ["--log-level", "warning"], False),
        ("error", False, "", ["--log-level", "info"], True),
    ],
)
def test_console_records_appear_or_the_warning_does(
    tmp_path, level, json, setup, cli, shows
):
    """In every set-up, either the Console's records appear or its warning does,
    never both and never neither. Each case runs in a new process, because pytest
    puts handlers on the root logger."""
    (tmp_path / "shop.yaml").write_text(
        _CONSOLE_BLUEPRINT.format(
            level=f", log_level: {level}" if level else "",
            config=", config: {format: json}" if json else "",
        )
    )
    if cli is None:
        (tmp_path / "run_shop.py").write_text(_SCRIPT.format(setup=setup))
        command = [sys.executable, "run_shop.py"]
    else:
        command = [sys.executable, *_CLI, "shop.yaml", *cli]
    done = subprocess.run(
        command, capture_output=True, text=True, check=True, cwd=tmp_path
    )
    shown = "[EVT]" in done.stderr or '"stream_type":"event"' in done.stdout
    warned = done.stderr.count("ConsoleEgress writes its records as INFO log records")
    assert (shown, warned) == ((True, 0) if shows else (False, 1)), done.stderr
    if warned:
        # The warning names the script's own line, as it has since 1.0, and under
        # desflow run a line of desflow rather than one of typer or click
        place = done.stderr.split("UserWarning")[0].splitlines()[-1]
        if cli is None:
            assert "run_shop.py:" in place, done.stderr
        else:
            assert "desflow" in place and "typer" not in place, done.stderr
            assert "click" not in place, done.stderr


def test_console_refuses_an_unknown_format():
    with pytest.raises(ValueError, match="format must be log or json, got 'csv'"):
        ConsoleEgress(format="csv")  # type: ignore[arg-type]


async def _watch(ingress, steps):
    """Runs `ingress` on a plain queue while `steps` edits the file, then stops it."""
    ingress_queue = queue.Queue()
    task = asyncio.create_task(ingress.run(ingress_queue))
    await steps(ingress_queue)
    task.cancel()
    await task
    return ingress_queue


async def _next(ingress_queue, count=1):
    """The changes in the queue, once at least `count` have come."""
    await _until(lambda: ingress_queue.qsize() >= count)
    return _drain(ingress_queue)


def _drain(ingress_queue):
    items = []
    while not ingress_queue.empty():
        items.append(ingress_queue.get_nowait())
    return items


def _write(path, text, mtime):
    """Writes the file and sets a modification time that differs from the last one."""
    import os

    path.write_text(text)
    os.utime(path, ns=(mtime, mtime))


@pytest.mark.asyncio
async def test_file_ingress_applies_the_first_read_and_each_edit(tmp_path):
    """The file at the start counts as a first read; a changed value is applied again."""
    path = tmp_path / "params.yaml"
    _write(path, "Shop.a: 1\nShop.b: 2\n", 1_000_000_000)
    ingress = FileIngress(path, poll=0.01)

    async def steps(ingress_queue):
        assert await _next(ingress_queue, 2) == [("Shop.a", 1), ("Shop.b", 2)]
        _write(path, "Shop.a: 5\nShop.b: 2\n", 2_000_000_000)
        assert await _next(ingress_queue) == [("Shop.a", 5)]

    await _watch(ingress, steps)


@pytest.mark.asyncio
async def test_file_ingress_puts_nothing_for_a_save_with_no_change(tmp_path):
    path = tmp_path / "params.yaml"
    _write(path, "Shop.a: 1\n", 1_000_000_000)

    async def steps(ingress_queue):
        await _next(ingress_queue, 1)
        _write(path, "Shop.a: 1\n", 2_000_000_000)
        await asyncio.sleep(0.05)
        # The next change is the only one that comes
        _write(path, "Shop.a: 9\n", 3_000_000_000)
        assert await _next(ingress_queue) == [("Shop.a", 9)]

    await _watch(FileIngress(path, poll=0.01), steps)


@pytest.mark.asyncio
async def test_file_ingress_puts_nothing_for_a_removed_entry(tmp_path):
    path = tmp_path / "params.yaml"
    _write(path, "Shop.a: 1\nShop.b: 2\n", 1_000_000_000)

    async def steps(ingress_queue):
        await _next(ingress_queue, 2)
        _write(path, "Shop.a: 1\n", 2_000_000_000)
        await asyncio.sleep(0.05)
        # The next change is the only one that comes
        _write(path, "Shop.a: 9\n", 3_000_000_000)
        assert await _next(ingress_queue) == [("Shop.a", 9)]

    await _watch(FileIngress(path, poll=0.01), steps)


@pytest.mark.asyncio
async def test_file_ingress_waits_for_a_file_created_after_it_starts(tmp_path, caplog):
    caplog.set_level(logging.DEBUG)
    path = tmp_path / "params.yaml"

    async def steps(ingress_queue):
        await asyncio.sleep(0.05)
        assert _drain(ingress_queue) == []
        _write(path, "Shop.a: 3\n", 1_000_000_000)
        assert await _next(ingress_queue) == [("Shop.a", 3)]

    await _watch(FileIngress(path, poll=0.01), steps)
    assert not [r for r in caplog.records if r.name.endswith("ingress.file")]


@pytest.mark.asyncio
async def test_file_ingress_waits_through_an_empty_save_without_a_warning(
    tmp_path, caplog
):
    """An editor can leave the file empty for a moment while it saves; that is no
    read, so the same values afterwards are not applied again."""
    caplog.set_level(logging.DEBUG)
    path = tmp_path / "params.yaml"
    _write(path, "Shop.a: 1\n", 1_000_000_000)

    async def steps(ingress_queue):
        await _next(ingress_queue)
        _write(path, "", 2_000_000_000)
        await asyncio.sleep(0.05)
        _write(path, "Shop.a: 1\n", 3_000_000_000)
        await asyncio.sleep(0.05)
        _write(path, "Shop.a: 9\n", 4_000_000_000)
        assert await _next(ingress_queue) == [("Shop.a", 9)]

    await _watch(FileIngress(path, poll=0.01), steps)
    assert not [r for r in caplog.records if r.name.endswith("ingress.file")]


@pytest.mark.asyncio
async def test_file_ingress_skips_an_invalid_file_and_compares_with_the_last_valid_read(
    tmp_path, caplog
):
    caplog.set_level(logging.WARNING)
    path = tmp_path / "params.yaml"
    _write(path, "Shop.a: 1\n", 1_000_000_000)

    async def steps(ingress_queue):
        await _next(ingress_queue)
        _write(path, "Shop.a: [1\n", 2_000_000_000)
        await _until(lambda: len(caplog.records) == 1)
        _write(path, "- 1\n- 2\n", 3_000_000_000)
        await _until(lambda: len(caplog.records) == 2)
        assert _drain(ingress_queue) == []
        # The same value as the last valid read is not applied again
        _write(path, "Shop.a: 1\nShop.b: 4\n", 4_000_000_000)
        assert await _next(ingress_queue) == [("Shop.b", 4)]

    await _watch(FileIngress(path, poll=0.01), steps)
    lines = [r.getMessage() for r in caplog.records]
    assert len(lines) == 2
    assert all(f"Skipped the ingress file {path}" in line for line in lines)
    assert "expected a mapping of paths to values, got list" in lines[1]


@pytest.mark.asyncio
async def test_file_ingress_skips_a_null_value_with_a_warning(tmp_path, caplog):
    caplog.set_level(logging.WARNING)
    path = tmp_path / "params.yaml"
    _write(path, "Shop.a:\nShop.b: 2\n", 1_000_000_000)

    async def steps(ingress_queue):
        assert await _next(ingress_queue) == [("Shop.b", 2)]

    await _watch(FileIngress(path, poll=0.01), steps)
    assert caplog.text.count("Skipped an entry of the ingress file") == 1
    assert "non-null value" in caplog.text


@pytest.mark.asyncio
async def test_console_envelope_false_prints_the_value_alone(capsys):
    """With `envelope` off the json format writes each event's value and nothing
    else, a null value as `null`, and a label record stays whole."""
    import orjson

    egress_queue = queue.Queue()
    provider = ConsoleEgress(format="json")
    provider.envelope = False
    egress_queue.put(
        [
            {"stream_type": "event", "key": "o-1", "value": {"n": 2}},
            {"stream_type": "event", "key": "o-2", "value": None},
            {"stream_type": "label", "path_id": "x", "value": 1},
        ]
    )
    task = asyncio.create_task(provider.run(egress_queue))
    lines: list = []
    await _until(
        lambda: lines.extend(capsys.readouterr().out.splitlines()) or len(lines) >= 3
    )
    task.cancel()
    await asyncio.gather(task, return_exceptions=True)
    assert [orjson.loads(line) for line in lines] == [
        {"n": 2},
        None,
        {"stream_type": "label", "path_id": "x", "value": 1},
    ]


@pytest.mark.parametrize(
    "record, line",
    [
        ({"stream_type": "event", "key": "a", "value": {"s": "it's"}}, None),
        ({"stream_type": "telemetry", "path_id": "p", "value": 1.5}, None),
        ({"stream_type": "label", "path_id": "p", "value": None}, None),
        ({"key": "a", "stream_type": "event", "value": 1}, None),
        ({"stream_type": "event"}, "[EVT] {}"),
        ({"stream_type": "visit", "key": "a"}, "[EVT] {'key': 'a'}"),
        ({"key": "a"}, "[EVT] {'key': 'a'}"),
    ],
)
def test_a_log_line_is_the_record_without_its_stream_type(record, line):
    """The line is the text of a copy without the key, wherever the key stands."""
    if line is None:
        prefix = {"event": "[EVT]", "telemetry": "[TEL]", "label": "[LBL]"}
        rest = {k: v for k, v in record.items() if k != "stream_type"}
        line = f"{prefix[record['stream_type']]} {rest}"
    before = dict(record)
    assert ConsoleEgress()._line(record) == line
    assert record == before


def test_a_log_line_with_envelope_off_is_the_value():
    egress = ConsoleEgress()
    egress.envelope = False
    event = {"stream_type": "event", "key": "a", "value": {"n": 1}}
    label = {"stream_type": "label", "path_id": "p", "value": 1}
    assert egress._line(event) == "[EVT] {'n': 1}"
    assert egress._line(label) == "[LBL] {'path_id': 'p', 'value': 1}"


def test_the_json_console_prints_no_reserved_key(capsys):
    """Neither a plain one nor one whose value JSON cannot hold, and the text of a value
    that looks like such a key stays."""
    records = [
        {"stream_type": "event", "key": "a", "value": {"n": 1, "__topic__": "x"}},
        {"stream_type": "event", "key": "b", "value": {"n": 2, "__table__": object()}},
        {"stream_type": "event", "key": "c", "value": {"n": "__topic__", "__n": 3}},
    ]
    kept = [{"n": 1}, {"n": 2}, {"n": "__topic__", "__n": 3}]
    for batch, values in ((records, kept), (records[2:], kept[2:])):
        sink = ConsoleEgress(format="json")
        sink._stdout_closed = False
        sink._write(batch)
        lines = capsys.readouterr().out.splitlines()
        assert [json.loads(line)["value"] for line in lines] == values
    assert "__topic__" in records[0]["value"]
