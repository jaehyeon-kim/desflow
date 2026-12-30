"""A service that goes away for a while costs no records and does not end the run."""

from types import SimpleNamespace
import asyncio
import json
import queue
import time

import orjson
import pytest

from desflow import SimulationContext
from desflow.connectors._retry import OUTAGE_SECONDS
from desflow.connectors.egress.base import BaseEgress
from desflow.connectors.egress.iceberg import IcebergStorageEgress, _is_committed
from desflow.connectors.egress.storage import (
    JsonlStorageEgress,
    ParquetStorageEgress,
    is_temporary_store_error,
)
from desflow.core.environment import _Batches

pa = pytest.importorskip("pyarrow")
from pyarrow.fs import LocalFileSystem  # noqa: E402

AWAY = "AWS Error NETWORK_CONNECTION during PutObject operation: curlCode: 7"


def _event(n):
    return {"stream_type": "event", "key": f"o-{n}", "sim_ts": 1.0, "value": {"n": n}}


def _away_for(times, error):
    """A function that raises `error` for the first `times` calls."""
    calls = []

    def call():
        calls.append(1)
        if len(calls) <= times:
            raise error

    return call, calls


@pytest.mark.parametrize("kind", [JsonlStorageEgress, ParquetStorageEgress])
def test_a_store_that_is_away_costs_no_file(kind, tmp_path, monkeypatch, caplog):
    path = str(tmp_path / f"out.{'jsonl' if kind is JsonlStorageEgress else 'parquet'}")
    sink = kind(default_path=path)
    sink.filesystem = LocalFileSystem()
    sink._retry_delay = 0.01
    tried, write = [], sink._write_file
    fail, _ = _away_for(2, OSError(AWAY))

    def write_file(target, *rest):
        tried.append(target)
        fail()
        write(target, *rest)

    monkeypatch.setattr(sink, "_write_file", write_file)
    if kind is JsonlStorageEgress:
        sink._write_batch([_event(1), _event(2)])
    else:
        import pyarrow.parquet as pq

        sink._write_batch([_event(1), _event(2)], pa, pq)

    assert len(tried) == 3 and len(set(tried)) == 1
    assert len(list(tmp_path.iterdir())) == 1
    assert sink.lost_records == 0 and sink._answered and not sink._away
    assert caplog.text.count("Trying again in") == 2


@pytest.mark.parametrize(
    "error,temporary",
    [
        (OSError(AWAY), True),
        (OSError("AWS Error UNKNOWN (HTTP status 503) during PutObject"), True),
        (ConnectionRefusedError(61, "Connection refused"), True),
        (OSError("AWS Error ACCESS_DENIED during PutObject operation"), False),
        (OSError(28, "No space left on device"), False),
        (ValueError("timed out"), False),
    ],
)
def test_only_a_store_that_is_away_is_tried_again(error, temporary):
    assert is_temporary_store_error(error) is temporary


class _Table:
    """An Iceberg table whose handle is out of date until it is read again."""

    def __init__(self, error):
        self.error = error
        self.appended = []
        self.refreshed = 0
        self.stored = False
        self.marks = []

    def refresh(self):
        self.refreshed += 1

    def snapshots(self):
        return [
            SimpleNamespace(summary=SimpleNamespace(additional_properties=each))
            for each in self.marks
        ]

    def append(self, rows, snapshot_properties):
        if self.refreshed or self.stored:
            self.appended.append(rows)
            self.marks.append(snapshot_properties)
        if not self.refreshed:
            raise self.error


@pytest.mark.parametrize("stored", [False, True])
def test_an_iceberg_batch_is_committed_once(monkeypatch, stored):
    """After another writer's change the table is read again. When the first commit was
    made and only its answer was lost, the batch is not written twice."""
    exceptions = pytest.importorskip("pyiceberg.exceptions")
    error = (
        ConnectionError("the answer was lost")
        if stored
        else exceptions.CommitFailedException("branch main has changed")
    )
    table = _Table(error)
    table.stored = stored
    sink = IcebergStorageEgress(catalog=object(), default_table="shop.orders")
    sink._retry_delay = 0.01

    def resolve(identifier, records, pa):
        sink._tables[identifier] = table
        sink.schemas[identifier] = pa.table({"n": [1]}).schema
        return table

    monkeypatch.setattr(sink, "_resolve_table", resolve)
    monkeypatch.setattr(
        sink,
        "_write_table",
        lambda name, rows, keys, pa, mark: resolve(name, rows, pa).append(
            rows, {"desflow.batch": mark}
        ),
    )
    sink._write_batch([_event(1), _event(2)], pa)

    assert table.refreshed == 1 and len(table.appended) == 1
    assert sink.lost_records == 0


def test_a_commit_is_found_behind_many_newer_ones():
    table = _Table(None)
    table.marks = [{"desflow.batch": "mine"}, *[{"desflow.batch": "other"}] * 500]
    assert _is_committed(table, "mine")
    assert not _is_committed(table, "no such batch")


@pytest.mark.parametrize("flag", ["_ending", "_closed"])
def test_a_thread_that_writes_stops_when_the_sink_ends(flag):
    sink = BaseEgress()
    setattr(sink, flag, True)
    fail, calls = _away_for(9, ConnectionError("away"))

    with pytest.raises(ConnectionError):
        sink._write_until_done(fail, lambda error: True, "could not write")
    assert len(calls) == 1


def test_a_thread_that_writes_gives_up_after_five_minutes(monkeypatch):
    sink, now = BaseEgress(), [0.0]
    monkeypatch.setattr("desflow.connectors.egress.base.time.monotonic", lambda: now[0])
    monkeypatch.setattr(
        "desflow.connectors.egress.base.time.sleep",
        lambda seconds: now.__setitem__(0, now[0] + seconds),
    )
    fail, _ = _away_for(10**6, ConnectionError("away"))

    with pytest.raises(ConnectionError):
        sink._write_until_done(fail, lambda error: True, "could not write")
    assert OUTAGE_SECONDS <= now[0] <= OUTAGE_SECONDS + 61


# The queue of a sink


def test_a_queue_is_full_at_its_number_of_records():
    waiting = _Batches(2000)
    waiting.most_records = 10
    waiting.put([1] * 6)
    with pytest.raises(queue.Full):
        waiting.put([1] * 5, timeout=0.01)
    with pytest.raises(queue.Full):
        waiting.put([1] * 5, block=False)
    waiting.put([1] * 4, timeout=0.01)
    assert waiting.records == 10

    waiting.get()
    assert waiting.records == 4
    waiting.get()
    # One batch always fits
    waiting.put([1] * 50, timeout=0.01)
    assert waiting.qsize() == 1


def test_a_queue_holds_its_batches_of_the_default_size():
    assert _Batches(2000).most_records == 1_000_000
    assert _Batches(5000).most_records == 2_500_000


# A run whose sink loses its service


class _Outage(BaseEgress):
    """A sink whose service takes one batch, is away for `seconds`, and comes back."""

    def __init__(self, seconds, answers=True, fails=False):
        self.seconds, self.answers, self.fails = seconds, answers, fails
        self.written = []

    async def run(self, egress_queue):
        self.active_tasks = 0
        back = None
        while True:
            try:
                batch = egress_queue.get_nowait()
            except queue.Empty:
                await asyncio.sleep(0.005)
                continue
            self.active_tasks = 1
            if self.fails:
                raise ValueError("a setting is wrong")
            if back is None:
                if self.answers:
                    self._note_answer()
                self._retry_at("could not write", ConnectionError("away"))
                back = time.monotonic() + self.seconds
                while time.monotonic() < back:
                    await asyncio.sleep(0.01)
            self._note_answer()
            self.written += batch
            self.active_tasks = 0


def _run(sink, stall):
    app = SimulationContext(sim_id="Shop", factor=0, random_seed=1)
    app.add_resource("packer", current_cap=9, max_cap=9)
    app.add_service("packing", dist="constant", value=0.1)
    app.add_arrival("orders", "constant", value=1, spawn="pack")
    app.with_batching(
        batch_size=5, flush_interval=1, max_queued_batches=2, drain_stall_seconds=stall
    )

    @app.task(resource_id="packer", service_id="packing")
    def pack(task_id):
        return {"order": task_id}

    app.add_egress(sink)
    app.run(until=60)
    return app


def test_an_outage_longer_than_the_stall_limit_does_not_end_the_run():
    sink = _Outage(1.5)
    app = _run(sink, stall=0.3)

    keys = [r["key"] for r in sink.written if r["stream_type"] == "event"]
    assert len(set(keys)) >= 59
    assert not any(app.env.lost_records.values())


def test_a_service_that_never_answered_ends_the_run_at_the_stall_limit():
    started = time.monotonic()
    with pytest.raises(RuntimeError, match="stopped consuming"):
        _run(_Outage(20, answers=False), stall=0.3)
    assert time.monotonic() - started < 15


def test_a_sink_that_stopped_ends_the_run_at_once():
    started = time.monotonic()
    with pytest.raises(RuntimeError, match="_Outage stopped with an error: a setting"):
        _run(_Outage(0, fails=True), stall=20)
    assert time.monotonic() - started < 10


def test_the_lines_of_a_file_are_encoded_once(tmp_path, monkeypatch):
    """The lines of a file are encoded once, whatever number of tries it takes."""
    path = tmp_path / "out.jsonl"
    sink = JsonlStorageEgress(default_path=str(path))
    sink.filesystem = LocalFileSystem()
    sink._retry_delay = 0.01
    write, fail = sink._write_file, _away_for(1, ConnectionError("away"))[0]
    sink._write_file = lambda *given: (fail(), write(*given))[1]
    encoded = []

    class Counted:
        """`orjson`, which counts the rows it encodes."""

        def __getattr__(self, name):
            return getattr(orjson, name)

        def dumps(self, row, **given):
            encoded.append(row)
            return orjson.dumps(row, **given)

    monkeypatch.setattr("desflow.connectors.egress.storage.orjson", Counted())
    sink._write_batch([_event(1)])
    assert len(encoded) == 1

    (made,) = tmp_path.iterdir()
    assert [json.loads(line)["n"] for line in made.read_text().splitlines()] == [1]
