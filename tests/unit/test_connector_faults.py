"""One bad value, one refusal or one lost answer costs a connector no more than itself."""

import asyncio
import json
import logging
import queue
import threading
import time
from types import SimpleNamespace

import pytest
from aiokafka.errors import KafkaError
from worker_sinks import Keep

from desflow.connectors._postgres import pool_sizes
from desflow.connectors._schema_registry.errors import Refusals, SchemaRegistryError
from desflow.connectors.decisions.base import BaseDecisions
from desflow.connectors.decisions.kafka import KafkaDecisions
from desflow.connectors.egress._worker import Worker, can_work_apart
from desflow.connectors.egress.kafka import KafkaEgress
from desflow.connectors.egress.storage import JsonlStorageEgress, ParquetStorageEgress
from desflow.connectors.ingress.file import FileIngress
from desflow.connectors.ingress.kafka import KafkaIngress
from desflow.connectors.ingress.postgres import PostgresIngress
from desflow.core.decisions import DecisionDesk

pa = pytest.importorskip("pyarrow")
import pyarrow.parquet as pq  # noqa: E402
from pyarrow.fs import LocalFileSystem  # noqa: E402


def _event(n, value=None):
    return {
        "stream_type": "event",
        "key": f"o-{n}",
        "sim_ts": float(n),
        "value": {"n": n} if value is None else value,
    }


def test_a_value_json_cannot_hold_costs_its_own_row(tmp_path, caplog):
    sink = JsonlStorageEgress(default_path=str(tmp_path / "out.jsonl"))
    sink.filesystem = LocalFileSystem()
    sink._write_batch([_event(1), _event(2, {"n": 2**70}), _event(3)])
    (file,) = tmp_path.iterdir()
    assert [json.loads(line)["n"] for line in file.read_text().splitlines()] == [1, 3]
    assert sink.lost_records == 1
    assert "could not write 1 rows" in caplog.text


def test_a_value_of_another_type_costs_its_own_row_of_a_parquet_file(tmp_path, caplog):
    sink = ParquetStorageEgress(default_path=str(tmp_path / "out.parquet"))
    sink.filesystem = LocalFileSystem()
    rows = [_event(n) for n in range(50)]
    rows[7] = _event(7, {"n": "seven"})
    sink._write_batch(rows, pa, pq)
    (file,) = tmp_path.iterdir()
    assert pq.read_table(file)["n"].to_pylist() == [n for n in range(50) if n != 7]
    assert sink.lost_records == 1
    assert "could not write 1 rows" in caplog.text


@pytest.mark.parametrize(
    "given,sizes",
    [
        ({}, (1, 1)),
        ({"max_size": 4}, (1, 4)),
        ({"min_size": 3}, (3, 3)),
        ({"min_size": 2, "max_size": 5}, (2, 5)),
    ],
)
def test_a_pool_has_one_connection_unless_asked(given, sizes):
    found = pool_sizes({**given, "timeout": 5})
    assert (found["min_size"], found["max_size"]) == sizes
    assert found["timeout"] == 5


@pytest.mark.skipif(
    not can_work_apart(), reason="the sink stays in the run's process here"
)
def test_a_sinks_process_that_says_a_lot_does_not_stop_the_run(tmp_path):
    """The run and the process each waited for the other to read, for ever."""
    worker = Worker(Keep, {"path": str(tmp_path / "kept")}, {})
    until = time.monotonic() + 30
    while not worker.ready and time.monotonic() < until:
        worker.hear()
        time.sleep(0.01)

    def give():
        for number in range(6):
            batches = [
                [
                    {
                        "key": f"k{n}",
                        "value": {"lose": 1, "text": f"{number}-{part}-{n}" * 40},
                    }
                    for n in range(500)
                ]
                for part in range(40)
            ]
            worker.give(batches)

    giving = threading.Thread(target=give, daemon=True)
    giving.start()
    giving.join(20)
    assert not giving.is_alive()
    while worker.waiting and time.monotonic() < until:
        worker.hear()
        time.sleep(0.001)
    assert worker.lost == 120_000
    worker.end()


def test_skipped_records_of_a_topic_do_not_fill_the_log(caplog):
    sink = KafkaEgress(bootstrap_servers="127.0.0.1:1")
    with caplog.at_level(logging.WARNING):
        for _ in range(1500):
            sink._warn_refused(b"k", "orders", ValueError("no"))
        sink._warn_refused(b"k", "returns", ValueError("no"))
    lines = [r.getMessage() for r in caplog.records if "skipped the record" in r.msg]
    assert len(lines) == 13
    assert "1000 records skipped" in lines[11]
    assert sink.lost_records == 1501


def test_a_refusal_of_the_registry_is_kept_for_a_while(monkeypatch):
    now, calls = [100.0], []
    monkeypatch.setattr(time, "monotonic", lambda: now[0])
    refusals = Refusals()

    def refuse(status):
        def call():
            calls.append(status)
            raise SchemaRegistryError(status, 1, "no")

        return call

    for _ in range(3):
        with pytest.raises(SchemaRegistryError):
            refusals.ask("a", refuse(409))
    assert calls == [409]
    now[0] += 61
    assert refusals.ask("a", lambda: 7) == 7
    calls.clear()
    for _ in range(2):
        with pytest.raises(SchemaRegistryError):
            refusals.ask("b", refuse(503))
    assert calls == [503, 503]


def test_a_refusal_whose_time_has_passed_is_not_kept(monkeypatch):
    now = [100.0]
    monkeypatch.setattr(time, "monotonic", lambda: now[0])
    refusals = Refusals()

    def refuse():
        raise SchemaRegistryError(404, 1, "no")

    for number in range(20):
        with pytest.raises(SchemaRegistryError):
            refusals.ask(number, refuse)
        now[0] += 40
    assert set(refusals._kept) == {18, 19}


class _Pool:
    """A PostgreSQL server that is away for the first reads."""

    def __init__(self, away, rows):
        self.away, self.rows, self.reads = away, rows, 0

    def acquire(self):
        return self

    async def __aenter__(self):
        return self

    async def __aexit__(self, *_):
        return False

    async def fetch(self, *_):
        self.reads += 1
        if self.reads <= self.away:
            raise ConnectionRefusedError("away")
        return self.rows


@pytest.mark.asyncio
async def test_the_state_of_postgres_is_read_again_after_an_outage():
    source = PostgresIngress("postgresql://x", "changes")
    source.pool = _Pool(1, [{"path": "Shop.a", "value": "3"}])
    found = queue.Queue()
    assert not await source._load_history(found)
    assert await source._load_history(found)
    assert found.get_nowait() == ("Shop.a", 3)


@pytest.mark.asyncio
async def test_a_file_that_cannot_be_looked_at_is_tried_again(tmp_path, caplog):
    path = tmp_path / "changes.yaml"
    path.write_text("Shop.a: 3\n")
    source = FileIngress(path, poll=0.01)
    look, calls = source.path.stat, []

    class Path_:
        def stat(self):
            calls.append(1)
            if len(calls) < 4:
                raise PermissionError("not now")
            return look()

        def read_bytes(self):
            return path.read_bytes()

    source.path = Path_()
    found = queue.Queue()
    task = asyncio.create_task(source.run(found))
    for _ in range(200):
        await asyncio.sleep(0.01)
        if not found.empty():
            break
    task.cancel()
    assert found.get_nowait() == ("Shop.a", 3)
    assert caplog.text.count("Cannot look at the ingress file") == 1


class _Consumer:
    """A consumer whose group is watched: it must read now and then."""

    def __init__(self):
        self.calls = []

    def assignment(self):
        return frozenset({"p0"})

    def pause(self, *parts):
        self.calls.append(("pause", parts))

    def resume(self, *parts):
        self.calls.append(("resume", parts))

    async def getmany(self, timeout_ms):
        self.calls.append(("read", timeout_ms))
        return {}


@pytest.mark.asyncio
async def test_a_kafka_ingress_that_waits_stays_in_its_group(monkeypatch):
    monkeypatch.setattr("desflow.connectors.ingress.kafka._MOST_WAITING", 1)
    source = KafkaIngress("t", "127.0.0.1:1", group_id="g", max_poll_interval_ms=300)
    waiting = queue.Queue()
    waiting.put(1)
    consumer = _Consumer()
    task = asyncio.create_task(source._wait_for_room(waiting, consumer))
    await asyncio.sleep(0.4)
    waiting.get_nowait()
    await asyncio.wait_for(task, 1)
    assert consumer.calls[:3] == [
        ("pause", ("p0",)),
        ("read", 0),
        ("resume", ("p0",)),
    ]


@pytest.mark.asyncio
async def test_a_poll_that_fails_while_the_ingress_waits_loses_no_message(
    monkeypatch, caplog
):
    monkeypatch.setattr("desflow.connectors.ingress.kafka._MOST_WAITING", 1)

    class Failing(_Consumer):
        async def getmany(self, timeout_ms):
            await super().getmany(timeout_ms)
            raise KafkaError("the broker is away")

    source = KafkaIngress("t", "127.0.0.1:1", group_id="g", max_poll_interval_ms=300)
    waiting = queue.Queue()
    waiting.put(1)
    consumer = Failing()
    task = asyncio.create_task(source._wait_for_room(waiting, consumer))
    await asyncio.sleep(0.4)
    waiting.get_nowait()
    await asyncio.wait_for(task, 1)
    assert consumer.calls[-1] == ("resume", ("p0",))
    assert "the broker is away" in caplog.text


@pytest.mark.asyncio
async def test_a_consumer_without_a_group_goes_on_where_it_was():
    class Place(_Consumer):
        async def position(self, partition):
            return 42

    places = {}
    await KafkaIngress._note_places(Place(), places)
    assert places == {"p0": 42}


@pytest.mark.asyncio
async def test_decisions_are_sent_together_and_only_the_failed_again():
    from aiokafka.errors import KafkaConnectionError, MessageSizeTooLargeError

    source = KafkaDecisions("127.0.0.1:1", "ask", "answer")
    answers = []

    class Producer:
        async def send(self, topic, value, key):
            number = json.loads(value)["id"]
            if number == "large":
                raise MessageSizeTooLargeError("too large")
            end = asyncio.get_running_loop().create_future()
            if number == "lost":
                end.set_exception(KafkaConnectionError("gone"))
            else:
                end.set_result(None)
            return end

    unsent = [{"id": n, "key": n} for n in ("a", "large", "lost", "b")]
    with pytest.raises(KafkaConnectionError):
        await source._send(Producer(), unsent, lambda i, **more: answers.append(i))
    assert [each["id"] for each in unsent] == ["lost"]
    assert answers == ["large"]


@pytest.mark.asyncio
async def test_decisions_after_one_that_could_not_be_sent_wait_for_it():
    source = KafkaDecisions("127.0.0.1:1", "ask", "answer")
    tried = []

    class Producer:
        async def send(self, topic, value, key):
            tried.append(json.loads(value)["id"])
            if tried == ["a", "b"]:
                raise KafkaError("away")
            end = asyncio.get_running_loop().create_future()
            end.set_result(None)
            return end

    unsent = [{"id": n, "key": n} for n in "abcd"]
    with pytest.raises(KafkaError):
        await source._send(Producer(), unsent, lambda *given, **more: None)
    assert tried == ["a", "b"] and [each["id"] for each in unsent] == ["b", "c", "d"]
    await source._send(Producer(), unsent, lambda *given, **more: None)
    assert tried == ["a", "b", "b", "c", "d"] and not unsent


def test_a_source_that_is_not_async_does_not_hang_the_start(caplog):
    class Plain(BaseDecisions):
        def run(self, requests, answer):
            return None

    env = SimpleNamespace(json_value=lambda value: value)
    made = []
    start = threading.Thread(
        target=lambda: made.append(DecisionDesk(env, {"p": Plain()})), daemon=True
    )
    start.start()
    start.join(5)
    assert made, "the start waits for ever"
    until = time.monotonic() + 5
    while "Decisions 'p' stopped" not in caplog.text and time.monotonic() < until:
        time.sleep(0.01)
    assert "Decisions 'p' stopped" in caplog.text
    made[0].close()
