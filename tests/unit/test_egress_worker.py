"""The Kafka sink moves to a process of its own when a run makes records fast."""

import asyncio
import gc
import logging
import queue
import threading
import time
from unittest.mock import patch

import orjson
import pytest
from test_egress_kafka_batches import Producer
from worker_sinks import Keep

from desflow.connectors._schema_registry.errors import SchemaRegistryError
from desflow.connectors.egress import kafka
from desflow.connectors.egress._worker import Worker, can_work_apart, is_plain
from desflow.connectors.egress.kafka import JsonSerializer, KafkaEgress

pytestmark = pytest.mark.skipif(
    not can_work_apart(), reason="the sink stays in the run's process here"
)


def event(number, **value):
    return {"stream_type": "event", "key": f"k{number}", "value": value, "sim_ts": 0.0}


def written(path):
    return [orjson.loads(line) for line in path.read_bytes().splitlines()]


def hear_until(worker, holds):
    """Hears the process until `holds()`, for at most 20 seconds."""
    until = time.monotonic() + 20
    while not holds():
        assert time.monotonic() < until, "the process did not get there"
        worker.hear()
        time.sleep(0.005)


@pytest.fixture
def start(tmp_path):
    """Starts a worker with a `Keep` sink, and ends it after the test."""
    workers = []

    def make(**arguments):
        worker = Worker(Keep, {"path": str(tmp_path / "kept"), **arguments}, {})
        workers.append(worker)
        return worker

    yield make
    for worker in workers:
        worker.end()
        assert worker._process.returncode is not None


def test_the_process_writes_every_batch_once_and_in_order(start, tmp_path):
    worker = start()
    worker.give([[event(1), event(2)], [event(3)]])
    worker.give([[event(4)]])
    assert worker.waiting == 4  # three batches, and the sink may be writing
    assert worker.unwritten == 4
    hear_until(worker, lambda: not worker.waiting)
    assert worker.ready and not worker.gone
    assert worker.unwritten == worker.lost == 0
    assert written(tmp_path / "kept") == ["k1", "k2", "k3", "k4"]


def test_the_run_hears_the_lost_records_and_the_log_lines(start, caplog):
    worker = start()
    with caplog.at_level(logging.INFO, logger="desflow"):
        worker.give([[event(1, lose=1), event(2, log="careful, 100% full")]])
        hear_until(worker, lambda: not worker.waiting)
    assert worker.lost == 1
    assert ("desflow.worker_sinks", logging.WARNING, "careful, 100% full") in (
        caplog.record_tuples
    )


def test_the_garbage_collector_of_the_process_seldom_looks(start, caplog):
    """With Python's own settings it walked through the waiting records again and again,
    which took processor time from the Kafka sink."""
    threshold = gc.get_threshold()
    worker = start()
    with caplog.at_level(logging.INFO, logger="desflow"):
        worker.give([[event(1, collector=1)]])
        hear_until(worker, lambda: not worker.waiting)
    assert "100000 True" in caplog.messages
    assert gc.get_threshold() == threshold  # the run's own process keeps its settings


def test_an_error_that_ends_the_sink_reaches_the_run(start):
    worker = start()
    worker.give([[event(1, end="no such topic")]])
    hear_until(worker, lambda: worker.gone)
    assert isinstance(worker.error, SchemaRegistryError)
    assert (worker.error.http_status, worker.error.message) == (403, "no such topic")


def test_a_sink_that_cannot_be_built_there_is_gone_and_never_ready(start):
    worker = start(fail="no")
    hear_until(worker, lambda: worker.gone)
    assert not worker.ready
    assert str(worker.error) == "no"


def test_a_process_that_dies_is_gone_with_no_error(start):
    worker = start()
    worker.give([[event(1, die=1)]])
    hear_until(worker, lambda: worker.gone)
    assert worker.error is None


@pytest.mark.parametrize(
    "value, plain",
    [
        ({"a": [1, 2.5, "x", None, True, b"k"], "b": {"c": (1,)}}, True),
        ({"a": print}, False),
        ([JsonSerializer()], False),
        (threading.Lock(), False),
    ],
)
def test_only_plain_data_builds_a_sink_elsewhere(value, plain):
    assert is_plain(value) is plain


def sink(**settings):
    return KafkaEgress("localhost:9092", topic_policy="manual", **settings)


def test_which_sinks_may_move():
    class Own(KafkaEgress):
        pass

    changed = sink()
    changed.producer_config["linger_ms"] = 5
    assert sink()._may_work_apart()
    assert sink(
        topics={
            "orders": {
                "serializer": {
                    "type": "confluent_avro",
                    "registry_url": "http://r",
                    "schema": '"string"',
                }
            }
        }
    )._may_work_apart()
    assert not sink(own_process=False)._may_work_apart()
    assert not sink(topic_router=lambda record: "t")._may_work_apart()
    assert not sink(default_serializer=JsonSerializer())._may_work_apart()
    assert not Own("localhost:9092", topic_policy="manual")._may_work_apart()
    assert not changed._may_work_apart()


async def run_moved(monkeypatch, batches, path, until, worker=None, **settings):
    """Runs a Kafka sink that moves after 10 records to a process with a `Keep` sink.

    Returns:
        The sink, the keys its producer in the run's process sent, and its error.
    """
    monkeypatch.setattr(kafka, "_MANY_RECORDS", 10)
    producer, waiting = Producer(), queue.Queue()
    one = sink(**settings)
    started = []

    def start():
        started.append(worker() if worker else Worker(Keep, {"path": str(path)}, {}))
        return started[-1]

    monkeypatch.setattr(one, "_start_worker", start)
    with patch(
        "desflow.connectors.egress.kafka.AIOKafkaProducer", return_value=producer
    ):
        task = asyncio.create_task(one.run(waiting))
        for batch in batches[:2]:
            waiting.put(batch)
        for _ in range(2000):
            await asyncio.sleep(0.01)
            if task.done() or not started or started[0].ready or started[0].gone:
                if started or len(producer.keys) == sum(map(len, batches[:2])):
                    break
        for batch in batches[2:]:
            waiting.put(batch)
        for _ in range(2000):
            if task.done() or (waiting.empty() and until(one, producer)):
                break
            await asyncio.sleep(0.01)
        else:
            raise AssertionError("the sink did not get there")
        task.cancel()
        (error,) = await asyncio.gather(task, return_exceptions=True)
    if started:
        assert started[0]._process.returncode is not None
    return one, producer.keys, error


def numbered(count, size=5):
    """Batches of events with the keys k0, k1 and so on."""
    return [
        [event(at) for at in range(first, first + size)]
        for first in range(0, count, size)
    ]


def idle(one, producer):
    return not one.active_tasks


@pytest.mark.asyncio
async def test_a_fast_run_moves_the_sink_and_keeps_the_order(monkeypatch, tmp_path):
    path = tmp_path / "kept"
    one, here, _ = await run_moved(monkeypatch, numbered(400), path, idle)
    there = written(path)
    assert here + there == [f"k{at}" for at in range(400)]
    assert len(here) < 400 and one.lost_records == 0


@pytest.mark.asyncio
async def test_own_process_false_keeps_the_sink_in_the_run(monkeypatch, tmp_path):
    path = tmp_path / "kept"
    _, here, _ = await run_moved(
        monkeypatch, numbered(100), path, idle, own_process=False
    )
    assert len(here) == 100 and not path.exists()


@pytest.mark.asyncio
async def test_a_killed_process_hands_the_work_back(monkeypatch, tmp_path, caplog):
    path = tmp_path / "kept"
    batches = [*numbered(20), [event("die", die=1)], *numbered(50)]
    one, here, _ = await run_moved(
        monkeypatch, batches, path, lambda _, producer: _.lost_records and idle(_, None)
    )
    arrived = len(here) + len(written(path) if path.exists() else [])
    # All 71 are accounted for. Only the 10 before the end may have arrived and count
    # as lost too, when the process ended before it said so, and the one that ended it
    # may be counted as taken
    assert 70 <= arrived + one.lost_records <= 81
    assert "process of the Kafka sink ended before the run" in caplog.text


@pytest.mark.asyncio
async def test_an_error_there_ends_the_sink_here(monkeypatch, tmp_path):
    batches = [*numbered(20), [event("end", end="refused")]]
    _, _, error = await run_moved(
        monkeypatch, batches, tmp_path / "kept", lambda *_: False
    )
    assert isinstance(error, SchemaRegistryError)


@pytest.mark.asyncio
async def test_a_process_that_cannot_build_the_sink_changes_nothing(
    monkeypatch, tmp_path
):
    path = tmp_path / "kept"
    one, here, _ = await run_moved(
        monkeypatch,
        numbered(100),
        path,
        lambda _, producer: len(producer.keys) == 100,
        worker=lambda: Worker(Keep, {"path": str(path), "fail": "no"}, {}),
    )
    assert here == [f"k{at}" for at in range(100)]
    assert one.lost_records == 0 and not path.exists()


@pytest.mark.asyncio
async def test_a_record_the_process_cannot_read_is_written_here(monkeypatch, tmp_path):
    path = tmp_path / "kept"
    batches = numbered(40)
    batches[5][2]["value"]["held"] = threading.Lock()  # which pickle refuses
    one, here, _ = await run_moved(
        monkeypatch,
        batches,
        path,
        lambda _, producer: "k39" in producer.keys,
    )
    # The sink here skips the record that JSON cannot hold and writes the others
    assert sorted(here + (written(path) if path.exists() else [])) == sorted(
        f"k{at}" for at in range(40) if at != 27
    )
    assert one.lost_records == 1


@pytest.mark.asyncio
async def test_a_cancelled_run_counts_what_was_not_written(monkeypatch, tmp_path):
    batches = [*numbered(20), [event("hang", hang=1)], *numbered(50)]
    one, _, _ = await run_moved(
        monkeypatch, batches, tmp_path / "kept", lambda _, producer: _.active_tasks > 5
    )
    assert one.lost_records == 50
    assert one.active_tasks == 0


def test_the_records_a_killed_process_held_are_not_written(start):
    """The sink had taken them, and says how many of them it has not written."""
    worker = start()
    worker.give([[event(1, hang=1), event(2)]])
    hear_until(worker, lambda: worker._held)
    assert worker.unwritten == 2
    worker._process.kill()
    hear_until(worker, lambda: worker.gone)
    assert worker.unwritten == 2
