"""The loop that prepares the waiting batches of a file or Iceberg sink while an earlier
one is written."""

import asyncio
import logging
import threading

import pytest

from desflow.connectors.egress import _ahead
from desflow.connectors.egress._ahead import WriteAhead
from desflow.connectors.egress.base import BaseEgress
from desflow.core.environment import _Batches

logger = logging.getLogger("desflow.test")


class Sink(BaseEgress):
    """Writes batches into a list, and waits before each write for `go`."""

    def __init__(self, joins=False):
        self.joins = joins
        self.prepared, self.files = [], []
        self.go = threading.Event()
        self.writing = threading.Event()

    def prepare(self, batch):
        self.prepared.append(batch)
        if "bad" in batch:
            raise ValueError("cannot prepare")
        return batch

    def write(self, batch):
        self.writing.set()
        assert self.go.wait(10)
        if "full" in batch:
            raise OSError("disk full")
        self.files.append(batch)
        return 1

    async def run(self, egress_queue):
        self.ahead = WriteAhead(
            self,
            egress_queue,
            self.prepare,
            self.write,
            "Test Writer",
            "Wrote",
            logger,
            joins=(lambda batch: "alone" not in batch) if self.joins else None,
            join=lambda batches: [one for batch in batches for one in batch],
        )
        await self.ahead.run()


async def _until(true):
    for _ in range(500):
        if true():
            return
        await asyncio.sleep(0.01)
    raise AssertionError("waited too long")


async def _end(task):
    task.cancel()
    await asyncio.gather(task, return_exceptions=True)


def _queue(*batches):
    waiting = _Batches()
    for batch in batches:
        waiting.put(batch)
    return waiting


@pytest.mark.asyncio
async def test_batches_are_prepared_during_a_write_and_written_in_order():
    sink, batches = Sink(), _queue(["a"])
    task = asyncio.create_task(sink.run(batches))
    await _until(sink.writing.is_set)
    for name in "bcd":
        batches.put([name])
    await _until(lambda: len(sink.prepared) == 4)
    # What is prepared and not written keeps the run and `flush_egress` waiting
    await asyncio.sleep(0.2)
    assert not batches.qsize()
    assert sink.active_tasks == 4
    assert not batches.drained()
    sink.go.set()
    await _until(batches.drained)
    assert sink.files == [["a"], ["b"], ["c"], ["d"]]
    assert sink.active_tasks == 0
    assert sink.lost_records == 0
    await _end(task)
    assert sink.ahead.written == 4


@pytest.mark.asyncio
async def test_a_batch_that_fails_is_logged_and_lost_and_the_others_are_written(caplog):
    sink, batches = Sink(), _queue(["a"], ["bad", 1], ["full", 1, 2], ["b"])
    sink.go.set()
    task = asyncio.create_task(sink.run(batches))
    await _until(batches.drained)
    await _end(task)
    assert sink.files == [["a"], ["b"]]
    assert sink.lost_records == 5
    assert sink.active_tasks == 0
    assert [record.getMessage() for record in caplog.records] == [
        "Test Writer: batch not written: cannot prepare",
        "Test Writer: batch not written: disk full",
    ]


@pytest.mark.asyncio
async def test_what_is_prepared_and_not_written_at_the_end_is_lost():
    sink, batches = Sink(), _queue(["a"], ["b", 1], ["c", 1, 2])
    task = asyncio.create_task(sink.run(batches))
    await _until(lambda: len(sink.prepared) == 3 and sink.writing.is_set())
    await asyncio.sleep(0.1)
    await _end(task)
    # The write in progress goes on and is not known to be lost
    assert sink.lost_records == 5
    assert sink.active_tasks == 1
    sink.go.set()
    await _until(lambda: sink.active_tasks == 0)
    assert sink.files == [["a"]]
    assert sink.lost_records == 5


@pytest.mark.asyncio
async def test_the_batches_over_the_limit_stay_in_the_queue(monkeypatch):
    monkeypatch.setattr(_ahead, "_RECORDS_AHEAD", 4)
    sink, batches = Sink(), _queue(*([name, 1] for name in "abcde"))
    task = asyncio.create_task(sink.run(batches))
    await _until(sink.writing.is_set)
    await asyncio.sleep(0.2)
    assert len(sink.prepared) == 2
    assert batches.qsize() == 3
    sink.go.set()
    await _until(batches.drained)
    await _end(task)
    assert [batch[0] for batch in sink.files] == list("abcde")


async def _written_after_a(*batches):
    """The sink after a write of `a`, during which the other batches came."""
    sink, waiting = Sink(joins=True), _queue(["a"])
    task = asyncio.create_task(sink.run(waiting))
    await _until(sink.writing.is_set)
    for batch in batches:
        waiting.put(batch)
    await _until(lambda: len(sink.prepared) == 1 + len(batches))
    await asyncio.sleep(0.1)
    sink.go.set()
    await _until(waiting.drained)
    await _end(task)
    assert sink.active_tasks == 0
    return sink


@pytest.mark.asyncio
async def test_batches_that_wait_are_joined_in_order_up_to_one_written_alone():
    sink = await _written_after_a(["b"], ["c"], ["alone"], ["d"], ["bad"], ["e"], ["f"])
    assert sink.files == [["a"], ["b", "c"], ["alone"], ["d"], ["e", "f"]]
    assert sink.lost_records == 1


@pytest.mark.asyncio
async def test_a_joined_write_has_a_limit_and_a_large_batch_stays_alone(monkeypatch):
    monkeypatch.setattr(_ahead, "_RECORDS_JOINED", 4)
    sink = await _written_after_a(["b"] * 2, ["c"] * 2, ["d"] * 5, ["e"] * 3, ["f"] * 2)
    assert [(batch[0], len(batch)) for batch in sink.files] == [
        ("a", 1),
        ("b", 4),
        ("d", 5),
        ("e", 3),
        ("f", 2),
    ]


@pytest.mark.asyncio
async def test_a_joined_write_that_fails_loses_the_records_of_all_its_batches():
    sink = await _written_after_a(["b"], ["full", 1])
    assert sink.files == [["a"]]
    assert sink.lost_records == 3
