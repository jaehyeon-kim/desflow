"""`SimulationContext.flush()` and `flush_egress()`: every record of a segment is written before the run goes on."""

import asyncio
import queue
import threading
import time

import pytest

from desflow import SimulationContext
from desflow.connectors.egress.base import BaseEgress
from desflow.core.environment import _Batches


class _Slow(BaseEgress):
    """Writes each batch only after a pause, as a sink behind a slow service does."""

    def __init__(self, pause: float = 0.05):
        self.pause = pause
        self.records: list = []

    async def run(self, egress_queue):
        while True:
            try:
                batch = egress_queue.get_nowait()
            except queue.Empty:
                await asyncio.sleep(0.001)
                continue
            await asyncio.sleep(self.pause)
            self.records.extend(batch)


def _ticking(app):
    @app.task(name="tick", service_time=1)
    def tick(task_id):
        return {"event_type": "ticked"}

    app.add_arrival("a", "constant", value=2, spawn="tick")
    return app


def _ticks_by(records, until):
    return [r for r in records if r["stream_type"] == "event" and r["sim_ts"] <= until]


def test_a_batch_is_in_hand_from_its_take_until_the_sink_asks_again():
    batches = _Batches()
    assert batches.drained()
    batches.put([1])
    assert not batches.drained()
    assert batches.get_nowait() == [1]
    assert not batches.drained()
    with pytest.raises(queue.Empty):
        batches.get_nowait()
    assert batches.drained()


def test_flush_waits_until_a_slow_sink_has_written_the_segment():
    sink = _Slow()
    app = _ticking(SimulationContext("S", factor=0)).add_egress(sink, batch_size=1)
    app.start(until=40)
    app.advance(20)
    app.flush()
    written = len(_ticks_by(sink.records, 20))
    assert written > 0
    app.close()
    assert written == len(_ticks_by(sink.records, 20))


def test_without_flush_a_held_sink_has_written_nothing_when_advance_returns():
    gate = threading.Event()

    class Held(_Slow):
        async def run(self, egress_queue):
            while not gate.is_set():
                await asyncio.sleep(0.001)
            await super().run(egress_queue)

    sink = Held(pause=0)
    app = _ticking(SimulationContext("S", factor=0)).add_egress(sink, batch_size=1)
    app.start(until=40)
    app.advance(20)
    early = len(_ticks_by(sink.records, 20))
    gate.set()
    app.close()
    assert early == 0
    assert len(_ticks_by(sink.records, 20)) > 0


def test_flush_gives_the_same_records_as_a_run_without_it():
    def records(flush: bool) -> list:
        sink = _Slow(pause=0)
        app = _ticking(SimulationContext("S", factor=0, random_seed=1)).add_egress(sink)
        app.start(until=30)
        for until in (10, 20):
            app.advance(until)
            if flush:
                app.flush()
        app.finish()
        return [
            (r.get("key", r.get("path_id")), r["sim_ts"], r["value"])
            for r in sink.records
        ]

    assert records(True) == records(False)


def test_flush_needs_a_started_run():
    app = _ticking(SimulationContext("S", factor=0))
    with pytest.raises(RuntimeError, match=r"flush\(\) needs a run"):
        app.flush()


def test_flush_reports_a_sink_that_stops_writing():
    class Stuck(BaseEgress):
        async def run(self, egress_queue):
            egress_queue.get()
            while True:
                await asyncio.sleep(1)

    app = _ticking(SimulationContext("S", factor=0)).add_egress(Stuck(), batch_size=1)
    app.start(until=10)
    app.advance(5)
    app.env.egress_drain_stall_seconds = 0.2
    started = time.time()
    with pytest.raises(RuntimeError, match="Stuck still has records to write"):
        app.flush()
    assert time.time() - started < 5
