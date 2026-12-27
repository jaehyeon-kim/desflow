"""The final flush gives every sink its records, whichever sink has stopped consuming."""

import asyncio
import logging
import threading
import time

import pytest

from desflow.connectors.egress.base import BaseEgress
from desflow.builder.context import SimulationContext


class _Keeper(BaseEgress):
    def __init__(self):
        self.records = []

    async def run(self, egress_queue):
        import queue

        while True:
            try:
                self.records.extend(egress_queue.get_nowait())
            except queue.Empty:
                await asyncio.sleep(0.01)


class _Stuck(BaseEgress):
    async def run(self, egress_queue):
        while True:
            await asyncio.sleep(1)


def _run(stuck_first, caplog):
    keeper, stuck = _Keeper(), _Stuck()
    app = SimulationContext("S", factor=0, random_seed=1)
    app.with_batching(
        batch_size=10, flush_interval=100, max_queued_batches=1, drain_stall_seconds=0.5
    )
    app.add_arrival("a", "constant", value=1, spawn="job", max_events=8)
    app.task(service_time=0, name="job")(lambda task_id: {})
    for sink in [stuck, keeper] if stuck_first else [keeper, stuck]:
        app.add_egress(sink)
    with caplog.at_level(logging.WARNING):
        app.run(until=20)
    return keeper


@pytest.mark.parametrize(
    "stuck_first", [False, True], ids=["healthy first", "healthy second"]
)
def test_a_healthy_sink_gets_every_record_in_both_orders(stuck_first, caplog):
    keeper = _run(stuck_first, caplog)
    events = [r for r in keeper.records if r.get("stream_type") == "event"]
    assert len(events) == 16, len(events)


def test_teardown_returns_after_a_sink_has_run_its_close_code():
    import queue

    from desflow.core.environment import DynamicRealtimeEnvironment

    closed = []

    class Closing(BaseEgress):
        async def run(self, egress_queue):
            try:
                while True:
                    try:
                        egress_queue.get_nowait()
                    except queue.Empty:
                        await asyncio.sleep(0.01)
            finally:
                await asyncio.sleep(0.3)
                closed.append(True)

    env = DynamicRealtimeEnvironment(factor=0)
    env.setup_egress([Closing()])
    env.publish_event("k", {"v": 1})
    env.teardown()
    assert closed == [True]
    assert not env._egress_thread.is_alive()


def _closing_waits(sinks, monkeypatch):
    """The waits of 0.5 seconds for a file to close, in a run that is observed."""
    from desflow.builder.context import parts_of
    from desflow.core.observer import RunObserver

    waits = []
    sleep = time.sleep

    def counted(seconds):
        # Other threads sleep too, and only the one that ends the run waits for a file
        if threading.current_thread() is threading.main_thread():
            waits.append(seconds)
        sleep(0.01)

    monkeypatch.setattr(time, "sleep", counted)
    app = SimulationContext("S", factor=0, random_seed=1)
    app.add_arrival("a", "constant", value=1, spawn="job", max_events=2)
    app.task(service_time=0, name="job")(lambda task_id: {})
    for sink in sinks:
        app.add_egress(sink)
    seen = []
    parts_of(app).defaults.observer = RunObserver(
        on_record=seen.append,
        before_step=lambda: None,
        while_waiting=lambda: False,
        on_close=lambda: None,
        stats_level="none",
    )
    app.run(until=5)
    assert seen
    return waits.count(0.5)


def test_only_a_run_with_a_sink_waits_for_a_file_to_close(monkeypatch):
    assert _closing_waits([], monkeypatch) == 0
    assert _closing_waits([_Keeper()], monkeypatch) == 1


def test_a_provider_reused_with_the_envelope_back_on_gets_whole_records():
    from desflow.core.environment import DynamicRealtimeEnvironment

    keeper = _Keeper()
    for envelopes, expected in (([False], False), (None, True)):
        env = DynamicRealtimeEnvironment(factor=0)
        env.setup_egress([keeper], envelopes=envelopes)
        env.teardown()
        assert keeper.envelope is expected


def test_the_batches_left_of_two_sinks_of_one_class_are_added(caplog):
    app = SimulationContext("S", factor=0, random_seed=1)
    app.with_batching(batch_size=4, flush_interval=100, drain_stall_seconds=0.3)
    app.add_arrival("a", "constant", value=1, spawn="job", max_events=8)
    app.task(service_time=0, name="job")(lambda task_id: {})
    app.add_egress(_Stuck())
    app.add_egress(_Stuck())
    with caplog.at_level(logging.WARNING):
        app.run(until=20)
    left = [len(run.batches.queue) for run in app.env._egress_sinks]
    assert left[0] and left[0] == left[1]
    assert f"with {sum(left)} batches left" in caplog.text
    assert f"_Stuck={sum(left)}" in caplog.text
