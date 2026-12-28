"""What a run that goes as fast as it can changes in Python and in SimPy, and puts back."""

import asyncio
import queue
import sys
import time

import pytest

from desflow import DynamicRealtimeEnvironment, SimulationContext
from desflow.connectors.egress.base import BaseEgress
from desflow.core.environment import _SWITCH_SECONDS


class Seen(BaseEgress):
    """Notes Python's switch interval as each batch arrives."""

    def __init__(self):
        self.intervals, self.keys = [], []

    async def run(self, egress_queue):
        while True:
            try:
                batch = egress_queue.get_nowait()
            except queue.Empty:
                await asyncio.sleep(0.001)
                continue
            self.intervals.append(sys.getswitchinterval())
            self.keys.extend(record.get("key") for record in batch)


@pytest.fixture(autouse=True)
def interval():
    before = sys.getswitchinterval()
    yield before
    sys.setswitchinterval(before)


def run(factor=0, during=None):
    """Runs ten events to a sink. `during` is called at the fifth."""

    def model(env, sampler):
        def events():
            for number in range(10):
                yield env.timeout(0.001)
                if number == 5 and during:
                    during(env)
                env.publish_event(f"k{number}", {"n": number})

        return [env.process(events())]

    seen = Seen()
    app = SimulationContext(sim_id="s", factor=factor).add_low_level(model)
    app.add_egress(seen, batch_size=1)
    app.run(until=1 if factor == 0 else 0.02)
    assert [key for key in seen.keys if key] == [f"k{number}" for number in range(10)]
    return seen.intervals


def test_an_unpaced_run_shortens_the_interval_and_puts_it_back(interval):
    assert run()[-1] == pytest.approx(_SWITCH_SECONDS)
    assert sys.getswitchinterval() == interval


def test_a_paced_run_leaves_the_interval(interval):
    assert set(run(factor=1)) == {interval}


def test_a_shorter_interval_of_the_program_stays():
    sys.setswitchinterval(0.0001)
    assert run() == pytest.approx([0.0001] * 10)
    assert sys.getswitchinterval() == pytest.approx(0.0001)


def test_an_interval_set_during_the_run_stays():
    run(during=lambda env: (time.sleep(0.05), sys.setswitchinterval(0.002)))
    assert sys.getswitchinterval() == pytest.approx(0.002)


def ticks(env, count, each=lambda: None):
    for _ in range(count):
        yield env.timeout(1)
        each()


def test_a_plain_run_calls_the_step_of_simpy_and_step_is_back_after_it():
    env = DynamicRealtimeEnvironment(factor=0)
    used = []
    env.process(ticks(env, 3, lambda: used.append(env.step.__func__.__qualname__)))
    env.run(until=5)
    assert used == ["Environment.step"] * 3
    assert "step" not in env.__dict__


def test_a_trace_switched_on_during_a_run_lists_the_events_after_it():
    env = DynamicRealtimeEnvironment(factor=0)
    seen = Seen()
    env.setup_egress([seen], traces=[True])

    def model():
        yield env.timeout(1)
        env.trace_events()
        yield env.timeout(1)
        env.trace_events(False)
        yield env.timeout(1)

    env.process(model())
    env.run(until=5)
    env.teardown()
    assert len(seen.keys) == 1  # the timeout at 2


def test_a_step_that_the_program_put_there_sees_every_event_and_stays():
    env = DynamicRealtimeEnvironment(factor=0)
    original, seen = env.step, []

    def step():
        seen.append(env.now)
        original()

    env.step = step
    env.process(ticks(env, 3))
    env.run(until=5)
    assert env.step is step
    # The start, three timeouts, the end of the process and the end of the run
    assert len(seen) == 6
    assert not env.steps_are_unseen
