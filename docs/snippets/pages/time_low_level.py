"""The time of a run in the low-level API: its date, its parts and its single events."""

import asyncio
import queue
import threading
from datetime import datetime, timedelta, timezone

from desflow import (
    CapacityConfig,
    DistributionConfig,
    DynamicRealtimeEnvironment,
    DynamicResource,
    InMemoryEgress,
    Sampler,
    SimParameter,
)

# --8<-- [start:logical-start]
env = DynamicRealtimeEnvironment(
    factor=0.0,
    logical_start_time=datetime.now(timezone.utc) - timedelta(days=7),  # a week
)
# --8<-- [end:logical-start]


def every_ten(env):
    while True:
        yield env.timeout(10)


env.process(every_ten(env))
# --8<-- [start:run-length]
env.run(until=604800)  # one week; seconds only, as SimPy's run takes them
# --8<-- [end:run-length]
env.teardown()

env = DynamicRealtimeEnvironment(factor=0)
env.setup_egress([InMemoryEgress()])
env.process(every_ten(env))
# --8<-- [start:segments]
try:
    env.run(until=25)  # to 25; the events at 25 wait for the next call
    env.run(until=40)  # from there to 40
    env.flush_egress()  # waits until every sink has written the records so far
    print(f"paused at {env.now}")
    env.run(until=60)
finally:
    env.teardown()
# --8<-- [end:segments]
assert env.now == 60

env = DynamicRealtimeEnvironment(factor=0)
env.process(every_ten(env))
# --8<-- [start:step]
while env.peek() < 30:  # the time of the next event
    env.step()  # processes the next model event, after desflow's own events due before it
print(f"stopped before {env.peek()} at {env.now}")
# --8<-- [end:step]
assert env.now == 20 and env.peek() == 30
env.teardown()

env = DynamicRealtimeEnvironment(factor=0)
steps = InMemoryEgress()
env.setup_egress([steps])
env.process(every_ten(env))
# --8<-- [start:run-steps]
while env.peek() < 60:
    env.step()
    # After each model event, when the next one is due
    env.publish_telemetry("Shop.next_event", env.peek())
# --8<-- [end:run-steps]
env.teardown()
assert env.now == 50

PARAMS = SimParameter(
    sim_id="Shop",
    arrival={"orders": DistributionConfig(dist="exponential", rate=0.5)},
    service={"packing": DistributionConfig(dist="constant", value=4)},
    resources={"packers": CapacityConfig(current_cap=1, max_cap=5)},
)


def shop():
    """A shop at a hundred times real speed: its minute takes 0.6 seconds."""
    env = DynamicRealtimeEnvironment(factor=0.01, strict=False)
    env.registry.register_sim_parameter(PARAMS)
    env.setup_egress([InMemoryEgress()])
    packers, sampler = DynamicResource(env, "Shop", "packers"), Sampler(seed=42)

    def pack_order():
        with packers.request() as request:
            yield request
            yield env.timeout(
                sampler.sample(env.registry.get_config("Shop.service.packing"))
            )

    def orders():
        while True:
            yield env.timeout(
                sampler.sample(env.registry.get_config("Shop.arrival.orders"))
            )
            env.process(pack_order())

    env.process(orders())
    return env, packers


# --8<-- [start:service]
class LiveShop:
    """Only the thread of `run` touches the model. The others leave it messages."""

    def __init__(self):
        self.changes = queue.Queue()  # (path, value), from any thread
        self.stopping = threading.Event()
        self.waiting = 0  # the length of the queue, for any thread to read

    def run(self):
        env, packers = shop()
        try:
            for end in range(5, 61, 5):
                if self.stopping.is_set():
                    break
                while not self.changes.empty():
                    env.registry.update(*self.changes.get())
                env.run(until=end)
                env.flush_egress()  # raises when a sink has failed
                self.waiting = len(packers.queue)
        finally:
            env.teardown()


async def main():
    live = LiveShop()
    run = asyncio.create_task(asyncio.to_thread(live.run))
    await asyncio.sleep(0.3)  # your service does its work here
    print(f"{live.waiting} orders wait")
    live.changes.put(("Shop.resources.packers.current_cap", 5))
    await run  # raises what the run raised
    print(f"{live.waiting} orders wait with 5 packers")


# --8<-- [end:service]

if __name__ == "__main__":
    asyncio.run(main())
