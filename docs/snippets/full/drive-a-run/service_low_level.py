"""A run inside an asyncio service, in a thread of its own.

Run it with: python service_low_level.py
"""

import asyncio
import queue
import threading

from desflow import (
    CapacityConfig,
    DistributionConfig,
    DynamicRealtimeEnvironment,
    DynamicResource,
    Sampler,
    SimParameter,
)

PARAMS = SimParameter(
    sim_id="Shop",
    arrival={"orders": DistributionConfig(dist="exponential", rate=0.5)},
    service={"packing": DistributionConfig(dist="constant", value=4)},
    resources={"packers": CapacityConfig(current_cap=1, max_cap=5)},
)


def pack_order(env, sampler, packers):
    with packers.request() as request:
        yield request
        packing = env.registry.get_config("Shop.service.packing")
        yield env.timeout(sampler.sample(packing))


def orders(env, sampler, packers):
    while True:
        gap = env.registry.get_config("Shop.arrival.orders")
        yield env.timeout(sampler.sample(gap))
        env.process(pack_order(env, sampler, packers))


def shop():
    """A shop at a hundred times real speed: its minute takes 0.6 seconds."""
    env = DynamicRealtimeEnvironment(factor=0.01, strict=False)
    env.registry.register_sim_parameter(PARAMS)
    packers = DynamicResource(env, "Shop", "packers")
    env.process(orders(env, Sampler(seed=42), packers))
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
