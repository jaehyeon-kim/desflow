"""The end and the warm-up of a run: the records of an hour, without its first 10 minutes.

Run it with: python run_length_low_level.py
"""

import itertools

import simpy

from desflow import (
    ConsoleEgress,
    DistributionConfig,
    DynamicRealtimeEnvironment,
    Sampler,
    SimParameter,
)

PARAMS = SimParameter(
    sim_id="Shop",
    arrival={"orders": DistributionConfig(dist="exponential", mean=300)},
)


def orders(env, sampler, packers):
    gap = env.registry.get_config("Shop.arrival.orders")
    for number in itertools.count(1):
        yield env.timeout(sampler.sample(gap))
        env.process(pack_order(env, packers, f"orders-{number}"))


def pack_order(env, packers, key):
    with packers.request() as request:
        yield request
        yield env.timeout(240)
    env.publish_event(key, {"event_type": "order_packed"}, task="pack_order")


env = DynamicRealtimeEnvironment(factor=0)
env.registry.register_sim_parameter(PARAMS)
# --8<-- [start:warmup]
# The sinks leave out the records of the first 10 minutes
env.setup_egress([ConsoleEgress(format="json")], warmup=600)
# --8<-- [end:warmup]
env.process(orders(env, Sampler(seed=42), simpy.Resource(env, capacity=1)))
try:
    # --8<-- [start:run-length]
    env.run(until=3600)  # an hour; seconds only, as SimPy's run takes them
    # --8<-- [end:run-length]
finally:
    env.teardown()
