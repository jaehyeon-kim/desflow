"""Runs a shop one event at a time.

Run it with: python step_low_level.py
"""

import itertools

import simpy

from desflow import ConsoleEgress, DynamicRealtimeEnvironment


def orders(env, packers):
    for number in itertools.count(1):
        yield env.timeout(20)
        env.process(pack_order(env, packers, f"orders-{number}"))


def pack_order(env, packers, key):
    with packers.request() as request:
        yield request
        yield env.timeout(5)
    env.publish_event(key, {"event_type": "order_packed"}, task="pack_order")


env = DynamicRealtimeEnvironment(factor=0)
env.setup_egress([ConsoleEgress(format="json")])
env.process(orders(env, simpy.Resource(env, capacity=1)))

# --8<-- [start:step]
while env.peek() < 30:  # the time of the next event
    env.step()  # processes the next model event
print(f"stopped before {env.peek():.1f} at {env.now:.1f}")
# --8<-- [end:step]
env.teardown()
