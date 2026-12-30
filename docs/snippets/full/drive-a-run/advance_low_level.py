"""Runs a shop in parts, and prints the records of each part.

Run it with: python advance_low_level.py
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

# --8<-- [start:advance]
try:
    env.run(until=25)  # to 25; the events at 25 wait for the next call
    env.run(until=40)  # from there to 40
    env.flush_egress()  # waits until every sink has written the records so far
    print(f"paused at {env.now}")
    env.run(until=60)
finally:
    env.teardown()
# --8<-- [end:advance]
