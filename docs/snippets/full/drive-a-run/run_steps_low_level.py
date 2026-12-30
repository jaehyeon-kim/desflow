"""Publishes the time of the next event after every event.

Run it with: python run_steps_low_level.py
"""

import itertools

from desflow import ConsoleEgress, DynamicRealtimeEnvironment


def orders(env):
    for number in itertools.count(1):
        yield env.timeout(20)
        env.publish_event(f"orders-{number}", {"event_type": "order_packed"})


env = DynamicRealtimeEnvironment(factor=0)
env.setup_egress([ConsoleEgress(format="json")])
env.process(orders(env))
# --8<-- [start:steps]
while env.peek() < 60:
    env.step()
    # After each model event, when the next one is due
    env.publish_telemetry("Shop.next_event", env.peek())
# --8<-- [end:steps]
env.teardown()
