"""A clock that starts at 8 hours. The low-level form of initial_time.yaml.

Run it with: python initial_time_low_level.py
"""

import itertools

from desflow import ConsoleEgress, DynamicRealtimeEnvironment


def orders(env):
    for number in itertools.count(1):
        yield env.timeout(600)
        env.publish_event(f"orders-{number}", {"event_type": "order_taken"})


# --8<-- [start:initial-time]
# The clock starts at 8 hours, in seconds, as in SimPy's Environment(initial_time=)
env = DynamicRealtimeEnvironment(factor=0, initial_time=8 * 3600)
# --8<-- [end:initial-time]
env.setup_egress([ConsoleEgress(format="json")])
env.process(orders(env))
env.run(until=16 * 3600)  # until is the time on the clock, not a length
env.teardown()
