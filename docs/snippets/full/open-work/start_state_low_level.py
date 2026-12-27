"""A shop that starts with three open orders. The low-level form of start_state.yaml,
without order-19, which waits for two child flows. Run it with:
python start_state_low_level.py
"""

import simpy

from desflow import ConsoleEgress, DynamicRealtimeEnvironment

env = DynamicRealtimeEnvironment(factor=0)
env.setup_egress([ConsoleEgress(format="json")])
packers = simpy.Resource(env, capacity=2)


# --8<-- [start:state]
def pack_order(env, key, left=300):
    with packers.request() as request:
        yield request
        yield env.timeout(left)
    env.publish_event(key, {"event_type": "order_packed"})


# In service first, with the time each has left, because SimPy starts processes in
# the order in which they are made; then the ones that wait, the longest wait first
env.process(pack_order(env, "order-16", left=60))
env.process(pack_order(env, "order-17", left=180))
env.process(pack_order(env, "order-18"))
env.run(until=1800)
# --8<-- [end:state]
env.teardown()
