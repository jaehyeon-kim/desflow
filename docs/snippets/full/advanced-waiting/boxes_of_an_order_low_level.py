"""Wait for a Computed Number of Branches: an order goes on when two of its three boxes
are packed. The next task waits in the same way.

Run it with: python boxes_of_an_order_low_level.py
"""

from simpy.events import Condition

from desflow import ConsoleEgress, SimulationContext


# --8<-- [start:each]
def model(env, sampler):
    def order(key):
        boxes = [env.timeout(seconds) for seconds in (2, 5, 9)]
        # Condition is from simpy.events
        done = yield Condition(env, lambda events, count: count >= 2, boxes)
        flags = [box in done for box in boxes]
        env.publish_event(key, {"event_type": "packed", "flags": flags})
        yield from wrap(key)

    def wrap(key):
        boxes = [env.timeout(seconds) for seconds in (2, 5, 9)]
        yield Condition(env, lambda events, count: count >= 2, boxes)
        env.publish_event(key, {"event_type": "wrapped"})

    env.process(order("orders-1"))


# --8<-- [end:each]


# The desflow commands read this context
app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
app.add_low_level(model)

if __name__ == "__main__":
    app.add_egress(ConsoleEgress(format="json"))
    app.run(until=30)
