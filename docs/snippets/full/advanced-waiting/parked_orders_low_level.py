"""Park a Task: three orders are put aside, and one truck takes the two oldest.

Run it with: python parked_orders_low_level.py
"""

from desflow import ConsoleEgress, SimulationContext


# --8<-- [start:suspend]
def model(env, sampler):
    parked = []  # the event each parked order waits for, oldest first

    def hold(key):
        wake = env.event()
        parked.append(wake)
        value = yield wake  # the value of the succeed() that wakes it
        env.publish_event(key, {"event_type": "released", "by": value})

    def orders():
        for number in (1, 2, 3):
            yield env.timeout(1)
            env.process(hold(f"orders-{number}"))

    def truck():
        yield env.timeout(5)
        env.publish_event("trucks-1", {"event_type": "unloaded"})
        for wake in parked[:2]:  # the oldest first
            wake.succeed("truck-1")

    env.process(orders())
    env.process(truck())


# --8<-- [end:suspend]


# The desflow commands read this context
app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
app.add_low_level(model)

if __name__ == "__main__":
    app.add_egress(ConsoleEgress(format="json"))
    app.run(until=10)
