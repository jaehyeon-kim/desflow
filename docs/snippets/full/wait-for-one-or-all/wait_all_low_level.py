"""An order waits for a restock and an inspection, and the restock is broken.

wait_all.yaml in the low-level API. Run it with: python wait_all_low_level.py
"""

from desflow import ConsoleEgress, Signal, SignalFailed, SimulationContext


# --8<-- [start:all]
def inspect(env):
    yield env.timeout(4)
    env.publish_event("orders-1", {"event_type": "inspected"}, task="inspect")


def order(env, restocked):
    try:
        yield env.all_of([restocked.wait(), env.process(inspect(env))])
    except SignalFailed:
        # A failed branch fails the AllOf at once; the inspection runs on
        value = {"status": "failed", "reason": "broken delivery"}
        env.publish_event("orders-1", value, task="order")
    else:
        env.publish_event("orders-1", {"event_type": "resumed"}, task="order")


def restock(env, restocked):
    yield env.timeout(2)
    restocked.fail("broken delivery")


# --8<-- [end:all]


def model(env, sampler):
    restocked = Signal(env, "restocked")
    return [env.process(order(env, restocked)), env.process(restock(env, restocked))]


app = SimulationContext("Shop", factor=0).add_low_level(model)

if __name__ == "__main__":
    app.add_egress(ConsoleEgress(format="json"))
    app.run(until=10)
