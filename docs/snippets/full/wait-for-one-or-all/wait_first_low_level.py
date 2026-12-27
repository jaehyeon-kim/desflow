"""An order waits for a restock or 30 seconds, whichever comes first.

wait_first.yaml in the low-level API. Run it with: python wait_first_low_level.py, and
with a late restock: RESTOCK_AT=50 python wait_first_low_level.py
"""

import os

from desflow import ConsoleEgress, Signal, SimulationContext


# --8<-- [start:first]
def order(env, restocked):
    branches = {"stock": restocked.wait(), "limit": env.timeout(30)}
    happened = yield env.any_of(list(branches.values()))
    # The value of AnyOf holds the events that had happened
    done = {name: event in happened for name, event in branches.items()}
    env.publish_event("orders-1", {"event_type": "resumed", "done": done}, task="order")


def restock(env, restocked, at):
    yield env.timeout(at)
    restocked.fire({"boxes": 6})
    env.publish_event("restocks-1", {"boxes": 6}, task="restock")


# --8<-- [end:first]


def model(env, sampler):
    restocked = Signal(env, "restocked")
    # The restock comes at 10 seconds unless RESTOCK_AT says otherwise
    at = float(os.environ.get("RESTOCK_AT", 10))
    return [
        env.process(order(env, restocked)),
        env.process(restock(env, restocked, at)),
    ]


app = SimulationContext("Shop", factor=0).add_low_level(model)

if __name__ == "__main__":
    app.add_egress(ConsoleEgress(format="json"))
    app.run(until=60)
