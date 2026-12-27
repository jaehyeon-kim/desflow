"""Two signals fire at the same instant, 5 seconds after an order starts to wait.

wait_tie.yaml in the low-level API. Run it with: python wait_tie_low_level.py
"""

from desflow import ConsoleEgress, Signal, SimulationContext


# --8<-- [start:tie]
def order(env, boxes, labels):
    branches = {"boxes": boxes.wait(), "labels": labels.wait()}
    happened = yield env.any_of(list(branches.values()))
    done = {name: event in happened for name, event in branches.items()}
    env.publish_event("orders-1", {"event_type": "resumed", "done": done}, task="order")


def deliver(env, boxes, labels):
    yield env.timeout(5)
    boxes.fire({"item": "boxes"})
    labels.fire({"item": "labels"})


# --8<-- [end:tie]


def model(env, sampler):
    boxes, labels = Signal(env, "boxes"), Signal(env, "labels")
    return [
        env.process(order(env, boxes, labels)),
        env.process(deliver(env, boxes, labels)),
    ]


app = SimulationContext("Shop", factor=0).add_low_level(model)

if __name__ == "__main__":
    app.add_egress(ConsoleEgress(format="json"))
    app.run(until=10)
