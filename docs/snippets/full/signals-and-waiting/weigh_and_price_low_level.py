"""Give Values to a Child Flow, and Get Some Back: weighing and pricing write what they
found into the arguments of the order, and packing reads both.

Run it with: python weigh_and_price_low_level.py
"""

import itertools

from desflow import ConsoleEgress, SimulationContext


# --8<-- [start:share]
def weigh(env, args):
    yield env.timeout(20)
    args["weight"] = 3


def price(env, args):
    yield env.timeout(30)
    args["amount"] = 45


def check_order(env, key):
    """Both children write into one dictionary, which the order reads after them."""
    args = {}
    yield env.process(weigh(env, args)) & env.process(price(env, args))
    env.publish_event(key, {"event_type": "packed", **args})


# --8<-- [end:share]


def orders(env):
    for number in itertools.count(1):
        yield env.timeout(60)
        env.process(check_order(env, f"orders-{number}"))


def model(env, sampler):
    """Builds the shop in the environment it is given."""
    env.process(orders(env))


# The desflow commands read this context
app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
app.add_low_level(model)

if __name__ == "__main__":
    app.add_egress(ConsoleEgress(format="json"))
    app.run(until="5 min")
