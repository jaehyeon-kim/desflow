"""When to Use Which Form: the shop of docs/snippets/yaml/form_builder_fits.yaml in Python.

Each rule that made the file hard to read is a function here. The records have the same
values as those of the file. Run it with: python docs/snippets/pages/form_builder_fits.py
"""

import logging
import math

from desflow import ConsoleEgress, SimulationContext
from desflow.values import generator

HOUR, DAY = 3600, 86400

# What the shop has learned of each product: its weights and an uncertainty matrix
MODELS = {
    "mug": {"theta": [0.2, 0.1, 0.4], "a_inv": [[1, 0, 0], [0, 1, 0], [0, 0, 1]]},
    "lamp": {"theta": [0.5, 0.0, 0.1], "a_inv": [[1, 0, 0], [0, 2, 0], [0, 0, 1]]},
    "rug": {"theta": [0.1, 0.3, 0.3], "a_inv": [[3, 0, 0], [0, 1, 0], [0, 0, 1]]},
    "vase": {"theta": [0.0, 0.6, 0.2], "a_inv": [[1, 0, 0], [0, 1, 0], [0, 0, 2]]},
}


# --8<-- [start:ranking]
def dot(a, b):
    return sum(x * y for x, y in zip(a, b))


def score(model, x):
    """How much a visitor with the features x may like a product."""
    expected = dot(model["theta"], x)
    uncertainty = math.sqrt(dot([dot(row, x) for row in model["a_inv"]], x))
    return expected + 0.5 * uncertainty


def top_products(x):
    """The three products with the highest score."""
    return sorted(MODELS, key=lambda name: -score(MODELS[name], x))[:3]


# --8<-- [end:ranking]


# --8<-- [start:recalls]
# The first and the last day on which each product may not be sold
RECALLS = {"mug": (2, 999), "lamp": (4, 4)}


def is_recalled(product, day):
    first, last = RECALLS.get(product, (0, -1))
    return first <= day <= last


# --8<-- [end:recalls]


# --8<-- [start:delivery]
def delivery(member, weight):
    """The fee and the days of a delivery, and the points the customer gets."""
    if member == "gold" and weight < 5:
        return {"fee": 0, "days": 1, "points": 20}
    return {"fee": 9, "days": 3, "points": 5}


# --8<-- [end:delivery]


# --8<-- [start:memory]
def watch_fridge(context):
    """Reads the fridge each hour. Every reading follows from the one before."""
    temperature, humidity, power = 4, 60, 1.5
    for hour in range(1, 5):
        yield context.env.timeout(HOUR)
        temperature, humidity, power = (
            temperature + 0.2 * power,
            humidity - 0.5 * temperature,
            power + 0.01 * humidity,
        )
        reading = {"temperature": temperature, "humidity": humidity, "power": power}
        value = {name: round(number, 2) for name, number in reading.items()}
        context.env.publish_event("fridge", value, task="read_fridge", instance=hour)


# --8<-- [end:memory]


def build_shop(sink=None):
    app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
    app.add_egress(sink or ConsoleEgress())
    number = {"gen": "uniform", "low": 0, "high": 1, "decimals": 3}
    app.add_arrival(
        "visits",
        gap=6 * HOUR,
        max_events=4,
        spawn="recommend",
        attributes={"x": generator({"gen": "repeat", "times": 3, "value": number})},
    )
    app.add_arrival("mornings", gap=DAY, max_events=6, spawn="plan_week")
    app.add_arrival(
        "orders",
        gap=10 * HOUR,
        max_events=12,
        spawn="order",
        attributes={
            "product": generator({"gen": "one_of", "choices": ["mug", "lamp"]}),
            "member": generator({"gen": "one_of", "choices": ["basic", "gold"]}),
            "weight": generator(
                {"gen": "uniform", "low": 0.5, "high": 9, "decimals": 1}
            ),
        },
    )
    app.add_process(watch_fridge)

    # --8<-- [start:recommend]
    @app.task()
    def recommend(task_id, entity):
        return {"shown": top_products(entity.attributes["x"])}

    # --8<-- [end:recommend]

    # --8<-- [start:loop]
    @app.task()
    def plan_week(task_id, entity):
        tomorrow = int(app.env.now // DAY) + 1
        for day in range(tomorrow, tomorrow + 3):
            if day <= 7:
                app.env.publish_event(entity.key, {"plan_for_day": day})
        return {"event_type": "week_planned"}

    # --8<-- [end:loop]

    # --8<-- [start:order]
    @app.task()
    def order(task_id, entity):
        product, member, weight = (
            entity.attributes[name] for name in ("product", "member", "weight")
        )
        return {
            "product": product,
            "recalled": is_recalled(product, app.env.now // DAY),
            **delivery(member, weight),
        }

    # --8<-- [end:order]
    return app


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    build_shop().run(until=6 * DAY)
