"""When to Use Which Form: the shop of docs/snippets/yaml/form_builder_fits.yaml in Python.

Each rule that made the file hard to read is a function here. The records have the same
values as those of the file. Run it with: python docs/snippets/pages/form_builder_fits.py
"""

import logging
import math
from collections import deque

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


# --8<-- [start:rules]
# The first and the last day on which each product may not be sold
RECALLS = {"mug": (2, 999), "lamp": (4, 4)}


def is_recalled(product, day):
    first, last = RECALLS.get(product, (0, -1))
    return first <= day <= last


def delivery(member, weight):
    """The fee and the days of a delivery, and the points the customer gets."""
    if member == "gold" and weight < 5:
        return {"fee": 0, "days": 1, "points": 20}
    return {"fee": 9, "days": 3, "points": 5}


# --8<-- [end:rules]


def box_for(weight):
    """The box of a parcel."""
    return "small" if weight < 2 else "large"


def carrier_for(town, weight):
    """Who takes the parcel."""
    if weight > 10:
        return "truck"
    return "plane" if town == "Perth" else "van"


def days_for(town, weight):
    """The days until the parcel arrives."""
    return {"truck": 6, "plane": 2, "van": 1}[carrier_for(town, weight)]


# --8<-- [start:memory]
class FridgeAlarm:
    """Rings when the mean of the last five readings goes above 5 degrees."""

    def __init__(self):
        self.last_five = deque(maxlen=5)
        self.too_warm = False

    def rings(self, temperature):
        was_too_warm = self.too_warm
        self.last_five.append(temperature)
        self.too_warm = len(self.last_five) == 5 and sum(self.last_five) / 5 > 5
        return self.too_warm and not was_too_warm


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
    app.add_arrival(
        "readings",
        gap=HOUR,
        max_events=24,
        spawn="read_fridge",
        attributes={
            "temperature": generator(
                {"gen": "uniform", "low": 2, "high": 8, "decimals": 1}
            )
        },
    )
    app.add_arrival(
        "parcels",
        gap=8 * HOUR,
        max_events=6,
        spawn="send_parcel",
        attributes={
            "town": generator({"gen": "one_of", "choices": ["Perth", "Sydney"]}),
            "weight": generator(
                {"gen": "uniform", "low": 0.5, "high": 12, "decimals": 1}
            ),
        },
    )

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

    # --8<-- [start:fridge]
    alarm = FridgeAlarm()

    @app.task()
    def read_fridge(task_id, entity):
        temperature = entity.attributes["temperature"]
        return {"temperature": temperature, "alarm": alarm.rings(temperature)}

    # --8<-- [end:fridge]

    # --8<-- [start:calls]
    @app.task()
    def send_parcel(task_id, entity):
        town, weight = entity.attributes["town"], entity.attributes["weight"]
        return {
            "box": box_for(weight),
            "carrier": carrier_for(town, weight),
            "arrives_in": days_for(town, weight),
        }

    # --8<-- [end:calls]
    return app


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    build_shop().run(until=6 * DAY)
