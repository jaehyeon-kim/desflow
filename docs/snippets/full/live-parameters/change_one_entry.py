"""Changes one entry of a mapping while the shop runs, builder API: a medium box costs more
from 1 min, and large boxes are no longer sold from 2 min.

Run it with: python change_one_entry.py
"""

import logging

from desflow import ConsoleEgress, SimulationContext

app = SimulationContext(sim_id="Shop", factor=0, random_seed=5)
app.add_variable("prices", {"small": 3.5, "medium": 2.0, "large": 4.0})
app.add_arrival("orders", gap=50, max_events=3, spawn="place_order")

# --8<-- [start:key]
app.add_step("1 min", "Shop.variables.prices", 2.5, key="medium")  # one entry
app.add_step("2 min", "Shop.variables.prices", key="large")  # removes the entry
# --8<-- [end:key]


@app.task()
def place_order(task_id, context):
    prices = context.env.registry.get("Shop.variables.prices").value
    # The random sequence that the blueprint draws from: 1 to 3 boxes of each size
    boxes = context.sampler.generator("tasks.place_order.vars.boxes.value")
    small, medium = int(boxes.integers(1, 4)), int(boxes.integers(1, 4))
    total = small * prices["small"] + medium * prices["medium"]
    return {"prices": prices, "total": total}


if __name__ == "__main__":
    # The records go to the log, which Python shows only when it is set up
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    app.add_egress(ConsoleEgress())
    app.run(until="3 min")
