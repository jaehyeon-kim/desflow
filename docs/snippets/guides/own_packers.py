"""Runs That Share Data, builder API: four runs, each a warehouse with two packers of its own.

All of them see when an order of a customer was last packed. OUT is the folder of the files.
Run it with `python own_packers.py`.
"""

import os

from desflow import JsonlStorageEgress, On, SimulationContext
from desflow.values import Template, generator

OUT = os.getenv("OUT", "warehouses")

app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
# --8<-- [start:split]
app.split(
    runs=4,
    window="10 min",
    # Each run has two packers and a queue of its own
    own=["resources.packers"],
    # The last time of each customer, whichever run packed the order
    share=["variables.last_packed"],
)
app.add_variable("last_packed", {"ann": 0, "bob": 0, "cat": 0})
app.add_resource("packers", current_cap=2, max_cap=2)
# --8<-- [end:split]
app.add_arrival("orders", "exponential", rate=0.1, spawn="pack")

# --8<-- [start:pack]
SINCE = "t - registry['Shop.variables.last_packed'][customer]"
PACKED = Template(
    {
        "customer": {"gen": "expr", "expr": "customer"},
        "seconds_since_last": {"gen": "expr", "expr": SINCE},
    },
    name="tasks.pack",
)


@app.task(
    name="pack",
    vars={"customer": {"gen": "one_of", "choices": ["ann", "bob", "cat"]}},
    resource_id="packers",
    service_time="1 min",
    on=[
        # Changes the time of this customer and leaves the others as they are
        On(
            path="Shop.variables.last_packed",
            key=generator({"gen": "expr", "expr": "customer"}),
            value=generator({"gen": "expr", "expr": "t"}),
        )
    ],
)
def pack(task_id):
    return PACKED


# --8<-- [end:pack]

app.add_egress(JsonlStorageEgress(default_path=f"{OUT}/packed.jsonl"), batch_size=10000)


if __name__ == "__main__":
    app.run(until="1 day")
