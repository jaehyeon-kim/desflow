"""Tasks that read earlier records to set how long they take, builder API.

Run it with: python task_reads.py
"""

from desflow import ConsoleEgress, SimulationContext
from desflow.values import Template, generator

app = SimulationContext(sim_id="Shop", factor=0, random_seed=2)
app.add_arrival("orders", initial=3, dist="exponential", rate=0.2, spawn="pack")


packing = Template(
    {
        "weight": {"gen": "uniform", "low": 1.2, "high": 5, "decimals": 1},
        "customer_id": {"gen": "integer", "bounds": [1, 3]},
    },
    name="tasks.pack",
)
settling = Template(
    {"took": {"gen": "uniform", "low": 1, "high": 3, "decimals": 1}},
    name="tasks.settle",
)


# The packings that the tasks below read
@app.task(
    service_time=generator({"gen": "uniform", "low": 1, "high": 2, "decimals": 1}),
    history=1000,
    next="deliver",
)
def pack(task_id):
    return packing


# --8<-- [start:reads]
# The total weight of the last 5 packings over 2 kg, as seconds
TOTAL_WEIGHT = generator(
    {
        "gen": "aggregate",
        "task": "pack",
        "path": "weight",
        "last": 5,
        "where": "weight > 2",
        "function": "sum",
    }
)
# The newest weight of one customer, chosen from the newest row of each customer
NEWEST_WEIGHT = generator(
    {
        "gen": "lookup",
        "task": "pack",
        "path": "weight",
        "strategy": "last",
        "latest_by": "customer_id",
    }
)
# Two past weights, drawn without replacement, mostly from the older part of the rows
PAST_WEIGHT = {
    "gen": "lookup",
    "task": "pack",
    "path": "weight",
    "distinct": True,
    "histogram": [{"bin": 2, "frequency": 8}, {"bin": 8, "frequency": 2}],
}
TWO_WEIGHTS = generator(
    {
        "gen": "expr",
        "expr": "sum(weights)",
        "names": {"weights": {"gen": "repeat", "times": 2, "value": PAST_WEIGHT}},
    }
)


@app.task(service_time=TOTAL_WEIGHT, next="restock")
def deliver(task_id):
    return {"event_type": "delivered"}


@app.task(service_time=NEWEST_WEIGHT, next="inspect")
def restock(task_id):
    return {"event_type": "restocked"}


@app.task(service_time=TWO_WEIGHTS, next="settle")
def inspect(task_id):
    return {"event_type": "inspected"}


# As long as the last settling took, and 2 s for the first
@app.task(
    service_time=generator({"gen": "previous", "path": "took", "default": 2}),
    next="finish",
)
def settle(task_id):
    return settling


# As long as the settling that came before took
@app.task(service_time=generator({"gen": "upstream", "path": "took"}))
def finish(task_id):
    return {"event_type": "finished"}


# --8<-- [end:reads]


if __name__ == "__main__":
    app.add_egress(ConsoleEgress(format="json"))
    app.run(until=100)
