"""Orders with one to five items each: the items are records of their own, and the total
of an order is the sum of its items. The builder form of orders_with_items.yaml. Run it
with: python orders_with_items.py
"""

from datetime import datetime

from desflow import JsonlStorageEgress, SimulationContext, Wait
from desflow.values import Template, generator

app = SimulationContext(
    sim_id="Shop",
    factor=0,
    random_seed=42,
    logical_start_time=datetime(2026, 1, 1),
)
# --8<-- [start:items]
app.add_arrival(
    "orders",
    dist="exponential",
    rate=1,
    max_events=100,
    spawn="order",
    # How many items this order has
    attributes={"lines": generator({"gen": "integer", "bounds": [1, 5]})},
)
item = Template(
    {
        "order_id": {"gen": "expr", "expr": "arg.order_id"},
        "line": {"gen": "expr", "expr": "arg.line"},
        "amount": {"gen": "uniform", "low": 5, "high": 200, "decimals": 2},
    },
    name="tasks.order_item",
)


def add_up(context, items):
    return round(sum(item["amount"] for item in items), 2)


whole = Template(
    {
        "order_id": {"gen": "var", "name": "order_id"},
        "total": {
            "gen": "call",
            "function": add_up,
            "kwargs": {"items": {"gen": "expr", "expr": "wait.items.values"}},
        },
    },
    name="tasks.order",
)


@app.task(
    vars_once={"order_id": {"gen": "sequence", "start": 1}},
    # Starts order_item once for each item, and goes on when all are written
    wait=Wait(
        all={
            "items": Wait(
                each="attr.lines",
                branch=Wait(
                    task="order_item",
                    args={
                        "order_id": {"gen": "var", "name": "order_id"},
                        "line": {"gen": "expr", "expr": "each.index + 1"},
                    },
                ),
            )
        }
    ),
)
def order(task_id):
    return whole


@app.task()
def order_item(task_id):
    return item


# --8<-- [end:items]


if __name__ == "__main__":
    for task, path in (("order", "orders"), ("order_item", "items")):
        app.add_egress(
            JsonlStorageEgress(default_path=f"data/{path}.jsonl"),
            envelope=False,  # the row alone, without sim_ts, key and task
            when=lambda record, task=task: record.get("task") == task,
        )
    app.run()
