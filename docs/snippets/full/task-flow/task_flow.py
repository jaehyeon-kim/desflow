"""An order that is checked, wrapped, packed and shipped, builder API.

Gifts are wrapped, one order in ten is packed again, and orders wait for a delivery when
the stock is empty. Returns are inspected.
Run it with: python task_flow.py
"""

from desflow import ConsoleEgress, Next, Rule, SimulationContext, Transfer

app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
app.add_resource("packers", current_cap=2, max_cap=4)
app.add_container("stock", current_cap=100, max_cap=100, level=10)
app.add_service("packing", dist="constant", value=1.5)
app.add_service("wrapping", dist="constant", value=3)
app.add_service("supplying", dist="constant", value=30)
# --8<-- [start:builder-attributes]
# Each order starts with these attributes, read as attr.gift
# An order every 2 s on average (rate 0.5)
app.add_arrival(
    "orders", dist="exponential", rate=0.5, spawn="check_order", attributes={"gift": 0}
)
# A gift order every 10 s on average (rate 0.1)
app.add_arrival(
    "gifts", dist="exponential", rate=0.1, spawn="check_order", attributes={"gift": 1}
)
# --8<-- [end:builder-attributes]
app.add_arrival("deliveries", dist="constant", value=30, spawn="restock")
# --8<-- [start:builder-key]
# Keys ret-00001, ret-00002 instead of returns-1, from the counter, which starts at 1
# A return every 20 s on average (rate 0.05)
app.add_arrival(
    "returns",
    dist="exponential",
    rate=0.05,
    spawn="inspect_return",
    key=lambda n: f"ret-{n:05d}",
)
# --8<-- [end:builder-key]


# --8<-- [start:builder-condition]
# Rules are tried in order; the first match wins. Otherwise, use the default.
@app.task(
    next=Next(
        when=[
            Rule(condition="level.stock == 0", task="backorder"),
            Rule(
                condition="payload.total >= 100 or attr.gift == 1",
                task="wrap_gift",
            ),
        ],
        default="pack_order",
    )
)
def check_order(task_id: int):
    return {"total": 80}


# --8<-- [end:builder-condition]


# --8<-- [start:builder-set]
# `set` is applied to the order's attributes when the task finishes
@app.task(service_id="supplying", set={"backordered": 1}, next="check_order")
def backorder(task_id: int):
    return {"event_type": "order_backordered"}


# --8<-- [end:builder-set]


@app.task(service_id="wrapping", next="pack_order")
def wrap_gift(task_id: int):
    return {"event_type": "gift_wrapped"}


# --8<-- [start:builder-weights]
# A task drawn in proportion to its weight: one in ten is packed again
@app.task(
    service_id="packing",
    resource_id="packers",
    get=Transfer(container="stock", amount=1),
    next=Next(weights={"ship_order": 9, "pack_order": 1}),
)
def pack_order(task_id: int):
    return {"event_type": "order_packed"}


# --8<-- [end:builder-weights]


# --8<-- [start:builder-entity]
# A function declaring `entity` receives the order itself; a payload includes attributes
# only when it asks
@app.task()
def ship_order(task_id: int, entity):
    return {
        "event_type": "order_shipped",
        "gift": entity.attributes.get("gift"),
        "backordered": entity.attributes.get("backordered"),
    }


# --8<-- [end:builder-entity]


@app.task(put=Transfer(container="stock", amount=20))
def restock(task_id: int):
    return {"event_type": "stock_delivered"}


# --8<-- [start:builder-upstream]
# A rule can also be a function of the Upstream, returning a task name or None
@app.task(next=lambda upstream: None if upstream.payload["ok"] else "refund")
def inspect_return(task_id: int):
    return {"ok": False, "paid": 80}


# A function declaring `upstream` receives what the previous task handed on
@app.task()
def refund(task_id: int, upstream):
    return {"event_type": "refunded", "amount": upstream.payload["paid"]}


# --8<-- [end:builder-upstream]


if __name__ == "__main__":
    app.add_egress(ConsoleEgress(format="json"))
    app.run(until="2 min")
