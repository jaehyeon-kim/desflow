"""Name an Event and Cancel It: an order asks for three packers at once, packs with the
first it gets, and cancels the other two requests.

Run it with: python pool_of_requests.py
"""

from desflow import ConsoleEgress, Release, SimulationContext, Wait
from desflow.values import Template

# --8<-- [start:pool]
app = SimulationContext(sim_id="Shop", factor=0)
app.add_resource("packers", current_cap=1)
app.add_initial_arrival("orders", 1, spawn="order")
app.add_arrival(
    "late", dist="constant", value=1, first_at=1, max_events=1, spawn="late_order"
)

# Template is from desflow.values
packed = Template(
    {"event_type": "packed", "granted": {"gen": "expr", "expr": "handle.pool.flags"}},
    name="tasks.order",
)


@app.task(
    # Three requests, made at once
    open={"pool": Wait(each=3, branch=Wait(request="packers"))},
    wait=Wait(handle="pool", index=0),  # the first of them
    service_time=2,
    cancel="pool",  # the requests not yet granted: the second and the third
    release=Release(handle="pool", index=0),  # the unit of the first
)
def order(task_id):
    return packed


@app.task(resource_id="packers", service_time=1)
def late_order(task_id):
    return {"event_type": "late_packed"}


# --8<-- [end:pool]

app.add_egress(ConsoleEgress(format="json"))


if __name__ == "__main__":
    app.run(until=30)
