"""Let a Task Fail: an order packed after 12 seconds is refunded, and a check whose
inspection fails is held.

Run it with: python late_orders.py
"""

from desflow import ConsoleEgress, SimulationContext, Wait

app = (
    SimulationContext(sim_id="Shop", factor=0, random_seed=42)
    .add_egress(ConsoleEgress(format="json"))
    .add_resource("packers", current_cap=1, max_cap=1)
    .add_service("packing", dist="constant", value=2)
    # An order every 5 s and a checked order every 7 s
    .add_arrival("orders", dist="constant", value=5, spawn="pack")
    .add_arrival("checks", dist="constant", value=7, spawn="check")
)


# --8<-- [start:fail]
@app.task(
    service_id="packing",
    resource_id="packers",
    # The task fails when this holds after its service. A function of the task id and
    # the payload works too
    fail="t > 12",
    # The reason is text, a number or a generator
    fail_reason="after the cut-off",
    # Where the order goes after a failure
    on_fail="refund",
)
def pack(task_id):
    return {"event_type": "packed"}


@app.task()
def refund(task_id, upstream):
    return {"event_type": "refunded", "why": upstream.payload["reason"]}


# --8<-- [end:fail]


# The wait fails when the child flow fails; on_fail needs no fail condition
@app.task(wait=Wait(task="inspect"), on_fail="hold")
def check(task_id):
    return {"event_type": "checked"}


@app.task(service_id="packing", fail="t > 12", fail_reason="failed inspection")
def inspect(task_id):
    return {"event_type": "inspected"}


@app.task()
def hold(task_id, upstream):
    return {"event_type": "held", "why": upstream.payload["reason"]}


if __name__ == "__main__":
    app.run(until="40 s")
