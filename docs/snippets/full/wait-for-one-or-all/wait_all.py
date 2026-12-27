"""An order waits for a restock and an inspection, and the restock is broken.

wait_all.yaml in the builder. Run it with: python wait_all.py
"""

from desflow import ConsoleEgress, SimulationContext, Wait

app = SimulationContext("Shop", factor=0).add_signal("restocked")
app.add_service("inspecting", dist="constant", value=4)
app.add_arrival("orders", gap=float("inf"), initial=1, spawn="order")
app.add_arrival(
    "restocks",
    gap=1,
    first_at=2,
    max_events=1,
    attributes={"broken": 1},
    spawn="restock",
)


# --8<-- [start:all]
@app.task(
    wait=Wait(all={"stock": Wait(signal="restocked"), "check": Wait(task="inspect")})
)
def order(task_id):
    return {"event_type": "resumed"}


@app.task(service_id="inspecting")
def inspect(task_id):
    return {"event_type": "inspected"}


@app.task(signal="restocked", fail="attr.broken == 1", fail_reason="broken delivery")
def restock(task_id):
    return {"boxes": 6}


# --8<-- [end:all]

if __name__ == "__main__":
    app.add_egress(ConsoleEgress(format="json"))
    app.run(until=10, on_unhandled_failure="continue")
