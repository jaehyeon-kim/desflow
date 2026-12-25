"""The Start with Open Work section of Run Length, in the builder. tests/docs runs this
file unpaced."""

from desflow import SimulationContext, Unit

app = SimulationContext(sim_id="Shop", factor=0.0, random_seed=1)
app.add_resource("clerks", units={"ana": Unit(), "ben": Unit()})
app.add_arrival("orders", gap="10 min", spawn="checks", attributes={"amount": 100})

# --8<-- [start:state]
app.add_start_state(
    [
        # Ben has worked on order-16 for 4 of its 5 minutes, and Ana on order-17 for 2
        {"key": "order-16", "task": "approve", "in_service": "4 min", "unit": "ben"},
        {"key": "order-17", "task": "approve", "in_service": "2 min", "unit": "ana"},
        # Waiting for a clerk; the longest wait is served first
        {
            "key": "order-18",
            "task": "approve",
            "waiting": "20 min",
            "attributes": {"amount": 300},
        },
        # Waiting for two child flows, one of which has ended
        {
            "key": "order-19",
            "task": "checks",
            "branches": {
                "stock": "done",
                "credit": {"task": "check_credit", "in_service": "1 min"},
            },
        },
    ]
)
# --8<-- [end:state]


@app.task(
    wait={
        "all": {"stock": {"task": "check_stock"}, "credit": {"task": "check_credit"}}
    },
    next="approve",
)
def checks(task_id):
    return {"event_type": "checked"}


@app.task(service_time="1 min")
def check_stock(task_id):
    return {"event_type": "stock_checked"}


@app.task(service_time="3 min")
def check_credit(task_id):
    return {"event_type": "credit_checked"}


@app.task(resource_id="clerks", service_time="5 min")
def approve(task_id):
    return {"event_type": "approved"}


app.run(until="30 min")
