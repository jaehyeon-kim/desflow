"""The Start with Open Work section of Run Length, in the builder. tests/docs runs this
file unpaced."""

from desflow import SimulationContext, StartEntity, StartPlace, Unit, Wait

app = SimulationContext(sim_id="Shop", factor=0.0, random_seed=1)
app.add_resource("packers", units={"ana": Unit(), "ben": Unit()})
app.add_arrival("orders", gap="10 min", spawn="checks", attributes={"amount": 100})

# --8<-- [start:state]
app.add_start_state(
    [
        # Ben has worked on order-16 for 4 of its 5 minutes, and Ana on order-17 for 2
        StartEntity(key="order-16", task="pack_order", in_service="4 min", unit="ben"),
        StartEntity(key="order-17", task="pack_order", in_service="2 min", unit="ana"),
        # Waiting for a packer; the longest wait is served first
        StartEntity(
            key="order-18",
            task="pack_order",
            waiting="20 min",
            attributes={"amount": 300},
        ),
        # Waiting for two child flows, one of which has ended
        StartEntity(
            key="order-19",
            task="checks",
            branches={
                "stock": "done",
                "credit": StartPlace(task="check_credit", in_service="1 min"),
            },
        ),
    ]
)
# --8<-- [end:state]


@app.task(
    wait=Wait(
        all={"stock": Wait(task="check_stock"), "credit": Wait(task="check_credit")}
    ),
    next="pack_order",
)
def checks(task_id):
    return {"event_type": "checked"}


@app.task(service_time="1 min")
def check_stock(task_id):
    return {"event_type": "stock_checked"}


@app.task(service_time="3 min")
def check_credit(task_id):
    return {"event_type": "credit_checked"}


@app.task(resource_id="packers", service_time="5 min")
def pack_order(task_id):
    return {"event_type": "order_packed"}


app.run(until="30 min")
