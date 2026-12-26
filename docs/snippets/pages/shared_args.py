"""The Signals and Waiting page: two child flows write what they found into the arguments
of the order that waits for them, in the builder. tests/docs runs this file unpaced."""

from desflow import SimulationContext, Wait
from desflow.values import Template

app = SimulationContext(sim_id="Shop", factor=0.0, random_seed=1)
app.add_initial_arrival("orders", 1, spawn="check_order")


# --8<-- [start:share]
@app.task(
    wait=Wait(
        all={
            "weigh": Wait(task="weigh", share_args=True),
            "price": Wait(task="price", share_args=True),
        }
    ),
    next="pack",
)
def check_order(task_id):
    return None


@app.task(service_time=20, set_args={"weight": 3})
def weigh(task_id):
    return None


@app.task(service_time=30, set_args={"amount": 45})
def price(task_id):
    return None


packed = Template(
    {
        "event_type": "packed",
        "weight": {"gen": "expr", "expr": "arg.weight"},  # written by weigh
        "amount": {"gen": "expr", "expr": "arg.amount"},  # written by price
    },
    name="tasks.pack",
)


@app.task()
def pack(task_id):
    return packed


# --8<-- [end:share]
app.run(until="1 min")
