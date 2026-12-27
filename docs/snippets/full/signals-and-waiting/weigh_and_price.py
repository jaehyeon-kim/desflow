"""Give Values to a Child Flow, and Get Some Back: weighing and pricing write what they
found into the arguments of the order, and packing reads both.

Run it with: python weigh_and_price.py
"""

from desflow import NO_RECORD, ConsoleEgress, SimulationContext, Wait
from desflow.values import Template

app = (
    SimulationContext(sim_id="Shop", factor=0, random_seed=42)
    .add_egress(ConsoleEgress(format="json"))
    # An order every 60 s
    .add_arrival("orders", dist="constant", value=60, spawn="check_order")
)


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
    return NO_RECORD


@app.task(service_time=20, set_args={"weight": 3})
def weigh(task_id):
    return NO_RECORD


@app.task(service_time=30, set_args={"amount": 45})
def price(task_id):
    return NO_RECORD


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

if __name__ == "__main__":
    app.run(until="5 min")
