"""wait_when.yaml in the builder: an order goes on with two answers, the stock among them."""

from desflow import ConsoleEgress, SimulationContext, Wait
from desflow.values import Template

app = (
    SimulationContext(sim_id="Shop", factor=0, random_seed=42)
    .add_egress(ConsoleEgress())
    .add_arrival("orders", gap=float("inf"), initial=1, spawn="approve")
)

APPROVED = Template(
    {
        "event_type": "approved",
        "address_done": {"gen": "expr", "expr": "wait.address.done"},
    },
    name="tasks.approve",
)


# --8<-- [start:when]
@app.task(
    # Go on when the expression holds, read each time a branch is processed
    wait=Wait(
        when="done_count >= 2 and wait.stock.done",
        of={
            "stock": Wait(timeout=1),
            "payment": Wait(timeout=3),
            "address": Wait(timeout=6),
        },
    )
)
def approve(task_id):
    return APPROVED


# --8<-- [end:when]

if __name__ == "__main__":
    app.run(until=30)
