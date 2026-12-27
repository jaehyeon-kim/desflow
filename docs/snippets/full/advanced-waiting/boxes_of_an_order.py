"""Wait for a Computed Number of Branches: an order goes on when two of its three boxes
are packed. The next task says the same with a when expression.

Run it with: python boxes_of_an_order.py
"""

from desflow import After, ConsoleEgress, Group, SimulationContext, Wait

# --8<-- [start:each]
app = SimulationContext(sim_id="Shop", factor=0)
app.add_initial_arrival("orders", 1, spawn="order")


@app.task(
    wait=Wait(
        all={
            "boxes": Wait(
                each=[2, 5, 9],  # one branch for each element
                group=Group(at_least=2),  # done when two branches are
                # each.value is the element
                branch=Wait(timeout=After(after="each.value")),
            )
        }
    ),
    next="wrap",
)
def order(task_id, wait):
    # Which branches were done
    return {"event_type": "packed", "flags": wait["boxes"]["flags"]}


# --8<-- [end:each]


@app.task(
    wait=Wait(
        all={
            "boxes": Wait(
                each=[2, 5, 9],
                group=Group(when="done_count >= 2"),
                branch=Wait(timeout=After(after="each.value")),
            )
        }
    )
)
def wrap(task_id):
    return {"event_type": "wrapped"}


app.add_egress(ConsoleEgress(format="json"))


if __name__ == "__main__":
    app.run(until=30)
