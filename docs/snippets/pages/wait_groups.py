"""wait_groups.yaml in the builder: every kind of wait group, on one order's way.

tests/docs checks that it publishes the same records as the blueprint.
"""

from desflow import (
    After,
    Cancel,
    ConsoleEgress,
    Fire,
    Group,
    Interrupt,
    Listen,
    On,
    Release,
    Request,
    Running,
    SimulationContext,
    Spawn,
    Transfer,
    Wait,
)
from desflow.values import Template

app = (
    SimulationContext(sim_id="Shop", factor=0, random_seed=42)
    .add_egress(ConsoleEgress())
    .add_resource("packers", current_cap=1, max_cap=1, queue="priority")
    .add_resource("vans", current_cap=1, max_cap=1)
    .add_signal("second_done", once=False)
    .add_container("boxes", current_cap=50, max_cap=50, level=6)
    .add_store("shelf", current_cap=100, max_cap=100)
    .add_service("packing", dist="constant", value=3)
    .add_service("driving", dist="constant", value=20)
    .add_arrival("orders", dist="constant", value=10, spawn="print")
)


@app.task(
    name="print",
    wait=Wait(all={"label": Wait(timeout=2), "invoice": Wait(timeout=4)}),
    next="approve",
)
def print_papers(task_id):
    return {"event_type": "printed"}


# --8<-- [start:at-least]
@app.task(
    # Go on once two of the three checks have answered
    wait=Wait(
        at_least=2,
        of={
            "stock": Wait(timeout=1),
            "payment": Wait(timeout=3),
            "address": Wait(timeout=6),
        },
    ),
    next="reserve",
)
def approve(task_id):
    return {"event_type": "approved"}


# --8<-- [end:at-least]


# --8<-- [start:get]
@app.task(
    # Two boxes, or go on without them after 5 seconds with the value "no boxes"
    wait=Wait(
        any={
            "boxes": Wait(get=Transfer(container="boxes", amount=2)),
            "limit": Wait(timeout=After(after=5, value="no boxes")),
        }
    ),
    next="pack",
)
def reserve(task_id):
    return {"event_type": "reserved"}


# --8<-- [end:get]


# --8<-- [start:request]
@app.task(
    service_id="packing",
    # A packer asked for with priority 1 and without taking the unit from another
    # order, or give up after 30 seconds; a packer won is held through packing
    wait=Wait(
        any={
            "unit": Wait(
                request=Request(resource="packers", priority=1, preempt=False)
            ),
            "limit": Wait(timeout=30),
        }
    ),
    # --8<-- [start:spawn]
    # Two deliveries start for each packed order
    spawn=Spawn(task="deliver", count=2),
    # --8<-- [end:spawn]
    next="close",
)
def pack(task_id):
    return {"event_type": "packed"}


# --8<-- [end:request]


@app.task(service_id="driving", resource_id="vans")
def deliver(task_id):
    return {"event_type": "delivered"}


# --8<-- [start:running]
@app.task(
    # Wait until every flow of the deliver task has ended, unless it has left with
    # the van
    wait=Wait(
        running=Running(
            task="deliver",
            where="process.target != 'service'",
            whole_flow=True,
        )
    ),
    next="file",
)
def close(task_id):
    return {"event_type": "closed"}


# --8<-- [end:running]


# --8<-- [start:put]
# Put the closed order's payload on the shelf, waiting while the shelf is full
@app.task(wait=Wait(put=Transfer(store="shelf")), next="ship")
def file(task_id):
    return {"event_type": "filed"}


# --8<-- [end:put]


# --8<-- [start:nested]
@app.task(
    # Go on once the invoice is printed and either two boxes are taken or 5 seconds
    # pass
    wait=Wait(
        all={
            "invoice": Wait(timeout=4),
            "either": Wait(
                any={
                    "boxes": Wait(get=Transfer(container="boxes", amount=2)),
                    "limit": Wait(timeout=5),
                }
            ),
        }
    ),
    next="inspect",
)
def ship(task_id):
    return {"event_type": "shipped"}


# --8<-- [end:nested]


@app.task(
    wait=Wait(
        all={
            "boxes": Wait(
                each=[2, 5, 9],
                group=Group(when="done_count >= 2"),
                branch=Wait(timeout=After(after="each.value")),
            )
        }
    ),
    next="sort",
)
def inspect(task_id):
    return {"event_type": "inspected"}


# --8<-- [start:child]
@app.task(
    # Start a child flow of label_box for this entity, with the box number as arg.box
    wait=Wait(
        any={
            "child": Wait(task="label_box", args={"box": 7}),
            "limit": Wait(timeout=30),
        }
    ),
    next="stage",
)
def sort(task_id):
    return {"event_type": "sorted"}


# --8<-- [end:child]


BOX = {"gen": "expr", "expr": "each.index"}


# --8<-- [start:handles]
@app.task(
    open={
        "boxes": Wait(
            each=3,
            branch=Wait(task="label_box", args={"box": BOX}),
        ),
        "seats": Wait(each=2, branch=Wait(request="vans")),
    },
    listen=Listen(handle="boxes", index=1, on=[On(fire=Fire(signal="second_done"))]),
    service_time=1,
    interrupt=Interrupt(handle="boxes", index=2, cause="stop"),
    cancel=Cancel(handle="seats", index=1),
    release=Release(handle="seats", index=0),
)
def stage(task_id):
    return {"event_type": "staged"}


# --8<-- [end:handles]


def with_box(event_type):
    """The record of a box, with the number the child flow was given."""
    box = {"gen": "expr", "expr": "arg.box"}
    return Template({"event_type": event_type, "box": box}, name=f"tasks.{event_type}")


LABELLED, STOPPED = with_box("box_labelled"), with_box("box_stopped")


@app.task(service_id="packing", on_interrupt="abandon", on_interrupt_next="box_stopped")
def label_box(task_id):
    return LABELLED


@app.task()
def box_stopped(task_id):
    return STOPPED


if __name__ == "__main__":
    app.run(until=300)
