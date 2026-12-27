"""Name an Event and Cancel It: a task opens three child flows and two requests for a
van, and names one of them to hear, stop, cancel or give back.

Run it with: python handles.py
"""

from desflow import (
    Cancel,
    ConsoleEgress,
    Fire,
    Interrupt,
    Listen,
    On,
    Release,
    SimulationContext,
    Wait,
)
from desflow.values import Template, generator

app = (
    SimulationContext(sim_id="Shop", factor=0)
    .add_egress(ConsoleEgress(format="json"))
    .add_resource("vans", current_cap=1, max_cap=1)
    .add_service("labelling", dist="constant", value=3)
    .add_signal("second_done", once=True)
    .add_initial_arrival("orders", 1, spawn="stage")
    .add_initial_arrival("listeners", 1, spawn="hear_second")
)

# --8<-- [start:handles]
BOX = generator({"gen": "expr", "expr": "each.index"})  # from desflow.values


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


@app.task(
    service_id="labelling", on_interrupt="abandon", on_interrupt_next="box_stopped"
)
def label_box(task_id):
    return LABELLED


@app.task()
def box_stopped(task_id):
    return STOPPED


@app.task(wait=Wait(signal="second_done"))
def hear_second(task_id):
    return {"event_type": "second_box_heard"}


if __name__ == "__main__":
    app.run(until="10 s")
