"""A bin of parcel labels that counts how often it is filled, builder API.

Each order takes a label, and 4 labels are added every 20 seconds.
Run it with: python counted_bin.py
"""

from desflow import ConsoleEgress, ContainerBase, SimulationContext, Transfer

app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
# An order every 5 seconds on average
app.add_arrival("orders", dist="exponential", rate=0.2, spawn="print_label")
app.add_arrival("refills", dist="constant", value=20, spawn="add_labels")


# --8<-- [start:builder-types]
class CountedBin(ContainerBase):
    """A container that counts the puts it grants."""

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.restocks = 0

    def _do_put(self, event):
        granted = super()._do_put(event)
        if event.triggered:
            self.restocks += 1
            event.env.publish_telemetry("Shop.restocks", self.restocks)
        return granted


app.add_container("labels", current_cap=10, max_cap=10, level=10, type=CountedBin)

# A task's get or put can also be a Transfer, built once and given to several tasks
one_label = Transfer(container="labels", amount=1)


@app.task(get=one_label)
def print_label(task_id: int):
    return {"event_type": "label_printed"}


# --8<-- [end:builder-types]


# Waits until there is room for 4 labels
@app.task(put=Transfer(container="labels", amount=4))
def add_labels(task_id):
    return {"event_type": "labels_added"}


if __name__ == "__main__":
    app.add_egress(ConsoleEgress(format="json"))
    app.run(until="2 min")
