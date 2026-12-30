"""Little room between two machines: a machine that seals parcels, a belt with room for
three, and a machine that labels them. A parcel stays in the sealer until there is room on
the belt.

Run it with: python finite_buffer.py
"""

from desflow import NO_RECORD, ConsoleEgress, SimulationContext

app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
app.add_service("sealing", dist="exponential", mean=6)
app.add_service("labelling", dist="exponential", mean=7)
app.add_arrival("parcels", dist="exponential", mean=8, spawn="seal_parcel")

# --8<-- [start:buffer]
app.add_resource("sealer", current_cap=1)
app.add_resource("place", current_cap=3, max_cap=10)  # the room on the belt
app.add_resource("labeller", current_cap=1)


# The parcel stays in the sealer
@app.task(
    service_id="sealing", resource_id="sealer", keep=["sealer"], next="move_to_belt"
)
def seal_parcel(task_id):
    return {"event_type": "sealed"}


# Starts as soon as a place is free, and gives the sealer back then
@app.task(resource_id="place", service_time=0, keep=["place"], next="label_parcel")
def move_to_belt(task_id):
    return NO_RECORD


# Gives the place back when the labeller takes the parcel
@app.task(service_id="labelling", resource_id="labeller")
def label_parcel(task_id):
    return {"event_type": "labelled"}


# --8<-- [end:buffer]
app.with_stats("typical", interval="1 h")


if __name__ == "__main__":
    app.add_egress(ConsoleEgress(format="json"))
    app.run(until="8 h")
