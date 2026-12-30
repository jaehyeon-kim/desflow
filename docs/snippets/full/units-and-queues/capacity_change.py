"""A change of the capacity and a family: 5 packers become 2 after 5 seconds, and each
packed order is checked at the bench with the shortest line.

Run it with: python capacity_change.py
"""

from desflow import ConsoleEgress, Member, SimulationContext

app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
app.add_resource("packers", current_cap=5, max_cap=5)
# --8<-- [start:benches]
# Three benches, bench[0] to bench[2], each an ordinary resource of one unit
app.add_resource("bench", family=True, members=3, current_cap=1)
# --8<-- [end:benches]
app.add_service("packing", dist="constant", value=10)
app.add_service("checking", dist="constant", value=4)
# Four orders are being packed after 5 seconds
app.add_arrival("orders", dist="constant", value=1.2, max_events=8, spawn="pack")
# --8<-- [start:capacity]
# Two packers from 5 seconds on
app.add_step(5, path="Shop.resources.packers.current_cap", value=2)
# --8<-- [end:capacity]


@app.task(service_id="packing", resource_id="packers", next="check")
def pack(task_id):
    return {"event_type": "packed"}


@app.task(
    service_id="checking",
    # The bench with the fewest users and waiting requests
    resource_id=Member(of="bench", lowest="member.users + member.queue"),
)
def check(task_id):
    return {"event_type": "checked"}


if __name__ == "__main__":
    app.add_egress(ConsoleEgress(format="json"))
    app.run(until="1 min")
