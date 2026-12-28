"""A sink whose events and statistics can both arrive three times or not at all, builder
API.

Run it with: python fault_streams.py
"""

import logging

from desflow import ConsoleEgress, Drop, Faults, Repeat, SimulationContext

app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
app.add_resource("packers", current_cap=1)
app.add_service("packing", dist="constant", value=1.5)
app.add_arrival("orders", dist="exponential", rate=0.5, spawn="pack_order")
app.with_stats("basic")

# --8<-- [start:faults]
app.add_egress(
    ConsoleEgress(),
    name="monitor",
    faults=Faults(
        streams=["event", "telemetry"],
        drop=Drop(rate=0.05),
        # Three in all: the record and two copies
        repeat=Repeat(rate=0.05, times=2),
        report_interval="10 min",
    ),
)
# --8<-- [end:faults]


@app.task(service_id="packing", resource_id="packers")
def pack_order(task_id):
    return {"event_type": "order_packed"}


if __name__ == "__main__":
    # The text goes to the log, which Python shows only when it is set up
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    app.run(until="1 hour")
