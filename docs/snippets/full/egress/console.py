"""A shop that prints each record twice, builder API: as text on stderr, as JSON on stdout.

Run it with: python console.py
"""

import logging

from desflow import ConsoleEgress, SimulationContext

app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
app.add_resource("packers", current_cap=1, max_cap=2)
app.add_service("packing", dist="constant", value=1.5)
# An order every 2 seconds on average
app.add_arrival("orders", dist="exponential", rate=0.5, spawn="pack_order")
app.with_stats("minimal", interval=10)

# --8<-- [start:text]
app.add_egress(ConsoleEgress())
# --8<-- [end:text]
# --8<-- [start:json]
# One JSON line per record on stdout, stream_type included
app.add_egress(ConsoleEgress(format="json"))
# --8<-- [end:json]


@app.task(service_id="packing", resource_id="packers")
def pack_order(task_id):
    return {"event_type": "order_packed"}


if __name__ == "__main__":
    # The text goes to the log, which Python shows only when it is set up
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    app.run(until=20)
