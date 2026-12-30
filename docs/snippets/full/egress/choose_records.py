"""A shop that takes orders, and three sinks for parts of its records, builder API.

Run it with: python choose_records.py
"""

import logging

from desflow import ConsoleEgress, SimulationContext
from desflow.values import Template

app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
# An order every 2 seconds on average
app.add_arrival("orders", dist="exponential", rate=0.5, spawn="take_order")
app.with_stats("minimal", interval=10)
order = Template(
    {"amount": {"gen": "uniform", "low": 5, "high": 200, "decimals": 2}},
    name="tasks.take_order",
)


# No service, so each order gives one record, and each has an amount
@app.task()
def take_order(task_id):
    return order


# --8<-- [start:when]
def is_large(record):
    """Only the events that carry an amount over 100."""
    return record["stream_type"] == "event" and record["value"].get("amount", 0) > 100


# Only the event records
app.add_egress(ConsoleEgress(), when="events")
# Only the telemetry records
app.add_egress(ConsoleEgress(), when="telemetry")
app.add_egress(ConsoleEgress(), when=is_large)
# --8<-- [end:when]

if __name__ == "__main__":
    # The text goes to the log, which Python shows only when it is set up
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    app.run(until=20)
