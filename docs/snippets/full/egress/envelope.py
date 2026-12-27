"""The value of each event alone, builder API.

Run it with: python envelope.py
"""

import logging

from desflow import ConsoleEgress, SimulationContext

app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
app.add_arrival("orders", dist="exponential", rate=1, spawn="place_order")

# --8<-- [start:envelope]
# Each event's value alone is written: no telemetry, and no queued or started record
app.add_egress(ConsoleEgress(), envelope=False)
# --8<-- [end:envelope]


@app.task()
def place_order(task_id):
    return {"order_id": task_id}


if __name__ == "__main__":
    # The text goes to the log, which Python shows only when it is set up
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    app.run(until=5)
