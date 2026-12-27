"""The end and the warm-up of a run: records and statistics of an hour, without its first
10 minutes. Run it with: python run_length.py
"""

from desflow import ConsoleEgress, SimulationContext

app = SimulationContext(
    sim_id="Shop",
    factor=0,
    random_seed=42,
    # --8<-- [start:warmup]
    # Records and statistics start after the first 10 minutes; 0 keeps everything
    warmup="10 min",
    # --8<-- [end:warmup]
)
app.add_resource("packers", current_cap=1)
app.add_arrival("orders", dist="exponential", mean="5 min", spawn="pack_order")


@app.task(resource_id="packers", service_time="4 min")
def pack_order(task_id):
    return {"event_type": "order_packed"}


if __name__ == "__main__":
    app.add_egress(ConsoleEgress(format="json"))
    # --8<-- [start:run-length]
    app.run(until="1 hour")  # a number is seconds
    # --8<-- [end:run-length]
