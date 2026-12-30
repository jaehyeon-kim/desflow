"""The event trace: one record for each event the environment processes.

Run it with: python event_trace.py
"""

from desflow import ConsoleEgress, SimulationContext

app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
app.add_resource("packers", current_cap=2, max_cap=5)
app.add_service("packing", dist="gamma", shape=4, scale=0.75)
# An order every 1.67 s on average (rate 0.6)
app.add_arrival("orders", dist="exponential", rate=0.6, spawn="pack_order")


@app.task(service_id="packing", resource_id="packers")
def pack_order(task_id):
    return {"event_type": "order_packed"}


# --8<-- [start:trace]
# Only a sink with when="trace" receives the trace records
app.add_egress(ConsoleEgress(format="json"), when="trace")
app.with_stats("none", trace=True)
# --8<-- [end:trace]

if __name__ == "__main__":
    app.run(until=10)
