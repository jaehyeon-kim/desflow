"""Statistics of level typical every minute, and a function that publishes two readings of
its own every 30 seconds.

Run it with: python levels.py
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


# --8<-- [start:levels]
# none (the default), minimal, basic, typical or all, each adding to the one before;
# published every interval of simulation seconds and once at the end
app.with_stats("typical", interval=60)
# --8<-- [end:levels]


# --8<-- [start:custom]
@app.telemetry_loop(interval=30.0)
def packers_report(context: SimulationContext):
    """Readings of your own: orders waiting per packer, and the live arrival rate."""
    packers = context.get_resource("packers")
    waiting = len(packers.queue)
    context.publish("waiting_per_packer", waiting / max(packers.capacity, 1))
    rate = context.env.registry.get("Shop.arrival.orders.rate").value
    context.publish("arrival_rate", rate)  # as Shop.arrival_rate


# --8<-- [end:custom]

if __name__ == "__main__":
    app.add_egress(ConsoleEgress(format="json"))
    app.run(until="2 min")
    # --8<-- [start:read]
    # Every statistic, by its name, during or after the run
    readings = app.env.stats.readings()
    print(readings["Shop.stats.resources.packers.utilization_avg"])
    # --8<-- [end:read]
