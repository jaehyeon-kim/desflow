"""A Process: a Python function takes the packers off for a break.

Run it with: python breaks.py
"""

from desflow import ConsoleEgress, SimulationContext

app = (
    SimulationContext(sim_id="Shop", factor=0, random_seed=1)
    .add_egress(ConsoleEgress(format="json"))
    .add_resource("packers", current_cap=1, max_cap=3)
    .add_service("packing", dist="normal", mean=4, std=1)
    # An order every 5 s on average (rate 0.2)
    .add_arrival("orders", dist="exponential", rate=0.2, spawn="pack_order")
)


@app.task(service_id="packing", resource_id="packers")
def pack_order(task_id):
    return {"event_type": "order_packed"}


# --8<-- [start:process]
def breaks(context: SimulationContext, resource: str, every: float, duration: float):
    """Takes every packer off for a break of `duration` seconds every `every` seconds."""
    path = f"{context.sim_id}.resources.{resource}.current_cap"
    registry = context.env.registry
    while True:
        yield context.env.timeout(every)
        normal = registry.get(path).value
        registry.update(path, 0)
        yield context.env.timeout(duration)
        registry.update(path, normal)


app.add_process(breaks, resource="packers", every=50, duration=5)
# --8<-- [end:process]

if __name__ == "__main__":
    app.run(until="3 min")
