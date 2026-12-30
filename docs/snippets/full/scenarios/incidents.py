"""Random incidents, builder API: a slow label printer, and a bench out of order.

Run it with: python incidents.py
"""

from desflow import ConsoleEgress, DistributionConfig, SimulationContext

# --8<-- [start:incidents]
shop = SimulationContext(sim_id="Shop", factor=0, random_seed=2)
shop.add_resource("north", current_cap=2, max_cap=2)
shop.add_resource("south", current_cap=2, max_cap=2)
shop.add_service("packing", dist="exponential", mean="40 s")
shop.add_incident(
    "slow_packing",
    targets=["Shop.service.packing"],
    every=DistributionConfig(dist="exponential", mean="3 h"),
    lasts=DistributionConfig(dist="lognormal", mean="20 min", std="10 min"),
    factor=5,  # each order takes five times as long
    record={"cause": "label printer"},
)
shop.add_incident(
    "bench_down",
    targets=["Shop.resources.north.current_cap", "Shop.resources.south.current_cap"],
    hits=1,  # one of the two, drawn each time
    every=DistributionConfig(dist="exponential", mean="4 h"),
    lasts=DistributionConfig(dist="uniform", low="15 min", high="45 min"),
    value=1,
)
# --8<-- [end:incidents]
shop.add_arrival("north_orders", dist="exponential", mean="60 s", spawn="pack_north")
shop.add_arrival("south_orders", dist="exponential", mean="60 s", spawn="pack_south")


@shop.task(service_id="packing", resource_id="north")
def pack_north(task_id):
    return {"event_type": "order_packed", "hall": "north"}


@shop.task(service_id="packing", resource_id="south")
def pack_south(task_id):
    return {"event_type": "order_packed", "hall": "south"}


if __name__ == "__main__":
    # The labels only: the start and the end of each incident with a record
    shop.add_egress(ConsoleEgress(format="json"), when="labels")
    shop.run(until="24 h")
