"""An arrival that a scenario turns off and on, builder API: the phone line closes.

Run it with: python scenario_switch.py
"""

from desflow import ConsoleEgress, SimulationContext

shop = SimulationContext(sim_id="Shop", factor=0, random_seed=3)
shop.add_arrival("web_orders", dist="exponential", mean=20, spawn="place_order")
shop.add_arrival("phone_orders", dist="exponential", mean=20, spawn="place_order")

# --8<-- [start:switch]
shop.add_step("1 min", deactivate="phone_orders")
shop.add_step("2 min", activate="phone_orders")
# --8<-- [end:switch]


@shop.task()
def place_order(task_id):
    return {"event_type": "order_placed"}


if __name__ == "__main__":
    shop.add_egress(ConsoleEgress(format="json"))
    shop.run(until="3 min")
