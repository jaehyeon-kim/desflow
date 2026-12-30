"""A shop shows each visitor the products that another program recommends for the
visitor's group, builder API. A message on the Kafka topic shop-models replaces the
products of one group while the shop runs.

Needs the kafka extra and a broker: odctl up kafka-lite.
Run it with: python outside_model.py
"""

from desflow import ConsoleEgress, KafkaIngress, SimulationContext

# --8<-- [start:models]
# What the other program recommends to each group, the best product first
RECOMMENDED = {
    "students": ["backpack", "lamp", "mug"],
    "families": ["board_game", "lunch_box", "mug"],
}
# --8<-- [end:models]

# --8<-- [start:model]
app = (
    SimulationContext(sim_id="Shop", factor=1, random_seed=42)
    .add_variable("recommended", RECOMMENDED)
    .add_arrival("visits", dist="constant", value=0.5, spawn="show_products")
    .add_egress(ConsoleEgress(format="json"))
    .add_ingress(KafkaIngress("shop-models", "127.0.0.1:9092"))
)


@app.task()
def show_products(task_id, context):
    # One random sequence for the groups and one for the clicks, as in the blueprint
    groups = context.sampler.generator("tasks.show_products.vars.group")
    clicks = context.sampler.generator("tasks.show_products.payload.clicked")
    group = ["students", "families"][groups.integers(2)]
    # The newest products for this visitor's group
    recommended = context.env.registry.get("Shop.variables.recommended").value
    return {
        "group": group,
        "shown": recommended[group],
        "clicked": bool(clicks.random() < 0.3),
    }


# --8<-- [end:model]

if __name__ == "__main__":
    app.run(until=30)
