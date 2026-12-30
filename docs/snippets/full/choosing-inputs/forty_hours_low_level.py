"""Run the hour with constant packing times 40 times, each with another seed.

Run it with: python forty_hours_low_level.py
"""

# --8<-- [start:question]
from choosing_inputs_low_level import order_generator, params

from desflow import DynamicResource, LowLevelModel, replicate


def model(env, sampler):
    env.registry.register_sim_parameter(params())
    packers = DynamicResource(env, "Shop", "packers")
    env.process(order_generator(env, sampler, packers, "constant"))


shop = LowLevelModel(model, sim_id="Shop")
WAIT = ["tasks.pack_order.wait_mean"]
result = replicate(shop, 40, seed=42, until=3600, measures=WAIT)
print(result.summary_text())
# --8<-- [end:question]
