"""The mean wait of the drafted shop from 20 runs of an hour.

Keep it beside drafted_shop_low_level.py. Times are in seconds. Run it with:
python drafted_shop_answer_low_level.py
"""

import logging

from drafted_shop_low_level import PARAMS, order_generator

from desflow import DynamicResource, LowLevelModel, replicate

logging.getLogger("desflow").setLevel(logging.WARNING)


# --8<-- [start:answer]
def model(env, sampler):
    """The drafted shop in a given environment."""
    env.registry.register_sim_parameter(PARAMS)
    packers = DynamicResource(env, "Shop", "packers")
    env.process(order_generator(env, sampler, packers))


shop = LowLevelModel(model, sim_id="Shop")
WAIT = ["tasks.pack_order.wait_mean"]
result = replicate(shop, 20, seed=42, until=3600, measures=WAIT)
print(result.summary_text())
# --8<-- [end:answer]
