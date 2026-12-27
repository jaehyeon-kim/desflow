"""Add runs until the mean wait is known to within 10%.

Run it with: python precision_low_level.py
"""

# --8<-- [start:question]
from trusting_results_low_level import WARMUP, model

from desflow import LowLevelModel, replicate

shop = LowLevelModel(model, sim_id="Shop")
WAIT = ["tasks.pack_order.wait_mean"]
result = replicate(
    shop, 10, seed=42, until=3600, warmup=WARMUP, measures=WAIT, precision=0.1
)
print(result.summary_text())
# --8<-- [end:question]
