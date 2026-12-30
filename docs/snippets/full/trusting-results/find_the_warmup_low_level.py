"""Find the time from which the start of the run no longer matters.

Run it with: python find_the_warmup_low_level.py
"""

# --8<-- [start:question]
from trusting_results_low_level import model

from desflow import LowLevelModel
from desflow.analysis import find_warmup

shop = LowLevelModel(model, sim_id="Shop")
MEASURES = ["tasks.pack_order.wait_mean", "resources.packers.utilization_avg"]
found = find_warmup(shop, MEASURES, seed=42, until=3600)
print(found.text())
# --8<-- [end:question]
