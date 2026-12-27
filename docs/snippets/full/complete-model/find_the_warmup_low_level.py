"""Find the time from which the start of the run no longer matters.

Run it with: python find_the_warmup_low_level.py
"""

# --8<-- [start:question]
from complete_model_low_level import SHOP

from desflow.analysis import find_warmup

MEASURES = ["tasks.pick_order.wait_mean", "tasks.pack_order.wait_mean"]
found = find_warmup(SHOP, MEASURES, seed=42, until=3600)
print(found.text())
# --8<-- [end:question]
