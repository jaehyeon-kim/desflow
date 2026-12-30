"""Find the time from which the start of the run no longer matters.

Run it with: python find_the_warmup.py
"""

# --8<-- [start:question]
from trusting_results import shop

from desflow.analysis import find_warmup

MEASURES = ["tasks.pack_order.wait_mean", "resources.packers.utilization_avg"]
found = find_warmup(shop, MEASURES, seed=42, until="1 h")
print(found.text())
# --8<-- [end:question]
