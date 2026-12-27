"""Find the time from which the start of the run no longer matters.

Run it with: python find_the_warmup.py
"""

# --8<-- [start:question]
from complete_model import shop

from desflow.analysis import find_warmup

MEASURES = ["tasks.pick_order.wait_mean", "tasks.pack_order.wait_mean"]
found = find_warmup(shop, MEASURES, seed=42, until="1 h")
print(found.text())
# --8<-- [end:question]
