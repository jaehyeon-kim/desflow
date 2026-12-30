"""Run the hour with constant packing times 40 times, each with another seed.

Run it with: python forty_hours.py
"""

# --8<-- [start:question]
from choosing_inputs import shop

from desflow import replicate

WAIT = ["tasks.pack_order.wait_mean"]
result = replicate(lambda: shop("constant"), 40, seed=42, until="1 h", measures=WAIT)
print(result.summary_text())
# --8<-- [end:question]
