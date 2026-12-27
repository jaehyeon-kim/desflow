"""Add runs until the mean wait is known to within 10%.

Run it with: python precision.py
"""

# --8<-- [start:question]
from trusting_results import shop

from desflow import replicate

WAIT = ["tasks.pack_order.wait_mean"]
result = replicate(shop, 10, seed=42, until="1 h", measures=WAIT, precision=0.1)
print(result.summary_text())
# --8<-- [end:question]
