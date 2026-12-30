"""Run the busy hour ten times, each with another seed.

Run it with: python ten_runs.py
"""

# --8<-- [start:question]
from trusting_results import shop

from desflow import replicate

WAIT = ["tasks.pack_order.wait_mean"]
result = replicate(shop, 10, seed=42, until="1 h", measures=WAIT)
print(result.summary_text())
# --8<-- [end:question]
