"""The mean wait of the drafted shop from 20 runs of an hour.

Keep it beside drafted_shop_builder.py. Run it with: python drafted_shop_answer.py
"""

import logging
from pathlib import Path

from desflow import load_context, replicate

logging.getLogger("desflow").setLevel(logging.WARNING)
HERE = Path(__file__).resolve().parent


# --8<-- [start:answer]
def shop():
    """A new drafted shop for each run, built from the builder file."""
    return load_context(HERE, "drafted_shop_builder.py")


WAIT = ["tasks.pack_order.wait_mean"]
result = replicate(shop, 20, seed=42, until="1 h", measures=WAIT)
print(result.summary_text())
# --8<-- [end:answer]
