"""The shop of review_orders_low_level.py, which repeats the decisions of an earlier run.

Keep review_orders_low_level.py in the same folder. Run these two commands:
python review_orders_low_level.py > review_orders_log.jsonl
python review_orders_log_low_level.py
"""

# --8<-- [start:script]
from review_orders_low_level import run

from desflow import DecisionLog

run(DecisionLog("review_orders_log.jsonl"))
# --8<-- [end:script]
