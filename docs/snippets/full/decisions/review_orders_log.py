"""The shop of review_orders.py, which repeats the decisions of an earlier run.

Keep review_orders.py in the same folder. Run these two commands:
python review_orders.py > review_orders_log.jsonl
python review_orders_log.py
"""

# --8<-- [start:script]
from review_orders import shop

from desflow import DecisionLog

shop(DecisionLog("review_orders_log.jsonl")).run()
# --8<-- [end:script]
