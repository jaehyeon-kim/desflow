"""The shop of review_orders.py, with a program that answers over Kafka.

It needs a Kafka broker at 127.0.0.1:9092, such as `odctl up kafka-lite` starts, and
review_orders_answers.py, which answers. Keep review_orders.py in the same folder.
Run it with: python review_orders_kafka.py
"""

# --8<-- [start:script]
from review_orders import shop

from desflow import KafkaDecisions

# --8<-- [start:source]
source = KafkaDecisions("127.0.0.1:9092", "review-requests", "review-answers")
shop(source).run()
# --8<-- [end:source]
# --8<-- [end:script]
