"""Read a Profile, low-level API: the shop of `performance_shop_low_level.py`, with a Kafka sink and a
JSON Lines file. OUT is the folder of the file, and KAFKA_BOOTSTRAP_SERVERS the address of
Kafka.

Needs: a broker, with `odctl up kafka-lite`, and the kafka extra.
Run it with `desflow profile performance_shop_sinks_low_level.py --until 96000 --sinks`.
"""

import os

from performance_shop_low_level import app

from desflow import JsonlStorageEgress, KafkaEgress

KAFKA = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:9092")
OUT = os.getenv("OUT", "records")

app.add_egress(KafkaEgress(KAFKA, event_topic="shop-orders"))
app.add_egress(JsonlStorageEgress(default_path=f"{OUT}/shop.jsonl"))

if __name__ == "__main__":
    app.run(until=3600)
