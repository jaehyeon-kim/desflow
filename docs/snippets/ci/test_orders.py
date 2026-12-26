"""The Run Tests in CI page: tests of the records that `desflow run orders.yaml` made.

Run it with: pytest test_orders.py
Save the records that are right with: python test_orders.py
"""

import asyncio
import json
import os
from pathlib import Path

from aiokafka import AIOKafkaConsumer, TopicPartition

SAVED = Path("saved_orders.jsonl")
SERVERS = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:9092")


# --8<-- [start:records]
def sent_lines():
    """The lines of the files, sorted, because the files have random names."""
    lines = []
    for path in Path("data").glob("sent*.jsonl"):
        lines += path.read_text(encoding="utf-8").splitlines()
    return sorted(lines)


def test_the_records_did_not_change():
    assert sent_lines() == SAVED.read_text(encoding="utf-8").splitlines()


# --8<-- [end:records]


# --8<-- [start:kafka]
async def read_topic(topic):
    """Every record that a topic with one partition holds now."""
    part = TopicPartition(topic, 0)
    consumer = AIOKafkaConsumer(bootstrap_servers=SERVERS)
    await consumer.start()
    try:
        consumer.assign([part])
        await consumer.seek_to_beginning(part)
        end = (await consumer.end_offsets([part]))[part]
        records = []
        while await consumer.position(part) < end:
            batch = await consumer.getmany(part, timeout_ms=1000)
            records += [json.loads(message.value) for message in batch.get(part, [])]
        return records
    finally:
        await consumer.stop()


def test_kafka_holds_every_order_once():
    received = asyncio.run(read_topic("ci-orders"))
    in_topic = [r["key"] for r in received if "weight" in r["value"]]
    sent = [json.loads(line) for line in sent_lines()]
    in_file = [r["key"] for r in sent if r.get("event_type") == "order_packed"]
    assert sorted(in_topic) == sorted(in_file)


# --8<-- [end:kafka]

if __name__ == "__main__":
    SAVED.write_text("\n".join(sent_lines()) + "\n", encoding="utf-8")
