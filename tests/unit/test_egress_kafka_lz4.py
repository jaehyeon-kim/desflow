"""The Kafka sink compresses lz4 faster in a process of its own, and only there."""

import sys

import pytest
from aiokafka.codec import lz4_decode, lz4_encode
from aiokafka.record.default_records import (
    DefaultRecordBatch,
    DefaultRecordBatchBuilder,
)

from desflow.connectors.egress import kafka
from desflow.connectors.egress.kafka import KafkaEgress

MODULE = sys.modules[DefaultRecordBatchBuilder.__module__]
VALUES = [
    b'{"order_id": %d, "status": "queued", "amount": %d}' % (n, n * 7)
    for n in range(500)
]


@pytest.fixture
def client(monkeypatch):
    """aiokafka's module, whose function is put back after the test."""
    monkeypatch.setattr(MODULE, "lz4_encode", MODULE.lz4_encode)
    return MODULE


def built():
    """A whole message batch, as the producer builds it."""
    builder = DefaultRecordBatchBuilder(
        magic=2,
        compression_type=3,  # lz4
        is_transactional=0,
        producer_id=-1,
        producer_epoch=-1,
        base_sequence=0,
        batch_size=1_000_000,
    )
    for number, value in enumerate(VALUES):
        builder.append(number, timestamp=1, key=b"k", value=value, headers=[])
    return bytes(builder.build())


def test_the_batches_use_the_faster_level_and_hold_the_same_records(client):
    """This fails when a new aiokafka no longer calls the function that is replaced."""
    before = built()
    KafkaEgress("127.0.0.1:9092").alone_in_process()
    after = built()
    assert after != before
    assert client.lz4_encode.keywords == {"level": 3}
    batch = DefaultRecordBatch(bytearray(after))
    assert batch.validate_crc()
    assert [bytes(record.value) for record in batch] == VALUES


def test_a_sink_in_the_process_of_the_run_leaves_the_client_alone(client):
    encode = client.lz4_encode
    KafkaEgress("127.0.0.1:9092")
    assert client.lz4_encode is encode


def takes_no_level(payload):
    return lz4_encode(payload)


def fails(payload, level=9):
    raise ValueError("no such level")


def loses_a_byte(payload, level=9):
    return lz4_encode(payload[1:])


def does_not_compress(payload, level=9):
    return payload


@pytest.mark.parametrize(
    "other", [None, takes_no_level, fails, loses_a_byte, does_not_compress]
)
def test_a_client_that_does_not_give_the_sample_back_keeps_its_own(
    client, monkeypatch, other
):
    monkeypatch.setattr(client, "lz4_encode", other)
    KafkaEgress("127.0.0.1:9092").alone_in_process()
    assert client.lz4_encode is other


def test_every_level_reads_back_the_same():
    payload = b"".join(VALUES)
    small = lz4_encode(payload, level=kafka._LZ4_LEVEL)
    assert bytes(lz4_decode(bytes(small))) == payload
