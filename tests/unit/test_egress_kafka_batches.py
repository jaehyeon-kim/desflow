"""The Kafka sink gives the producer whole message batches, several on their way at once."""

import asyncio
import copy
import queue
import random
from unittest.mock import patch

import orjson
import pytest
from aiokafka.errors import (
    KafkaConnectionError,
    MessageSizeTooLargeError,
    TopicAuthorizationFailedError,
    UnknownTopicOrPartitionError,
)
from aiokafka.partitioner import DefaultPartitioner, murmur2

from desflow.connectors.egress.kafka import KafkaEgress, _key_hashes, _Sending


class Batch:
    """A message batch that is full at `room` records."""

    def __init__(self, room):
        self.room, self.records, self.closed = room, [], False

    def append(self, *, timestamp, key, value):
        if self.closed or len(self.records) == self.room:
            return None
        self.records.append((key, value))
        return object()

    def close(self):
        self.closed = True

    def size(self):
        return sum(len(key) + len(value or b"") for key, value in self.records)


class Producer:
    """A producer that notes what it is given. `answer(topic, keys)` gives the error of a
    delivery, a future to wait for, or None for a confirmed one."""

    def __init__(self, partitions=1, room=100, answer=lambda topic, keys: None):
        self.partitions, self.room, self.answer = partitions, room, answer
        self.taken, self.single, self.starts = [], [], 0

    async def start(self):
        self.starts += 1

    async def stop(self):
        pass

    async def partitions_for(self, topic):
        if topic == "missing":
            raise UnknownTopicOrPartitionError()
        return set(range(self.partitions))

    def create_batch(self):
        return Batch(self.room)

    def _delivery(self, topic, keys):
        found = self.answer(topic, keys)
        if isinstance(found, asyncio.Future):
            return found
        delivery = asyncio.get_running_loop().create_future()
        if found is None:
            delivery.set_result(None)
        else:
            delivery.set_exception(found)
        return delivery

    async def send_batch(self, batch, topic, *, partition):
        assert batch.closed
        keys = [key.decode() for key, _ in batch.records]
        self.taken.append((topic, partition, keys))
        return self._delivery(topic, keys)

    async def send(self, topic, value=None, key=None):
        await self.partitions_for(topic)
        if value is not None and len(value) > 1_048_576:
            raise MessageSizeTooLargeError()
        self.single.append((topic, key, value))
        return self._delivery(topic, [None if key is None else key.decode()])

    @property
    def keys(self):
        return [key for _, _, keys in self.taken for key in keys]


def event(number, topic="orders", value=None):
    """An event with the key `k<number>`."""
    value = {"__topic__": topic, "n": number, **(value or {})}
    return {"stream_type": "event", "key": f"k{number}", "value": value, "sim_ts": 0.0}


async def send_all(producer, *batches, until, **settings):
    """Runs a sink over the batches until `until(sink)` holds, then cancels it."""
    waiting = queue.Queue()
    for batch in batches:
        waiting.put(batch)
    with patch(
        "desflow.connectors.egress.kafka.AIOKafkaProducer", return_value=producer
    ):
        sink = KafkaEgress("localhost:9092", topic_policy="manual", **settings)
        task = asyncio.create_task(sink.run(waiting))
        for _ in range(400):
            if waiting.empty() and until(sink):
                break
            await asyncio.sleep(0.01)
        await asyncio.sleep(0.03)
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
    assert sink.active_tasks == 0
    return sink


@pytest.mark.asyncio
async def test_a_batch_holds_records_of_several_flushes():
    """Two flushes of three records fill one message batch of six, so a small egress
    batch does not make small Kafka batches."""
    producer = Producer(room=6)
    first, second = [event(n) for n in range(3)], [event(n) for n in range(3, 7)]
    sink = await send_all(
        producer, first, second, until=lambda _: len(producer.keys) == 7
    )
    assert [keys for _, _, keys in producer.taken] == [
        ["k0", "k1", "k2", "k3", "k4", "k5"],
        ["k6"],
    ]
    assert producer.single == [] and sink.lost_records == 0


@pytest.mark.asyncio
async def test_a_record_goes_to_the_partition_the_client_would_choose():
    producer = Producer(partitions=6, room=5)
    events = [event(n) for n in range(200)]
    await send_all(producer, events, until=lambda _: len(producer.keys) == 200)
    choose, places = DefaultPartitioner(), list(range(6))
    assert {place for _, place, _ in producer.taken} == set(places)
    for _, place, keys in producer.taken:
        assert {choose(key.encode(), places, places) for key in keys} == {place}
        # The keys of one partition keep their order
    for wanted in places:
        numbers = [
            int(k[1:])
            for _, place, keys in producer.taken
            if place == wanted
            for k in keys
        ]
        assert numbers == sorted(numbers)


@pytest.mark.asyncio
async def test_the_sink_does_not_wait_for_one_batch_before_it_sends_the_next():
    """The first delivery is not confirmed until the third batch was sent."""
    held = []

    def answer(topic, keys):
        if keys == ["k0"]:
            held.append(asyncio.get_running_loop().create_future())
            return held[0]
        if keys == ["k2"]:
            held[0].set_result(None)
        return None

    producer = Producer(room=1, answer=answer)
    batches = [[event(n)] for n in range(3)]
    # Taken as one flush, so no queue runs empty in between
    await send_all(producer, sum(batches, []), until=lambda _: len(producer.keys) == 3)
    assert producer.keys == ["k0", "k1", "k2"]


@pytest.mark.asyncio
async def test_a_broker_error_sends_what_was_not_confirmed_again_in_order(caplog):
    """The second batch of two fails. It is sent again before the third, which was not sent
    yet, and the first is not sent again."""
    failed = []

    def answer(topic, keys):
        if "k2" in keys and not failed:
            failed.append(1)
            return KafkaConnectionError("broker restarted")
        return None

    producer = Producer(room=2, answer=answer)
    events = [event(n) for n in range(6)]
    sink = await send_all(producer, events, until=lambda _: len(producer.keys) >= 8)
    assert producer.keys == ["k0", "k1", "k2", "k3", "k2", "k3", "k4", "k5"]
    assert producer.starts == 2 and sink.lost_records == 0
    assert "keeps 4 of 6 records" in caplog.text


@pytest.mark.asyncio
async def test_a_topic_the_broker_refuses_costs_only_its_records():
    def answer(topic, keys):
        return TopicAuthorizationFailedError() if topic == "secret" else None

    producer = Producer(answer=answer)
    events = [event(0, "missing"), event(1, "secret"), event(2), event(3, "missing")]
    sink = await send_all(producer, events, until=lambda s: s.lost_records == 3)
    assert ("orders", 0, ["k2"]) in producer.taken
    assert sink.lost_records == 3 and producer.starts == 1


@pytest.mark.asyncio
async def test_a_record_too_large_is_refused_alone_and_the_order_is_kept():
    """A record that may be too large goes to the producer by itself, after those of its
    topic before it."""
    producer = Producer()
    large = event(1, value={"text": "x" * 1_048_050})
    too_large = event(2, value={"text": "x" * 1_100_000})
    sink = await send_all(
        producer,
        [event(0), large, too_large, event(3)],
        until=lambda s: len(producer.keys) == 2,
    )
    assert [keys for _, _, keys in producer.taken] == [["k0"], ["k3"]]
    assert [key for _, key, _ in producer.single] == [b"k1"]
    assert sink.lost_records == 1


@pytest.mark.asyncio
async def test_a_record_without_a_key_leaves_the_partition_to_the_producer():
    producer = Producer(partitions=3)
    reading = {"stream_type": "event", "value": {"__topic__": "orders", "n": 1}}
    await send_all(producer, [reading], until=lambda _: producer.single)
    ((topic, key, value),) = producer.single
    assert (topic, key) == ("orders", None) and orjson.loads(value)["value"] == {"n": 1}


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "setting",
    [
        {"partitioner": lambda key, every, available: 0},
        {"key_serializer": bytes},
        {"value_serializer": bytes},
        {"transactional_id": "t"},
    ],
    ids=lambda setting: next(iter(setting)),
)
async def test_a_producer_that_places_or_encodes_messages_gets_each_record(setting):
    producer = Producer()
    await send_all(
        producer,
        [event(0), event(1)],
        until=lambda _: len(producer.single) == 2,
        **setting,
    )
    assert producer.taken == [] and len(producer.single) == 2


@pytest.mark.asyncio
async def test_a_cancelled_sink_counts_what_is_on_its_way_as_lost(caplog):
    """The second batch is never confirmed and the end of the run cancels the sink."""

    def answer(topic, keys):
        return asyncio.get_running_loop().create_future() if "k2" in keys else None

    producer = Producer(room=2, answer=answer)
    sink = await send_all(
        producer, [event(n) for n in range(4)], until=lambda _: len(producer.keys) == 4
    )
    assert sink.lost_records == 2
    assert "cancelled with 2 unconfirmed records" in caplog.text


def test_many_keys_get_the_hash_kafka_clients_use():
    """Keys of every length, with bytes above 127, hashed together and one by one."""
    numbers = random.Random(1)
    keys = [numbers.randbytes(length) for length in range(41) for _ in range(3)]
    assert _key_hashes(keys) == [murmur2(key) & 0x7FFFFFFF for key in keys]


@pytest.mark.parametrize("keep", [False, True])
def test_a_plain_record_gives_the_message_of_the_general_path(keep):
    """The short way for JSON gives what `_message` gives, for every kind of record."""
    sink = KafkaEgress("localhost:9092", include_stream_type=keep)
    records = [
        event(1),
        {**event(2), "value": {"n": 1}},
        {**event(3), "value": {"__topic__": None, "n": 1}},
        {**event(4), "value": {"__topic__": "", "n": 1}},
        {**event(5), "value": {"__topic__": 7, "n": 1}},
        {**event(6), "value": None},
        {**event(7), "key": 7},
        {**event(8), "value": {"n": 2**70}},
        {"stream_type": "event", "value": 1},
        {"stream_type": "telemetry", "path_id": "a.b", "value": 1.5},
        {"stream_type": "label", "key": "x", "value": {"n": 1}},
    ]
    before = copy.deepcopy(records)
    assert sink._plain
    given = sink._messages(records)
    assert records == before
    lost, sink.lost_records = sink.lost_records, 0
    expected = [found for found in map(sink._message, records) if found is not None]
    assert given == expected and lost == sink.lost_records == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("partitions", [1, 3])
async def test_records_given_together_fill_the_batches_of_records_given_alone(
    partitions,
):
    """The next record of a topic with one partition goes to the open batch of the last
    one with nothing looked up. Topics that alternate, full batches, records with no key,
    with no value or too large, and a topic that Kafka does not have change nothing."""
    random.seed(partitions)
    messages = []
    for number in range(600):
        topic = random.choice(["orders"] * 6 + ["parcels", "missing"])
        key = None if random.random() < 0.03 else b"k%d" % random.randrange(40)
        value = None if random.random() < 0.03 else b"%d" % number
        if value and random.random() < 0.02:
            value = value.ljust(1_048_570)
        messages.append((topic, key, value))
    seen = []
    for together in (600, 7, 1):
        producer = Producer(partitions=partitions, room=9)
        with patch("desflow.connectors.egress.kafka.AIOKafkaProducer"):
            sink = KafkaEgress("localhost:9092", topic_policy="manual")
        sending = _Sending(sink, producer)
        for start in range(0, 600, together):
            await sending.add(messages[start : start + together])
        await sending.flush()
        assert sending.unconfirmed == 0
        # A topic is asked for again in each call, so only the order across topics differs
        seen.append(
            (
                sorted(producer.taken, key=lambda taken: taken[:2]),
                producer.single,
                sink.lost_records,
            )
        )
    assert seen[0] == seen[1] == seen[2]
    assert len(seen[0][0]) > 40 and len(seen[0][1]) > 10 and seen[0][2] > 40


@pytest.mark.asyncio
async def test_records_sent_alone_are_forgotten_once_they_are_confirmed():
    """A record with no key goes on its own, and the sink notes each until its
    delivery."""
    producer, most = Producer(), []
    with patch("desflow.connectors.egress.kafka._MOST_UNDER_WAY", 20_000):
        with patch("desflow.connectors.egress.kafka.AIOKafkaProducer"):
            sink = KafkaEgress("localhost:9092", topic_policy="manual")
        sending = _Sending(sink, producer)
        for _ in range(500):
            await sending._add_one(("orders", None, b"x" * 1000), 1000)
            most.append(sending._bytes)
    assert len(producer.single) == 500 and max(most) < 25_000


@pytest.mark.asyncio
async def test_the_sink_says_how_many_records_are_not_confirmed():
    deliveries = []

    def answer(topic, keys):
        deliveries.append(asyncio.get_running_loop().create_future())
        return deliveries[-1]

    held = []

    def until(sink):
        held.append(sink.held_records)
        if held[-1] == 5:
            for delivery in deliveries:
                if not delivery.done():
                    delivery.set_result(None)
        return 5 in held and sink.held_records == 0

    producer = Producer(answer=answer)
    sink = await send_all(producer, [event(n) for n in range(5)], until=until)
    assert 5 in held and sink.held_records == 0
