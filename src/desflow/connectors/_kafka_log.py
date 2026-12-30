"""Reads a Kafka topic once, from its oldest message to the newest one there is.

A log is read, not followed, so this is not the Kafka ingress: the consumer has no group,
commits nothing, and leaves a topic that does not exist alone.
"""

import asyncio
import contextlib
import heapq
import inspect
import json
import logging
import threading
from typing import Any, AsyncIterator, Dict, Iterator, List, Mapping, NamedTuple

from aiokafka import AIOKafkaConsumer, ConsumerRecord, TopicPartition
from aiokafka.errors import KafkaError

from desflow.connectors._threads import run_apart
from desflow.connectors.admin.kafka import with_security
from desflow.connectors.egress.kafka import (
    _REGISTRY_ARGUMENTS,
    SERIALIZER_TYPES,
    _message_class,
)
from desflow.connectors.ingress.kafka import (
    ConfluentAvroDeserializer,
    ConfluentJsonSchemaDeserializer,
    ConfluentProtobufDeserializer,
    GlueAvroDeserializer,
    GlueJsonSchemaDeserializer,
    GlueProtobufDeserializer,
    JsonDeserializer,
)

# How long the broker may send nothing before the read is given up, in seconds
STALLED = 30.0
# What makes the read one of a log. They are not settings of a source
_FIXED: Dict[str, Any] = {
    "group_id": None,
    "enable_auto_commit": False,
    "auto_offset_reset": "earliest",
}


class Message(NamedTuple):
    """A message of the topic, decoded.

    Attributes:
        place: Its partition and offset, for messages to the user.
        value: What the deserializer made of it.
    """

    place: str
    value: Any


def build_deserializer(spec: Any) -> Any:
    """
    Builds a message deserializer from a mapping, which has the `type` and the registry
    keys that a sink's `serializer` has.

    Args:
        spec: The mapping, or None for JSON.

    Returns:
        Any: The deserializer.

    Raises:
        ValueError: If the type is unknown, a key does not belong to it, or a key that it
            needs is missing.
        ImportError: If the extra of the registry is not installed.
    """
    if spec is None:
        return JsonDeserializer()
    if not isinstance(spec, Mapping):
        raise ValueError("deserializer must be a mapping with a type")
    kind = spec.get("type")
    if kind not in SERIALIZER_TYPES:
        raise ValueError(
            f"deserializer type '{kind}' is not one of {', '.join(SERIALIZER_TYPES)}"
        )
    glue, protobuf = kind.startswith("glue"), kind.endswith("protobuf")
    place = "registry_name" if glue else "registry_url"
    allowed = {"type", place, *({"boto3"} if glue else _REGISTRY_ARGUMENTS)}
    if protobuf:
        allowed |= {"descriptor_file", "message"}
    if unknown := sorted(map(str, set(spec) - allowed)):
        raise ValueError(
            f"deserializer {kind} has unknown key(s) {', '.join(unknown)}; "
            f"the keys are {', '.join(sorted(allowed))}"
        )
    if not spec.get(place):
        raise ValueError(f"deserializer {kind} needs {place}")
    if glue:
        options = dict(spec.get("boto3") or {})
    else:
        # PyYAML has no tuple, which is what httpx takes for these two
        options = {
            key: tuple(spec[key]) if isinstance(spec[key], list) else spec[key]
            for key in _REGISTRY_ARGUMENTS
            if key in spec
        }
    registry = spec[place]
    if protobuf:
        made = GlueProtobufDeserializer if glue else ConfluentProtobufDeserializer
        return made(registry, _message_class(spec), **options)
    if kind.endswith("json_schema"):
        reader = GlueJsonSchemaDeserializer if glue else ConfluentJsonSchemaDeserializer
        return reader(registry, **options)
    avro = GlueAvroDeserializer if glue else ConfluentAvroDeserializer
    return avro(registry, **options)


def read_topic(
    topic: str,
    bootstrap_servers: Any,
    *,
    deserializer: Any = None,
    ssl: Any = None,
    sasl_oauth_token_provider: Any = None,
    config: Any = None,
) -> List[Message]:
    """
    Reads every message that a topic has when the read starts.

    The messages of a partition keep their order. Those of several partitions are merged
    by their timestamps. A message with no value is left out.

    Args:
        topic: The topic.
        bootstrap_servers: The address of a broker, or a list of addresses.
        deserializer: As `build_deserializer` takes it. None reads JSON.
        ssl: The certificates, as `KafkaIngress` takes them.
        sasl_oauth_token_provider: The token provider, as `KafkaIngress` takes it.
        config: Other settings of aiokafka's consumer, such as `security_protocol`. The
            messages of a transaction that was aborted are left out, unless it holds
            `isolation_level: read_uncommitted`.

    Returns:
        List[Message]: The messages.

    Raises:
        ValueError: If a setting is wrong, the topic does not exist or is empty, the
            broker cannot be read, or a message cannot be decoded.
        ImportError: If the extra of a registry is not installed.
    """
    settings = dict(config or {})
    taken = set(inspect.signature(AIOKafkaConsumer).parameters) - {
        "topics",
        "loop",
        "bootstrap_servers",
        *_FIXED,
    }
    if unknown := sorted(map(str, set(settings) - taken)):
        raise ValueError(
            f"config takes no {', '.join(unknown)}; it holds settings of aiokafka's "
            "consumer, such as security_protocol, and the read sets the group, the "
            "offsets and the commits itself"
        )
    decoder = build_deserializer(deserializer)
    settings = with_security(settings, ssl, sasl_oauth_token_provider)
    settings["bootstrap_servers"] = bootstrap_servers
    # What a transaction took back did not happen
    settings.setdefault("isolation_level", "read_committed")
    try:
        with _quiet():
            records = run_apart(lambda: _read(topic, settings))
    except _Refused as error:
        raise ValueError(str(error)) from None
    except (KafkaError, OSError, asyncio.TimeoutError) as error:
        raise ValueError(
            f"topic {topic} could not be read: {str(error) or type(error).__name__}"
        ) from None
    except Exception as error:
        # A wrong setting ends in an error of any type
        raise ValueError(
            f"topic {topic} could not be read: {type(error).__name__}: {error}"
        ) from None
    found = []
    for record in records:
        if record.value is None:
            continue
        place = f"partition {record.partition}, offset {record.offset}"
        try:
            found.append(Message(place, decoder.deserialize(topic, record.value)))
        except (json.JSONDecodeError, UnicodeDecodeError) as error:
            raise ValueError(
                f"{place} of topic {topic} is not JSON: {error}. Give a deserializer "
                "when the messages have the format of a schema registry"
            ) from None
        except Exception as error:
            raise ValueError(
                f"{place} of topic {topic} could not be decoded: {error}"
            ) from None
    return found


class _Refused(ValueError):
    """A read that was given up, with a message for the user."""


# How many reads keep aiokafka's messages back, and the level to give back
_lock = threading.Lock()
_readers = 0
_level = logging.NOTSET


@contextlib.contextmanager
def _quiet() -> Iterator[None]:
    """Keeps aiokafka's own messages back, which repeat the error with the address of the
    broker."""
    global _readers, _level
    logger = logging.getLogger("aiokafka")
    with _lock:
        if not _readers:
            _level = logger.level
            logger.setLevel(logging.CRITICAL + 1)
        _readers += 1
    try:
        yield
    finally:
        with _lock:
            _readers -= 1
            if not _readers:
                logger.setLevel(_level)


@contextlib.asynccontextmanager
async def _consumer(*topics: str, **settings: Any) -> AsyncIterator[AIOKafkaConsumer]:
    """A consumer that is stopped when it could not start too."""
    consumer = AIOKafkaConsumer(*topics, **settings, **_FIXED)
    try:
        await consumer.start()
        yield consumer
    finally:
        await consumer.stop()


async def _read(topic: str, settings: Dict[str, Any]) -> List[ConsumerRecord]:
    # A consumer that names a missing topic makes a broker create it, so the list of all
    # topics is asked for first
    async with _consumer(**settings) as looking:
        if topic not in await looking.topics():
            raise _Refused(
                f"there is no topic {topic}, or these credentials cannot see it"
            )
    async with _consumer(topic, **settings) as consumer:
        partitions = [
            TopicPartition(topic, number)
            for number in sorted(consumer.partitions_for_topic(topic) or ())
        ]
        oldest = await consumer.beginning_offsets(partitions)
        newest = await consumer.end_offsets(partitions)
        waiting = {each for each in partitions if newest[each] > oldest[each]}
        if not waiting:
            raise _Refused(f"topic {topic} has no messages")
        found: Dict[TopicPartition, List[ConsumerRecord]] = {
            each: [] for each in partitions
        }
        loop = asyncio.get_running_loop()
        moved = loop.time()
        while waiting:
            batches = await consumer.getmany(timeout_ms=500)
            for each, records in batches.items():
                found[each] += [one for one in records if one.offset < newest[each]]
            read = {
                each
                for each in waiting
                if await consumer.position(each) >= newest[each]
            }
            if read:
                # A busy topic goes on, and what comes now is not part of the log
                consumer.pause(*read)
                waiting -= read
            if read or any(each in waiting for each in batches):
                moved = loop.time()
            elif loop.time() - moved > STALLED:
                raise _Refused(
                    f"topic {topic} sent nothing for {STALLED:g} s before its newest "
                    "message"
                )
    return list(heapq.merge(*found.values(), key=lambda one: one.timestamp))
