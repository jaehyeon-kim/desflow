"""Records a second of one shop with each sink: SimPy with the sink's own client, and desflow.

`python benchmarks/sinks.py <sink>...` measures the shop of Speed Figures, a page of the
docs, in its Low-level, Builder and YAML form, and a program that makes the same records
with SimPy alone and sends them with the same Python client. Names joined with `+`, such
as `kafka+parquet`, are several sinks of one run. Without a name it measures every row of
the page. `none` counts the records and keeps none. `--rounds <number>` sets how often
each form runs. `--stats <level>` turns on a level of the built-in statistics, which the
SimPy program does not have.

`odctl up kafka-lite postgres valkey` starts the services. Others are read from
KAFKA_BOOTSTRAP_SERVERS, SCHEMA_REGISTRY_URL, POSTGRES_URL and REDIS_URL. Use ones for tests: it writes to
topics, tables and streams called `speed_plain` and `speed_desflow`, and empties what an
earlier run left in them. The Avro schema is in Karapace, the registry of `kafka-lite`. The
HTTP and OpenTelemetry sinks send to a small server that the script starts itself. The files
that it writes are removed at the end.

Each form runs for a short and for a long time. The speed is the difference in records
divided by the difference in seconds, so the start and the end of a run do not count.
"""

import argparse
import asyncio
import atexit
import contextlib
import functools
import gc
import io
import itertools
import json
import logging
import multiprocessing
import os
import queue
import random
import sys
import tempfile
import threading
import time
import urllib.request
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, AsyncIterator, Callable, Dict, Iterator, List, Optional, Tuple

import numpy as np
import orjson
import simpy

import desflow
from desflow import load_context

SNIPPETS = Path(__file__).resolve().parents[1] / "docs" / "snippets"
FORMS = {
    "Low-level": SNIPPETS / "guides" / "performance_shop_low_level.py",
    "Builder": SNIPPETS / "guides" / "performance_shop_builder.py",
    "YAML": SNIPPETS / "yaml" / "performance_shop.yaml",
}
# With statistics, a low-level model reports its tasks, which the other forms do alone
REPORTED = {
    "Low-level": SNIPPETS / "guides" / "performance_shop_statistics_low_level.py"
}
PLAIN = "SimPy + client"
KAFKA = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:9092")
POSTGRES = os.environ.get(
    "POSTGRES_URL", "postgresql://user:password@127.0.0.1:5432/odctl"
)
REDIS = os.environ.get("REDIS_URL", "redis://user:password@127.0.0.1:6379/0")
REGISTRY = os.environ.get("SCHEMA_REGISTRY_URL", "http://127.0.0.1:8081")
PORT = 18_099
# Simulated seconds, with one order in each. In shorter runs the last file or commit of a
# sink, which differs in size from run to run, changes the result
SHORT, LONG = 48_000, 192_000
# Those of a run with a sink: long enough for the speed that a run keeps. From 48,000 to
# 192,000 seconds, a run with Kafka looks faster than it stays. Without a sink the speed does
# not depend on the length, and `otlp` is slow enough for the lengths above
SHORT_STEADY, LONG_STEADY = 192_000, 768_000
# A request for each record takes a hundred times as long
SHORT_SINGLE, LONG_SINGLE = 500, 2_000
ROUNDS = 5
START = datetime(2026, 1, 1, 9, tzinfo=timezone.utc)
ROWS_OF_A_FILE = 50_000
RECORD = ("sim_ts", "timestamp", "key", "task", "instance")
COLUMNS = {
    "sim_ts": "double precision",
    "event_id": "text",
    "task": "text",
    "instance": "bigint",
    "service": "text",
    "status": "text",
    "event_type": "text",
    "weight": "double precision",
    "amount": "double precision",
}


def _field(name: str, kind: str) -> Dict[str, Any]:
    return {"name": name, "type": ["null", kind], "default": None}


# The Avro schema of a record, which both programs use
AVRO = {
    "type": "record",
    "name": "Order",
    "fields": [
        {"name": "sim_ts", "type": "double"},
        {"name": "timestamp", "type": "string"},
        {"name": "key", "type": "string"},
        _field("task", "string"),
        _field("instance", "long"),
        {
            "name": "value",
            "type": {
                "type": "record",
                "name": "Value",
                "fields": [
                    *[_field(name, "string") for name in ("path_id", "sim_id")],
                    *[_field(name, "string") for name in list(COLUMNS)[4:7]],
                    *[_field(name, "double") for name in list(COLUMNS)[7:]],
                ],
            },
        },
    ],
}


def _json_schema(fields: List[Dict[str, Any]]) -> Dict[str, Any]:
    """The JSON Schema of the fields of an Avro record."""
    names = {"double": "number", "long": "integer"}
    found: Dict[str, Any] = {}
    for field in fields:
        kind = field["type"]
        if isinstance(kind, dict):
            found[field["name"]] = _json_schema(kind["fields"])
        elif isinstance(kind, list):
            found[field["name"]] = {"type": ["null", names.get(kind[1], kind[1])]}
        else:
            found[field["name"]] = {"type": names.get(kind, kind)}
    needed = [field["name"] for field in fields if "default" not in field]
    return {"type": "object", "properties": found, "required": needed}


def _protobuf_file(folder: str) -> str:
    """Writes the Protobuf schema of a record, as `protoc` does, and gives its path."""
    from google.protobuf import descriptor_pb2

    files = descriptor_pb2.FileDescriptorSet()
    file = files.file.add(name="order.proto", package="speed", syntax="proto3")
    order, value = (
        file.message_type.add(name="Order"),
        file.message_type.add(name="Value"),
    )
    kinds = {"double": 1, "long": 3, "string": 9}  # the numbers of protoc
    for message, fields in (
        (order, AVRO["fields"]),
        (value, AVRO["fields"][-1]["type"]["fields"]),  # type: ignore[index]
    ):
        for number, field in enumerate(fields, 1):  # type: ignore[arg-type]
            kind = field["type"]
            one = message.field.add(name=field["name"], number=number, label=1)
            if isinstance(kind, dict):
                one.type, one.type_name = 11, ".speed.Value"
            else:
                one.type = kinds[kind[1] if isinstance(kind, list) else kind]
    path = Path(folder) / "order.desc"
    path.write_bytes(files.SerializeToString())
    return str(path)


@functools.cache
def _files() -> tempfile.TemporaryDirectory:
    """The folder of all files that the script writes, removed at its end."""
    folder = tempfile.TemporaryDirectory(prefix="desflow-speed-")
    atexit.register(folder.cleanup)
    return folder


def new_folder() -> str:
    """An empty folder for one run."""
    return tempfile.mkdtemp(dir=_files().name)


# SimPy with the client of each sink. Each writes in the same way as the sink of desflow,
# so the difference that is left is the simulation


async def batches(
    records: "queue.Queue[Any]", most: int = 0
) -> AsyncIterator[List[Dict[str, Any]]]:
    """The batches of a queue until it gives None. Those that wait are joined until they
    have `most` records."""
    batch: Any = []
    while batch is not None:
        try:
            batch = records.get_nowait()
        except queue.Empty:
            await asyncio.sleep(0.001)
            continue
        joined = batch
        while joined and len(joined) < most and not records.empty():
            batch = records.get_nowait()
            if batch is None:
                break
            joined = joined + batch
        if joined:
            yield joined


async def to_none(records: Any) -> None:
    async for _ in batches(records):
        pass


async def to_kafka(records: Any, avro: bool = False) -> None:
    from aiokafka.admin import AIOKafkaAdminClient, NewTopic
    from aiokafka.errors import TopicAlreadyExistsError

    admin = AIOKafkaAdminClient(bootstrap_servers=KAFKA)
    await admin.start()
    await admin.delete_topics(["speed_plain"])
    while True:
        made = await admin.create_topics([NewTopic("speed_plain", 1, 1)])
        code = made.topic_errors[0][1]
        if code != TopicAlreadyExistsError.errno:
            break
        await asyncio.sleep(0.05)  # the broker deletes the old one in the background
    await admin.close()
    if code:
        raise RuntimeError(f"Kafka did not make speed_plain, error {code}")
    # The producer has a process of its own, so the model does not wait for it
    context = multiprocessing.get_context("spawn")
    receiver, sender = context.Pipe(duplex=False)
    process = context.Process(target=kafka_process, args=(receiver, avro), daemon=True)
    process.start()
    receiver.close()
    async for batch in batches(records, 20_000):
        await asyncio.to_thread(sender.send, batch)
    await asyncio.to_thread(sender.send, None)
    await asyncio.to_thread(process.join)
    if process.exitcode:
        raise RuntimeError(f"the Kafka process ended with {process.exitcode}")


def kafka_process(receiver: Any, avro: bool) -> None:
    """Sends the batches of a pipe to Kafka until it gives None."""

    async def received() -> AsyncIterator[List[Dict[str, Any]]]:
        while True:
            if not receiver.poll():
                await asyncio.sleep(0.001)
                continue
            batch = receiver.recv()
            if batch is None:
                return
            yield batch

    asyncio.run(send_to_kafka(received(), avro_encoder() if avro else orjson.dumps))


def avro_encoder() -> Callable[[Any], bytes]:
    """Registers the schema and encodes a record as Avro, with the id of it in front."""
    import fastavro

    asked = urllib.request.Request(
        f"{REGISTRY}/subjects/speed_plain-value/versions",
        orjson.dumps({"schema": json.dumps(AVRO)}),
        {"Content-Type": "application/vnd.schemaregistry.v1+json"},
    )
    with urllib.request.urlopen(asked, timeout=30) as reply:
        start = b"\0" + orjson.loads(reply.read())["id"].to_bytes(4, "big")
    schema = fastavro.parse_schema(AVRO)

    def encode(record: Dict[str, Any]) -> bytes:
        out = io.BytesIO()
        out.write(start)
        fastavro.schemaless_writer(out, schema, record)
        return out.getvalue()

    return encode


async def send_to_kafka(
    found: AsyncIterator[List[Dict[str, Any]]], encode: Callable[[Any], bytes]
) -> None:
    """Gives the producer whole message batches, which takes much less time than a call
    of `send` for each record."""
    from aiokafka import AIOKafkaProducer

    # aiokafka compresses at level 9 of lz4 and has no setting for it. The Kafka sink uses
    # level 3, so this program does too
    desflow.KafkaEgress(KAFKA).alone_in_process()
    producer = AIOKafkaProducer(
        bootstrap_servers=KAFKA,
        linger_ms=10,
        compression_type="lz4",
        max_batch_size=131_072,
    )
    await producer.start()
    messages, sent = producer.create_batch(), []
    async for batch in found:
        for record in batch:
            message = {"key": record["key"].encode(), "value": encode(record)}
            if messages.append(timestamp=None, **message) is None:  # it is full
                sent.append(
                    await producer.send_batch(messages, "speed_plain", partition=0)
                )
                messages = producer.create_batch()
                messages.append(timestamp=None, **message)
    if messages.record_count():
        sent.append(await producer.send_batch(messages, "speed_plain", partition=0))
    await asyncio.gather(*sent)
    await producer.stop()


async def to_postgres(records: Any) -> None:
    import asyncpg

    names = ", ".join(f"{name} {kind}" for name, kind in COLUMNS.items())
    connection = await asyncpg.connect(POSTGRES)
    await connection.execute("DROP TABLE IF EXISTS speed_plain")
    await connection.execute(f"CREATE TABLE speed_plain ({names})")
    async for batch in batches(records, 40_000):
        rows = []
        for record in batch:
            value = record["value"].get
            rows.append(
                (record["sim_ts"], record["key"], record["task"], record["instance"])
                + (value("service"), value("status"), value("event_type"))
                + (value("weight"), value("amount"))
            )
        await connection.copy_records_to_table("speed_plain", records=rows)
    await connection.close()


# Adds each line of its argument to a stream. One command for many records takes redis-py
# much less time than a command for each
ADD_LINES = r"""
local from = 1
while from <= #ARGV[1] do
  local to = string.find(ARGV[1], '\n', from, true) or #ARGV[1] + 1
  redis.call('XADD', KEYS[1], '*', 'payload', string.sub(ARGV[1], from, to - 1))
  from = to + 1
end
"""


async def to_redis(records: Any) -> None:
    import redis.asyncio

    client = redis.asyncio.from_url(REDIS)
    async for batch in batches(records, 20_000):
        pipe = client.pipeline(transaction=False)
        for first in range(0, len(batch), 500):
            part = batch[first : first + 500]
            lines = b"\n".join([orjson.dumps(record) for record in part])
            pipe.eval(ADD_LINES, 1, "speed_plain", lines)
        await pipe.execute()
    await client.delete("speed_plain")
    await client.aclose()


async def to_http(records: Any) -> None:
    import httpx

    async with httpx.AsyncClient() as client:
        async for batch in batches(records):
            answer = await client.post(
                f"http://127.0.0.1:{PORT}/",
                content=orjson.dumps(batch),
                headers={"content-type": "application/json"},
            )
            answer.raise_for_status()


async def to_http_single(records: Any) -> None:
    """A request for each record, 8 at a time, as the sink of desflow sends them."""
    import httpx

    async with httpx.AsyncClient(limits=httpx.Limits(max_connections=8)) as client:

        async def send(waiting: Any) -> None:
            for record in waiting:
                answer = await client.post(
                    f"http://127.0.0.1:{PORT}/",
                    content=orjson.dumps(record),
                    headers={"content-type": "application/json"},
                )
                answer.raise_for_status()

        async for batch in batches(records):
            waiting = iter(batch)
            await asyncio.gather(*(send(waiting) for _ in range(8)))


async def to_console(records: Any) -> None:
    async for batch in batches(records):
        for record in batch:
            print(orjson.dumps(record).decode())


def flat(record: Dict[str, Any]) -> Dict[str, Any]:
    """One row of a file: the fields of the record and those of its value."""
    return {**{name: record[name] for name in RECORD}, **record["value"]}


def table_of(rows: List[Dict[str, Any]]) -> Any:
    import pyarrow as pa

    kinds = {"instance": pa.int64()}
    kinds |= {name: pa.float64() for name in ("sim_ts", "weight", "amount")}
    names = [*RECORD, "path_id", "sim_id", *list(COLUMNS)[4:]]
    schema = pa.schema([(name, kinds.get(name, pa.string())) for name in names])
    return pa.Table.from_pylist([flat(row) for row in rows], schema=schema)


async def to_jsonl(records: Any) -> None:
    folder = new_folder()
    async for batch in batches(records):
        lines = [
            orjson.dumps(flat(record), option=orjson.OPT_APPEND_NEWLINE)
            for record in batch
        ]
        Path(folder, f"{uuid.uuid4().hex}.jsonl").write_bytes(b"".join(lines))


async def tables(records: Any, most: int = ROWS_OF_A_FILE) -> AsyncIterator[Any]:
    """Tables of `ROWS_OF_A_FILE` records, or of up to `most` when more wait."""
    held: List[Dict[str, Any]] = []
    async for batch in batches(records):
        held += batch
        if len(held) >= most or (len(held) >= ROWS_OF_A_FILE and records.empty()):
            yield table_of(held)
            held = []
    if held:
        yield table_of(held)


async def to_parquet(records: Any) -> None:
    import pyarrow.parquet as pq

    folder = new_folder()
    async for table in tables(records):
        pq.write_table(table, f"{folder}/{uuid.uuid4().hex}.parquet")


async def to_iceberg(records: Any) -> None:
    catalog, made = local_catalog(), None
    catalog.create_namespace("sim")
    async for table in tables(records, 100_000):
        made = made or catalog.create_table("sim.orders", schema=table.schema)
        made.append(table)


def local_catalog() -> Any:
    from pyiceberg.catalog.sql import SqlCatalog

    folder = new_folder()
    return SqlCatalog(
        "speed", uri=f"sqlite:///{folder}/c.db", warehouse=f"file://{folder}"
    )


CLIENTS: Dict[str, Callable[[Any], Any]] = {
    "kafka": to_kafka,
    "kafka-avro": functools.partial(to_kafka, avro=True),
    "postgres": to_postgres,
    "redis": to_redis,
    "http": to_http,
    "http-single": to_http_single,
    "iceberg": to_iceberg,
    "parquet": to_parquet,
    "jsonl": to_jsonl,
    "console": to_console,
    "none": to_none,
}
# The sinks that only desflow is measured with: a low-level model has no traces for
# OpenTelemetry, and the two formats are there to be compared with `kafka-avro`
ALONE = ("otlp", "kafka-protobuf", "kafka-json-schema")
# The rows of the table with the other sinks. `kafka` and `kafka-avro` stand in the table of
# Kafka, with the programs of `kafka_clients.py` and `split.py`
ROWS = (
    *(name for name in CLIENTS if name not in ("kafka", "kafka-avro")),
    "kafka-protobuf",
    "kafka-json-schema",
    "otlp",
    "kafka+postgres",
    "kafka+parquet",
    "postgres+redis+jsonl",
    "kafka+postgres+redis+http+parquet",
)


async def to_all(names: List[str], records: Any) -> None:
    """Gives every batch to the client of each name."""
    waiting: List[Any] = [queue.Queue() for _ in names]
    clients = [
        asyncio.ensure_future(CLIENTS[name](given))  # type: ignore[arg-type]
        for name, given in zip(names, waiting)
    ]
    async for batch in batches(records):
        for given in waiting:
            given.put(batch)
        while max(given.qsize() for given in waiting) > 2_000:
            await asyncio.sleep(0.001)
            for client in clients:
                if client.done():
                    client.result()  # it failed, and would never take the rest
    for given in waiting:
        given.put(None)
    await asyncio.gather(*clients)


def empty_redis() -> None:
    """Removes the records of the runs before, so that its memory holds those of
    one run."""
    import redis

    with redis.from_url(REDIS) as client:
        client.delete("speed_plain", "speed_desflow")


def run_plain(name: str, until: float) -> Tuple[float, int]:
    """The shop in SimPy alone, with a thread that sends its records: the seconds it
    took, and the number of records."""
    if "redis" in name:
        empty_redis()
    env = simpy.Environment()
    records: "queue.Queue[Any]" = queue.Queue(2_000)  # as in desflow
    gap, amounts, weights, packing, shipping = (
        np.random.default_rng(seed) for seed in range(5)
    )
    packers, shippers = simpy.Resource(env, 4), simpy.Resource(env, 3)
    ships, leaves = itertools.count(), itertools.count()
    pack_fields = {
        "path_id": "Shop.service.packing",
        "sim_id": "Shop",
        "service": "packing",
    }
    ship_fields = {
        "path_id": "Shop.service.shipping",
        "sim_id": "Shop",
        "service": "shipping",
    }
    batch: List[Dict[str, Any]] = []
    made = 0
    failed: List[Any] = []

    def hand_over(batch: Any) -> None:
        """Waits for a place in the queue as long as the client is at work."""
        while not failed:
            try:
                return records.put(batch, timeout=1)
            except queue.Full:
                continue
        raise RuntimeError(f"the client of {name} failed") from failed[0]

    def publish(key: str, value: Dict[str, Any], task: str, instance: int) -> None:
        nonlocal batch, made
        now = env.now
        at = START + timedelta(seconds=now)
        batch.append(
            {
                "stream_type": "event",
                "sim_ts": now,
                "timestamp": at.isoformat(timespec="milliseconds"),
                "key": key,
                "task": task,
                "instance": instance,
                "value": value,
            }
        )
        made += 1
        if len(batch) == 500:
            hand_over(batch)
            batch = []

    def order(number: int, amount: float) -> Any:
        key = f"orders-{number + 1}"
        publish(key, {**pack_fields, "status": "queued"}, "pack", number)
        with packers.request() as request:
            yield request
            publish(key, {**pack_fields, "status": "started"}, "pack", number)
            yield env.timeout(packing.exponential(1 / 0.33))
            weight = 1 + 4 * weights.random()
            publish(key, {"event_type": "packed", "weight": weight}, "pack", number)
        if amount <= 20:
            publish(key, {"event_type": "collected"}, "leave", next(leaves))
            return
        ship = next(ships)
        publish(key, {**ship_fields, "status": "queued"}, "ship", ship)
        with shippers.request() as request:
            yield request
            publish(key, {**ship_fields, "status": "started"}, "ship", ship)
            yield env.timeout(shipping.exponential(2))
            publish(key, {"event_type": "shipped", "amount": amount}, "ship", ship)

    def orders() -> Any:
        for number in itertools.count():
            yield env.timeout(gap.exponential(1))
            env.process(order(number, 5 + 195 * amounts.random()))

    def send() -> None:
        try:
            names = name.split("+")
            client = CLIENTS[name] if len(names) == 1 else None
            asyncio.run(client(records) if client else to_all(names, records))  # type: ignore[arg-type]
        except BaseException as error:
            failed.append(error)
            raise

    # A run of desflow without a clock gives its sinks their turn as often
    before = sys.getswitchinterval()
    sys.setswitchinterval(0.0005)
    try:
        started = time.perf_counter()
        sender = threading.Thread(target=send, daemon=True)
        sender.start()
        env.process(orders())
        env.run(until=until)
        hand_over(batch)
        hand_over(None)
        sender.join()
        seconds = time.perf_counter() - started
    finally:
        sys.setswitchinterval(before)
    if failed:
        raise RuntimeError(f"the client of {name} failed") from failed[0]
    return seconds, made


# desflow


class Count:
    """An egress that counts the records it receives and keeps none."""

    def __init__(self) -> None:
        self.records = 0

    async def run(self, egress_queue: Any) -> None:
        try:
            while True:
                try:
                    self.records += len(egress_queue.get_nowait())
                except queue.Empty:
                    await asyncio.sleep(0.001)
        except asyncio.CancelledError:
            pass


def sink(name: str) -> Tuple[Any, Dict[str, Any]]:
    """A new sink, and how it is added to the model."""
    folder = new_folder()
    if name == "none":
        return Count(), {}
    if name in ("kafka", "kafka-avro", "kafka-protobuf", "kafka-json-schema"):
        more: Dict[str, Any] = {}
        # A subject of the registry keeps to one format, so these have topics of their own
        topic = "speed_desflow"
        if name in ALONE:
            topic += name[len("kafka") :].replace("-", "_")
        if name == "kafka-protobuf":
            more["serializer"] = {
                "type": "confluent_protobuf",
                "registry_url": REGISTRY,
                "descriptor_file": _protobuf_file(folder),
                "message": "speed.Order",
            }
        if name == "kafka-json-schema":
            more["serializer"] = {
                "type": "confluent_json_schema",
                "registry_url": REGISTRY,
                "schema": json.dumps(_json_schema(AVRO["fields"])),  # type: ignore[arg-type]
            }
        if name == "kafka-avro":
            more["serializer"] = {
                "type": "confluent_avro",
                "registry_url": REGISTRY,
                "schema": json.dumps(AVRO),
            }
        return desflow.KafkaEgress(
            KAFKA,
            event_topic=topic,
            topics={topic: {}},
            topic_policy="drop_and_create",
            **more,
        ), {}
    if name == "postgres":
        return desflow.PostgresEgress(
            POSTGRES,
            tables={"speed_desflow": {"columns": COLUMNS}},
            table_policy="drop_and_create",
        ), {}
    if name == "redis":
        empty_redis()
        return desflow.RedisEgress(REDIS, stream_name="speed_desflow"), {}
    if name in ("http", "http-single"):
        url = f"http://127.0.0.1:{PORT}/"
        return desflow.HttpEgress(url, batch=name == "http"), {}
    if name == "otlp":
        return desflow.OtlpEgress(f"http://127.0.0.1:{PORT}"), {}
    if name == "console":
        return desflow.ConsoleEgress(format="json"), {}
    if name == "jsonl":
        return desflow.JsonlStorageEgress(default_path=folder), {}
    if name == "parquet":
        path = f"{folder}/records.parquet"
        target = desflow.ParquetStorageEgress(default_path=path)
        return target, {"batch_size": ROWS_OF_A_FILE}
    if name == "iceberg":
        return desflow.IcebergStorageEgress(
            catalog=local_catalog(), default_table="sim.orders"
        ), {"batch_size": ROWS_OF_A_FILE}
    raise SystemExit(
        f"no sink is called {name!r}; use one of {', '.join((*CLIENTS, *ALONE))}"
    )


def run_desflow(form: str, name: str, until: float, stats: str = "none") -> float:
    """One form of the shop with its sinks: the seconds until each had it all."""
    # An OpenTelemetry sink sends the tasks that a model reports
    reported = stats != "none" or "otlp" in name
    model = {**FORMS, **(REPORTED if reported else {})}[form]
    app = load_context(model.parent, model.name)
    app.with_stats(stats)
    for one in name.split("+"):
        target, settings = sink(one)
        app.add_egress(target, **settings)
    started = time.perf_counter()
    app.run(until=until)
    seconds = time.perf_counter() - started
    if any(app.env.lost_records.values()):
        raise RuntimeError(f"a sink lost records: {app.env.lost_records}")
    return seconds


# The measure


def measure(
    name: str,
    stats: str = "none",
    short: float = SHORT,
    long: float = LONG,
    rounds: int = ROUNDS,
    kept: Optional[Dict[Tuple[str, str, int], List[float]]] = None,
) -> Dict[str, float]:
    """The records a second of each form with one sink, or with several joined with `+`.
    The forms take turns in a random order, and the least time of each counts, because
    whatever else the computer does can only add time. `kept` gets the seconds of every
    round, by sink, form and number of records."""
    if "http-single" in name.split("+") and long == LONG:
        short, long = SHORT_SINGLE, LONG_SINGLE
    elif name not in ("none", "otlp") and long == LONG:
        short, long = SHORT_STEADY, LONG_STEADY
    # The traces of the entities come from the builder and YAML alone: a low-level model
    # has no entities, so its sink sends metrics only, which is other work
    traces = "otlp" in name.split("+")
    forms = ("Builder", "YAML") if traces else (PLAIN, *FORMS)
    if not traces and set(name.split("+")) & set(ALONE):
        forms = tuple(FORMS)
    took: Dict[Tuple[str, float], List[float]] = {}
    made = {until: run_plain("none", until)[1] for until in (short, long)}
    for _ in range(rounds):
        runs = [(form, until) for form in forms for until in (short, long)]
        random.shuffle(runs)
        for form, until in runs:
            gc.collect()
            gc.freeze()  # the objects of the script are not looked at in the run
            with _quiet(name):
                if form == PLAIN:
                    seconds, _ = run_plain(name, until)
                else:
                    seconds = run_desflow(form, name, until, stats)
            gc.unfreeze()
            took.setdefault((form, until), []).append(seconds)
    if kept is not None:
        for (form, until), times in took.items():
            kept[name, form, made[until]] = times
    return {
        form: (made[long] - made[short])
        / (min(took[form, long]) - min(took[form, short]))
        for form in forms
    }


@contextlib.contextmanager
def _quiet(name: str) -> Iterator[None]:
    """Sends what a console sink prints to the null device."""
    if "console" not in name.split("+"):
        yield
        return
    with open(os.devnull, "w") as nothing, contextlib.redirect_stdout(nothing):
        yield


async def answer(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
    """Answers 200 to every request of a connection."""
    try:
        while True:
            head = await reader.readuntil(b"\r\n\r\n")
            size = 0
            for line in head.lower().split(b"\r\n"):
                if line.startswith(b"content-length:"):
                    size = int(line.split(b":")[1])
            await reader.readexactly(size)
            writer.write(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n")
    except (asyncio.IncompleteReadError, ConnectionError):
        writer.close()


def serve(ready: Any) -> None:
    async def forever() -> None:
        server = await asyncio.start_server(answer, "127.0.0.1", PORT, limit=2**24)
        ready.set()
        await server.serve_forever()

    asyncio.run(forever())


def start_receiver() -> None:
    """Starts the receiver of the HTTP sinks in a process of its own."""
    spawn = multiprocessing.get_context("spawn")
    ready = spawn.Event()
    spawn.Process(target=serve, args=(ready,), daemon=True).start()
    if not ready.wait(30):
        raise SystemExit(f"the HTTP server did not start on port {PORT}")


def main() -> None:
    parser = argparse.ArgumentParser(description="Records a second with each sink.")
    parser.add_argument("sinks", nargs="*", help=f"any of: {', '.join(ROWS)}")
    parser.add_argument("--rounds", type=int, default=ROUNDS, help="runs of each form")
    parser.add_argument("--stats", default="none", help="a level of the statistics")
    given = parser.parse_args()
    logging.disable(logging.WARNING)
    for name in given.sinks:
        for one in name.split("+"):
            if one not in (*CLIENTS, *ALONE):
                sink(one)  # which says the names there are
        if {"kafka", "kafka-avro"} <= set(name.split("+")):
            raise SystemExit(f"{name}: kafka and kafka-avro write to the same topic")
    rows = given.sinks or ROWS
    if {"http", "http-single", "otlp"} & set("+".join(rows).split("+")):
        start_receiver()
    print("| Sink | " + " | ".join((PLAIN, *FORMS)) + " |")
    print("|---" * (len(FORMS) + 2) + "|")
    kept: Dict[Tuple[str, str, int], List[float]] = {}
    for name in rows:
        speeds = measure(name, given.stats, rounds=given.rounds, kept=kept)
        cells = [
            f"{speeds[form]:,.0f}" if form in speeds else "-"
            for form in (PLAIN, *FORMS)
        ]
        print(f"| {name} | {' | '.join(cells)} |", flush=True)
    print("\nSeconds of each round, by the number of records:\n")
    for (name, form, count), times in kept.items():
        rounds = " ".join(f"{seconds:.3f}" for seconds in times)
        print(f"- {name}, {form}, {count:,}: {rounds}")


if __name__ == "__main__":
    main()
