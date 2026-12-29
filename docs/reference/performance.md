# Performance

This page has the speed of desflow with each sink, the cost of the statistics, and the limits of one run. [Tune Performance](../generate-and-send-data/size-and-speed/tune-performance.md) shows how to make a run faster.

---

## Speed with Each Sink

Records a second that the model makes and the sink writes, without the start and the end of the run:

| Sink | SimPy + client | Low-level | Builder | YAML |
|---|---|---|---|---|
| Kafka, JSON | 148,000 | 231,000 | 284,000 | 241,000 |
| Kafka, Avro with a schema registry | 99,000 | 95,000 | 92,000 | 93,000 |
| PostgreSQL | 210,000 | 272,000 | 268,000 | 265,000 |
| Redis | 130,000 | 369,000 | 333,000 | 339,000 |
| HTTP, a batch in each request | 295,000 | 297,000 | 284,000 | 290,000 |
| HTTP, a request for each record | 2,800 | 3,400 | 3,500 | 3,600 |
| Iceberg | 308,000 | 346,000 | 287,000 | 289,000 |
| Parquet files | 373,000 | 358,000 | 339,000 | 339,000 |
| JSONL files | 384,000 | 378,000 | 338,000 | 350,000 |
| Console, JSON lines | 429,000 | 382,000 | 341,000 | 346,000 |
| None: the records are counted | 483,000 | 455,000 | 417,000 | 428,000 |

- **Model:** a shop that packs each order and ships most of them. It has two queues, a value drawn for each order, a route that depends on it, and up to six records for each order. [Full Files](#full-files) has the three forms.
- **SimPy + client:** the same shop in SimPy alone, which builds the same records and sends them in a thread with the usual Python client, such as `aiokafka` for Kafka and `asyncpg` for PostgreSQL.
- **Settings:** [`factor: 0`](../build-a-model/time-and-run-control/index.md) and no statistics.
- **Rounds:** each figure comes from the fastest of eight rounds, because other programs on the computer can only slow a run down. A typical round of the first table was 1 to 15 percent slower.
- **Computer:** an Apple M5 Pro with Python 3.12. The services run in Docker on the same computer. A service on the network, or a topic with more replicas, gives other figures.

The Builder and YAML forms keep an object for each order, with its attributes and its place in the model. A Low-level model has no such object, so it is a little faster.

An [OpenTelemetry sink](../generate-and-send-data/write-records-out/http-and-opentelemetry.md) gets a trace of each order from the Builder and YAML forms, and only the statistics from a Low-level model. With the traces, a run makes 42,000 to 46,000 records a second. Each step of an order is then a span of its own, which has to be made, encoded and sent.

A Kafka sink that gets many records sends them from [a second process](../generate-and-send-data/kafka/write-to-kafka.md#configure-the-sink), so the model does not wait for it. That is why desflow is faster than one SimPy program with Kafka.

A run can have several sinks, and each gets every record of the model:

| Sinks | SimPy + clients | Low-level | Builder | YAML |
|---|---|---|---|---|
| Kafka and PostgreSQL | 132,000 | 249,000 | 244,000 | 252,000 |
| Kafka and Parquet | 124,000 | 300,000 | 280,000 | 292,000 |
| PostgreSQL, Redis and JSONL | 109,000 | 174,000 | 175,000 | 174,000 |
| Kafka, PostgreSQL, Redis, HTTP and Parquet | 66,000 | 155,000 | 146,000 | 144,000 |

To measure your own computer, run `benchmarks/sinks.py` in a clone of the repository. It takes one or more of `kafka`, `postgres`, `redis`, `http`, `iceberg`, `parquet`, `jsonl` and `none`, and measures each alone:

```bash
git clone https://github.com/jaehyeon-kim/desflow
cd desflow
uv run --all-extras python benchmarks/sinks.py none parquet
```

---

## Cost of the Statistics

The same shop without a sink, in records a second for each [level of the statistics](../run-a-study/measure-one-run/built-in-statistics.md#choose-a-level):

| Level | Low-level | Builder | YAML |
|---|---|---|---|
| `none` | 455,000 | 417,000 | 428,000 |
| `minimal` | 384,000 | 338,000 | 345,000 |
| `basic` | 279,000 | 251,000 | 260,000 |
| `typical` | 269,000 | 245,000 | 247,000 |
| `all` | 214,000 | 178,000 | 177,000 |

The records counted are the events of the shop. Each level also publishes its readings every 10 seconds of simulation time. An `interval` of 60 seconds takes about a third off the cost of a level. The statistics take no more memory in a longer run, except with `all`, which keeps every wait and service time.

A Low-level model [reports its tasks](../run-a-study/measure-one-run/built-in-statistics.md#choose-a-level) to the statistics itself. The one measured here does, so all three forms publish the same readings.

---

## Limits of One Run

| Limit | What it is | More |
|---|---|---|
| Processor | a run uses one core, and more cores do not make it faster. Several runs at the same time use several cores | [Split a Large Job](../generate-and-send-data/size-and-speed/long-and-large-runs.md#split-a-large-job) |
| Memory | up to about 1 GB, when the sink is slower than the model | [Choose a Setup](../server/index.md#choose-a-setup) |
| Real time | a run that falls behind the clock stops, unless you allow it to be late | [Strict Pacing](../run-live/speed-and-pacing.md#strict-pacing) |
| A sink that breaks | what is lost, and what arrives twice | [Delivery Guarantees](../generate-and-send-data/write-records-out/choose-a-sink.md#delivery-guarantees) |

---

## Full Files

??? example "Speed with Each Sink"

    === "YAML"

        ```yaml title="docs/snippets/yaml/performance_shop.yaml"
        # The Performance page: a shop that packs each order and ships those above 20. Each
        # order makes up to six records, two of them with a generated or a carried value.
        simulation:
          sim_id: Shop
          factor: 0  # no wall clock to wait for
          random_seed: 42

        resources:
          packers: {current_cap: 4, max_cap: 9}
          shippers: {current_cap: 3, max_cap: 9}

        services:
          packing: {dist: exponential, rate: 0.33}
          shipping: {dist: exponential, rate: 0.5}

        arrivals:
          orders:
            dist: exponential
            rate: 1
            attributes:
              amount: {gen: uniform, low: 5, high: 200}
            spawn: pack

        tasks:
          pack:
            service: packing
            resource: packers
            payload:
              event_type: packed
              weight: {gen: uniform, low: 1, high: 5}
            next:
              when:
                - {condition: attr.amount > 20, task: ship}
              default: leave
          ship:
            service: shipping
            resource: shippers
            payload:
              event_type: shipped
              amount: {gen: attr, name: amount}
          leave:
            payload: {event_type: collected}

        stats: none

        run: {until: 1 h}
        ```

    === "Builder"

        ```python title="docs/snippets/guides/performance_shop_builder.py"
        """The Performance page, builder API: a shop that packs each order and ships those above
        20. Each order makes up to six records.
        """

        from desflow import SimulationContext
        from desflow.values import Template, generator

        app = SimulationContext("Shop", factor=0, random_seed=42).with_stats("none")
        app.add_resource("packers", current_cap=4, max_cap=9)
        app.add_resource("shippers", current_cap=3, max_cap=9)
        app.add_service("packing", dist="exponential", rate=0.33)
        app.add_service("shipping", dist="exponential", rate=0.5)
        app.add_arrival(
            "orders",
            dist="exponential",
            rate=1,
            attributes={"amount": generator({"gen": "uniform", "low": 5, "high": 200})},
            spawn="pack",
        )

        PACKED = Template(
            {"event_type": "packed", "weight": {"gen": "uniform", "low": 1, "high": 5}},
            name="tasks.pack",
        )


        def after_packing(entity):
            return "ship" if entity.attributes["amount"] > 20 else "leave"


        @app.task(resource_id="packers", service_id="packing", next=after_packing)
        def pack(task_id):
            return PACKED


        @app.task(resource_id="shippers", service_id="shipping")
        def ship(task_id, entity):
            return {"event_type": "shipped", "amount": entity.attributes["amount"]}


        @app.task()
        def leave(task_id):
            return {"event_type": "collected"}


        if __name__ == "__main__":
            app.run(until=3600)
        ```

    === "Low-level"

        ```python title="docs/snippets/guides/performance_shop_low_level.py"
        """The Performance page, low-level API: a shop that packs each order and ships those above
        20. Each order makes up to six records.
        """

        import itertools

        from desflow import (
            CapacityConfig,
            DistributionConfig,
            DynamicResource,
            SimParameter,
            SimulationContext,
        )

        PARAMS = SimParameter(
            sim_id="Shop",
            arrival={"orders": DistributionConfig(dist="exponential", rate=1)},
            service={
                "packing": DistributionConfig(dist="exponential", rate=0.33),
                "shipping": DistributionConfig(dist="exponential", rate=0.5),
            },
            resources={
                "packers": CapacityConfig(current_cap=4, max_cap=9),
                "shippers": CapacityConfig(current_cap=3, max_cap=9),
            },
        )
        PACK = {"path_id": "Shop.service.packing", "sim_id": "Shop", "service": "packing"}
        SHIP = {"path_id": "Shop.service.shipping", "sim_id": "Shop", "service": "shipping"}


        def shop(env, sampler):
            env.registry.register_sim_parameter(PARAMS)
            config, publish = env.registry.get_config, env.publish_event
            packers = DynamicResource(env, "Shop", "packers")
            shippers = DynamicResource(env, "Shop", "shippers")
            # The random sequences the blueprint draws from
            amounts = sampler.generator("arrivals.orders.attributes.amount")
            weights = sampler.generator("tasks.pack.payload.weight")
            ships, leaves = itertools.count(), itertools.count()

            def order(number, amount):
                key = f"orders-{number + 1}"
                publish(key, {**PACK, "status": "queued"}, "pack", number)
                with packers.request() as unit:
                    yield unit
                    publish(key, {**PACK, "status": "started"}, "pack", number)
                    yield env.timeout(sampler.sample(config("Shop.service.packing")))
                    weight = 1 + 4 * weights.random()
                    publish(key, {"event_type": "packed", "weight": weight}, "pack", number)
                if amount <= 20:
                    publish(key, {"event_type": "collected"}, "leave", next(leaves))
                    return
                ship = next(ships)
                publish(key, {**SHIP, "status": "queued"}, "ship", ship)
                with shippers.request() as unit:
                    yield unit
                    publish(key, {**SHIP, "status": "started"}, "ship", ship)
                    yield env.timeout(sampler.sample(config("Shop.service.shipping")))
                    publish(key, {"event_type": "shipped", "amount": amount}, "ship", ship)

            def orders():
                for number in itertools.count():
                    yield env.timeout(sampler.sample(config("Shop.arrival.orders")))
                    env.process(order(number, 5 + 195 * amounts.random()))

            return [env.process(orders())]


        app = SimulationContext("Shop", factor=0, random_seed=42).add_low_level(shop)
        app.with_stats("none")

        if __name__ == "__main__":
            app.run(until=3600)
        ```

??? example "Cost of the Statistics"

    The YAML and Builder forms are those above, with another level. The Low-level form reports its tasks:

    ```python title="docs/snippets/guides/performance_shop_statistics_low_level.py"
    """The Performance page, low-level API with statistics: the shop of
    `performance_shop_low_level.py`, which also reports each step to `env.stats`. A blueprint
    and the builder API do this by themselves.
    """

    import itertools

    from desflow import (
        CapacityConfig,
        DistributionConfig,
        DynamicResource,
        SimParameter,
        SimulationContext,
    )

    PARAMS = SimParameter(
        sim_id="Shop",
        arrival={"orders": DistributionConfig(dist="exponential", rate=1)},
        service={
            "packing": DistributionConfig(dist="exponential", rate=0.33),
            "shipping": DistributionConfig(dist="exponential", rate=0.5),
        },
        resources={
            "packers": CapacityConfig(current_cap=4, max_cap=9),
            "shippers": CapacityConfig(current_cap=3, max_cap=9),
        },
    )
    PACK = {"path_id": "Shop.service.packing", "sim_id": "Shop", "service": "packing"}
    SHIP = {"path_id": "Shop.service.shipping", "sim_id": "Shop", "service": "shipping"}


    def shop(env, sampler):
        env.registry.register_sim_parameter(PARAMS)
        config, publish = env.registry.get_config, env.publish_event
        stats = env.stats
        packers = DynamicResource(env, "Shop", "packers")
        shippers = DynamicResource(env, "Shop", "shippers")
        # The random sequences the blueprint draws from
        amounts = sampler.generator("arrivals.orders.attributes.amount")
        weights = sampler.generator("tasks.pack.payload.weight")
        ships, leaves = itertools.count(), itertools.count()

        def order(number, amount):
            key = f"orders-{number + 1}"
            stats.flow_started("orders")
            publish(key, {**PACK, "status": "queued"}, "pack", number)
            stats.task_queued("pack", number)
            with packers.request() as unit:
                yield unit
                publish(key, {**PACK, "status": "started"}, "pack", number)
                stats.task_started("pack", number)
                yield env.timeout(sampler.sample(config("Shop.service.packing")))
                weight = 1 + 4 * weights.random()
                publish(key, {"event_type": "packed", "weight": weight}, "pack", number)
                stats.task_finished("pack", number)
            if amount <= 20:
                leave = next(leaves)
                publish(key, {"event_type": "collected"}, "leave", leave)
                stats.task_finished("leave", leave)
                stats.flow_finished("orders")
                return
            ship = next(ships)
            publish(key, {**SHIP, "status": "queued"}, "ship", ship)
            stats.task_queued("ship", ship)
            with shippers.request() as unit:
                yield unit
                publish(key, {**SHIP, "status": "started"}, "ship", ship)
                stats.task_started("ship", ship)
                yield env.timeout(sampler.sample(config("Shop.service.shipping")))
                publish(key, {"event_type": "shipped", "amount": amount}, "ship", ship)
                stats.task_finished("ship", ship)
            stats.flow_finished("orders")

        def orders():
            for number in itertools.count():
                yield env.timeout(sampler.sample(config("Shop.arrival.orders")))
                env.process(order(number, 5 + 195 * amounts.random()))

        return [env.process(orders())]


    app = SimulationContext("Shop", factor=0, random_seed=42).add_low_level(shop)
    app.with_stats("basic")

    if __name__ == "__main__":
        app.run(until=3600)
    ```

??? example "Measure Your Own Computer"

    ```python title="benchmarks/sinks.py"
    """Records a second of one shop with each sink: SimPy with the sink's own client, and desflow.

    `python benchmarks/sinks.py <sink>...` measures the shop of the Performance page of the
    docs in its Low-level, Builder and YAML form, and a program that makes the same records
    with SimPy alone and sends them with the same Python client. Without a name it measures
    every sink. `none` counts the records and keeps none. `--stats <level>` turns on a level
    of the built-in statistics, which the SimPy program does not have.

    The services are read from KAFKA_BOOTSTRAP_SERVERS, POSTGRES_URL and REDIS_URL. Use ones
    for tests: it writes to topics, tables and streams called `speed_plain` and
    `speed_desflow`, and empties what an earlier run left in them. The HTTP sink sends to a
    small server that the script starts itself. The files that it writes are removed at the
    end.

    Each form runs for a short and for a long time. The speed is the difference in records
    divided by the difference in seconds, so the start and the end of a run do not count.
    """

    import asyncio
    import atexit
    import functools
    import gc
    import itertools
    import logging
    import multiprocessing
    import os
    import queue
    import random
    import sys
    import tempfile
    import threading
    import time
    import uuid
    from datetime import datetime, timedelta, timezone
    from pathlib import Path
    from typing import Any, AsyncIterator, Dict, List, Tuple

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
        "POSTGRES_URL", "postgresql://user:password@127.0.0.1:5432/postgres"
    )
    REDIS = os.environ.get("REDIS_URL", "redis://127.0.0.1:6379/0")
    PORT = 18_099
    SHORT, LONG = 16_000, 48_000  # simulated seconds, with one order in each
    ROUNDS = 8
    START = datetime(2026, 1, 1, 9, tzinfo=timezone.utc)
    ROWS_OF_A_FILE = 50_000
    RECORD = ("sim_ts", "timestamp", "key", "task", "instance")
    COLUMNS = {
        "sim_ts": "double precision",
        "key": "text",
        "task": "text",
        "instance": "bigint",
        "service": "text",
        "status": "text",
        "event_type": "text",
        "weight": "double precision",
        "amount": "double precision",
    }


    @functools.cache
    def _files() -> tempfile.TemporaryDirectory:
        """The folder of all files that the script writes, removed at its end."""
        folder = tempfile.TemporaryDirectory(prefix="desflow-speed-")
        atexit.register(folder.cleanup)
        return folder


    def new_folder() -> str:
        """An empty folder for one run."""
        return tempfile.mkdtemp(dir=_files().name)


    # SimPy with the client of each sink


    async def batches(records: "queue.Queue[Any]") -> AsyncIterator[List[Dict[str, Any]]]:
        """The batches of a queue until it gives None."""
        while True:
            try:
                batch = records.get_nowait()
            except queue.Empty:
                await asyncio.sleep(0.001)
                continue
            if batch is None:
                return
            yield batch


    async def to_none(records: Any) -> None:
        async for _ in batches(records):
            pass


    async def to_kafka(records: Any) -> None:
        from aiokafka import AIOKafkaProducer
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
        producer = AIOKafkaProducer(
            bootstrap_servers=KAFKA,
            linger_ms=10,
            compression_type="lz4",
            max_batch_size=131_072,
        )
        await producer.start()
        async for batch in batches(records):
            for record in batch:
                await producer.send(
                    "speed_plain", orjson.dumps(record), key=record["key"].encode()
                )
        await producer.stop()


    async def to_postgres(records: Any) -> None:
        import asyncpg

        names = ", ".join(f"{name} {kind}" for name, kind in COLUMNS.items())
        connection = await asyncpg.connect(POSTGRES)
        await connection.execute("DROP TABLE IF EXISTS speed_plain")
        await connection.execute(f"CREATE TABLE speed_plain ({names})")
        async for batch in batches(records):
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


    async def to_redis(records: Any) -> None:
        import redis.asyncio

        client = redis.asyncio.from_url(REDIS)
        async for batch in batches(records):
            pipe = client.pipeline(transaction=False)
            for record in batch:
                pipe.xadd("speed_plain", {"payload": orjson.dumps(record)})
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


    async def tables(records: Any) -> AsyncIterator[Any]:
        held: List[Dict[str, Any]] = []
        async for batch in batches(records):
            held += batch
            if len(held) >= ROWS_OF_A_FILE:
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
        async for table in tables(records):
            made = made or catalog.create_table("sim.orders", schema=table.schema)
            made.append(table)


    def local_catalog() -> Any:
        from pyiceberg.catalog.sql import SqlCatalog

        folder = new_folder()
        return SqlCatalog(
            "speed", uri=f"sqlite:///{folder}/c.db", warehouse=f"file://{folder}"
        )


    CLIENTS = {
        "kafka": to_kafka,
        "postgres": to_postgres,
        "redis": to_redis,
        "http": to_http,
        "iceberg": to_iceberg,
        "parquet": to_parquet,
        "jsonl": to_jsonl,
        "none": to_none,
    }


    def run_plain(name: str, until: float) -> Tuple[float, int]:
        """The shop in SimPy alone, with a thread that sends its records: the seconds it
        took, and the number of records."""
        env = simpy.Environment()
        records: "queue.Queue[Any]" = queue.Queue(100)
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
                asyncio.run(CLIENTS[name](records))  # type: ignore[arg-type]
            except BaseException as error:
                failed.append(error)
                raise

        started = time.perf_counter()
        sender = threading.Thread(target=send, daemon=True)
        sender.start()
        env.process(orders())
        env.run(until=until)
        hand_over(batch)
        hand_over(None)
        sender.join()
        if failed:
            raise RuntimeError(f"the client of {name} failed") from failed[0]
        return time.perf_counter() - started, made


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
        if name == "kafka":
            return desflow.KafkaEgress(
                KAFKA,
                event_topic="speed_desflow",
                topics={"speed_desflow": {}},
                topic_policy="drop_and_create",
            ), {}
        if name == "postgres":
            return desflow.PostgresEgress(
                POSTGRES,
                tables={"speed_desflow": {"columns": COLUMNS}},
                table_policy="drop_and_create",
            ), {}
        if name == "redis":
            return desflow.RedisEgress(REDIS, stream_name="speed_desflow"), {}
        if name == "http":
            return desflow.HttpEgress(f"http://127.0.0.1:{PORT}/", batch=True), {}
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
        raise SystemExit(f"no sink is called {name!r}; use one of {', '.join(CLIENTS)}")


    def run_desflow(form: str, name: str, until: float, stats: str = "none") -> float:
        """One form of the shop with one sink: the seconds until the sink had it all."""
        model = FORMS[form] if stats == "none" else {**FORMS, **REPORTED}[form]
        app = load_context(model.parent, model.name)
        app.with_stats(stats)
        target, settings = sink(name)
        app.add_egress(target, **settings)
        started = time.perf_counter()
        app.run(until=until)
        seconds = time.perf_counter() - started
        if any(app.env.lost_records.values()):
            raise RuntimeError(f"the sink lost records: {app.env.lost_records}")
        return seconds


    # The measure


    def measure(
        name: str,
        stats: str = "none",
        short: float = SHORT,
        long: float = LONG,
        rounds: int = ROUNDS,
    ) -> Dict[str, float]:
        """The records a second of each form with one sink. The forms take turns in a random
        order, and the least time of each counts, because whatever else the computer does can
        only add time."""
        took: Dict[Tuple[str, float], List[float]] = {}
        made: Dict[float, int] = {}
        for _ in range(rounds):
            runs = [(form, until) for form in (PLAIN, *FORMS) for until in (short, long)]
            random.shuffle(runs)
            for form, until in runs:
                gc.collect()
                gc.freeze()  # the objects of the script are not looked at in the run
                if form == PLAIN:
                    seconds, made[until] = run_plain(name, until)
                else:
                    seconds = run_desflow(form, name, until, stats)
                gc.unfreeze()
                took.setdefault((form, until), []).append(seconds)
        return {
            form: (made[long] - made[short])
            / (min(took[form, long]) - min(took[form, short]))
            for form in (PLAIN, *FORMS)
        }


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


    def main(names: List[str]) -> None:
        stats = "none"
        if "--stats" in names:
            at = names.index("--stats")
            stats, names = names[at + 1], names[:at] + names[at + 2 :]
        names = names or list(CLIENTS)
        logging.disable(logging.WARNING)
        for name in names:
            if name not in CLIENTS:
                sink(name)  # which says the names there are
        if "http" in names:
            spawn = multiprocessing.get_context("spawn")
            ready = spawn.Event()
            process = spawn.Process(target=serve, args=(ready,), daemon=True)
            process.start()
            if not ready.wait(30):
                raise SystemExit(f"the HTTP server did not start on port {PORT}")
        print("| Sink | " + " | ".join((PLAIN, *FORMS)) + " |")
        print("|---" * (len(FORMS) + 2) + "|")
        for name in names:
            speeds = measure(name, stats)
            cells = " | ".join(f"{speed:,.0f}" for speed in speeds.values())
            print(f"| {name} | {cells} |", flush=True)


    if __name__ == "__main__":
        main(sys.argv[1:])
    ```
