# Performance

This page has the speed of desflow with each sink, the cost of the statistics, and the limits of one run. [Tune Performance](../generate-and-send-data/size-and-speed/tune-performance.md) shows how to make a run faster.

---

## Speed with Each Sink

Records a second that the model makes and the sink writes, without the start and the end of the run:

| Sink | SimPy + client | Low-level | Builder | YAML |
|---|---|---|---|---|
| Kafka, JSON | 380,000 | 371,000 | 369,000 | 374,000 |
| Kafka, Avro with a schema registry | 190,000 | 165,000 | 167,000 | 166,000 |
| PostgreSQL | 425,000 | 391,000 | 368,000 | 380,000 |
| Redis | 412,000 | 389,000 | 362,000 | 374,000 |
| HTTP, a batch in each request | 276,000 | 289,000 | 281,000 | 289,000 |
| HTTP, a request for each record | 2,900 | 3,100 | 3,100 | 3,200 |
| Iceberg | 316,000 | 316,000 | 304,000 | 307,000 |
| Parquet files | 354,000 | 356,000 | 329,000 | 337,000 |
| JSONL files | 338,000 | 372,000 | 362,000 | 369,000 |
| Console, JSON lines | 428,000 | 420,000 | 408,000 | 422,000 |
| None: the records are counted | 487,000 | 473,000 | 454,000 | 469,000 |

- **Model:** a shop that packs each order and ships most of them. It has two queues, a value drawn for each order, a route that depends on it, and up to six records for each order. [Full Files](#full-files) has the three forms.
- **SimPy + client:** the same shop in SimPy alone. It builds the same records and writes them in the same way as the sink of desflow: with the same Python client, as many records in one write, and in a second process for Kafka.
- **Settings:** [`factor: 0`](../build-a-model/time-and-run-control/index.md) and no statistics.
- **Rounds:** each figure is the fastest of five rounds, because other programs on the computer can only slow a run down. The same row measured again differed by up to 15 percent, so read a smaller difference between two columns as none.
- **Computer:** an Apple M5 Pro with Python 3.12. The services run in Docker on the same computer. A service on the network, or a topic with more replicas, gives other figures.

### Reasons for the Differences

The SimPy program is written for one model and one set of records. desflow does more for each record, and this work takes the time that a row shows. SimPy alone needs about 2 microseconds for a record of this shop. The slower the write itself, the less the rest counts.

- **Every sink: the values are checked.** A NaN, an infinity, a date or a NumPy number is turned into a value that JSON can hold. Without the check, some JSON libraries stop with an error, and others write `NaN`, which is not valid JSON. The check takes about 0.1 microseconds a record.
- **Every sink: the payload is copied.** A model can change its dictionary after it has published it, and the record stays as it was. The copy takes less than 0.05 microseconds. A Low-level model that makes a new dictionary for each record can leave the copy out with `made=True`, as the one measured here does.
- **PostgreSQL: each column is looked up by its name.** So a table can have the columns that you choose, in your order, and a record without a field writes a NULL. This takes about 0.05 microseconds. The SimPy program has the order of its columns written into the code.
- **Avro: a record that does not fit the schema is left out and counted**, and the run goes on. The SimPy program ends at the first such record. desflow makes an Avro message in 3.9 microseconds, and the SimPy program in 3.5. A record takes less time to encode in Protobuf or JSON Schema than in Avro, so the table has no rows for them.
- **Builder and YAML: one loop runs every task.** It reads the resource, the time, the next task and the payload from the settings of the task. In a Low-level model you write these steps yourself, which saves up to 0.1 microseconds a record in a run without a sink. A task that can be interrupted, holds several resources or works on a batch needs more steps than those of this shop.

A Kafka sink that gets many records sends them from [a second process](../generate-and-send-data/kafka/write-to-kafka.md#configure-the-sink), so the model does not wait for it.

An [OpenTelemetry sink](../generate-and-send-data/write-records-out/http-and-opentelemetry.md) gets a trace of each order from the Builder and YAML forms, and only the statistics from a Low-level model. With the traces, a run makes 43,000 to 48,000 records a second. Each step of an order is then a span of its own, which has to be made, encoded and sent.

### Several Sinks

A run can have several sinks, and each gets every record of the model:

| Sinks | SimPy + clients | Low-level | Builder | YAML |
|---|---|---|---|---|
| Kafka and PostgreSQL | 399,000 | 365,000 | 337,000 | 344,000 |
| Kafka and Parquet | 341,000 | 341,000 | 307,000 | 307,000 |
| PostgreSQL, Redis and JSONL | 191,000 | 255,000 | 252,000 | 251,000 |
| Kafka, PostgreSQL, Redis, HTTP and Parquet | 194,000 | 186,000 | 178,000 | 178,000 |

In desflow, each sink has a buffer and a queue of its own. So each can have its own batch size and its own condition for the records it takes, and a sink whose service is away does not hold up the others until its queue is full. The SimPy program gives the same batch to every client.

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
| `none` | 473,000 | 454,000 | 469,000 |
| `minimal` | 402,000 | 397,000 | 413,000 |
| `basic` | 300,000 | 299,000 | 303,000 |
| `typical` | 272,000 | 270,000 | 283,000 |
| `all` | 215,000 | 213,000 | 217,000 |

The records counted are the events of the shop. Each level also publishes its readings every 10 seconds of simulation time. An `interval` of 60 seconds takes about a third off the cost of a level. The statistics take no more memory in a longer run, except with `all`, which keeps every wait and service time.

To measure it on your own computer, run the same script with `--stats` and a level:

```bash
uv run --all-extras python benchmarks/sinks.py none --stats typical
```

A Low-level model [reports its tasks](../run-a-study/measure-one-run/built-in-statistics.md#choose-a-level) to the statistics itself. The one measured here does, so all three forms publish the same readings.

---

## Limits of One Run

A run is one start of a model, with `desflow run`, from Python or on the server. Four things limit how fast it goes, how large it gets and whether it reaches its end:

- **One processor core.** The model works on one event after the other, so a computer with more cores does not make a run faster. To use more cores, start several runs at the same time, each with its own part of the work. See [Split a Large Job](../generate-and-send-data/size-and-speed/long-and-large-runs.md#split-a-large-job).
- **Memory.** When the model makes records faster than the sink writes them, they wait in memory, up to a million for each sink unless you change it. Then the model waits for the sink. For a model that keeps little itself, plan 1 GB for a long run. See [Backpressure and Failures](../generate-and-send-data/write-records-out/choose-a-sink.md#backpressure-and-failures).
- **Real time.** With `factor: 1`, a second of the model takes a second on the clock. A run that cannot keep up stops with an error, unless `strict: false` lets it go on late. See [Strict Pacing](../run-live/speed-and-pacing.md#strict-pacing).
- **A service that stays away.** A sink keeps its records and tries again while its service does not answer, for up to five minutes when it has answered before. A longer absence can end the run with an error. See [Delivery Guarantees](../generate-and-send-data/write-records-out/choose-a-sink.md#delivery-guarantees).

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

            # `made=True`: each payload is made for its record alone, so it is not copied
            def order(number, amount):
                key = f"orders-{number + 1}"
                publish(key, {**PACK, "status": "queued"}, "pack", number, made=True)
                with packers.request() as unit:
                    yield unit
                    publish(key, {**PACK, "status": "started"}, "pack", number, made=True)
                    yield env.timeout(sampler.sample(config("Shop.service.packing")))
                    weight = 1 + 4 * weights.random()
                    publish(
                        key,
                        {"event_type": "packed", "weight": weight},
                        "pack",
                        number,
                        made=True,
                    )
                if amount <= 20:
                    publish(key, {"event_type": "collected"}, "leave", next(leaves), made=True)
                    return
                ship = next(ships)
                publish(key, {**SHIP, "status": "queued"}, "ship", ship, made=True)
                with shippers.request() as unit:
                    yield unit
                    publish(key, {**SHIP, "status": "started"}, "ship", ship, made=True)
                    yield env.timeout(sampler.sample(config("Shop.service.shipping")))
                    publish(
                        key,
                        {"event_type": "shipped", "amount": amount},
                        "ship",
                        ship,
                        made=True,
                    )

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
    from typing import Any, AsyncIterator, Callable, Dict, List, Tuple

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
    # Simulated seconds, with one order in each. In shorter runs the last file or commit of a
    # sink, which differs in size from run to run, changes the result
    SHORT, LONG = 48_000, 192_000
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


    async def to_kafka(records: Any) -> None:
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
        process = context.Process(target=kafka_process, args=(receiver,), daemon=True)
        process.start()
        receiver.close()
        async for batch in batches(records, 20_000):
            await asyncio.to_thread(sender.send, batch)
        await asyncio.to_thread(sender.send, None)
        await asyncio.to_thread(process.join)
        if process.exitcode:
            raise RuntimeError(f"the Kafka process ended with {process.exitcode}")


    def kafka_process(receiver: Any) -> None:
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

        asyncio.run(send_to_kafka(received(), orjson.dumps))


    async def send_to_kafka(
        found: AsyncIterator[List[Dict[str, Any]]], encode: Callable[[Any], bytes]
    ) -> None:
        """Gives the producer whole message batches, which takes much less time than a call
        of `send` for each record."""
        from aiokafka import AIOKafkaProducer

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
        async for batch in batches(records, 5_000):
            lines = b"\n".join([orjson.dumps(record) for record in batch])
            await client.eval(ADD_LINES, 1, "speed_plain", lines)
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
                asyncio.run(CLIENTS[name](records))  # type: ignore[arg-type]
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
            import redis

            with redis.from_url(REDIS) as client:
                client.delete("speed_desflow")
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
