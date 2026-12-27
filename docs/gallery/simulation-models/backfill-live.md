# Parquet History, Kafka Live

A new dashboard needs some history to show, and then live data. This run gives both: it makes ten minutes of history for Parquet in the first second, and then publishes to Kafka in real time for one minute. The moment between them is called **go-live**. With months of history, the live part starts late by the time it takes to write them, and [Go Live](../../user-guide/time-and-pacing/clocks-and-pacing.md#go-live) shows how to correct that. The tabs hold the same model in three forms, and [YAML or Python](../../user-guide/writing-a-model/index.md) compares them.

---

## Before You Start

The example needs Docker and the odctl profile `kafka-lite`, which the Quick Start starts. [Services on Your Machine](../../get-started/local-services.md) shows how to install odctl.

---

## Steps

### Run It

=== "YAML"

    The blueprint holds everything, with no Python. `logical_start_time: -10m` starts the clock ten minutes ago, and `go_live_at: now` ends the history at this moment. `until: 11m` then leaves one minute of live data.

    **Quick Start**

    `desflow examples get` downloads the example at the release you install, into a folder of its own. Pick uv or pip:

    === "uv"

        ```bash
        # 1. Install
        uv tool install "desflow[kafka,parquet]" --with-executables-from "odctl>=1.0,<2"

        # 2. Download the example
        desflow examples get backfill-live --api yaml
        cd backfill-live/yaml

        # 3. Find the bottleneck, with no run
        desflow explain backfill_live.yaml

        # 4. Start its service
        odctl up kafka-lite

        # 5. Run it
        desflow run backfill_live.yaml
        ```

    === "pip"

        ```bash
        # 1. Install
        pip install "desflow[kafka,parquet]" "odctl>=1.0,<2"

        # 2. Download the example
        desflow examples get backfill-live --api yaml
        cd backfill-live/yaml

        # 3. Find the bottleneck, with no run
        desflow explain backfill_live.yaml

        # 4. Start its service
        odctl up kafka-lite

        # 5. Run it
        desflow run backfill_live.yaml
        ```

    **What It Does**

    The log prints `Logical clock reached go-live` within the first second. From then on the run publishes to `sim-events` and `sim-telemetry` at the pace of the real clock, for 60 seconds, and ends.

    The files of the history appear in `data/backfill/` about 10 seconds after go-live, when the buffer is written for the first time.

    `when: history` sends the records stamped before go-live to Parquet, and `when: live` sends the rest to Kafka.

=== "Builder"

    The same run in Python. The constants `HISTORY_MINUTES` and `LIVE_SECONDS` set the length of the two parts. A day of history (`HISTORY_MINUTES=1440`) is about 128,000 events.

    **Quick Start**

    `desflow examples get` downloads the example at the release you install, into a folder of its own. Pick uv or pip:

    === "uv"

        ```bash
        # 1. Install
        uv tool install "desflow[kafka,parquet]" --with-executables-from "odctl>=1.0,<2"

        # 2. Download the example
        desflow examples get backfill-live --api builder
        cd backfill-live/builder

        # 3. Start its service
        odctl up kafka-lite

        # 4. Run it
        uv run --no-project --with "desflow[kafka,parquet]" backfill_live_example.py
        ```

    === "pip"

        ```bash
        # 1. Install
        pip install "desflow[kafka,parquet]" "odctl>=1.0,<2"

        # 2. Download the example
        desflow examples get backfill-live --api builder
        cd backfill-live/builder

        # 3. Start its service
        odctl up kafka-lite

        # 4. Run it
        python backfill_live_example.py
        ```

=== "Low-level"

    The same run on `DynamicRealtimeEnvironment`, the low-level API. The constants `HISTORY_MINUTES` and `LIVE_SECONDS` set the length of the two parts.

    **Quick Start**

    `desflow examples get` downloads the example at the release you install, into a folder of its own. Pick uv or pip:

    === "uv"

        ```bash
        # 1. Install
        uv tool install "desflow[kafka,parquet]" --with-executables-from "odctl>=1.0,<2"

        # 2. Download the example
        desflow examples get backfill-live --api low-level
        cd backfill-live/low-level

        # 3. Start its service
        odctl up kafka-lite

        # 4. Run it
        uv run --no-project --with "desflow[kafka,parquet]" backfill_live_example.py
        ```

    === "pip"

        ```bash
        # 1. Install
        pip install "desflow[kafka,parquet]" "odctl>=1.0,<2"

        # 2. Download the example
        desflow examples get backfill-live --api low-level
        cd backfill-live/low-level

        # 3. Start its service
        odctl up kafka-lite

        # 4. Run it
        python backfill_live_example.py
        ```

### Split the Records at Go-Live

A record belongs to the history if it is stamped before the moment the run goes live, and to the live part otherwise:

=== "YAML"

    ```yaml title="examples/yaml/backfill_live.yaml:clock"
    logical_start_time: -10m
    # From here the same run is paced at one simulated second per real second.
    go_live_at: now
    ```

    ```yaml title="examples/yaml/backfill_live.yaml:split"
    egress:
      - type: Parquet
        config: {default_path: data/backfill/events.parquet}
        # Records stamped before go_live_at.
        when: history
      - type: Kafka
        config:
          event_topic: sim-events
          telemetry_topic: sim-telemetry
          bootstrap_servers: ${KAFKA_BOOTSTRAP_SERVERS:-127.0.0.1:9092}
        # Records stamped at or after go_live_at.
        when: live
    ```

    `when: history` and `when: live` compare each record's `timestamp` with `go_live_at`, so there is nothing more to write.

=== "Builder"

    Two rules keep the split exact:

    - **Compare times, not text.** The record's `timestamp` is a string, and Python cannot compare it with a datetime. Read it with `datetime.fromisoformat` first.
    - **Take the go-live moment with a time zone, cut to milliseconds.** `datetime.now(timezone.utc)` is one fixed moment wherever the run is. Timestamps have milliseconds, so a finer go-live moment would send a record of that same millisecond to the history.

    ```python title="examples/builder/backfill_live_example.py:clock"
    GO_LIVE_AT = datetime.now(timezone.utc)
    # Cut to milliseconds, as timestamps are, so a record stamped in the go-live
    # millisecond is live
    GO_LIVE_AT = GO_LIVE_AT.replace(microsecond=GO_LIVE_AT.microsecond // 1000 * 1000)
    LOGICAL_START_TIME = GO_LIVE_AT - HISTORY

    # Records carry their logical time as an ISO string with its zone offset, so the
    # predicates that split the two sinks read it as a time and compare instants.
    ```

=== "Low-level"

    Two rules keep the split exact:

    - **Compare times, not text.** The record's `timestamp` is a string, and Python cannot compare it with a datetime. Read it with `datetime.fromisoformat` first.
    - **Take the go-live moment with a time zone, cut to milliseconds.** `datetime.now(timezone.utc)` is one fixed moment wherever the run is. Timestamps have milliseconds, so a finer go-live moment would send a record of that same millisecond to the history.

    ```python title="examples/low-level/backfill_live_example.py:clock"
    GO_LIVE_AT = datetime.now(timezone.utc)
    # Cut to milliseconds, as timestamps are, so a record stamped in the go-live
    # millisecond is live
    GO_LIVE_AT = GO_LIVE_AT.replace(microsecond=GO_LIVE_AT.microsecond // 1000 * 1000)
    LOGICAL_START_TIME = GO_LIVE_AT - HISTORY
    ```

### Give Each Sink Its Own Batches

The two sinks need different batches. Few large Parquet files are faster to read, so that sink writes only when it has many records. Readers of Kafka expect the records soon, so that sink writes every second:

=== "YAML"

    ```yaml title="docs/snippets/full/backfill-live/own_batches.yaml:per-sink"
    - type: Parquet
      config: {default_path: data/backfill/events.parquet}
      when: history
      batch_size: 200000
    - type: Kafka
      config: {bootstrap_servers: 127.0.0.1:9092}
      when: live
      batch_size: 500
      flush_interval: 1.0
    ```

=== "Builder"

    ```python title="docs/snippets/full/backfill-live/own_batches.py:per-sink"
    app.add_egress(parquet, when=is_history, batch_size=200_000)
    app.add_egress(kafka, when=is_live, batch_size=500, flush_interval=1.0)
    ```

=== "Low-level"

    ```python title="docs/snippets/full/backfill-live/own_batches_low_level.py:per-sink"
    env.setup_egress(
        [parquet, kafka],
        predicates=[is_history, is_live],
        batch_sizes=[200_000, 500],
        flush_intervals=[None, 1.0],  # None: the flush_interval of setup_egress
    )
    ```

Before go-live, `flush_interval` has no effect, because the clock does not run in real time yet. Only `batch_size` decides when the history is written, and so how many Parquet files there are. What is left in the buffer at go-live is written at the first `flush_interval` after it, or at the end of the run.

---

## Check the Result

The three forms publish the same records. When the run has ended, leave the service up and count the rows of the history, from the folder the Quick Start used:

=== "uv"

    ```bash
    uv run --no-project --with "desflow[kafka,parquet]" python -c "import pyarrow.parquet as pq; print(pq.read_table('data/backfill').num_rows)"
    ```

=== "pip"

    ```bash
    python -c "import pyarrow.parquet as pq; print(pq.read_table('data/backfill').num_rows)"
    ```

It prints `854`, the records of the ten minutes of history. Then read the first live event back from Kafka:

```bash
docker exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 --topic sim-events --from-beginning --max-messages 1
```

It prints one JSON line and `Processed a total of 1 messages`. The live part starts where the history ends, so its `sim_ts` is a little over 600 seconds (`orders-285` finished, at `sim_ts` 601.9874667777033). A second run appends to both sinks.

When you have checked the result, stop the service:

```bash
odctl down kafka-lite --volumes
```

In `backfill-live/yaml`, which `desflow examples get backfill-live --api yaml` creates, `desflow run backfill_live.yaml --sample 4 --stdout` needs no broker. It prints the first four events as JSON lines, unpaced:

<!-- records: backfill-live-sample -->
```text
{"stream_type":"event","sim_ts":0.6283113312939436,"timestamp":"...","key":"orders-1","task":"pack_order","instance":0,"value":{"path_id":"Shop.service.packing","sim_id":"Shop","service":"packing","status":"queued"}}
{"stream_type":"event","sim_ts":0.6283113312939436,"timestamp":"...","key":"orders-1","task":"pack_order","instance":0,"value":{"path_id":"Shop.service.packing","sim_id":"Shop","service":"packing","status":"started"}}
{"stream_type":"event","sim_ts":2.5998798133404177,"timestamp":"...","key":"orders-1","task":"pack_order","instance":0,"value":{"path_id":"Shop.service.packing","status":"finished"}}
{"stream_type":"event","sim_ts":4.934338901219139,"timestamp":"...","key":"orders-2","task":"pack_order","instance":1,"value":{"path_id":"Shop.service.packing","sim_id":"Shop","service":"packing","status":"queued"}}
```

Each `timestamp` is shown as `...`, because it changes with every run. These records are stamped ten minutes before you started the run, so they belong to the history.

After go-live the run logs almost nothing, so it can look as if it has stopped. It has not: it waits on the real clock, as every live run does.

[Go Live](../../user-guide/time-and-pacing/clocks-and-pacing.md#go-live) explains why one run is better than a run for the history and another for the live part.

---

## Full Files

??? example "Full files"

    === "YAML"

        Files live in the [`examples/yaml/` folder](https://github.com/jaehyeon-kim/desflow/tree/main/examples/yaml) of the repository, and the label on each block below is its path there.

        ```yaml title="examples/yaml/backfill_live.yaml"
        # Backfill then go live in one run, in YAML.
        #
        # The YAML version of backfill_live_example.py, which --api builder downloads. Until
        # go_live_at the clock is detached from the wall clock, so ten minutes of backdated
        # shop orders are written to Parquet as fast as the machine allows. From go_live_at
        # the run is paced at one simulated second per real second, and the same events go
        # to Kafka for one minute.
        #
        # Needs a broker: odctl up kafka-lite.
        # Run it from its folder with: desflow run backfill_live.yaml

        simulation:
          sim_id: Shop
          # Unpaced to begin with, so the history costs no real time.
          factor: 0.0
          random_seed: 42
          logical_start_time: -10m
          # From here the same run is paced at one simulated second per real second.
          go_live_at: now

        egress:
          - type: Parquet
            config: {default_path: data/backfill/events.parquet}
            # Records stamped before go_live_at.
            when: history
          - type: Kafka
            config:
              event_topic: sim-events
              telemetry_topic: sim-telemetry
              bootstrap_servers: ${KAFKA_BOOTSTRAP_SERVERS:-127.0.0.1:9092}
            # Records stamped at or after go_live_at.
            when: live

        # batch_size flushes the history only when 2000 records are waiting. The interval
        # flush starts at go-live, so it writes what is left about 10 seconds later, and the
        # live tail also flushes every 10 seconds.
        batching: {batch_size: 2000, flush_interval: 10.0}

        resources:
          packers: {current_cap: 4, max_cap: 10}

        services:
          packing: {dist: normal, mean: 2.0, std: 0.2}

        arrivals:
          # An order every 2 s on average (rate 0.5)
          orders: {dist: exponential, rate: 0.5, spawn: pack_order}

        tasks:
          pack_order:
            service: packing
            resource: packers
            payload: {path_id: Shop.service.packing, status: finished}

        # The packers' readings every 30 simulation seconds.
        stats: {level: minimal, interval: 30}

        run:
          # Ten minutes of history, then one minute of live tail.
          until: 11m
        ```

    === "Builder"

        Scripts live in the [`examples/` folder](https://github.com/jaehyeon-kim/desflow/tree/main/examples) of the repository, and the label on the block below is this one's path there.

        ```python title="examples/builder/backfill_live_example.py"
        """
        Backfill-then-live Example.

        One run produces both halves of a tiered dataset. Until `go_live_at` the clock is
        detached from the wall clock, so ten minutes of backdated shop orders are written to
        Parquet as fast as the machine allows. From `go_live_at` the same run is paced at one
        simulated second per real second, and the same events are published to Kafka as they
        happen. Doing this in two processes would mean repeating the seed and the start
        instant in both, and keeping them in step by hand.
        """

        import logging
        import os
        import time
        from datetime import datetime, timedelta, timezone

        from desflow import (
            KafkaAdminConnector,
            KafkaEgress,
            ParquetStorageEgress,
            SimulationContext,
        )

        # Logging is configured here rather than in a wrapper, because this script is run
        # directly. Without it the run prints no INFO log lines, such as its progress
        # messages.
        logging.basicConfig(
            level=logging.INFO,
            format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
            datefmt="%H:%M:%S",
        )

        logger = logging.getLogger(__name__)

        BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:9092")
        EVENT_TOPIC = "sim-events"
        TELEMETRY_TOPIC = "sim-telemetry"

        # How much history to generate, and how long to keep tailing once live. The live half
        # costs real time, second for second, so it is short by default.
        HISTORY = timedelta(minutes=float(os.getenv("HISTORY_MINUTES", "10")))
        LIVE_SECONDS = float(os.getenv("LIVE_SECONDS", "60"))

        base_path = os.getenv("DEST_PATH", "data/backfill")

        # The go-live instant is now, so everything before it is history and everything after
        # it is the live tail. These sit at module scope because the builder below needs them,
        # and the builder has to stay at module scope for the decorators to attach to it.
        GO_LIVE_AT = datetime.now(timezone.utc)
        # Cut to milliseconds, as timestamps are, so a record stamped in the go-live
        # millisecond is live
        GO_LIVE_AT = GO_LIVE_AT.replace(microsecond=GO_LIVE_AT.microsecond // 1000 * 1000)
        LOGICAL_START_TIME = GO_LIVE_AT - HISTORY

        # Records carry their logical time as an ISO string with its zone offset, so the
        # predicates that split the two sinks read it as a time and compare instants.


        def is_history(record: dict) -> bool:
            """True for records stamped before the go-live instant."""
            return datetime.fromisoformat(record["timestamp"]) < GO_LIVE_AT


        def is_live(record: dict) -> bool:
            """True for records stamped at or after the go-live instant."""
            return datetime.fromisoformat(record["timestamp"]) >= GO_LIVE_AT


        def history_router(data: dict) -> str | None:
            """Drops telemetry and flattens the event payload, as Parquet needs flat rows."""
            if data.get("stream_type") != "event":
                return None

            if isinstance(data.get("value"), dict):
                data.update(data.pop("value"))

            return f"{base_path}/events.parquet"


        # ==========================================
        # 1. Infrastructure Builder
        # ==========================================
        app = (
            SimulationContext(
                sim_id="Shop",
                # Unpaced to begin with, so the history costs no real time.
                factor=0.0,
                random_seed=42,
                logical_start_time=LOGICAL_START_TIME,
                # From here the same run is paced at one simulated second per real second.
                go_live_at=GO_LIVE_AT,
            )
            .add_egress(ParquetStorageEgress(path_router=history_router), when=is_history)
            .add_egress(
                KafkaEgress(
                    event_topic=EVENT_TOPIC,
                    telemetry_topic=TELEMETRY_TOPIC,
                    bootstrap_servers=BOOTSTRAP_SERVERS,
                ),
                when=is_live,
            )
            # batch_size flushes the history only when 2000 records are waiting. The interval
            # flush is a simulation process, started only when factor is non-zero as the egress
            # is set up, and this run starts at 0.0. The interval flush starts at go-live, so it
            # writes what is left about 10 seconds later, and the live tail also flushes every
            # 10 seconds.
            .with_batching(batch_size=2000, flush_interval=10.0)
            .add_resource("packers", current_cap=4, max_cap=10)
            .add_service("packing", dist="normal", mean=2.0, std=0.2)
            # An order every 2 s on average (rate 0.5)
            .add_arrival("orders", dist="exponential", rate=0.5)
            # The packers' readings every 30 simulation seconds
            .with_stats("minimal", interval=30.0)
        )


        # ==========================================
        # 2. Simulation Logic
        # ==========================================
        @app.task(service_id="packing", resource_id="packers")
        def pack_order(task_id: int, context):
            """Returns the flat payload that both sinks receive for a finished task."""
            return {"path_id": "Shop.service.packing", "status": "finished"}


        @app.arrival_loop("orders")
        def arrival_generator(context):
            task_id = 0
            while True:
                entity = yield context.wait_for_arrival("orders")
                context.spawn(pack_order(task_id, context, entity=entity))
                task_id += 1


        # ==========================================
        # 3. Execution
        # ==========================================
        def run():
            """Generates the history instantly, then tails live for LIVE_SECONDS."""
            os.makedirs(base_path, exist_ok=True)

            try:
                admin = KafkaAdminConnector(bootstrap_servers=BOOTSTRAP_SERVERS, max_tasks=100)
                admin.create_topics(
                    topics_config=[
                        {"name": EVENT_TOPIC, "partitions": 1},
                        {"name": TELEMETRY_TOPIC, "partitions": 1},
                    ]
                )
                time.sleep(2)
            except Exception as e:
                logger.warning(f"Could not explicitly create topics: {e}")

            logger.info(
                "Backfilling from %s to %s into '%s/', then tailing live to Kafka for %.0fs.",
                LOGICAL_START_TIME.strftime("%Y-%m-%d %H:%M:%S"),
                GO_LIVE_AT.strftime("%Y-%m-%d %H:%M:%S"),
                base_path,
                LIVE_SECONDS,
            )

            app.run(until=HISTORY.total_seconds() + LIVE_SECONDS)

            logger.info("Run complete. History is in '%s/', the tail is in Kafka.", base_path)


        if __name__ == "__main__":
            run()
        ```

    === "Low-level"

        Scripts live in the [`examples/` folder](https://github.com/jaehyeon-kim/desflow/tree/main/examples) of the repository, and the label on the block below is this one's path there.

        ```python title="examples/low-level/backfill_live_example.py"
        """
        Backfill-then-live Example, low-level API.

        The low-level version of `builder/backfill_live_example.py`. One run produces both
        halves of a tiered dataset. Until `go_live_at` the clock is detached from the wall
        clock, so ten minutes of backdated shop orders are written to Parquet as fast as the
        machine allows. From `go_live_at` the same run is paced at one simulated second per
        real second, and the same events are published to Kafka as they happen.
        """

        import logging
        import os
        import time
        from datetime import datetime, timedelta, timezone

        import numpy as np

        from desflow import (
            CapacityConfig,
            DistributionConfig,
            DynamicRealtimeEnvironment,
            DynamicResource,
            KafkaAdminConnector,
            KafkaEgress,
            ParquetStorageEgress,
            Sampler,
            SimParameter,
        )

        logging.basicConfig(
            level=logging.INFO,
            format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
            datefmt="%H:%M:%S",
        )
        logger = logging.getLogger(__name__)

        BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:9092")
        EVENT_TOPIC = "sim-events"
        TELEMETRY_TOPIC = "sim-telemetry"

        HISTORY = timedelta(minutes=float(os.getenv("HISTORY_MINUTES", "10")))
        LIVE_SECONDS = float(os.getenv("LIVE_SECONDS", "60"))
        base_path = os.getenv("DEST_PATH", "data/backfill")

        GO_LIVE_AT = datetime.now(timezone.utc)
        # Cut to milliseconds, as timestamps are, so a record stamped in the go-live
        # millisecond is live
        GO_LIVE_AT = GO_LIVE_AT.replace(microsecond=GO_LIVE_AT.microsecond // 1000 * 1000)
        LOGICAL_START_TIME = GO_LIVE_AT - HISTORY

        PARAMS = SimParameter(
            sim_id="Shop",
            # An order every 2 s on average (rate 0.5)
            arrival={"orders": DistributionConfig(dist="exponential", rate=0.5)},
            service={"packing": DistributionConfig(dist="normal", mean=2.0, std=0.2)},
            resources={"packers": CapacityConfig(current_cap=4, max_cap=10)},
        )


        def is_history(record: dict) -> bool:
            """True for records stamped before the go-live instant."""
            return datetime.fromisoformat(record["timestamp"]) < GO_LIVE_AT


        def is_live(record: dict) -> bool:
            """True for records stamped at or after the go-live instant."""
            return datetime.fromisoformat(record["timestamp"]) >= GO_LIVE_AT


        def history_router(data: dict) -> str | None:
            """Drops telemetry and flattens the event payload, as Parquet needs flat rows."""
            if data.get("stream_type") != "event":
                return None
            if isinstance(data.get("value"), dict):
                data.update(data.pop("value"))
            return f"{base_path}/events.parquet"


        def pack_order(env, sampler, packers, key, task_id):
            """What @app.task does: queued, started, the service time, then finished."""
            path_id = "Shop.service.packing"
            env.publish_event(
                key,
                {
                    "path_id": path_id,
                    "sim_id": "Shop",
                    "service": "packing",
                    "status": "queued",
                },
                task="pack_order",
                instance=task_id,
            )
            env.stats.task_queued("pack_order", task_id)  # counted as in progress
            with packers.request() as request:
                yield request
                env.publish_event(
                    key,
                    {
                        "path_id": path_id,
                        "sim_id": "Shop",
                        "service": "packing",
                        "status": "started",
                    },
                    task="pack_order",
                    instance=task_id,
                )
                env.stats.task_started("pack_order", task_id)
                yield env.timeout(sampler.sample(env.registry.get_config(path_id)))
                env.publish_event(
                    key,
                    {
                        "path_id": path_id,
                        "status": "finished",
                    },
                    task="pack_order",
                    instance=task_id,
                )
                env.stats.task_finished("pack_order", task_id)


        def arrival_generator(env, sampler, packers):
            gap = env.registry.get_config("Shop.arrival.orders")
            task_id = 0
            while True:
                yield env.timeout(sampler.sample(gap))
                env.process(pack_order(env, sampler, packers, f"orders-{task_id + 1}", task_id))
                task_id += 1


        def run():
            """Generates the history instantly, then tails live for LIVE_SECONDS."""
            os.makedirs(base_path, exist_ok=True)
            try:
                admin = KafkaAdminConnector(bootstrap_servers=BOOTSTRAP_SERVERS, max_tasks=100)
                admin.create_topics(
                    topics_config=[
                        {"name": EVENT_TOPIC, "partitions": 1},
                        {"name": TELEMETRY_TOPIC, "partitions": 1},
                    ]
                )
                time.sleep(2)
            except Exception as e:
                logger.warning(f"Could not explicitly create topics: {e}")

            env = DynamicRealtimeEnvironment(
                factor=0.0,  # unpaced, so the history costs no real time
                logical_start_time=LOGICAL_START_TIME,
                go_live_at=GO_LIVE_AT,  # from here, one simulated second per real second
                strict=False,  # a live run goes on when a slow sink makes it fall behind
            )
            env.registry.register_sim_parameter(PARAMS)
            env.setup_egress(
                [
                    ParquetStorageEgress(path_router=history_router),
                    KafkaEgress(
                        event_topic=EVENT_TOPIC,
                        telemetry_topic=TELEMETRY_TOPIC,
                        bootstrap_servers=BOOTSTRAP_SERVERS,
                    ),
                ],
                batch_size=2000,
                flush_interval=10.0,
                predicates=[is_history, is_live],  # matched to the providers by position
            )
            # The packers' readings every 30 simulation seconds
            env.setup_stats("Shop", "minimal", interval=30.0)
            packers = DynamicResource(env, "Shop", "packers")
            sampler = Sampler(rng=np.random.default_rng(42))
            env.process(arrival_generator(env, sampler, packers))

            logger.info(
                "Backfilling from %s to %s into '%s/', then tailing live to Kafka for %.0fs.",
                LOGICAL_START_TIME.strftime("%Y-%m-%d %H:%M:%S"),
                GO_LIVE_AT.strftime("%Y-%m-%d %H:%M:%S"),
                base_path,
                LIVE_SECONDS,
            )
            try:
                env.run(until=HISTORY.total_seconds() + LIVE_SECONDS)
            finally:
                env.teardown()
            logger.info("Run complete. History is in '%s/', the tail is in Kafka.", base_path)


        if __name__ == "__main__":
            run()
        ```

    ---

??? example "Give Each Sink Its Own Batches"

    === "YAML"

        ```yaml title="docs/snippets/full/backfill-live/own_batches.yaml"
        # Ten minutes of history to Parquet and ten live seconds to Kafka, each sink with
        # batches of its own. Needs a broker: odctl up kafka-lite. Run it with: desflow run
        # own_batches.yaml
        simulation:
          sim_id: Shop
          factor: 0
          random_seed: 42
          logical_start_time: -10m
          go_live_at: now

        arrivals:
          orders: {dist: exponential, rate: 0.5, spawn: take_order}

        tasks:
          take_order:
            payload: {event_type: order_taken}

        egress:
          - type: Parquet
            config: {default_path: data/backfill/events.parquet}
            when: history
            batch_size: 200000
          - type: Kafka
            config: {bootstrap_servers: 127.0.0.1:9092}
            when: live
            batch_size: 500
            flush_interval: 1.0

        run: {until: 610}
        ```

    === "Builder"

        ```python title="docs/snippets/full/backfill-live/own_batches.py"
        """Ten minutes of history to Parquet and ten live seconds to Kafka, each sink with batches
        of its own. Needs a broker: odctl up kafka-lite. Run it with: python own_batches.py
        """

        from datetime import datetime, timedelta, timezone

        from desflow import KafkaEgress, ParquetStorageEgress, SimulationContext

        GO_LIVE_AT = datetime.now(timezone.utc)
        # Cut to milliseconds, as timestamps are
        GO_LIVE_AT = GO_LIVE_AT.replace(microsecond=GO_LIVE_AT.microsecond // 1000 * 1000)


        def is_history(record: dict) -> bool:
            return datetime.fromisoformat(record["timestamp"]) < GO_LIVE_AT


        def is_live(record: dict) -> bool:
            return datetime.fromisoformat(record["timestamp"]) >= GO_LIVE_AT


        parquet = ParquetStorageEgress(default_path="data/backfill/events.parquet")
        kafka = KafkaEgress(bootstrap_servers="127.0.0.1:9092")

        app = SimulationContext(
            sim_id="Shop",
            factor=0,
            random_seed=42,
            logical_start_time=GO_LIVE_AT - timedelta(minutes=10),
            go_live_at=GO_LIVE_AT,
        )
        app.add_arrival("orders", dist="exponential", rate=0.5, spawn="take_order")


        @app.task()
        def take_order(task_id):
            return {"event_type": "order_taken"}


        if __name__ == "__main__":
            app.add_egress(parquet, when=is_history, batch_size=200_000)
            app.add_egress(kafka, when=is_live, batch_size=500, flush_interval=1.0)
            app.run(until=610)
        ```

    === "Low-level"

        ```python title="docs/snippets/full/backfill-live/own_batches_low_level.py"
        """Ten minutes of history to Parquet and ten live seconds to Kafka, each sink with batches
        of its own. Needs a broker: odctl up kafka-lite. Run it with: python own_batches_low_level.py
        """

        import itertools
        from datetime import datetime, timedelta, timezone

        from desflow import (
            DistributionConfig,
            DynamicRealtimeEnvironment,
            KafkaEgress,
            ParquetStorageEgress,
            Sampler,
        )

        GO_LIVE_AT = datetime.now(timezone.utc)
        # Cut to milliseconds, as timestamps are
        GO_LIVE_AT = GO_LIVE_AT.replace(microsecond=GO_LIVE_AT.microsecond // 1000 * 1000)


        def is_history(record: dict) -> bool:
            return datetime.fromisoformat(record["timestamp"]) < GO_LIVE_AT


        def is_live(record: dict) -> bool:
            return datetime.fromisoformat(record["timestamp"]) >= GO_LIVE_AT


        parquet = ParquetStorageEgress(default_path="data/backfill/events.parquet")
        kafka = KafkaEgress(bootstrap_servers="127.0.0.1:9092")


        def orders(env, sampler):
            gap = DistributionConfig(dist="exponential", rate=0.5)
            for number in itertools.count(1):
                yield env.timeout(sampler.sample(gap))
                value = {"event_type": "order_taken"}
                env.publish_event(f"orders-{number}", value, task="take_order")


        if __name__ == "__main__":
            env = DynamicRealtimeEnvironment(
                factor=0,
                logical_start_time=GO_LIVE_AT - timedelta(minutes=10),
                go_live_at=GO_LIVE_AT,
            )
            env.setup_egress(
                [parquet, kafka],
                predicates=[is_history, is_live],
                batch_sizes=[200_000, 500],
                flush_intervals=[None, 1.0],  # None: the flush_interval of setup_egress
            )
            env.process(orders(env, Sampler(seed=42)))
            try:
                env.run(until=610)
            finally:
                env.teardown()
        ```
