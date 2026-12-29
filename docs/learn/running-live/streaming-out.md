# Send Records to Two Sinks

A run can send its records to several places. The example sends all of them to the terminal, and only the packed orders to a file. This page shows how each sink gets only the records it needs, and when the file is complete.

The shop has one packer and gets an order every 2.5 seconds on average. It runs for an hour.

---

## Choose What Each Sink Gets

A **sink** is a place where records go, and a run can have several. This one has two: the terminal gets everything, and a file gets only the packed orders. The `when` line makes that choice. It is a test, and a record goes to the sink if the test is true:

=== "YAML"

    A blueprint writes `when` as an expression over the record. It reads `record.stream_type` (`event` or `telemetry`), `record.key`, `record.task` and `record.value.<field>`. A name the record lacks reads as nothing, so the test is false for a telemetry record and for an event without that field:

    ```yaml title="docs/snippets/yaml/streaming_out.yaml:sinks"
    egress:
      # Every event and every telemetry record
      - {type: Console}
      # The finished orders only, one flat row each
      - type: Jsonl
        config: {default_path: packed/orders.jsonl}
        when: {expr: "record.value.event_type == 'order_packed'"}
    ```

    `when: events` and `when: telemetry` pass every record of that stream. A function of your own is written as `when: !python module.function`, as [Call Python from YAML](../../build-a-model/custom-logic-in-code/call-python-from-yaml.md) shows.

=== "Builder"

    ```python title="docs/snippets/tutorials/streaming_out.py:packed"
    def packed_only(record: dict) -> bool:
        """Keeps the finished orders: events whose value says order_packed."""
        return (
            record["stream_type"] == "event"
            and record["value"].get("event_type") == "order_packed"
        )
    ```

    ```python title="docs/snippets/tutorials/streaming_out.py:sinks"
    # Every event and every telemetry record
    .add_egress(ConsoleEgress())
    # The finished orders only, one flat row each
    .add_egress(
        JsonlStorageEgress(default_path=f"{out}/packed/orders.jsonl"),
        when=packed_only,
    )
    ```

=== "Low-level"

    ```python title="docs/snippets/tutorials/streaming_out_low_level.py:sinks"
    env.setup_egress(
        [
            # Every event and every telemetry record
            ConsoleEgress(),
            # The finished orders only, one flat row each
            JsonlStorageEgress(default_path=f"{out}/packed/orders.jsonl"),
        ],
        predicates=[None, packed_only],
    )
    ```

    `predicates` takes one entry per sink, in the order of the list, and `None` passes every record. `packed_only` is the same function as in the Builder tab.

The file sink needs the `parquet` extra: `uv tool install "desflow[parquet]"` for the `desflow` command, or `pip install "desflow[parquet]"` in the environment where you run the Python files. [Choose a Sink (Egress)](../../generate-and-send-data/write-records-out/choose-a-sink.md) lists every sink, such as Kafka, PostgreSQL and Iceberg. They all take `when` in the same way.

---

## Find One Order's Records

Save the files from [Full Files](#full-files) in one folder. Every record has the key of its order, so you can search for one:

=== "YAML"

    `--stdout` prints each record as one line of JSON:

    ```bash
    desflow run streaming_out.yaml --stdout | grep '"key":"orders-12"'
    ```

=== "Builder"

    `2>&1` gives `grep` the events that the script logs. A logged event has the same fields, written as a Python dictionary:

    ```bash
    python streaming_out.py 2>&1 | grep "'key': 'orders-12'"
    ```

=== "Low-level"

    `2>&1` gives `grep` the events that the script logs. A logged event has the same fields, written as a Python dictionary:

    ```bash
    python streaming_out_low_level.py 2>&1 | grep "'key': 'orders-12'"
    ```

The order leaves three records:

```text
{"stream_type":"event","sim_ts":33.9733203858314,"timestamp":"...","key":"orders-12","task":"pack_order","instance":11,"value":{"path_id":"Shop.service.packing","sim_id":"Shop","service":"packing","status":"queued"}}
{"stream_type":"event","sim_ts":34.3280675455825,"timestamp":"...","key":"orders-12","task":"pack_order","instance":11,"value":{"path_id":"Shop.service.packing","sim_id":"Shop","service":"packing","status":"started"}}
{"stream_type":"event","sim_ts":35.8280675455825,"timestamp":"...","key":"orders-12","task":"pack_order","instance":11,"value":{"event_type":"order_packed"}}
```

Only the last one passes the test, so the file gets one row for this order. The fields of its payload, here `event_type`, become fields of the row:

```text
{"stream_type":"event","sim_ts":35.8280675455825,"timestamp":"...","key":"orders-12","task":"pack_order","instance":11,"event_type":"order_packed"}
```

`key` is the same in every record of an order. Use it to put the order's records together again, or to join the file with another source.

---

## Read the Files

Run the model as usual, without `--stdout`, and look at what it wrote:

=== "YAML"

    Run the blueprint in an empty folder, then count the rows of each file it wrote, smallest first:

    ```bash
    desflow run streaming_out.yaml > /dev/null 2>&1
    for f in packed/*.jsonl; do grep -c . "$f"; done | sort -n
    ```

    <!-- records: streaming-rows -->
    ```text
    454
    500
    500
    ```

=== "Builder"

    ```bash
    python streaming_out.py 2>/dev/null
    ```

    ```text
    3 files, with [454, 500, 500] rows
    orders-12: {'stream_type': 'event', 'sim_ts': 35.8280675455825, 'key': 'orders-12', 'task': 'pack_order', 'instance': 11, 'event_type': 'order_packed'}
    ```

=== "Low-level"

    ```bash
    python streaming_out_low_level.py 2>/dev/null
    ```

    ```text
    3 files, with [454, 500, 500] rows
    orders-12: {'stream_type': 'event', 'sim_ts': 35.8280675455825, 'key': 'orders-12', 'task': 'pack_order', 'instance': 11, 'event_type': 'order_packed'}
    ```

The hour gives 1,454 packed orders in three files. A sink does not write each record by itself, because that would be slow. It collects 500 and writes them together as one file. The last file holds the 454 that were left when the run ended:

![The packed orders, counted by the time each was packed, rise steadily over the hour to 1,454. File 1 holds the 500 orders packed in the first 21.2 minutes, file 2 the 500 packed from 21.2 to 41.0 minutes, and file 3 the 454 packed from 41.0 minutes to the end of the hour](../../assets/charts/streaming-rows.png)

Two things to know when you read them:

- Each file has random letters and digits in its name, such as `packed/orders_1a2b3c4d.jsonl`. So sort the rows by `sim_ts`, and do not rely on the order of the files.
- A second run adds new files beside the old ones. Empty the folder first if you want only the new run.

This function reads them all:

```python title="docs/snippets/tutorials/streaming_out.py:read"
def read_files(folder: Path) -> dict:
    """The rows of each file the sink wrote to folder, by file name."""
    return {
        path.name: [json.loads(line) for line in path.read_text().splitlines()]
        for path in sorted(folder.glob("*.jsonl"))
    }
```


---

## Wait for the Run to Return

A job that looks into the folder during the run sees only the files that are full, so it misses the last orders. The rest is written in a last step, the **teardown**, after the model has stopped:

=== "YAML"

    `desflow run` tears the run down when it reaches `run.until`, and returns once the sinks have finished.

=== "Builder"

    ```python title="docs/snippets/tutorials/streaming_out.py:run"
    app.run(until="1 h")  # stops at 1 hour, and returns once the sinks have finished
    ```

=== "Low-level"

    ```python title="docs/snippets/tutorials/streaming_out_low_level.py:run"
    try:
        env.run(until=3600)  # the model stops at 1 hour
    finally:
        env.teardown()  # the sinks receive the rest and finish writing
    ```

    `env.run` runs SimPy's event loop and stops at `until`, as [SimPy Compatibility](../../reference/simpy/simpy-compatibility.md#environment) describes. `env.teardown()` is desflow's step that hands over the rest and waits for the sinks.

So the rule is simple: start the next job when the run has returned, and not before.

---

## Key Takeaways

- One run can feed several sinks, and `when` decides which records each one gets.
- Every record of an order has the same `key`.
- A sink writes in batches. Read the files after the run has returned, when the last batch is written.

[Record Format](../../generate-and-send-data/write-records-out/record-format.md#record-shape) lists every field of a record. Following one order through its records is also how you check a model by hand, as [Checking a Model](../studies/checking-a-model.md#trace-fixed-inputs) shows.

---

## Full Files

??? example "Full files"

    === "YAML"

        ```yaml title="docs/snippets/yaml/streaming_out.yaml"
        # The Streaming Out tutorial: the shop's records, to the terminal and to a file.
        # Run it with: desflow run streaming_out.yaml
        # Every record is printed; the finished orders are written to packed/.
        simulation: {sim_id: Shop, factor: 0, random_seed: 42}

        resources:
          packers: {current_cap: 1, max_cap: 1}

        services:
          packing: {dist: constant, value: 1.5 s}

        arrivals:
          orders: {dist: exponential, rate: 0.4, spawn: pack_order}

        tasks:
          pack_order:
            service: packing
            resource: packers
            payload: {event_type: order_packed}

        # The packers' and the packing task's readings every 10 minutes, as telemetry
        stats: {level: minimal, interval: 10 min}

        egress:
          # Every event and every telemetry record
          - {type: Console}
          # The finished orders only, one flat row each
          - type: Jsonl
            config: {default_path: packed/orders.jsonl}
            when: {expr: "record.value.event_type == 'order_packed'"}

        run: {until: 1 h}
        ```

    === "Builder"

        ```python title="docs/snippets/tutorials/streaming_out.py"
        """The Streaming Out tutorial: the shop's records, to the terminal and to a file, builder.

        One packer takes 1.5 seconds to pack an order, and an order arrives every 2.5 seconds
        on average (rate 0.4), for an hour. Every record is printed to the terminal, and the
        finished orders are written to packed/. The script then prints the files the sink
        wrote and one order's row. To see only those lines, run:
        python streaming_out.py 2>/dev/null
        """

        import json
        import logging
        import shutil
        from pathlib import Path

        from desflow import ConsoleEgress, JsonlStorageEgress, SimulationContext

        logging.basicConfig(
            level=logging.INFO, format="%(levelname)s [%(asctime)s] %(message)s"
        )


        def packed_only(record: dict) -> bool:
            """Keeps the finished orders: events whose value says order_packed."""
            return (
                record["stream_type"] == "event"
                and record["value"].get("event_type") == "order_packed"
            )


        def shop(out: Path) -> SimulationContext:
            """The shop of Changing Demand, without the rush, writing under out."""
            app = (
                SimulationContext(sim_id="Shop", factor=0, random_seed=42)
                .add_resource("packers", current_cap=1, max_cap=1)
                .add_service("packing", dist="constant", value=1.5)
                .add_arrival("orders", dist="exponential", rate=0.4)
                # The packers' and the packing task's readings every 10 minutes, as telemetry
                .with_stats("minimal", interval=600)
                # Every event and every telemetry record
                .add_egress(ConsoleEgress())
                # The finished orders only, one flat row each
                .add_egress(
                    JsonlStorageEgress(default_path=f"{out}/packed/orders.jsonl"),
                    when=packed_only,
                )
            )

            @app.task(service_id="packing", resource_id="packers")
            def pack_order(task_id: int):
                return {"event_type": "order_packed"}

            @app.arrival_loop("orders")
            def order_generator(context: SimulationContext):
                task_id = 0
                while True:
                    order = yield context.wait_for_arrival("orders")
                    context.spawn(pack_order(task_id, entity=order))
                    task_id += 1

            return app


        def read_files(folder: Path) -> dict:
            """The rows of each file the sink wrote to folder, by file name."""
            return {
                path.name: [json.loads(line) for line in path.read_text().splitlines()]
                for path in sorted(folder.glob("*.jsonl"))
            }


        def outcomes(out: Path) -> dict:
            """Runs the hour; returns the rows in each file and the row of orders-12."""
            shutil.rmtree(out / "packed", ignore_errors=True)  # a run adds files; start empty
            app = shop(out)
            app.run(until="1 h")  # stops at 1 hour, and returns once the sinks have finished
            files = read_files(out / "packed")
            rows = [row for file_rows in files.values() for row in file_rows]
            return {
                "file_rows": sorted(len(file_rows) for file_rows in files.values()),
                "row": next(row for row in rows if row["key"] == "orders-12"),
            }


        if __name__ == "__main__":
            r = outcomes(Path("streaming_out_output"))
            print(f"{len(r['file_rows'])} files, with {r['file_rows']} rows")
            row = {k: v for k, v in r["row"].items() if k != "timestamp"}
            print(f"orders-12: {row}")
        ```

    === "Low-level"

        ```python title="docs/snippets/tutorials/streaming_out_low_level.py"
        """The Streaming Out tutorial: the shop's records, to the terminal and to a file, low-level.

        One packer takes 1.5 seconds to pack an order, and an order arrives every 2.5 seconds
        on average (rate 0.4), for an hour. Every record is printed to the terminal, and the
        finished orders are written to packed/. The script then prints the files the sink
        wrote and one order's row. To see only those lines, run:
        python streaming_out_low_level.py 2>/dev/null
        """

        import itertools
        import json
        import logging
        import shutil
        from pathlib import Path

        from desflow import (
            CapacityConfig,
            ConsoleEgress,
            DistributionConfig,
            DynamicRealtimeEnvironment,
            DynamicResource,
            JsonlStorageEgress,
            Sampler,
            SimParameter,
        )

        logging.basicConfig(
            level=logging.INFO, format="%(levelname)s [%(asctime)s] %(message)s"
        )

        PARAMS = SimParameter(
            sim_id="Shop",
            arrival={"orders": DistributionConfig(dist="exponential", rate=0.4)},
            service={"packing": DistributionConfig(dist="constant", value=1.5)},
            resources={"packers": CapacityConfig(current_cap=1, max_cap=1)},
        )


        def packed_only(record: dict) -> bool:
            """Keeps the finished orders: events whose value says order_packed."""
            return (
                record["stream_type"] == "event"
                and record["value"].get("event_type") == "order_packed"
            )


        def pack_order(env, sampler, packers, key, task_id):
            path_id = "Shop.service.packing"

            def publish(value):
                # The key names the order; task and instance name this run of the task
                env.publish_event(key, value, task="pack_order", instance=task_id)

            publish(
                {"path_id": path_id, "sim_id": "Shop", "service": "packing", "status": "queued"}
            )
            env.stats.task_queued("pack_order", task_id)
            with packers.request() as request:
                yield request
                publish(
                    {
                        "path_id": path_id,
                        "sim_id": "Shop",
                        "service": "packing",
                        "status": "started",
                    }
                )
                env.stats.task_started("pack_order", task_id)
                yield env.timeout(sampler.sample(env.registry.get_config(path_id)))
                publish({"event_type": "order_packed"})
                env.stats.task_finished("pack_order", task_id)


        def order_generator(env, sampler, packers):
            arrival = env.registry.get_config("Shop.arrival.orders")
            for task_id in itertools.count():
                yield env.timeout(sampler.sample(arrival))
                key = f"orders-{task_id + 1}"
                env.process(pack_order(env, sampler, packers, key, task_id))


        def run(out: Path):
            env = DynamicRealtimeEnvironment(factor=0)
            env.registry.register_sim_parameter(PARAMS)
            env.setup_egress(
                [
                    # Every event and every telemetry record
                    ConsoleEgress(),
                    # The finished orders only, one flat row each
                    JsonlStorageEgress(default_path=f"{out}/packed/orders.jsonl"),
                ],
                predicates=[None, packed_only],
            )
            # The packers' and the packing task's readings every 10 minutes, as telemetry
            env.setup_stats("Shop", "minimal", interval=600)
            packers = DynamicResource(env, "Shop", "packers")
            env.process(order_generator(env, Sampler(seed=42), packers))
            try:
                env.run(until=3600)  # the model stops at 1 hour
            finally:
                env.teardown()  # the sinks receive the rest and finish writing
            return env


        def read_files(folder: Path) -> dict:
            """The rows of each file the sink wrote to folder, by file name."""
            return {
                path.name: [json.loads(line) for line in path.read_text().splitlines()]
                for path in sorted(folder.glob("*.jsonl"))
            }


        def outcomes(out: Path) -> dict:
            """Runs the hour; returns the rows in each file and the row of orders-12."""
            shutil.rmtree(out / "packed", ignore_errors=True)  # a run adds files; start empty
            run(out)
            files = read_files(out / "packed")
            rows = [row for file_rows in files.values() for row in file_rows]
            return {
                "file_rows": sorted(len(file_rows) for file_rows in files.values()),
                "row": next(row for row in rows if row["key"] == "orders-12"),
            }


        if __name__ == "__main__":
            r = outcomes(Path("streaming_out_output"))
            print(f"{len(r['file_rows'])} files, with {r['file_rows']} rows")
            row = {k: v for k, v in r["row"].items() if k != "timestamp"}
            print(f"orders-12: {row}")
        ```
