# Write Your Own Sink or Source

Your records should go somewhere that desflow does not know: a partner's API, an old message queue, a file in a strange format. You can write the connector yourself, and it takes one method. This page writes a sink that fills a CSV file, and a source that follows a file of changes. Neither needs a service.

---

## Before You Start

- [Change Values from Outside](../../user-guide/live-runs-and-connectors/ingress.md) and [Choose a Sink (Egress)](../../user-guide/live-runs-and-connectors/egress.md) list the connectors that exist. Look there first.

---

## Steps

### Write an Egress

A sink is a subclass of `BaseEgress` with the method `async run(queue)`. The queue holds groups of [records](../../reference/records-and-telemetry.md#record-shape). Take a group, write it, and sleep for a moment when there is none, so that other sinks get their turn:

```python title="docs/snippets/yaml/write_a_connector_logic.py:egress"
class CsvEgress(BaseEgress):
    """Writes one CSV row per record it is given: its time, key and task, then the
    payload fields that `columns` names. The sink's `when` keeps telemetry out."""

    def __init__(self, path: str, columns: list[str]) -> None:
        self.path = Path(path)
        self.columns = list(columns)
        self.active_tasks = 0  # teardown waits while a write is in progress

    async def run(self, egress_queue: queue.Queue[list[dict[str, Any]]]) -> None:
        with self.path.open("w", newline="") as file:
            writer = csv.writer(file)
            writer.writerow(["sim_ts", "key", "task", *self.columns])
            while True:
                try:
                    batch = egress_queue.get_nowait()
                except queue.Empty:
                    await asyncio.sleep(0.1)  # let the other connectors run
                    continue
                self.active_tasks += 1
                try:
                    rows = [self._row(record) for record in batch]
                    # A file write blocks, so it runs on a worker thread
                    await asyncio.to_thread(self._write, file, writer, rows)
                finally:
                    self.active_tasks -= 1

    def _row(self, record: dict[str, Any]) -> list[Any]:
        value = record["value"] if isinstance(record.get("value"), dict) else {}
        fields = [value.get(column) for column in self.columns]
        return [record["sim_ts"], record.get("key"), record.get("task"), *fields]

    @staticmethod
    def _write(file: IO[str], writer: Any, rows: list[list[Any]]) -> None:
        writer.writerows(rows)
        file.flush()
```

Four rules apply to every egress:

- **Do not block.** All sinks share one thread. Put a slow write, such as one to a file, into `asyncio.to_thread`.
- **Count the writes in progress** in `active_tasks`. At the end of the run, desflow waits until it is 0, so nothing is lost.
- **Finish one group before you take the next.** When you ask for the next group, desflow takes the last one as written.
- **Copy a record before you change it.** All sinks get the same dictionaries.

If your `run` ends with an error, the error is logged and the sink takes no more records. The `desflow` command shows the log. A Python program shows it only after `logging.basicConfig()`. `desflow run` then ends with exit code 1, and in Python `app.env.lost_records` names the sink with the number of records. A long run stops earlier, when the queue is full, which takes 2,000 batches. To notice it sooner, call `app.flush()` between the parts of [a run that you drive yourself](../../user-guide/time-and-pacing/drive-a-run.md). `app.flush()` raises `RuntimeError` at once for a sink that ended with an error, and after 30 seconds for one that hangs. In a test of a sink that hangs, set `app.with_batching(batch_size=500, flush_interval=1.0, drain_stall_seconds=2)`. [Choose a Sink (Egress)](../../user-guide/live-runs-and-connectors/egress.md#when-a-sink-is-slow-or-breaks) has the whole rule.

If your sink gives up on some records and goes on, add their number to `self.lost_records`, so that the run fails for them too.

### Write an Ingress

A source is a subclass of `BaseIngress`, also with `async run(queue)`. It puts each change on the queue as a path and a value. `parse_change` makes that pair from a message such as `{"path": "Shop.resources.packers.current_cap", "value": 2}`, and checks it:

```python title="docs/snippets/yaml/write_a_connector_logic.py:ingress"
class JsonlIngress(BaseIngress):
    """Follows a JSON Lines file and applies each line it adds, such as
    `{"path": "Shop.resources.packers.current_cap", "value": 2}`."""

    def __init__(self, path: str, poll: float = 0.1) -> None:
        self.path = Path(path)
        self.poll = poll

    async def run(self, ingress_queue: queue.Queue[Any]) -> None:
        read = 0  # the lines already applied
        while True:
            if self.path.exists():
                # A file read blocks, so it runs on a worker thread
                text = await asyncio.to_thread(self.path.read_text)
                # Only whole lines: a writer may be partway through the last one
                lines = text[: text.rfind("\n") + 1].splitlines()
                for line in lines[read:]:
                    try:
                        ingress_queue.put(parse_change(json.loads(line)))
                    except ValueError as error:  # also a line that is not JSON
                        logger.warning("Skipped a line of %s: %s", self.path, error)
                read = len(lines)
            await asyncio.sleep(self.poll)
```

A line that is not a change is logged as a warning and skipped, so one bad message does not stop the run. You need no way to stop: desflow ends `run` when the simulation ends.

### Use Them

Your connector goes where any other goes. What you write under `config` are the arguments of your class. This sink takes only events, with [`when`](../../user-guide/live-runs-and-connectors/egress.md#choose-what-each-sink-gets):

=== "YAML"

    ```yaml title="docs/snippets/yaml/write_a_connector.yaml:connectors"
    ingress:
      - type: !python write_a_connector_logic.JsonlIngress
        config: {path: changes.jsonl}

    egress:
      - type: !python write_a_connector_logic.CsvEgress
        when: events  # events only; the readings of telemetry stay out of the file
        config: {path: events.csv, columns: [status, event_type]}
    ```

    The classes are in `write_a_connector_logic.py`, beside the blueprint. `type: !python` names the class, and the loader builds it with `config` as its arguments.

=== "Builder"

    ```python title="docs/snippets/guides/write_a_connector.py:builder"
    app = (
        SimulationContext(sim_id="Shop", factor=0.05, random_seed=42)
        .add_resource("packers", current_cap=1, max_cap=3)
        .add_service("packing", dist="constant", value=1.5)
        .add_arrival("orders", dist="constant", value=1.0)
        .add_ingress(JsonlIngress("changes.jsonl"))
        .add_egress(
            CsvEgress("events.csv", columns=["status", "event_type"]),
            when=lambda record: record["stream_type"] == "event",  # no telemetry
        )
    )

    @app.task(service_id="packing", resource_id="packers")
    def pack_order(task_id: int):
        return {"event_type": "order_packed"}

    @app.arrival_loop("orders")
    def order_generator(context: SimulationContext):
        while True:
            order = yield context.wait_for_arrival("orders")
            context.spawn(pack_order(context.next_instance("pack_order"), entity=order))

    app.run(until=20)
    ```

=== "Low-level"

    ```python title="docs/snippets/guides/write_a_connector_low_level.py:low-level"
    env = DynamicRealtimeEnvironment(factor=0.05)
    env.registry.register_sim_parameter(
        SimParameter(
            sim_id="Shop",
            service={"packing": DistributionConfig(dist="constant", value=1.5)},
            resources={"packers": CapacityConfig(current_cap=1, max_cap=3)},
        )
    )
    env.setup_ingress([JsonlIngress("changes.jsonl")])
    env.setup_egress(
        [CsvEgress("events.csv", columns=["status", "event_type"])],
        predicates=[lambda record: record["stream_type"] == "event"],  # no telemetry
    )
    packers = DynamicResource(env, "Shop", "packers")

    def order(env, number):
        key, path_id = f"orders-{number}", "Shop.service.packing"
        env.publish_event(
            key,
            {
                "path_id": path_id,
                "sim_id": "Shop",
                "service": "packing",
                "status": "queued",
            },
            "pack_order",
            number - 1,
        )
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
                "pack_order",
                number - 1,
            )
            yield env.timeout(1.5)
        env.publish_event(key, {"event_type": "order_packed"}, "pack_order", number - 1)

    def arrivals(env):
        number = 0
        while True:
            yield env.timeout(1.0)
            number += 1
            env.process(order(env, number))

    env.process(arrivals(env))
    try:
        env.run(until=20)
    finally:
        env.teardown()  # writes what is still buffered and stops the threads
    ```

    The low-level API attaches the same objects with `setup_ingress` and `setup_egress`, and `teardown` waits for the CSV sink to write what is still queued.

The shop runs at `factor: 0.05`, so 20 simulated seconds take one real second. At `factor: 0` the run could be over before the source has read anything.

---

## Check the Result

An order comes every second and takes 1.5 seconds, too much for one packer. The file `changes.jsonl` holds one change: 2 packers. These are the first rows of `events.csv`:

```text
sim_ts,key,task,status,event_type
1.0,orders-1,pack_order,queued,
1.0,orders-1,pack_order,started,
2.0,orders-2,pack_order,queued,
2.0,orders-2,pack_order,started,
2.5,orders-1,pack_order,,order_packed
```

`orders-2` starts at 2 seconds, while `orders-1` is still being packed. So the second packer is there, and the source works. After 20 seconds the file has 56 rows: 19 `queued`, 19 `started` and 18 `order_packed`.

To run it, save the files that your tab names from [Full Files](#full-files) in one folder:

=== "YAML"

    Save `write_a_connector.yaml` and `write_a_connector_logic.py`. The first line writes the change that the ingress reads. The blueprint does not write it:

    ```bash
    echo '{"path": "Shop.resources.packers.current_cap", "value": 2}' > changes.jsonl
    desflow run write_a_connector.yaml
    head -n 6 events.csv
    wc -l events.csv
    ```

    ```text
    sim_ts,key,task,status,event_type
    1.0,orders-1,pack_order,queued,
    1.0,orders-1,pack_order,started,
    2.0,orders-2,pack_order,queued,
    2.0,orders-2,pack_order,started,
    2.5,orders-1,pack_order,,order_packed
          57 events.csv
    ```

    The 57 lines are the header and the 56 rows. The spaces before the count depend on your system.

=== "Builder"

    Save `write_a_connector.py`, `write_a_connector_logic.py` and the blueprint `write_a_connector.yaml`, because the script runs the YAML form first. `python write_a_connector.py` writes `changes.jsonl`, runs the YAML form and then the builder form, and prints the packers' units at the end and the number of rows in `events.csv` for each:

    ```text
    yaml_form       packers: 2, rows in events.csv: 56
    builder_form    packers: 2, rows in events.csv: 56
    ```

=== "Low-level"

    Save `write_a_connector_low_level.py` and `write_a_connector_logic.py`. `python write_a_connector_low_level.py` does the same for the low-level form:

    ```text
    low_level_form  packers: 2, rows in events.csv: 56
    ```

---

## Full Files

Every form uses the two connectors in `write_a_connector_logic.py` unchanged. Put it, the blueprint and the scripts in one folder, and run the scripts from there.

??? example "Full files"

    ```python title="docs/snippets/yaml/write_a_connector_logic.py"
    """Python for write_a_connector.yaml: an egress that writes events to a CSV file and
    an ingress that follows a JSON Lines file of changes, as the connector guide
    builds them."""

    import asyncio
    import csv
    import json
    import logging
    import queue
    from pathlib import Path
    from typing import IO, Any

    from desflow.connectors.egress.base import BaseEgress
    from desflow.connectors.ingress.base import BaseIngress, parse_change

    logger = logging.getLogger(__name__)


    class CsvEgress(BaseEgress):
        """Writes one CSV row per record it is given: its time, key and task, then the
        payload fields that `columns` names. The sink's `when` keeps telemetry out."""

        def __init__(self, path: str, columns: list[str]) -> None:
            self.path = Path(path)
            self.columns = list(columns)
            self.active_tasks = 0  # teardown waits while a write is in progress

        async def run(self, egress_queue: queue.Queue[list[dict[str, Any]]]) -> None:
            with self.path.open("w", newline="") as file:
                writer = csv.writer(file)
                writer.writerow(["sim_ts", "key", "task", *self.columns])
                while True:
                    try:
                        batch = egress_queue.get_nowait()
                    except queue.Empty:
                        await asyncio.sleep(0.1)  # let the other connectors run
                        continue
                    self.active_tasks += 1
                    try:
                        rows = [self._row(record) for record in batch]
                        # A file write blocks, so it runs on a worker thread
                        await asyncio.to_thread(self._write, file, writer, rows)
                    finally:
                        self.active_tasks -= 1

        def _row(self, record: dict[str, Any]) -> list[Any]:
            value = record["value"] if isinstance(record.get("value"), dict) else {}
            fields = [value.get(column) for column in self.columns]
            return [record["sim_ts"], record.get("key"), record.get("task"), *fields]

        @staticmethod
        def _write(file: IO[str], writer: Any, rows: list[list[Any]]) -> None:
            writer.writerows(rows)
            file.flush()


    class JsonlIngress(BaseIngress):
        """Follows a JSON Lines file and applies each line it adds, such as
        `{"path": "Shop.resources.packers.current_cap", "value": 2}`."""

        def __init__(self, path: str, poll: float = 0.1) -> None:
            self.path = Path(path)
            self.poll = poll

        async def run(self, ingress_queue: queue.Queue[Any]) -> None:
            read = 0  # the lines already applied
            while True:
                if self.path.exists():
                    # A file read blocks, so it runs on a worker thread
                    text = await asyncio.to_thread(self.path.read_text)
                    # Only whole lines: a writer may be partway through the last one
                    lines = text[: text.rfind("\n") + 1].splitlines()
                    for line in lines[read:]:
                        try:
                            ingress_queue.put(parse_change(json.loads(line)))
                        except ValueError as error:  # also a line that is not JSON
                            logger.warning("Skipped a line of %s: %s", self.path, error)
                    read = len(lines)
                await asyncio.sleep(self.poll)


    ```

    === "YAML"

        ```yaml title="docs/snippets/yaml/write_a_connector.yaml"
        # The connector guide: a shop whose packers follow a file of changes and
        # whose events go to a CSV file, through two connectors of its own.
        # Write changes.jsonl first (the line is in the Check the Result section of the page),
        # then run it with: desflow run write_a_connector.yaml
        # In a folder with no changes.jsonl, it keeps one packer.
        simulation:
          sim_id: Shop
          factor: 0.05  # 20 simulation seconds a second, so the file is read during the run
          random_seed: 42

        resources:
          packers: {current_cap: 1, max_cap: 3}

        services:
          packing: {dist: constant, value: 1.5 s}

        arrivals:
          orders: {dist: constant, value: 1 s, spawn: pack_order}

        tasks:
          pack_order:
            service: packing
            resource: packers
            payload: {event_type: order_packed}

        ingress:
          - type: !python write_a_connector_logic.JsonlIngress
            config: {path: changes.jsonl}

        egress:
          - type: !python write_a_connector_logic.CsvEgress
            when: events  # events only; the readings of telemetry stay out of the file
            config: {path: events.csv, columns: [status, event_type]}

        run: {until: 20 s}
        ```

    === "Builder"

        ```python title="docs/snippets/guides/write_a_connector.py"
        """A connector of your own: an egress that writes events to a CSV file and an ingress that
        follows a JSON Lines file of changes.

        An order arrives every second and each takes 1.5 seconds to pack, so one packer
        falls behind. Before the run, changes.jsonl holds one change that sets the packers to
        2. The ingress applies it at the start, and the events go to events.csv. Each
        function runs the shop in the current folder, in YAML or in the builder, and
        returns the packers' capacity at the end and the rows of events.csv.
        write_a_connector_low_level.py is the low-level API.
        """

        import csv
        import json
        import logging
        import sys
        from pathlib import Path

        from desflow import SimulationContext

        HERE = Path(__file__).resolve().parent
        sys.path.insert(0, str(HERE))  # write_a_connector_logic.py is beside the blueprint
        from write_a_connector_logic import CsvEgress, JsonlIngress  # noqa: E402

        logging.basicConfig(
            level=logging.WARNING, format="%(levelname)s [%(asctime)s] %(message)s"
        )
        CHANGE = {"path": "Shop.resources.packers.current_cap", "value": 2}


        def _rows():
            with open("events.csv", newline="") as file:
                return list(csv.DictReader(file))


        def yaml_form():
            """The blueprint beside the classes."""
            Path("changes.jsonl").write_text(json.dumps(CHANGE) + "\n")
            app = SimulationContext.from_yaml(HERE / "write_a_connector.yaml")
            app.run()
            return app.get_resource("packers").capacity, _rows()


        def builder_form():
            """The same shop with the builder."""
            Path("changes.jsonl").write_text(json.dumps(CHANGE) + "\n")
            app = (
                SimulationContext(sim_id="Shop", factor=0.05, random_seed=42)
                .add_resource("packers", current_cap=1, max_cap=3)
                .add_service("packing", dist="constant", value=1.5)
                .add_arrival("orders", dist="constant", value=1.0)
                .add_ingress(JsonlIngress("changes.jsonl"))
                .add_egress(
                    CsvEgress("events.csv", columns=["status", "event_type"]),
                    when=lambda record: record["stream_type"] == "event",  # no telemetry
                )
            )

            @app.task(service_id="packing", resource_id="packers")
            def pack_order(task_id: int):
                return {"event_type": "order_packed"}

            @app.arrival_loop("orders")
            def order_generator(context: SimulationContext):
                while True:
                    order = yield context.wait_for_arrival("orders")
                    context.spawn(pack_order(context.next_instance("pack_order"), entity=order))

            app.run(until=20)
            return app.get_resource("packers").capacity, _rows()


        if __name__ == "__main__":
            for form in (yaml_form, builder_form):
                capacity, rows = form()
                print(
                    f"{form.__name__:15} packers: {capacity}, rows in events.csv: {len(rows)}"
                )
        ```

    === "Low-level"

        ```python title="docs/snippets/guides/write_a_connector_low_level.py"
        """A connector of your own, low-level API: the shop with the CSV egress and the JSON Lines
        ingress of write_a_connector_logic.py.

        The low-level version of write_a_connector.py. Before the run, changes.jsonl holds one
        change that sets the packers to 2. `low_level_form` runs the shop in the current
        folder and returns the packers' capacity at the end and the rows of events.csv.
        """

        import csv
        import json
        import logging
        import sys
        from pathlib import Path

        from desflow import (
            CapacityConfig,
            DistributionConfig,
            DynamicRealtimeEnvironment,
            DynamicResource,
            SimParameter,
        )

        HERE = Path(__file__).resolve().parent
        sys.path.insert(0, str(HERE))  # write_a_connector_logic.py is beside the blueprint
        from write_a_connector_logic import CsvEgress, JsonlIngress  # noqa: E402

        logging.basicConfig(
            level=logging.WARNING, format="%(levelname)s [%(asctime)s] %(message)s"
        )
        CHANGE = {"path": "Shop.resources.packers.current_cap", "value": 2}


        def _rows():
            with open("events.csv", newline="") as file:
                return list(csv.DictReader(file))


        def low_level_form():
            """The same shop with the environment and the resource."""
            Path("changes.jsonl").write_text(json.dumps(CHANGE) + "\n")
            env = DynamicRealtimeEnvironment(factor=0.05)
            env.registry.register_sim_parameter(
                SimParameter(
                    sim_id="Shop",
                    service={"packing": DistributionConfig(dist="constant", value=1.5)},
                    resources={"packers": CapacityConfig(current_cap=1, max_cap=3)},
                )
            )
            env.setup_ingress([JsonlIngress("changes.jsonl")])
            env.setup_egress(
                [CsvEgress("events.csv", columns=["status", "event_type"])],
                predicates=[lambda record: record["stream_type"] == "event"],  # no telemetry
            )
            packers = DynamicResource(env, "Shop", "packers")

            def order(env, number):
                key, path_id = f"orders-{number}", "Shop.service.packing"
                env.publish_event(
                    key,
                    {
                        "path_id": path_id,
                        "sim_id": "Shop",
                        "service": "packing",
                        "status": "queued",
                    },
                    "pack_order",
                    number - 1,
                )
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
                        "pack_order",
                        number - 1,
                    )
                    yield env.timeout(1.5)
                env.publish_event(key, {"event_type": "order_packed"}, "pack_order", number - 1)

            def arrivals(env):
                number = 0
                while True:
                    yield env.timeout(1.0)
                    number += 1
                    env.process(order(env, number))

            env.process(arrivals(env))
            try:
                env.run(until=20)
            finally:
                env.teardown()  # writes what is still buffered and stops the threads
            return packers.capacity, _rows()


        if __name__ == "__main__":
            capacity, rows = low_level_form()
            print(f"low_level_form  packers: {capacity}, rows in events.csv: {len(rows)}")
        ```
