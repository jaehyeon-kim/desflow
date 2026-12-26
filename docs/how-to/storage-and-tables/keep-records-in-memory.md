# Keep Records in Memory

You want the records in the same Python program, for example to train a model or to draw a chart. Writing a file and reading it again is a detour. `InMemoryEgress` keeps the records and gives them to you as tables when the run is over.

---

## Before You Start

- [Record Fields and Telemetry](../../reference/records-and-telemetry.md) explains the fields of a record.
- Install the extra, because the tables are `pyarrow` tables: `pip install "desflow[parquet]"`.
- For pandas, `pip install pandas`.

---

## Steps

### Add the Sink

Your program adds the sink, runs the model and reads the sink:

=== "YAML"

    The blueprint names no sink:

    ```yaml title="docs/snippets/yaml/keep_records_in_memory.yaml"
    # The Keep Records in Memory guide: one packer, orders about every 2 seconds, and
    # readings every 30 seconds. It names no sink, because a blueprint cannot name
    # InMemoryEgress: keep_records_in_memory_yaml.py loads it and adds the sink.
    # Run it with: python keep_records_in_memory_yaml.py
    simulation: {sim_id: Shop, factor: 0, random_seed: 42}

    resources:
      packers: {current_cap: 1, max_cap: 1}

    services:
      packing: {dist: constant, value: 1.5}

    arrivals:
      orders: {dist: exponential, rate: 0.5, spawn: pack_order}

    tasks:
      pack_order:
        service: packing
        resource: packers
        # The finished event is the order record
        payload:
          order_id: {gen: sequence}
          amount: 19.99

    # Readings every 30 seconds, as telemetry
    stats: {level: minimal, interval: 30}

    run: {until: 120}
    ```

    A blueprint cannot name this sink, because `desflow run` has no program that could take the tables. So load the blueprint in Python and add the sink there:

    ```python title="docs/snippets/guides/keep_records_in_memory_yaml.py:run"
    from keep_records_in_memory import show

    from desflow import InMemoryEgress, SimulationContext

    sink = InMemoryEgress()
    app = SimulationContext.from_yaml("keep_records_in_memory.yaml")
    app.add_egress(sink)

    if __name__ == "__main__":
        app.run()  # until 120, from the blueprint
        show(sink)
    ```

=== "Builder"

    ```python title="docs/snippets/guides/keep_records_in_memory.py:shop"
    from desflow import InMemoryEgress, SimulationContext


    def build_shop(sink: InMemoryEgress) -> SimulationContext:
        """One packer, orders about every 2 seconds, records kept in the sink."""
        app = (
            SimulationContext(sim_id="Shop", factor=0, random_seed=42)
            .add_resource("packers", current_cap=1, max_cap=1)
            .add_service("packing", dist="constant", value=1.5)
            .add_arrival("orders", dist="exponential", rate=0.5)
            # Readings every 30 seconds, as telemetry
            .with_stats("minimal", interval=30)
            .add_egress(sink)
        )

        @app.task(service_id="packing", resource_id="packers")
        def pack_order(task_id: int, entity):
            # The finished event is the order record
            return {"order_id": task_id, "amount": 19.99}

        @app.arrival_loop("orders")
        def orders(context: SimulationContext):
            while True:
                order = yield context.wait_for_arrival("orders")
                context.spawn(pack_order(context.next_instance("pack_order"), entity=order))

        return app


    sink = InMemoryEgress()
    app = build_shop(sink)

    if __name__ == "__main__":
        app.run(until=120)
        show(sink)
    ```

=== "Low-level"

    Read the sink after `teardown()`, which hands it the last records:

    ```python title="docs/snippets/guides/keep_records_in_memory_low_level.py:shop"
    from keep_records_in_memory import show

    from desflow import InMemoryEgress


    def build_shop(sink: InMemoryEgress) -> DynamicRealtimeEnvironment:
        """One packer, orders about every 2 seconds, records kept in the sink."""
        env = DynamicRealtimeEnvironment(factor=0)
        env.registry.register_sim_parameter(PARAMS)
        env.setup_egress([sink])
        # Readings every 30 seconds, as telemetry
        env.setup_stats("Shop", "minimal", interval=30)
        packers = DynamicResource(env, "Shop", "packers")
        env.process(orders(env, packers, Sampler(seed=42)))
        return env


    if __name__ == "__main__":
        sink = InMemoryEgress()
        env = build_shop(sink)
        try:
            env.run(until=120)
        finally:
            env.teardown()  # hands the sink the last records
        show(sink)
    ```

Keep the run under `if __name__ == "__main__":`. Commands such as `desflow check` load the file without running it, and would otherwise find an empty table.

### Read the Tables

`sink.table(name)` gives you one table, and `sink.tables()` all of them:

- `events`: one row for each event. The fields of your payload are columns, here `order_id` and `amount`.
- `telemetry`: one row for each measurement, with its `path_id` and `value`.
- `steps`: the readings of `run.steps` and `run.segments`, if the model has them.
- `labels` and `trace`: only for a sink added with `when="labels"` or `when="trace"`.

A row that has no value for a column is empty there. If you run the model again, the tables start empty. The records of the whole run are in memory, so for a long run [write files](cloud-storage.md) instead.

**In a notebook,** put the model into one cell and `app.run()` with `sink.table("events").to_pandas()` into the next, without the line `if __name__ == "__main__":`. You can run the second cell as often as you like.

This function prints each table and converts the events to pandas:

```python title="docs/snippets/guides/keep_records_in_memory.py:show"
import pandas as pd

from desflow import InMemoryEgress


def show(sink: InMemoryEgress) -> None:
    """Prints each table the run filled, and the type of `order_id` in pandas."""
    for name, table in sink.tables().items():
        print(f"{name}: {table.num_rows} rows, {table.num_columns} columns")
    events = sink.table("events")
    # The queued and started events have no order_id, so the column holds nulls
    print("to_pandas():", events.to_pandas()["order_id"].dtype)
    arrow = events.to_pandas(types_mapper=pd.ArrowDtype)
    print("types_mapper=pd.ArrowDtype:", arrow["order_id"].dtype)
```

### Convert to pandas

`table.to_pandas()` gives a DataFrame. One thing may surprise you: `order_id` becomes `float64`. The `queued` and `started` events have no order id, and a whole number in NumPy cannot be empty. With `table.to_pandas(types_mapper=pd.ArrowDtype)` it stays a whole number, `int64[pyarrow]`, and the empty ones are `<NA>`.

The event of a finished task has your payload and no `status`, so that column is empty there. Fill it before you use `pivot`: `frame["status"].fillna("finished")`.

The tables are pyarrow tables, so other libraries read them too, such as polars with `polars.from_arrow(table)`.

[Use pandas](../analysis/analyse-the-event-log.md#use-pandas) works out the wait of each order from such a table and draws it. **With a warm-up, the records start after it.** An order that arrived before has no `queued` record, so its wait is missing. The longer the queue was at the end of the warm-up, the further a mean wait from the records is from `wait_mean`.

---

## Check the Result

Save the files of your form from [Full Files](#full-files) in one folder. All forms need `keep_records_in_memory.py`, which holds `show`:

=== "YAML"

    The files are `keep_records_in_memory.yaml`, `keep_records_in_memory_yaml.py` and `keep_records_in_memory.py`:

    ```bash
    python keep_records_in_memory_yaml.py
    ```

=== "Builder"

    The file is `keep_records_in_memory.py`:

    ```bash
    python keep_records_in_memory.py
    ```

=== "Low-level"

    The files are `keep_records_in_memory_low_level.py` and `keep_records_in_memory.py`:

    ```bash
    python keep_records_in_memory_low_level.py
    ```

```text
events: 134 rows, 12 columns
telemetry: 20 rows, 5 columns
to_pandas(): float64
types_mapper=pd.ArrowDtype: int64[pyarrow]
```

In two minutes 45 orders came and 44 were packed: 45 `queued`, 45 `started` and 44 finished events make 134. The low-level form prints 16 rows of telemetry and not 20, because only a task of the other two forms reports `in_progress`.

---

## Full Files

??? example "Full files"

    === "YAML"

        ```yaml title="docs/snippets/yaml/keep_records_in_memory.yaml"
        # The Keep Records in Memory guide: one packer, orders about every 2 seconds, and
        # readings every 30 seconds. It names no sink, because a blueprint cannot name
        # InMemoryEgress: keep_records_in_memory_yaml.py loads it and adds the sink.
        # Run it with: python keep_records_in_memory_yaml.py
        simulation: {sim_id: Shop, factor: 0, random_seed: 42}

        resources:
          packers: {current_cap: 1, max_cap: 1}

        services:
          packing: {dist: constant, value: 1.5}

        arrivals:
          orders: {dist: exponential, rate: 0.5, spawn: pack_order}

        tasks:
          pack_order:
            service: packing
            resource: packers
            # The finished event is the order record
            payload:
              order_id: {gen: sequence}
              amount: 19.99

        # Readings every 30 seconds, as telemetry
        stats: {level: minimal, interval: 30}

        run: {until: 120}
        ```

        ```python title="docs/snippets/guides/keep_records_in_memory_yaml.py"
        """The Keep Records in Memory guide, YAML: the blueprint run with an in-memory sink.

        A blueprint cannot name InMemoryEgress, so this script loads
        keep_records_in_memory.yaml with SimulationContext.from_yaml() and adds the sink with
        add_egress(). python keep_records_in_memory_yaml.py runs the blueprint and prints what
        keep_records_in_memory.py prints. Both files must be beside it.
        """

        # ruff: noqa: E402

        import logging

        logging.basicConfig(level=logging.WARNING)

        from keep_records_in_memory import show

        from desflow import InMemoryEgress, SimulationContext

        sink = InMemoryEgress()
        app = SimulationContext.from_yaml("keep_records_in_memory.yaml")
        app.add_egress(sink)

        if __name__ == "__main__":
            app.run()  # until 120, from the blueprint
            show(sink)
        ```

        `show` is in `keep_records_in_memory.py`, in the Builder tab.

    === "Builder"

        ```python title="docs/snippets/guides/keep_records_in_memory.py"
        """The Keep Records in Memory guide, builder API: a run's records as pyarrow tables.

        The shop runs for two minutes with one packer and keeps its records in an
        InMemoryEgress. After the run, the script reads the events and the telemetry as
        pyarrow tables and converts the events to pandas, which must be installed
        (pip install pandas). python keep_records_in_memory.py prints the tables and the
        column types. keep_records_in_memory_yaml.py and keep_records_in_memory_low_level.py
        are the same shop from the YAML blueprint and in the low-level API; each imports
        `show` from this file, which must be beside it.
        """

        # ruff: noqa: E402

        import logging

        logging.basicConfig(level=logging.WARNING)

        import pandas as pd

        from desflow import InMemoryEgress


        def show(sink: InMemoryEgress) -> None:
            """Prints each table the run filled, and the type of `order_id` in pandas."""
            for name, table in sink.tables().items():
                print(f"{name}: {table.num_rows} rows, {table.num_columns} columns")
            events = sink.table("events")
            # The queued and started events have no order_id, so the column holds nulls
            print("to_pandas():", events.to_pandas()["order_id"].dtype)
            arrow = events.to_pandas(types_mapper=pd.ArrowDtype)
            print("types_mapper=pd.ArrowDtype:", arrow["order_id"].dtype)


        from desflow import InMemoryEgress, SimulationContext


        def build_shop(sink: InMemoryEgress) -> SimulationContext:
            """One packer, orders about every 2 seconds, records kept in the sink."""
            app = (
                SimulationContext(sim_id="Shop", factor=0, random_seed=42)
                .add_resource("packers", current_cap=1, max_cap=1)
                .add_service("packing", dist="constant", value=1.5)
                .add_arrival("orders", dist="exponential", rate=0.5)
                # Readings every 30 seconds, as telemetry
                .with_stats("minimal", interval=30)
                .add_egress(sink)
            )

            @app.task(service_id="packing", resource_id="packers")
            def pack_order(task_id: int, entity):
                # The finished event is the order record
                return {"order_id": task_id, "amount": 19.99}

            @app.arrival_loop("orders")
            def orders(context: SimulationContext):
                while True:
                    order = yield context.wait_for_arrival("orders")
                    context.spawn(pack_order(context.next_instance("pack_order"), entity=order))

            return app


        sink = InMemoryEgress()
        app = build_shop(sink)

        if __name__ == "__main__":
            app.run(until=120)
            show(sink)
        ```

    === "Low-level"

        ```python title="docs/snippets/guides/keep_records_in_memory_low_level.py"
        """The Keep Records in Memory guide, low-level API: the shop with an in-memory sink.

        The low-level version of the shop in keep_records_in_memory.py: one packer, orders
        about every 2 seconds, and readings every 30 seconds, kept in an
        InMemoryEgress. python keep_records_in_memory_low_level.py prints what
        keep_records_in_memory.py prints, with its `show`, so that file must be beside it.
        """

        # ruff: noqa: E402

        import itertools
        import logging

        from desflow import (
            CapacityConfig,
            DistributionConfig,
            DynamicRealtimeEnvironment,
            DynamicResource,
            Sampler,
            SimParameter,
        )

        logging.basicConfig(level=logging.WARNING)

        PARAMS = SimParameter(
            sim_id="Shop",
            arrival={"orders": DistributionConfig(dist="exponential", rate=0.5)},
            service={"packing": DistributionConfig(dist="constant", value=1.5)},
            resources={"packers": CapacityConfig(current_cap=1, max_cap=1)},
        )


        def pack_order(env, packers, sampler, key, task_id):
            path_id = "Shop.service.packing"
            env.publish_event(
                key,
                {
                    "path_id": path_id,
                    "sim_id": "Shop",
                    "service": "packing",
                    "status": "queued",
                },
                "pack_order",
                task_id,
            )
            with packers.request() as unit:
                yield unit
                env.publish_event(
                    key,
                    {
                        "path_id": path_id,
                        "sim_id": "Shop",
                        "service": "packing",
                        "status": "started",
                    },
                    "pack_order",
                    task_id,
                )
                yield env.timeout(sampler.sample(env.registry.get_config(path_id)))
                # The finished event is the order record
                order = {"order_id": task_id, "amount": 19.99}
                env.publish_event(key, order, "pack_order", task_id)


        def orders(env, packers, sampler):
            gap = env.registry.get_config("Shop.arrival.orders")
            for number in itertools.count(1):
                yield env.timeout(sampler.sample(gap))
                env.process(pack_order(env, packers, sampler, f"orders-{number}", number - 1))


        from keep_records_in_memory import show

        from desflow import InMemoryEgress


        def build_shop(sink: InMemoryEgress) -> DynamicRealtimeEnvironment:
            """One packer, orders about every 2 seconds, records kept in the sink."""
            env = DynamicRealtimeEnvironment(factor=0)
            env.registry.register_sim_parameter(PARAMS)
            env.setup_egress([sink])
            # Readings every 30 seconds, as telemetry
            env.setup_stats("Shop", "minimal", interval=30)
            packers = DynamicResource(env, "Shop", "packers")
            env.process(orders(env, packers, Sampler(seed=42)))
            return env


        if __name__ == "__main__":
            sink = InMemoryEgress()
            env = build_shop(sink)
            try:
                env.run(until=120)
            finally:
                env.teardown()  # hands the sink the last records
            show(sink)
        ```

        `show` is in `keep_records_in_memory.py`, in the Builder tab.
