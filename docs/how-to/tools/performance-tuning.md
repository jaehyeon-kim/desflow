# Tune Performance

You want a lot of records, and soon. On a laptop, desflow makes 60,000 to 100,000 a second with a small model and a fixed text as its payload, if nothing holds it back. An order makes three records in each task: queued, started and finished. Every generated field costs time: with one `sequence` it was 37,000 a second, and with four fields, one of them a `lookup`, 25,000. [Orders that wait for their items](../generate-data/look-up-other-records.md#give-an-order-several-items) make about 25,000 too. These are the things that hold a run back. For data that is too much for one run, see [Months of Data, Large Files](../records-and-kafka/data-at-scale.md).

---

## Before You Start

- [Clocks, Start and End of a Run](../../user-guide/time-and-pacing/index.md) explains `factor`.
- [Choose a Sink (Egress)](../../user-guide/live-runs-and-connectors/egress.md) explains sinks and their batches.

---

## Steps

1. **Do not wait for the clock.** Set `factor: 0`, and no `go_live_at`.
2. **Measure only what you read.** `stats: minimal` costs little, while `typical` and `all` do work at every step of every order. See [Built-in Statistics](../../user-guide/results/statistics.md#choose-a-level).
3. **Do not print.** The console writes a line for each record. A file costs less.
4. **Write large batches to files.** Each batch becomes a file, so set `batch_size` to 10,000 or so. For Kafka, a small one is fine.
5. **For a large model, call `gc.freeze()` before the run.** Python then no longer checks the objects of the model for garbage. It saved us about 9 percent.

Try it with this shop. It gets ten orders a second and has 25 packers:

=== "YAML"

    ```yaml title="docs/snippets/yaml/performance_tuning.yaml:shop"
    simulation:
      sim_id: Shop
      factor: 0  # no wall clock to wait for
      random_seed: 42

    resources:
      packers: {current_cap: 25, max_cap: 25}

    services:
      packing: {dist: normal, mean: 2 s, std: 0.4 s}

    arrivals:
      orders: {dist: exponential, rate: 10, spawn: pack_order}

    tasks:
      pack_order:
        service: packing
        resource: packers
        payload: {event_type: order_packed}

    # minimal: readings every 10 s, not the costlier task statistics
    stats: {level: minimal, interval: 10}

    run: {until: 1 h}
    ```

=== "Builder"

    ```python title="docs/snippets/guides/performance_tuning.py:shop"
    def shop() -> SimulationContext:
        """Ten orders a second and 25 packers, with no sink of its own."""
        app = (
            # factor 0: no wall clock to wait for
            SimulationContext(sim_id="Shop", factor=0, random_seed=42)
            .add_resource("packers", current_cap=25, max_cap=25)
            .add_service("packing", dist="normal", mean=2.0, std=0.4)
            .add_arrival("orders", dist="exponential", rate=10.0)
            # minimal: readings every 10 s, not the costlier task statistics
            .with_stats("minimal", interval=10)
        )

        @app.task(service_id="packing", resource_id="packers")
        def pack_order(task_id: int):
            return {"event_type": "order_packed"}

        @app.arrival_loop("orders")
        def order_loop(context: SimulationContext):
            while True:
                order = yield context.wait_for_arrival("orders")
                context.spawn(pack_order(context.next_instance("pack_order"), entity=order))

        return app
    ```

=== "Low-level"

    ```python title="docs/snippets/guides/performance_tuning_low_level.py:shop"
    def pack_order(env, packers, sampler, key, task_id):
        path_id, stats = "Shop.service.packing", env.stats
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
        stats.task_queued("pack_order", task_id)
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
            stats.task_started("pack_order", task_id)
            yield env.timeout(sampler.sample(env.registry.get_config(path_id)))
            env.publish_event(key, {"event_type": "order_packed"}, "pack_order", task_id)
            stats.task_finished("pack_order", task_id)


    def orders(env, packers, sampler):
        gap = env.registry.get_config("Shop.arrival.orders")
        for number in itertools.count(1):
            yield env.timeout(sampler.sample(gap))
            env.process(pack_order(env, packers, sampler, f"orders-{number}", number - 1))


    def shop(egress: list) -> DynamicRealtimeEnvironment:
        """Ten orders a second and 25 packers, publishing to the sinks given."""
        env = DynamicRealtimeEnvironment(factor=0)  # no wall clock to wait for
        env.registry.register_sim_parameter(PARAMS)
        env.setup_egress(egress)
        # minimal: readings every 10 s, not the costlier task statistics
        env.setup_stats("Shop", "minimal", interval=10)
        packers = DynamicResource(env, "Shop", "packers")
        env.process(orders(env, packers, Sampler(seed=42)))
        return env
    ```

---

## Check the Result

Save the files of your form from [Full Files](#full-files) in one folder. The function below adds a sink that only counts, runs the model, and says how many records it made in a second:

=== "YAML"

    ```python title="docs/snippets/guides/performance_tuning.py:blueprint"
    app = SimulationContext.from_yaml(path)  # a context, as the builder makes one
    return throughput(app, until=3600)
    ```

    The YAML form uses the function of the Builder tab:

    ```bash
    python performance_tuning.py yaml
    ```

=== "Builder"

    ```python title="docs/snippets/guides/performance_tuning.py:measure"
    def throughput(app: SimulationContext, until: float) -> dict:
        """Runs a model with a counting sink: the record count and the records per second."""
        count = Count()
        app.add_egress(count)
        gc.collect()
        gc.freeze()  # leave the objects built so far out of garbage collection
        started = time.perf_counter()
        app.run(until=until)
        seconds = time.perf_counter() - started
        gc.unfreeze()
        return {"records": count.records, "per_second": round(count.records / seconds)}
    ```

    Run it:

    ```bash
    python performance_tuning.py
    ```

=== "Low-level"

    ```python title="docs/snippets/guides/performance_tuning_low_level.py:measure"
    def throughput(until: float) -> dict:
        """Runs the shop with a counting sink: the record count and the records per second."""
        count = Count()
        env = shop([count])
        gc.collect()
        gc.freeze()  # leave the objects built so far out of garbage collection
        started = time.perf_counter()
        env.run(until=until)
        env.teardown()  # waits until the sink has taken every batch
        seconds = time.perf_counter() - started
        gc.unfreeze()
        return {"records": count.records, "per_second": round(count.records / seconds)}
    ```

    It takes the counting sink from `performance_tuning.py`, so keep that file beside it:

    ```bash
    python performance_tuning_low_level.py
    ```

One simulated hour gives **110,070** records in every form. The speed depends on your machine:

```text
{'records': 110070, 'per_second': 98264}
```

**What does a real sink cost?** In our benchmark, a run that takes 1.1 seconds with a sink that only counts takes 1.3 with Parquet files and 3.6 with Kafka on the same machine. So look at the sink first when a run is slow. [Benchmarks](https://github.com/jaehyeon-kim/desflow/blob/main/benchmarks/README.md) has all measurements, and how to repeat them on your machine.

### How Far One Run Goes

| Limit | What it is | More |
|---|---|---|
| Processor | a run uses one core, and more cores do not make it faster. Several runs at the same time use several cores | [Split a Large Job](../records-and-kafka/data-at-scale.md#split-a-large-job) |
| Memory | up to about 1 GB, when the sink is slower than the model | [Choose a Setup](../../server/workers.md#choose-a-setup) |
| Real time | a run that falls behind the clock stops, unless you allow it to be late | [Strict Pacing](../../user-guide/time-and-pacing/clocks-and-pacing.md#strict-pacing) |
| A sink that breaks | what is lost, and what arrives twice | [What Is Lost or Arrives Twice](../../user-guide/live-runs-and-connectors/egress.md#what-is-lost-or-arrives-twice) |

---

## Full Files

??? example "Full files"

    === "YAML"

        ```yaml title="docs/snippets/yaml/performance_tuning.yaml"
        # The Tune Performance guide: ten orders a second and 25 packers, with no sink of its
        # own. performance_tuning.py measures it with a counting sink.
        simulation:
          sim_id: Shop
          factor: 0  # no wall clock to wait for
          random_seed: 42

        resources:
          packers: {current_cap: 25, max_cap: 25}

        services:
          packing: {dist: normal, mean: 2 s, std: 0.4 s}

        arrivals:
          orders: {dist: exponential, rate: 10, spawn: pack_order}

        tasks:
          pack_order:
            service: packing
            resource: packers
            payload: {event_type: order_packed}

        # minimal: readings every 10 s, not the costlier task statistics
        stats: {level: minimal, interval: 10}

        run: {until: 1 h}
        ```

    === "Builder"

        ```python title="docs/snippets/guides/performance_tuning.py"
        """The Tune Performance guide: records per second of a model, without its sinks.

        python performance_tuning.py prints the records a one-hour run of the shop below
        published, and how many a second. With the argument yaml, `blueprint()` measures
        performance_tuning.yaml, which must be beside the script.
        """

        import asyncio
        import gc
        import queue
        import sys
        import time

        from desflow import SimulationContext


        class Count:
            """An egress that counts the records it receives and keeps none."""

            def __init__(self):
                self.records = 0

            async def run(self, egress_queue):
                try:
                    while True:
                        try:
                            self.records += len(egress_queue.get_nowait())
                        except queue.Empty:
                            await asyncio.sleep(0.01)
                except asyncio.CancelledError:
                    pass


        def shop() -> SimulationContext:
            """Ten orders a second and 25 packers, with no sink of its own."""
            app = (
                # factor 0: no wall clock to wait for
                SimulationContext(sim_id="Shop", factor=0, random_seed=42)
                .add_resource("packers", current_cap=25, max_cap=25)
                .add_service("packing", dist="normal", mean=2.0, std=0.4)
                .add_arrival("orders", dist="exponential", rate=10.0)
                # minimal: readings every 10 s, not the costlier task statistics
                .with_stats("minimal", interval=10)
            )

            @app.task(service_id="packing", resource_id="packers")
            def pack_order(task_id: int):
                return {"event_type": "order_packed"}

            @app.arrival_loop("orders")
            def order_loop(context: SimulationContext):
                while True:
                    order = yield context.wait_for_arrival("orders")
                    context.spawn(pack_order(context.next_instance("pack_order"), entity=order))

            return app


        def throughput(app: SimulationContext, until: float) -> dict:
            """Runs a model with a counting sink: the record count and the records per second."""
            count = Count()
            app.add_egress(count)
            gc.collect()
            gc.freeze()  # leave the objects built so far out of garbage collection
            started = time.perf_counter()
            app.run(until=until)
            seconds = time.perf_counter() - started
            gc.unfreeze()
            return {"records": count.records, "per_second": round(count.records / seconds)}


        def blueprint(path: str = "performance_tuning.yaml") -> dict:
            """The same measure of the blueprint, which loads as a context."""
            app = SimulationContext.from_yaml(path)  # a context, as the builder makes one
            return throughput(app, until=3600)


        if __name__ == "__main__":
            print(blueprint() if sys.argv[1:] == ["yaml"] else throughput(shop(), until=3600))
        ```

    === "Low-level"

        ```python title="docs/snippets/guides/performance_tuning_low_level.py"
        """The Tune Performance guide, low-level API: records per second of a model, without
        its sinks.

        python performance_tuning_low_level.py prints the records a one-hour run of the shop
        below published, and how many a second.
        """

        import gc
        import itertools
        import time

        from desflow import (
            CapacityConfig,
            DistributionConfig,
            DynamicRealtimeEnvironment,
            DynamicResource,
            Sampler,
            SimParameter,
        )
        from performance_tuning import Count

        PARAMS = SimParameter(
            sim_id="Shop",
            arrival={"orders": DistributionConfig(dist="exponential", rate=10.0)},
            service={"packing": DistributionConfig(dist="normal", mean=2.0, std=0.4)},
            resources={"packers": CapacityConfig(current_cap=25, max_cap=25)},
        )


        def pack_order(env, packers, sampler, key, task_id):
            path_id, stats = "Shop.service.packing", env.stats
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
            stats.task_queued("pack_order", task_id)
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
                stats.task_started("pack_order", task_id)
                yield env.timeout(sampler.sample(env.registry.get_config(path_id)))
                env.publish_event(key, {"event_type": "order_packed"}, "pack_order", task_id)
                stats.task_finished("pack_order", task_id)


        def orders(env, packers, sampler):
            gap = env.registry.get_config("Shop.arrival.orders")
            for number in itertools.count(1):
                yield env.timeout(sampler.sample(gap))
                env.process(pack_order(env, packers, sampler, f"orders-{number}", number - 1))


        def shop(egress: list) -> DynamicRealtimeEnvironment:
            """Ten orders a second and 25 packers, publishing to the sinks given."""
            env = DynamicRealtimeEnvironment(factor=0)  # no wall clock to wait for
            env.registry.register_sim_parameter(PARAMS)
            env.setup_egress(egress)
            # minimal: readings every 10 s, not the costlier task statistics
            env.setup_stats("Shop", "minimal", interval=10)
            packers = DynamicResource(env, "Shop", "packers")
            env.process(orders(env, packers, Sampler(seed=42)))
            return env


        def throughput(until: float) -> dict:
            """Runs the shop with a counting sink: the record count and the records per second."""
            count = Count()
            env = shop([count])
            gc.collect()
            gc.freeze()  # leave the objects built so far out of garbage collection
            started = time.perf_counter()
            env.run(until=until)
            env.teardown()  # waits until the sink has taken every batch
            seconds = time.perf_counter() - started
            gc.unfreeze()
            return {"records": count.records, "per_second": round(count.records / seconds)}


        if __name__ == "__main__":
            print(throughput(until=3600))
        ```
