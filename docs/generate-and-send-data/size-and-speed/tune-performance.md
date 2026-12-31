# Tune Performance

This page shows how to make a run faster. [Speed Figures](../../reference/performance/speed-figures.md) has the measured speed. For data that is too much for one run, see [Long and Large Runs](long-and-large-runs.md).

---

## Settings of a Fast Run

1. **Do not wait for the clock.** Set [`factor: 0`](../../build-a-model/time-and-run-control/index.md), and no `go_live_at`.
2. **Measure only what you read.** `stats: minimal` costs little, while `typical` and `all` do work at every step of every order. See [Built-in Statistics](../../run-a-study/measure-one-run/built-in-statistics.md#choose-a-level).
3. **Do not print.** The console writes a line for each record. A file costs less.
4. **Write large batches to files.** Each [batch](../write-records-out/choose-a-sink.md) becomes a file, so set `batch_size` to 10,000 or so. For Kafka, a small one is fine.
5. **For a large model, call `gc.freeze()` before the run.** Python then no longer checks the objects of the model for garbage.
6. **Use more than one core.** One run uses one. [Split a large job](long-and-large-runs.md#split-a-large-job) into separate runs, or into [runs that share data](runs-that-share-data.md). Give those the longest [window](runs-that-share-data.md#choose-the-window) that the model allows, because they wait for each other at the end of each one.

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

## Random Numbers

desflow draws the numbers of a [distribution](../../build-a-model/when-things-happen/arrivals-and-services.md#choose-a-distribution) in blocks of up to 256, because one number at a time takes longer. The numbers are the same either way, so a seed always gives the same run.

| Distribution | Drawn |
| --- | --- |
| `exponential`, `normal`, `lognormal`, `uniform`, `triangular`, `gamma`, `weibull`, `poisson`, `geometric` | in blocks |
| `empirical` with `values`, with or without `weights` | in blocks |
| `empirical` with `edges` and `counts` | one at a time, because each number takes two random draws: one for the bin and one for the place in it |
| `truncated_normal` | one at a time, because it draws again until a number is above `low` |

Two more cases are drawn one at a time:

- **A `std` of 0.** Use `constant`, which draws nothing.
- **Parameters that change at almost every draw.** A block holds for one set of parameters. After a change, desflow draws some numbers alone before it makes blocks again. A change now and then costs almost nothing.

---

## Low-level Models

YAML and Builder do both of these by themselves. A low-level model chooses them in its code:

- **Draw through the sampler.** `sampler.sample(env.registry.get_config(path))` draws in blocks. The distribution must be registered, with `register_sim_parameter`. A `DistributionConfig` that is not registered, `sampler.rng` and `sampler.generator(name)` give one number at a time.
- **Change a number with `registry.update`.** For a variable that holds a number it takes less time than `registry.change`, which also makes a report of the change and returns it. Use `change` when the model reads the report, or must stop at a refused value: `change` raises `ParamRejected`, and `update` writes a line to the log and goes on.

---

## Measure Your Model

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
{'records': 110070, 'per_second': 104275}
```

`desflow profile` shows which step of a run is the slowest, for a model in any form and with any sinks. [Read a Profile](../../reference/performance/read-a-profile.md) explains its output.

---

## Limits of One Run

Four things limit how fast one run goes, how large it gets and whether it reaches its end:

- **One processor core.** A run works on one event after the other, so a computer with more cores does not make it faster.
- **Memory.** When the model makes records faster than the sink writes them, they wait in memory, up to a million for each sink unless you change it. Then the model waits for the sink. For a model that keeps little itself, plan 1 GB for a long run. See [Backpressure and Failures](../write-records-out/choose-a-sink.md#backpressure-and-failures).
- **Real time.** With `factor: 1`, a second of the model takes a second on the clock. A run that cannot keep up stops with an error, unless `strict: false` lets it go on late. See [Strict Pacing](../../run-live/speed-and-pacing.md#strict-pacing).
- **A service that stays away.** A sink keeps its records and tries again while its service does not answer, for up to five minutes when it has answered before. A longer absence can end the run with an error. See [Delivery Guarantees](../write-records-out/choose-a-sink.md#delivery-guarantees).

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
