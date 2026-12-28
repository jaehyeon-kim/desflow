# Plant and Label a Fault

At 20 minutes the label printer jams. Packing an order takes 3 seconds in place of 1.5 until someone fixes the printer at 30 minutes. This page puts the fault into the run, labels it in the records, and compares the waits with a run without it.

The shop has one packer and gets an order every 2.5 seconds on average, for an hour.

---

## Label the Fault

The fault is a scenario, as in [Changing Demand](../inputs/changing-demand.md). It needs two steps: packing goes to 3 seconds, and later back to 1.5. Each step names a value by its **path**, here `Shop.service.packing.value`, the packing time of the shop:

=== "YAML"

    ```yaml title="docs/snippets/yaml/live_changes.yaml:jam"
    # The jam: 3 seconds of packing from 20 to 30 minutes, each change recorded
    scenario:
      - at: 20 min
        path: Shop.service.packing.value
        value: 3.0
        record: {intervention: printer_jam}
      - at: 30 min
        path: Shop.service.packing.value
        value: 1.5
        record: {intervention: printer_fixed}
    ```

=== "Builder"

    ```python title="docs/snippets/tutorials/live_changes.py:jam"
    # The jam: 3 seconds of packing from 20 to 30 minutes, each change recorded
    app.add_step(
        at="20 min",
        path="Shop.service.packing.value",
        value=3.0,
        record={"intervention": "printer_jam"},
    )
    app.add_step(
        at="30 min",
        path="Shop.service.packing.value",
        value=1.5,
        record={"intervention": "printer_fixed"},
    )
    ```

=== "Low-level"

    ```python title="docs/snippets/tutorials/live_changes_low_level.py:jam"
    # The jam: 3 seconds of packing from 20 to 30 minutes, each change recorded
    JAM = [
        Step(
            at=1200,
            path="Shop.service.packing.value",
            value=3.0,
            record={"intervention": "printer_jam"},
        ),
        Step(
            at=1800,
            path="Shop.service.packing.value",
            value=1.5,
            record={"intervention": "printer_fixed"},
        ),
    ]
    ```

    `run_scenario` is the SimPy process that applies the steps, started with `env.process`:

    ```python title="docs/snippets/tutorials/live_changes_low_level.py:run"
    # Each step applies before every other event at its time
    env.process(run_scenario(env, JAM, until=until))
    ```

    It waits on SimPy's clock with timeout events, as [SimPy and desflow](../../reference/simpy/index.md#environment-and-the-event-list) describes.

The `record` line does something a real shop cannot. It writes down the cause of each change in a record of its own, called a **label**. The labels go to a file of their own, so an alarm that you test on the events cannot read the answer. [Test an Alert](../../test-your-systems/test-an-alert.md) does such a test.

A change can also come from outside while the run goes on, from a file you edit, Kafka, Redis or a database. [Receive Messages (Ingress)](../../run-live/receive-messages.md) shows how.

[Change Values Live](../../run-live/change-values-live.md#find-the-path) shows how to list the paths of a model.

---

## Compare with a Run Without the Fault

To see what the jam did to the orders, run the same hour again without it. The seed is the same, so the same orders arrive at the same moments, and only the jam differs.

The file sinks need the `parquet` extra: `uv tool install "desflow[parquet]"` for the `desflow` command, or `pip install "desflow[parquet]"` in the environment where you run the Python files. Save the files from [Full Files](#full-files) in one folder:

=== "YAML"

    ```bash
    mkdir jam baseline
    sed '/^scenario:/,/^$/d' live_changes.yaml > live_changes_baseline.yaml
    (cd jam && desflow run ../live_changes.yaml)
    (cd baseline && desflow run ../live_changes_baseline.yaml)
    python live_changes.py compare jam baseline
    ```

    The last line runs a Python script, `live_changes.py`, from the Builder tab of [Full Files](#full-files). If you installed desflow with `uv tool install`, write `uv run --no-project --with "desflow[parquet]" python` in place of `python`.

=== "Builder"

    ```bash
    python live_changes.py 2>/dev/null
    ```

=== "Low-level"

    ```bash
    python live_changes_low_level.py 2>/dev/null
    ```

All three print the two labels and the same comparison:

```text
label at 1200.0 s: printer_jam, packing 1.5 s to 3.0 s
label at 1800.0 s: printer_fixed, packing 3.0 s to 1.5 s
with the jam: mean wait  45.79 s from 20 to 30 min,  14.60 s from 30 to 40 min
  without it: mean wait   1.26 s from 20 to 30 min,   1.30 s from 30 to 40 min
the last order that waits longer is queued at 1982.3 s
```

The picture shows every order, with and without the jam:

![The wait of each order of one packer over the hour, by the time it was queued. Without the jam every wait stays under 12 seconds. With the jam, shaded from 20 to 30 minutes, the waits climb to about 100 seconds for orders queued near 28 minutes, then fall after the fix and meet the waits without the jam again at about 33 minutes](../../assets/charts/jam-waits.png)

---

## Recovery After the Fault

The printer works again at 30 minutes, and the waits are back to normal about **3 minutes later**. The orders that arrive in the 10 minutes after the fix still wait 14.6 seconds on average, against 1.3 in a normal hour.

The fix does not remove the queue of about 40 orders that the jam left, and the packer needs a few minutes to catch up.

So if the shop tells customers about a delay, it should leave the notice up for about 3 minutes after the repair. In your own data, expect the same: a fault and its effect do not end together, and the label gives you the end of the fault only.

---

## Key Takeaways

- A scenario changes values at set times, and `record` writes down why.
- Compare with a run on the same seed without the change. The difference is what the change did.
- The effect of a fault lasts longer than the fault, because the queue it built takes time to clear.

[Output Analysis](../concepts/output-analysis.md#comparing-designs) explains why the same seed makes a fair comparison.

---

## Full Files

??? example "Full files"

    === "YAML"

        ```yaml title="docs/snippets/yaml/live_changes.yaml"
        # The Live Changes tutorial: a label printer jam, written as a scenario.
        # Run it with: desflow run live_changes.yaml
        # The events are written to events/ and the ground-truth records to labels/.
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

        # The jam: 3 seconds of packing from 20 to 30 minutes, each change recorded
        scenario:
          - at: 20 min
            path: Shop.service.packing.value
            value: 3.0
            record: {intervention: printer_jam}
          - at: 30 min
            path: Shop.service.packing.value
            value: 1.5
            record: {intervention: printer_fixed}

        egress:
          # The events, one flat row per event
          - type: Jsonl
            config: {default_path: events/orders.jsonl}
          # The ground-truth records only
          - type: Jsonl
            config: {default_path: labels/labels.jsonl}
            when: labels

        run: {until: 1 h}
        ```

    === "Builder"

        ```python title="docs/snippets/tutorials/live_changes.py"
        """The Live Changes tutorial: a label printer jam, written as a scenario, builder.

        One packer takes 1.5 seconds to pack an order, and an order arrives every 2.5 seconds
        on average (rate 0.4). From 20 to 30 minutes a jammed label printer slows packing to
        3 seconds. The events are written to events/ and the ground-truth records of the jam
        to labels/, and the script prints the mean waits with and without the jam.
        Run it with: python live_changes.py
        With compare and two folders, it reads two runs that are already written, such as the
        runs of live_changes.yaml with and without its scenario block:
        python live_changes.py compare jam baseline
        """

        import json
        import logging
        import shutil
        import sys
        from pathlib import Path

        from desflow import JsonlStorageEgress, SimulationContext

        logging.basicConfig(level=logging.WARNING)


        def shop(out: Path, jam: bool = True) -> SimulationContext:
            """The shop of Changing Demand, writing its events and labels under out."""
            app = (
                SimulationContext(sim_id="Shop", factor=0, random_seed=42)
                .add_resource("packers", current_cap=1, max_cap=1)
                .add_service("packing", dist="constant", value=1.5)
                .add_arrival("orders", dist="exponential", rate=0.4)
                # The events, one flat row per event
                .add_egress(JsonlStorageEgress(default_path=f"{out}/events/orders.jsonl"))
                # The ground-truth records only
                .add_egress(
                    JsonlStorageEgress(default_path=f"{out}/labels/labels.jsonl"),
                    when="labels",
                )
            )
            if jam:
                # The jam: 3 seconds of packing from 20 to 30 minutes, each change recorded
                app.add_step(
                    at="20 min",
                    path="Shop.service.packing.value",
                    value=3.0,
                    record={"intervention": "printer_jam"},
                )
                app.add_step(
                    at="30 min",
                    path="Shop.service.packing.value",
                    value=1.5,
                    record={"intervention": "printer_fixed"},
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


        def read_rows(folder: Path) -> list:
            """Every row of every JSONL file the sink wrote to folder."""
            return [
                json.loads(line)
                for path in sorted(folder.glob("*.jsonl"))
                for line in path.read_text().splitlines()
            ]


        def waits(out: Path) -> dict:
            """The wait of each order, by the time it was queued, in seconds."""
            queued, started = {}, {}
            for row in read_rows(out / "events"):
                if row.get("status") == "queued":
                    queued[row["instance"]] = row["sim_ts"]
                elif row.get("status") == "started":
                    started[row["instance"]] = row["sim_ts"]
            return {queued[i]: started[i] - queued[i] for i in started}


        def mean_wait(by_time: dict, start: float, end: float) -> float:
            """The mean wait of the orders queued from start to end, in seconds."""
            window = [wait for at, wait in by_time.items() if start <= at < end]
            return sum(window) / len(window)


        def outcomes(out: Path) -> dict:
            """Runs the hour with and without the jam; returns the labels and mean waits."""
            for jam in (True, False):
                folder = out / ("jam" if jam else "baseline")
                shutil.rmtree(folder, ignore_errors=True)  # a run adds files; start empty
                shop(folder, jam).run(until="1 h")
            return compare(out / "jam", out / "baseline")


        def compare(jam_folder: Path, baseline_folder: Path) -> dict:
            """Reads the two runs' files; returns the labels and mean waits."""
            result: dict = {}
            by_run = {True: waits(jam_folder), False: waits(baseline_folder)}
            for jam, by_time in by_run.items():
                result[jam] = {
                    "jam": round(mean_wait(by_time, 1200, 1800), 2),
                    "after": round(mean_wait(by_time, 1800, 2400), 2),
                }
            # Both runs meet the same orders, so each order's two waits can be compared
            result["last_longer"] = max(
                at for at, wait in by_run[True].items() if wait > by_run[False][at] + 0.001
            )
            labels = read_rows(jam_folder / "labels")
            result["labels"] = [
                (row["sim_ts"], row["label"]["intervention"], row["old"], row["new"])
                for row in sorted(labels, key=lambda row: row["sim_ts"])
            ]
            return result


        def report(result: dict) -> None:
            """Prints the labels and the mean waits."""
            for at, name, old, new in result["labels"]:
                print(f"label at {at:6.1f} s: {name}, packing {old} s to {new} s")
            for jam, label in ((True, "with the jam"), (False, "without it")):
                print(
                    f"{label:>12}: mean wait {result[jam]['jam']:6.2f} s from 20 to 30 min, "
                    f"{result[jam]['after']:6.2f} s from 30 to 40 min"
                )
            print(
                f"the last order that waits longer is queued at {result['last_longer']:.1f} s"
            )


        if __name__ == "__main__":
            here = Path("live_changes_output")
            if sys.argv[1:2] == ["compare"]:
                # python live_changes.py compare jam baseline: two runs that are already written
                report(compare(Path(sys.argv[2]), Path(sys.argv[3])))
            else:
                report(outcomes(here))
        ```

    === "Low-level"

        ```python title="docs/snippets/tutorials/live_changes_low_level.py"
        """The Live Changes tutorial: a label printer jam, written as a scenario, low-level.

        One packer takes 1.5 seconds to pack an order, and an order arrives every 2.5 seconds
        on average (rate 0.4). From 20 to 30 minutes a jammed label printer slows packing to
        3 seconds. The events are written to events/ and the ground-truth records of the jam
        to labels/, and the script prints the mean waits with and without the jam.
        Run it with: python live_changes_low_level.py
        """

        import copy
        import itertools
        import json
        import logging
        import shutil
        from pathlib import Path

        from desflow import (
            CapacityConfig,
            DistributionConfig,
            DynamicRealtimeEnvironment,
            DynamicResource,
            JsonlStorageEgress,
            Sampler,
            SimParameter,
            Step,
            run_scenario,
        )

        logging.basicConfig(level=logging.WARNING)

        PARAMS = SimParameter(
            sim_id="Shop",
            arrival={"orders": DistributionConfig(dist="exponential", rate=0.4)},
            service={"packing": DistributionConfig(dist="constant", value=1.5)},
            resources={"packers": CapacityConfig(current_cap=1, max_cap=1)},
        )

        # The jam: 3 seconds of packing from 20 to 30 minutes, each change recorded
        JAM = [
            Step(
                at=1200,
                path="Shop.service.packing.value",
                value=3.0,
                record={"intervention": "printer_jam"},
            ),
            Step(
                at=1800,
                path="Shop.service.packing.value",
                value=1.5,
                record={"intervention": "printer_fixed"},
            ),
        ]


        def pack_order(env, sampler, packers, key, task_id):
            path_id = "Shop.service.packing"

            def publish(value):
                env.publish_event(key, value, task="pack_order", instance=task_id)

            publish(
                {"path_id": path_id, "sim_id": "Shop", "service": "packing", "status": "queued"}
            )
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
                yield env.timeout(sampler.sample(env.registry.get_config(path_id)))
                publish({"event_type": "order_packed"})


        def order_generator(env, sampler, packers):
            arrival = env.registry.get_config("Shop.arrival.orders")
            for task_id in itertools.count():
                yield env.timeout(sampler.sample(arrival))
                key = f"orders-{task_id + 1}"
                env.process(pack_order(env, sampler, packers, key, task_id))


        def run(out: Path, jam: bool = True, until: float = 3600):
            env = DynamicRealtimeEnvironment(factor=0)
            # A copy, because a change to the registry changes the parameters it holds
            env.registry.register_sim_parameter(copy.deepcopy(PARAMS))
            env.setup_egress(
                [
                    # The events, one flat row per event
                    JsonlStorageEgress(default_path=f"{out}/events/orders.jsonl"),
                    # The ground-truth records only
                    JsonlStorageEgress(default_path=f"{out}/labels/labels.jsonl"),
                ],
                labels=[False, True],
            )
            packers = DynamicResource(env, "Shop", "packers")
            if jam:
                # Each step applies before every other event at its time
                env.process(run_scenario(env, JAM, until=until))
            env.process(order_generator(env, Sampler(seed=42), packers))
            try:
                env.run(until=until)
            finally:
                env.teardown()
            return env


        def read_rows(folder: Path) -> list:
            """Every row of every JSONL file the sink wrote to folder."""
            return [
                json.loads(line)
                for path in sorted(folder.glob("*.jsonl"))
                for line in path.read_text().splitlines()
            ]


        def waits(out: Path) -> dict:
            """The wait of each order, by the time it was queued, in seconds."""
            queued, started = {}, {}
            for row in read_rows(out / "events"):
                if row.get("status") == "queued":
                    queued[row["instance"]] = row["sim_ts"]
                elif row.get("status") == "started":
                    started[row["instance"]] = row["sim_ts"]
            return {queued[i]: started[i] - queued[i] for i in started}


        def mean_wait(by_time: dict, start: float, end: float) -> float:
            """The mean wait of the orders queued from start to end, in seconds."""
            window = [wait for at, wait in by_time.items() if start <= at < end]
            return sum(window) / len(window)


        def outcomes(out: Path) -> dict:
            """Runs the hour with and without the jam; returns the labels and mean waits."""
            result: dict = {}
            by_run: dict = {}
            for jam in (True, False):
                folder = out / ("jam" if jam else "baseline")
                shutil.rmtree(folder, ignore_errors=True)  # a run adds files; start empty
                run(folder, jam)
                by_time = by_run[jam] = waits(folder)
                result[jam] = {
                    "jam": round(mean_wait(by_time, 1200, 1800), 2),
                    "after": round(mean_wait(by_time, 1800, 2400), 2),
                }
            # Both runs meet the same orders, so each order's two waits can be compared
            result["last_longer"] = max(
                at for at, wait in by_run[True].items() if wait > by_run[False][at] + 0.001
            )
            labels = read_rows(out / "jam" / "labels")
            result["labels"] = [
                (row["sim_ts"], row["label"]["intervention"], row["old"], row["new"])
                for row in sorted(labels, key=lambda row: row["sim_ts"])
            ]
            return result


        if __name__ == "__main__":
            here = Path("live_changes_output")
            r = outcomes(here)
            for at, name, old, new in r["labels"]:
                print(f"label at {at:6.1f} s: {name}, packing {old} s to {new} s")
            for jam, label in ((True, "with the jam"), (False, "without it")):
                print(
                    f"{label:>12}: mean wait {r[jam]['jam']:6.2f} s from 20 to 30 min, "
                    f"{r[jam]['after']:6.2f} s from 30 to 40 min"
                )
            print(f"the last order that waits longer is queued at {r['last_longer']:.1f} s")
        ```
