# Number of Runs and Warm-up

One run is one sample, and another seed gives another result. A **replication** is one of several runs of the same model with different seeds. Together they give a mean and its precision.

[Trusting Results](../../learn/studies/trusting-results.md) in the tutorial shows this on the shop.

---

## Run Replications

=== "YAML"

    ```bash
    desflow run replications.yaml --replications 20 --measure tasks.pack.wait_mean
    ```

    The [full file](#full-files) is a shop with two packers and a task `pack`. The command prints the summary, the seed of each replication and the command that repeats one. [All Options](#all-options) lists what you can set. The first minutes, in which the shop is still empty, are left out of every replication by `warmup`, which stands under `simulation`:

    ```yaml title="examples/yaml/replications.yaml:seed"
    # The replications' seeds are spawned from this one; --seed overrides it
    random_seed: 42
    warmup: 3 min
    ```

=== "Builder"

    ```python title="docs/snippets/full/replications/replication_studies.py:replicate"
    # shop is a function returning a new SimulationContext, called once per run
    result = replicate(shop, 3, seed=42, until="1 h", warmup="3 min", measures=MEASURES)
    ```

    `shop` is a function with no arguments that returns a new `SimulationContext`, such as the one in [Full Files](#full-files), because each replication starts from a new context. A blueprint path works here too.

=== "Low-level"

    ```python title="docs/snippets/full/replications/replication_studies_low_level.py:replicate"
    def model(env, sampler):
        """Builds the shop in the environment it is given, drawing from sampler."""
        env.registry.register_sim_parameter(PARAMS)
        env.process(orders(env, sampler, DynamicResource(env, "Shop", "packers")))


    def low_level():
        shop = LowLevelModel(model, sim_id="Shop")
        return replicate(shop, 3, seed=42, until=3600, warmup=180, measures=MEASURES)
    ```

    `LowLevelModel` takes a function that builds the model, given an environment and a sampler, and the `sim_id` that the model's statistics are published under. The function registers the parameters, builds the resources and starts the processes. It sets up no statistics, because `replicate` does, and it sets up no sinks. Its tasks report their steps to `env.stats`, as [Built-in Statistics](statistics.md) shows.

The answer is a mean and a **half-width**. This is the output of only three replications, `--replications 3`, with a second measure:

<!-- records: replications-summary -->
```text
measure                               n          mean    half-width (95%)
tasks.pack.wait_mean                  3         4.327               1.776
resources.packers.utilization_avg     3         80.55               4.613
```

Waits are in seconds and the utilisation is in percent. Read it so: the mean wait is 4.3 seconds, give or take 1.8. The true value lies between 2.6 and 6.1 with 95% confidence. That is a wide range, because three runs are few. More runs make it narrower.

---

## Choose the Measures

A measure is the name of a [statistic](../../reference/statistics.md) without the front part: `tasks.pack.wait_mean` for `Shop.stats.tasks.pack.wait_mean`. The level it needs is switched on for you. A wrong name is refused, and the message lists the right ones.

Only the built-in statistics can be measured, not your own readings. A mean needs something to average. If a task never started in one of the runs, you get an error with the number of that run.

---

## Stop at a Precision

desflow can add runs until the result is precise enough, here within 10% of the mean:

=== "YAML"

    ```bash
    desflow run replications.yaml --replications 10 --measure tasks.pack.wait_mean --precision 0.1 --max-replications 200
    ```

=== "Builder"

    ```python title="docs/snippets/full/replications/replication_studies.py:precision"
    # 10 replications, then more until each half-width is within 10% of its mean
    result = replicate(
        shop, 10, seed=42, until="1 h", warmup="3 min", measures=MEASURES,
        precision=0.1, max_n=200,
    )  # fmt: skip
    print(result.precision["replications"], result.precision["reached"])
    ```

=== "Low-level"

    ```python title="docs/snippets/full/replications/replication_studies_low_level.py:precision"
    # 10 replications, then more until each half-width is within 10% of its mean
    result = replicate(
        LowLevelModel(model, sim_id="Shop"), 10, seed=42, until=3600, warmup=180,
        measures=MEASURES, precision=0.1, max_n=200,
    )  # fmt: skip
    print(result.precision["replications"], result.precision["reached"])
    ```

This shop needs 33 runs. If the maximum is reached first, you still get the result, and a note that says which measure is not exact enough. In Python it is in `result.precision`.

---

## Find the Warm-up

For a steady state, leave out the start, when the model is still empty. `desflow warmup` suggests its length:

=== "YAML"

    ```bash
    desflow warmup replications.yaml --until "2 h" --measure tasks.pack.wait_mean --measure resources.packers.utilization_avg --plot warmup.png
    ```

=== "Builder"

    ```python title="docs/snippets/full/replications/replication_studies.py:warmup"
    # 10 runs of 2 hours from an empty shop, each cut into 100 windows
    found = find_warmup(shop, MEASURES, seed=42, until="2 h")
    print(found.text())
    print(found.warmup)  # seconds, or None when a measure has not settled
    ```

=== "Low-level"

    ```python title="docs/snippets/full/replications/replication_studies_low_level.py:warmup"
    # 10 runs of 2 hours from an empty shop, each cut into 100 windows
    found = find_warmup(
        LowLevelModel(model, sim_id="Shop"), MEASURES, seed=42, until=7200
    )
    print(found.text())
    print(found.warmup)  # seconds, or None when a measure has not settled
    ```

<!-- records: replications-warmup -->
```text
10 replications of 7200 s, in windows of 72 s
measure                                 level  settled from
tasks.pack.wait_mean                      4.2         144 s
resources.packers.utilization_avg          80         360 s
Suggested warm-up: 360 s
```

Set `warmup` to this time or a little more, and look at the plot. The mean wait alone has settled after 144 seconds, so the 3 minutes in the example are enough for it. For the utilisation, 6 minutes are. Give `--until` many times the length that you expect. The answer is never finer than one window, which is one hundredth of `--until`: when it is only one or two windows, ask again with a shorter `--until`.

**Not every model has a normal state.** A shop that opens and closes starts empty in reality too, so do not leave out its morning. A shop with more orders than it can serve never settles. If a measure is still moving at half of the time, the command suggests nothing and ends with status 1. [Output Analysis](../../learn/concepts/output-analysis.md#terminating-or-steady-state) explains the difference.

---

## Read the Result in Python

`replicate`, from `desflow`, returns a `Replications`. `summary` has the means, and `table` every single run with its seed:

```python title="docs/snippets/full/replications/replication_studies.py:read"
print(result.summary_text())  # each measure's n, mean and half-width
for row in result.summary:  # measure, n, mean, half_width and level
    low, high = row["mean"] - row["half_width"], row["mean"] + row["half_width"]
    print(f"{row['measure']}: {low:.2f} to {high:.2f} ({row['level']:.0%})")
print(result.seeds)  # replication i ran with seeds[i - 1]
for row in result.table:  # one row per replication and measure
    print(row["replication"], row["seed"], row["measure"], row["value"])
```

---

## Repeat One Replication

To examine one replication, take its seed from the table and run it alone: `desflow run replications.yaml --seed <its seed>`. It is exactly the same run, and now you get all its records. Replications themselves send no records, because the records of several runs in one topic could not be told apart.

---

## Write the Result to a File

Write the result as JSON for another program:

=== "YAML"

    ```bash
    desflow run replications.yaml --replications 3 --measure tasks.pack.wait_mean --summary result.json
    ```

=== "Builder"

    `summary` holds one row for each measure:

    ```python title="docs/snippets/full/replications/replication_studies.py:summary"
    # result is what replicate returned; summary has a row for each measure
    Path("summary.json").write_text(json.dumps(result.summary, indent=2))
    ```

=== "Low-level"

    `summary` holds one row for each measure:

    ```python title="docs/snippets/full/replications/replication_studies_low_level.py:summary"
    # result is what replicate returned; summary has a row for each measure
    Path("summary.json").write_text(json.dumps(result.summary, indent=2))
    ```

??? example "The file that the command writes"

    <!-- records: replications-file -->
    ```text
    {
      "command": "desflow run",
      "model": {
        "form": "yaml",
        "source": "replications.yaml",
        "sha256": "162f01a2a9e561a706ec2b5e3dd4848b2b06a628334acc2bbd697289f6f5e833",
        "sim_id": "Shop"
      },
      "versions": {
        "desflow": "...",
        "simpy": "...",
        "numpy": "...",
        "python": "..."
      },
      "settings": {
        "until": 3600.0,
        "drain": false,
        "seed": 42,
        "replications": 3,
        "level": 0.95,
        "measures": [
          "tasks.pack.wait_mean"
        ],
        "workers": 1,
        "variables": {}
      },
      "seeds": [
        2684470948,
        4091952314,
        233227757
      ],
      "summary": [
        {
          "statistic": "tasks.pack.wait_mean",
          "unit": "s",
          "population": "started instances",
          "n": 3,
          "mean": 4.327455004,
          "half_width": 1.775561705,
          "low": 2.5518933,
          "high": 6.103016709,
          "level": 0.95
        }
      ],
      "results": [
        {
          "replication": 1,
          "seed": 2684470948,
          "statistic": "tasks.pack.wait_mean",
          "unit": "s",
          "population": "started instances",
          "value": 4.074824798
        },
        {
          "replication": 2,
          "seed": 4091952314,
          "statistic": "tasks.pack.wait_mean",
          "unit": "s",
          "population": "started instances",
          "value": 3.77331804
        },
        {
          "replication": 3,
          "seed": 233227757,
          "statistic": "tasks.pack.wait_mean",
          "unit": "s",
          "population": "started instances",
          "value": 5.134222175
        }
      ]
    }
    ```

- `summary` has the mean of each measure, with `low` and `high`.
- `results` has the value of each run, and `seeds` the seeds.
- `settings`, `model` and `versions` say how it was made, so that you can repeat it.

**The file exists only after a successful run.** It is written at the very end, and an old file is deleted at the start, so a program never reads a partial or an old file.

Without `--replications`, the file has the statistics of the single run, in `statistics`, and `end_time`. It does not go together with `--sample` and `--watch`.

### Records of Replications

A model with [sinks](../live-runs-and-connectors/egress.md) also sends them the result once at the end: the value of each run, then mean, half-width and number.

??? example "The records of a Console sink"

    <!-- records: replications-telemetry -->
    ```text
    [TEL] {'sim_ts': 3600.0, 'timestamp': '...', 'path_id': 'Shop.stats.tasks.pack.wait_mean.replication.1', 'value': 4.074824798}
    [TEL] {'sim_ts': 3600.0, 'timestamp': '...', 'path_id': 'Shop.stats.tasks.pack.wait_mean.replication.2', 'value': 3.77331804}
    [TEL] {'sim_ts': 3600.0, 'timestamp': '...', 'path_id': 'Shop.stats.tasks.pack.wait_mean.replication.3', 'value': 5.134222175}
    [TEL] {'sim_ts': 3600.0, 'timestamp': '...', 'path_id': 'Shop.stats.resources.packers.utilization_avg.replication.1', 'value': 78.48408509}
    [TEL] {'sim_ts': 3600.0, 'timestamp': '...', 'path_id': 'Shop.stats.resources.packers.utilization_avg.replication.2', 'value': 81.07923191}
    [TEL] {'sim_ts': 3600.0, 'timestamp': '...', 'path_id': 'Shop.stats.resources.packers.utilization_avg.replication.3', 'value': 82.08253291}
    [TEL] {'sim_ts': 3600.0, 'timestamp': '...', 'path_id': 'Shop.stats.tasks.pack.wait_mean.mean', 'value': 4.327455004}
    [TEL] {'sim_ts': 3600.0, 'timestamp': '...', 'path_id': 'Shop.stats.tasks.pack.wait_mean.half_width', 'value': 1.775561705}
    [TEL] {'sim_ts': 3600.0, 'timestamp': '...', 'path_id': 'Shop.stats.tasks.pack.wait_mean.n', 'value': 3}
    [TEL] {'sim_ts': 3600.0, 'timestamp': '...', 'path_id': 'Shop.stats.resources.packers.utilization_avg.mean', 'value': 80.54861664}
    [TEL] {'sim_ts': 3600.0, 'timestamp': '...', 'path_id': 'Shop.stats.resources.packers.utilization_avg.half_width', 'value': 4.61299164}
    [TEL] {'sim_ts': 3600.0, 'timestamp': '...', 'path_id': 'Shop.stats.resources.packers.utilization_avg.n', 'value': 3}
    ```

---

## All Options

`replicate` in Python has these. The command has most of them, as `--replications`, `--seed`, `--until`, `--level`, `--measure`, `--precision`, `--max-replications`, `--workers` and `--drain`.

**Try another value from the command line:** write `${PACKERS:-2}` in the blueprint, and add `--var PACKERS=3` to the command. To compare several values properly, use an [experiment](experiments.md).

| Option | What it sets | Default |
|---|---|---|
| `n` | how many replications, 2 or more | |
| `seed` | the seed the replications' seeds are spawned from, a whole number of 0 or more and not `true`; None draws one and logs it | |
| `until` | where each replication's arrivals stop, in seconds or a duration such as `"1 h"`; the replication ends there unless `stop` ends it earlier or `drain` runs on | a blueprint's `run.until` |
| `stop` | ends each replication when it happens, as for `run()`: `Stop(signal=name)`, a signal's name, or `Stop(condition="...")`; for a `LowLevelModel`, a function of the environment that returns the event | a blueprint's `run.stop` |
| `drain` | at `until`, stop the arrivals and run each replication on until no entity is left: `True`, or `Drain(limit="1 h")`; a `LowLevelModel` is drained when its function returns its arrival processes and reports its entities with `env.stats.flow_started` and `flow_finished` | a blueprint's `run.drain` |
| `warmup` | the end of each replication's warm-up | the model's own |
| `measures` | the statistics to summarise | every statistic the run publishes, at least up to `typical` |
| `level` | the confidence level of the half-widths | 0.95 |
| `precision` | adds replications to the first `n`, 10 or more, until each half-width is at most this share of its mean, such as 0.05; needs `measures` | none |
| `max_n` | the most replications a `precision` runs | 100 |
| `workers` | how many replications run at once, each in its own process | 1 |
| `overrides` | registry paths and the values every replication starts with, such as `{"Shop.resources.packers.current_cap": 3}`, set in the order given; a value the registry would refuse or clamp is refused, so a `max_cap` below the current `current_cap` needs `current_cap` set first | none |

**With `workers` above 1**, the runs go on at the same time, and the values stay the same. The model must be a file, or a function at the top of a module.

**A builder function must return a new model each time.** Do not make the model once and return the same one.

---

## Calculation

- **Seeds:** all come from your one seed. The first 10 of 40 runs are the same as if you had asked for 10.
- **Each run** builds the model again and runs as fast as it can, without sinks and without live changes.
- **Half-width:** t × s ÷ √n, with the Student t value for n − 1 degrees of freedom, and s the standard deviation of the runs.
- **Precision:** after the tenth run, desflow looks after each one. The rule must hold six times in a row, because a range can be narrow by luck. This follows Law, *Simulation Modeling and Analysis* (section 9.4.1), with the look-ahead of Hoad, Robinson and Davies.
- **Warm-up:** the 10 runs are cut into 100 windows and averaged, and the curve is smoothed. This is Welch's method. The model has settled where the curve first comes close to the mean of the second half.

---

## Example: Replications

One hour of the shop, 20 times, after a warm-up of 3 minutes. It needs no other service and ends on its own.

=== "YAML"

    **Quick Start**

    `desflow examples get` downloads the example at the release you install, into a folder of its own. Pick uv or pip:

    === "uv"

        ```bash
        # 1. Install
        uv tool install desflow

        # 2. Download the example
        desflow examples get replications --api yaml
        cd replications/yaml

        # 3. Find the bottleneck, with no run
        desflow explain replications.yaml

        # 4. Run it
        desflow run replications.yaml --replications 20
        ```

    === "pip"

        ```bash
        # 1. Install
        pip install desflow

        # 2. Download the example
        desflow examples get replications --api yaml
        cd replications/yaml

        # 3. Find the bottleneck, with no run
        desflow explain replications.yaml

        # 4. Run it
        desflow run replications.yaml --replications 20
        ```

    ```yaml title="examples/yaml/replications.yaml:seed"
    # The replications' seeds are spawned from this one; --seed overrides it
    random_seed: 42
    warmup: 3 min
    ```

    The whole file is in [Full Files](#full-files).

=== "Builder"

    **Quick Start**

    `desflow examples get` downloads the example at the release you install, into a folder of its own. Pick uv or pip:

    === "uv"

        ```bash
        # 1. Install
        uv tool install desflow

        # 2. Download the example
        desflow examples get replications --api builder
        cd replications/builder

        # 3. Run it
        uv run --no-project --with desflow replications_example.py
        ```

    === "pip"

        ```bash
        # 1. Install
        pip install desflow

        # 2. Download the example
        desflow examples get replications --api builder
        cd replications/builder

        # 3. Run it
        python replications_example.py
        ```

    ```python title="examples/builder/replications_example.py:replicate"
    # 20 seeds spawned from 42; each replication runs unpaced, with no sinks
    result = replicate(shop, 20, seed=42, until="1 h")
    print(result.summary_text())
    # Any replication repeats on its own: run shop() with its seed
    print("replication seeds:", result.seeds)
    ```

    The whole file is in [Full Files](#full-files).

=== "Low-level"

    **Quick Start**

    `desflow examples get` downloads the example at the release you install, into a folder of its own. Pick uv or pip:

    === "uv"

        ```bash
        # 1. Install
        uv tool install desflow

        # 2. Download the example
        desflow examples get replications --api low-level
        cd replications/low-level

        # 3. Run it
        uv run --no-project --with desflow replications_example.py
        ```

    === "pip"

        ```bash
        # 1. Install
        pip install desflow

        # 2. Download the example
        desflow examples get replications --api low-level
        cd replications/low-level

        # 3. Run it
        python replications_example.py
        ```

    ```python title="examples/low-level/replications_example.py:replicate"
    # 20 seeds spawned from 42; each replication runs unpaced, with no sinks
    shop = LowLevelModel(model, sim_id="Shop")
    result = replicate(shop, 20, seed=42, until=3600, warmup=WARMUP)
    print(result.summary_text())
    # Any replication repeats on its own: call model with Sampler(seed=...)
    print("replication seeds:", result.seeds)
    ```

    The whole file is in [Full Files](#full-files).

---

## Full Files

??? example "Full files"

    === "YAML"

        ```yaml title="examples/yaml/replications.yaml"
        # Replications in YAML: one hour of the shop, run 20 times with seeds spawned from 42.
        #
        # The YAML version of replications_example.py, which --api builder downloads. Two
        # packers, orders every 2.5 seconds on average and a packing time of 4 seconds on
        # average. Each replication runs unpaced with no sinks, after a 3-minute warm-up, and
        # reads every statistic up to the typical level at its end. The command prints the mean
        # and the 95% half-width of each statistic, and the Console sink receives them once, as
        # telemetry.
        #
        # Needs no containers.
        # Run it with: desflow run replications.yaml --replications 20

        simulation:
          sim_id: Shop
          factor: 0
          # The replications' seeds are spawned from this one; --seed overrides it
          random_seed: 42
          warmup: 3 min

        egress:
          # Receives each replication's value and the mean, half-width and count.
          - {type: Console}

        resources:
          packers: {current_cap: 2, max_cap: 4}

        services:
          # A mean of 4 seconds (shape times scale).
          packing: {dist: gamma, shape: 4, scale: 1}

        arrivals:
          orders: {dist: exponential, rate: 0.4, spawn: pack}

        tasks:
          pack:
            service: packing
            resource: packers
            payload: {event_type: order_packed}

        # Wait and service means need the typical level.
        stats: {level: typical, interval: 10 min}

        run: {until: 1 h}
        ```

    === "Builder"

        ```python title="examples/builder/replications_example.py"
        """Replications, builder API: one hour of the shop, run 20 times with intervals.

        Two packers, orders every 2.5 seconds on average and a packing time of 4 seconds on
        average. `replicate` calls `shop` once per replication, so each starts from a new
        context, and runs it unpaced with no sinks, after a 3-minute warm-up, with a seed
        spawned from 42. It reads every statistic up to the typical level at the end of each
        run, and the script prints the mean and the 95% half-width of each. The Console sink
        receives them once, as telemetry.

        Needs no containers.
        """

        import logging

        from desflow import ConsoleEgress, SimulationContext, replicate

        logging.basicConfig(
            level=logging.INFO,
            format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
            datefmt="%H:%M:%S",
        )
        # Each replication would log its build and teardown; the sink still logs
        logging.getLogger("desflow.core").setLevel(logging.WARNING)


        def shop() -> SimulationContext:
            """A new shop: replicate calls this once per replication."""
            app = (
                SimulationContext(sim_id="Shop", factor=0, random_seed=42, warmup="3 min")
                # Receives each replication's value and the mean, half-width and count
                .add_egress(ConsoleEgress())
                .add_resource("packers", current_cap=2, max_cap=4)
                # A mean of 4 seconds (shape times scale)
                .add_service("packing", dist="gamma", shape=4, scale=1)
                .add_arrival("orders", dist="exponential", rate=0.4)
                # Wait and service means need the typical level
                .with_stats("typical", interval=600)
            )

            @app.task(service_id="packing", resource_id="packers")
            def pack(task_id, context):
                """Packs one order."""
                return {"event_type": "order_packed"}

            @app.arrival_loop("orders")
            def order_loop(context):
                """Spawns a pack task for every order."""
                task_id = 0
                while True:
                    entity = yield context.wait_for_arrival("orders")
                    context.spawn(pack(task_id, context, entity=entity))
                    task_id += 1

            return app


        def run():
            """Runs 20 replications of one hour and prints their summary."""
            # 20 seeds spawned from 42; each replication runs unpaced, with no sinks
            result = replicate(shop, 20, seed=42, until="1 h")
            print(result.summary_text())
            # Any replication repeats on its own: run shop() with its seed
            print("replication seeds:", result.seeds)


        if __name__ == "__main__":
            run()
        ```

        ```python title="docs/snippets/full/replications/replication_studies.py"
        """Replications: the shop run with many seeds, until the answer is precise, and from empty
        to find its warm-up.

        Run it with: python replication_studies.py
        """

        import json
        from pathlib import Path

        from desflow import SimulationContext, replicate
        from desflow.analysis import find_warmup

        MEASURES = ["tasks.pack.wait_mean", "resources.packers.utilization_avg"]


        def shop() -> SimulationContext:
            """A new shop each time it is called: two packers, 4 seconds an order."""
            app = (
                SimulationContext(sim_id="Shop", factor=0, random_seed=42)
                .add_resource("packers", current_cap=2, max_cap=4)
                # A mean of 4 seconds (shape times scale)
                .add_service("packing", dist="gamma", shape=4, scale=1)
                .add_arrival("orders", dist="exponential", rate=0.4, spawn="pack")
            )

            @app.task(service_id="packing", resource_id="packers")
            def pack(task_id):
                return {"event_type": "order_packed"}

            return app


        if __name__ == "__main__":
            # shop is a function returning a new SimulationContext, called once per run
            result = replicate(shop, 3, seed=42, until="1 h", warmup="3 min", measures=MEASURES)
            print(result.summary_text())  # each measure's n, mean and half-width
            for row in result.summary:  # measure, n, mean, half_width and level
                low, high = row["mean"] - row["half_width"], row["mean"] + row["half_width"]
                print(f"{row['measure']}: {low:.2f} to {high:.2f} ({row['level']:.0%})")
            print(result.seeds)  # replication i ran with seeds[i - 1]
            for row in result.table:  # one row per replication and measure
                print(row["replication"], row["seed"], row["measure"], row["value"])
            # result is what replicate returned; summary has a row for each measure
            Path("summary.json").write_text(json.dumps(result.summary, indent=2))

            # 10 replications, then more until each half-width is within 10% of its mean
            result = replicate(
                shop, 10, seed=42, until="1 h", warmup="3 min", measures=MEASURES,
                precision=0.1, max_n=200,
            )  # fmt: skip
            print(result.precision["replications"], result.precision["reached"])

            # 10 runs of 2 hours from an empty shop, each cut into 100 windows
            found = find_warmup(shop, MEASURES, seed=42, until="2 h")
            print(found.text())
            print(found.warmup)  # seconds, or None when a measure has not settled
        ```

    === "Low-level"

        ```python title="examples/low-level/replications_example.py"
        """Replications, low-level API: one hour of the shop, run 20 times with intervals.

        The low-level version of `builder/replications_example.py`. `model` builds the shop in
        an environment and with a sampler it is given; `LowLevelModel` names it with its sim
        id, and `replicate` calls it once per replication, unpaced with no sinks, after a
        3-minute warm-up, with a seed spawned from 42. The pack task reports each step to
        `env.stats`, as the builder's tasks do for you, and the script prints the mean and
        the 95% half-width of every statistic up to the typical level. A low-level model has
        no sinks of its own, so nothing receives them as telemetry.

        Needs no containers.
        """

        import logging

        from desflow import (
            CapacityConfig,
            DistributionConfig,
            DynamicResource,
            LowLevelModel,
            SimParameter,
            replicate,
        )

        logging.basicConfig(
            level=logging.INFO, format="%(levelname)s [%(asctime)s] %(message)s"
        )
        # Each replication would log its build and teardown
        logging.getLogger("desflow.core").setLevel(logging.WARNING)

        PARAMS = SimParameter(
            sim_id="Shop",
            arrival={"orders": DistributionConfig(dist="exponential", rate=0.4)},
            service={"packing": DistributionConfig(dist="gamma", shape=4, scale=1)},
            resources={"packers": CapacityConfig(current_cap=2, max_cap=4)},
        )
        WARMUP = 180.0  # seconds


        def pack(env, sampler, packers, key, task_id):
            """The task lifecycle, reported to the statistics at each step."""
            path_id = "Shop.service.packing"

            def publish(value):
                env.publish_event(key, value, task="pack", instance=task_id)

            env.stats.flow_started("orders")  # the order enters the shop
            publish(
                {"path_id": path_id, "sim_id": "Shop", "service": "packing", "status": "queued"}
            )
            env.stats.task_queued("pack", task_id)
            with packers.request() as req:
                yield req
                publish(
                    {
                        "path_id": path_id,
                        "sim_id": "Shop",
                        "service": "packing",
                        "status": "started",
                    }
                )
                env.stats.task_started("pack", task_id)
                yield env.timeout(sampler.sample(env.registry.get_config(path_id)))
                publish({"event_type": "order_packed"})
                env.stats.task_finished("pack", task_id)
            env.stats.flow_finished("orders")


        def order_generator(env, sampler, packers):
            """Spawns a pack task for every order, keyed orders-1, orders-2 and so on."""
            gap = env.registry.get_config("Shop.arrival.orders")
            task_id = 0
            while True:
                yield env.timeout(sampler.sample(gap))
                env.process(pack(env, sampler, packers, f"orders-{task_id + 1}", task_id))
                task_id += 1


        def build(env):
            """Builds the packers."""
            return DynamicResource(env, "Shop", "packers")


        def processes(env, sampler, packers):
            """The orders."""
            return [order_generator(env, sampler, packers)]


        def model(env, sampler):
            """The whole shop in a given environment: replicate sets up the statistics."""
            env.registry.register_sim_parameter(PARAMS)
            for process in processes(env, sampler, build(env)):
                env.process(process)


        def run():
            """Runs 20 replications of one hour and prints their summary."""
            # 20 seeds spawned from 42; each replication runs unpaced, with no sinks
            shop = LowLevelModel(model, sim_id="Shop")
            result = replicate(shop, 20, seed=42, until=3600, warmup=WARMUP)
            print(result.summary_text())
            # Any replication repeats on its own: call model with Sampler(seed=...)
            print("replication seeds:", result.seeds)


        if __name__ == "__main__":
            run()
        ```

        ```python title="docs/snippets/full/replications/replication_studies_low_level.py"
        """Replications: the shop run with many seeds, until the answer is precise, and from empty
        to find its warm-up.

        Run it with: python replication_studies_low_level.py
        """

        import itertools
        import json
        from pathlib import Path

        from desflow import (
            CapacityConfig,
            DistributionConfig,
            DynamicResource,
            LowLevelModel,
            SimParameter,
            replicate,
        )
        from desflow.analysis import find_warmup

        MEASURES = ["tasks.pack.wait_mean", "resources.packers.utilization_avg"]
        PARAMS = SimParameter(
            sim_id="Shop",
            arrival={"orders": DistributionConfig(dist="exponential", rate=0.4)},
            # A mean of 4 seconds (shape times scale)
            service={"packing": DistributionConfig(dist="gamma", shape=4, scale=1)},
            resources={"packers": CapacityConfig(current_cap=2, max_cap=4)},
        )


        def pack(env, sampler, packers, task_id):
            """One order. It reports each step to the statistics."""
            env.stats.task_queued("pack", task_id)
            with packers.request() as request:
                yield request
                env.stats.task_started("pack", task_id)
                time = env.registry.get_config("Shop.service.packing")
                yield env.timeout(sampler.sample(time))
            env.publish_event(f"orders-{task_id + 1}", {"event_type": "order_packed"})
            env.stats.task_finished("pack", task_id)


        def orders(env, sampler, packers):
            gap = env.registry.get_config("Shop.arrival.orders")
            for task_id in itertools.count():
                yield env.timeout(sampler.sample(gap))
                env.process(pack(env, sampler, packers, task_id))


        def model(env, sampler):
            """Builds the shop in the environment it is given, drawing from sampler."""
            env.registry.register_sim_parameter(PARAMS)
            env.process(orders(env, sampler, DynamicResource(env, "Shop", "packers")))


        def low_level():
            shop = LowLevelModel(model, sim_id="Shop")
            return replicate(shop, 3, seed=42, until=3600, warmup=180, measures=MEASURES)


        if __name__ == "__main__":
            result = low_level()
            print(result.summary_text())
            # result is what replicate returned; summary has a row for each measure
            Path("summary.json").write_text(json.dumps(result.summary, indent=2))

            # 10 replications, then more until each half-width is within 10% of its mean
            result = replicate(
                LowLevelModel(model, sim_id="Shop"), 10, seed=42, until=3600, warmup=180,
                measures=MEASURES, precision=0.1, max_n=200,
            )  # fmt: skip
            print(result.precision["replications"], result.precision["reached"])

            # 10 runs of 2 hours from an empty shop, each cut into 100 windows
            found = find_warmup(
                LowLevelModel(model, sim_id="Shop"), MEASURES, seed=42, until=7200
            )
            print(found.text())
            print(found.warmup)  # seconds, or None when a measure has not settled
        ```
