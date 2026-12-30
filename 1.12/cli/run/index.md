# desflow run

Runs a model. The examples use the [shop in three forms](https://jaehyeon.me/desflow/latest/cli/#example-model): two packers, an order every 2.5 seconds on average, and 4 seconds of packing on average.

**YAML:**

```bash
desflow run experiment/yaml/experiment_shop.yaml --until 10min
```

**Builder:**

```bash
desflow run shop.py --until 10min
```

**Low-level:**

```bash
desflow run shop_low_level.py --until 10min
```

The run ends at `--until`. A blueprint can set its end under `run` instead. With neither, the run may go on until you stop it with Ctrl+C.

The command imports a Python file and does not run what stands under `if __name__ == "__main__":`. So a sink that the file adds there gets nothing: add it above that line, or start the file with `python shop.py`.

## Preview the First Events

`--sample` prints the first events and stops. It ignores the file's own sinks, so a model that writes to Kafka or a database needs no service:

**YAML:**

```bash
desflow run experiment/yaml/experiment_shop.yaml --sample 5
```

**Builder:**

```bash
desflow run shop.py --sample 5
```

**Low-level:**

```bash
desflow run shop_low_level.py --sample 5
```

```text
{"stream_type":"event","sim_ts":0.7853891641174294,"timestamp":"...","key":"orders-1","task":"pack","instance":0,"value":{"path_id":"Shop.service.packing","sim_id":"Shop","service":"packing","status":"queued"}}
{"stream_type":"event","sim_ts":0.7853891641174294,"timestamp":"...","key":"orders-1","task":"pack","instance":0,"value":{"path_id":"Shop.service.packing","sim_id":"Shop","service":"packing","status":"started"}}
{"stream_type":"event","sim_ts":4.186525464662821,"timestamp":"...","key":"orders-1","task":"pack","instance":0,"value":{"event_type":"order_packed"}}
{"stream_type":"event","sim_ts":6.1679236265239235,"timestamp":"...","key":"orders-2","task":"pack","instance":1,"value":{"path_id":"Shop.service.packing","sim_id":"Shop","service":"packing","status":"queued"}}
{"stream_type":"event","sim_ts":6.1679236265239235,"timestamp":"...","key":"orders-2","task":"pack","instance":1,"value":{"path_id":"Shop.service.packing","sim_id":"Shop","service":"packing","status":"started"}}
```

All three forms print these five records. Each order is `queued` when it joins the queue and `started` when a packer takes it. Without `--sample`, the run uses the model's own settings and sinks.

Three more options help while you write a model:

**YAML:**

```bash
desflow run shop.yaml --var PACKERS=3 --sample 5
desflow run shop.yaml --sample 5 --watch
desflow run shop.yaml --sample 5 --log-level warning
```

**Builder:**

```bash
desflow run shop.py --sample 5 --watch
desflow run shop.py --sample 5 --log-level warning
```

**Low-level:**

```bash
desflow run shop_low_level.py --sample 5 --watch
desflow run shop_low_level.py --sample 5 --log-level warning
```

- **`--var NAME=VALUE`** fills `${NAME}` in a blueprint, here in the `shop.yaml` of [desflow check](https://jaehyeon.me/desflow/latest/cli/check/index.md). A Python file reads it with `os.environ["NAME"]`.
- **`--watch`** runs the file again each time you save it. It needs the `watch` extra, `pip install "desflow[watch]"`, and ends with Ctrl+C.
- **`--log-level`** is `debug`, `info`, `warning` or `error`. With `warning`, only the events are printed.

### Print Every Record

`--stdout` prints every record of a normal run, not only the first events:

|                                     | `--sample N`                    | `--stdout`               |
| ----------------------------------- | ------------------------------- | ------------------------ |
| Speed                               | as fast as it can (`factor` 0)  | as the file says         |
| `logical_start_time`, `random_seed` | kept                            | kept                     |
| `go_live_at` and ingress            | left out                        | kept                     |
| `run.before`                        | left out, with a warning        | left out, with a warning |
| Telemetry                           | printed, and not counted in `N` | printed                  |
| `system.simulation.lag_seconds`     | not printed                     | not printed              |

Both replace every sink with one JSON console, and a second one for labels when the file has a `when: labels` entry. Only the `type` of the sinks they replace is checked. Their `config` is checked by a run that uses them.

| Combination                                           | Result                                                                                                                                                                                                                                                           |
| ----------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `--sample` with `--stdout`                            | Allowed. `--stdout` adds nothing.                                                                                                                                                                                                                                |
| `--sample` with `--until`, or a file with `run.until` | The run ends at whichever comes first. When `until` comes first, stderr says `sample ended at until with k of N events`. A model that runs out of events first ends the sample too, with exit code 0 and `sample ended with no events left, with k of N events`. |
| `--sample` on a file with `go_live_at`                | A backfill-then-live file prints its first history events. `when: history` and `when: live` have no effect, because their entries are replaced.                                                                                                                  |
| `--sample` on a file that publishes no events         | It runs until `until` or Ctrl+C, printing telemetry.                                                                                                                                                                                                             |
| `--stdout` on a file with several egress entries      | One console prints each record once. Per-entry `batch_size` and `flush_interval` are dropped with the entries, and the `batching` section applies.                                                                                                               |
| `--sample` or `--stdout` with `--replications`        | Usage error, exit code 2: both print one run.                                                                                                                                                                                                                    |
| `--sample 0`                                          | Usage error, exit code 2.                                                                                                                                                                                                                                        |

## Repeat a Run

One run is one possible result. `--replications` runs the model several times, each with another seed, and gives the mean of each statistic with its margin of error:

**YAML:**

```bash
desflow run experiment/yaml/experiment_shop.yaml --replications 10 --seed 42 --until 1h
```

**Builder:**

```bash
desflow run shop.py --replications 10 --seed 42 --until 1h
```

**Low-level:**

```bash
desflow run shop_low_level.py --replications 10 --seed 42 --until 1h
```

```text
measure                                n          mean    half-width (95%)
resources.packers.capacity            10             2                   0
resources.packers.in_use              10           1.9              0.2262
resources.packers.queue_length        10           3.9               2.298
resources.packers.utilization         10            95               11.31
resources.packers.utilization_avg     10         80.17               1.893
resources.packers.queue_length_avg    10         1.753              0.2404
tasks.pack.in_progress                10           5.8               2.404
tasks.pack.finished                   10          1437                34.6
tasks.pack.wait_mean                  10         4.354              0.5143
tasks.pack.wait_max                   10         28.17               3.833
tasks.pack.service_mean               10         4.013             0.03767
tasks.pack.service_max                10         15.15               1.292
flows.orders.finished                 10          1437                34.6
flows.orders.started                  10          1443               33.77
flows.orders.in_system                10           5.8               2.404

Seed 42; replication seeds: 2684470948, 4091952314, 233227757, 3276785861, 3644269654, 1206282609, 3543069911, 3479688010, 877132087, 1244265337
Repeat one replication with: desflow run experiment/yaml/experiment_shop.yaml --seed <its seed> --until 1h
```

The mean wait is 4.354 seconds. The [half-width](https://jaehyeon.me/desflow/latest/learn/concepts/output-analysis/#interval-and-half-width) of 0.5143 says that the true mean lies within about 0.51 seconds of it, with 95% confidence. The last line repeats any one of the runs, with its events. To do the same from a Python script, see [`replicate`](https://jaehyeon.me/desflow/latest/run-a-study/repeat-the-run/number-of-runs-and-warm-up/#run-replications).

The names tell you what a row measures. `utilization_avg` and `queue_length_avg` are averages over the run. `utilization`, `in_use`, `queue_length`, `in_progress` and `in_system` are readings at the moment the run ended, so they say little about the hour.

`--measure` chooses the statistics, `--level` the confidence, and `--workers` how many runs go on at once. The number of workers does not change the result:

**YAML:**

```bash
# Two statistics at a 99% level, two replications at a time
desflow run experiment/yaml/experiment_shop.yaml --replications 10 --seed 42 --until 1h --measure tasks.pack.wait_mean --measure resources.packers.utilization_avg --level 0.99 --workers 2
```

**Builder:**

```bash
# Two statistics at a 99% level, two replications at a time
desflow run shop.py --replications 10 --seed 42 --until 1h --measure tasks.pack.wait_mean --measure resources.packers.utilization_avg --level 0.99 --workers 2
```

**Low-level:**

```bash
# Two statistics at a 99% level, two replications at a time
desflow run shop_low_level.py --replications 10 --seed 42 --until 1h --measure tasks.pack.wait_mean --measure resources.packers.utilization_avg --level 0.99 --workers 2
```

```text
measure                               n          mean    half-width (99%)
tasks.pack.wait_mean                 10         4.354              0.7389
resources.packers.utilization_avg    10         80.17                2.72

Seed 42; replication seeds: 2684470948, 4091952314, 233227757, 3276785861, 3644269654, 1206282609, 3543069911, 3479688010, 877132087, 1244265337
Repeat one replication with: desflow run experiment/yaml/experiment_shop.yaml --seed <its seed> --until 1h
```

`--precision` chooses the number of runs for you. It adds runs until the half-width of each `--measure` is at most that share of its mean:

**YAML:**

```bash
# As many replications as a half-width within 10% needs, 200 at most
desflow run experiment/yaml/experiment_shop.yaml --replications 10 --seed 42 --until 1h --measure tasks.pack.wait_mean --precision 0.1 --max-replications 200
```

**Builder:**

```bash
# As many replications as a half-width within 10% needs, 200 at most
desflow run shop.py --replications 10 --seed 42 --until 1h --measure tasks.pack.wait_mean --precision 0.1 --max-replications 200
```

**Low-level:**

```bash
# As many replications as a half-width within 10% needs, 200 at most
desflow run shop_low_level.py --replications 10 --seed 42 --until 1h --measure tasks.pack.wait_mean --precision 0.1 --max-replications 200
```

```text
measure                  n          mean    half-width (95%)
tasks.pack.wait_mean    32         4.496              0.3892

Stopped after 32 replications: each half-width asked for is within 10% of its mean.
```

[Number of Runs and Warm-up](https://jaehyeon.me/desflow/latest/run-a-study/repeat-the-run/number-of-runs-and-warm-up/index.md) explains how to read these results.

## Write the Result to a File

`--summary` writes the statistics to a JSON file for another program. [Write the Result to a File](https://jaehyeon.me/desflow/latest/run-a-study/repeat-the-run/number-of-runs-and-warm-up/#write-the-result-to-a-file) lists its keys:

**YAML:**

```bash
desflow run experiment/yaml/experiment_shop.yaml --replications 10 --seed 42 --until 1h --summary results/summary.json
```

**Builder:**

```bash
desflow run shop.py --replications 10 --seed 42 --until 1h --summary results/summary.json
```

**Low-level:**

```bash
desflow run shop_low_level.py --replications 10 --seed 42 --until 1h --summary results/summary.json
```

`--stdout` prints every record as a JSON line, in place of writing to the file's sinks. `--drain` stops the arrivals at the end time and runs on until every order has left:

**YAML:**

```bash
# Every record of a 20-second run that drains, as JSON lines in a file
desflow run experiment/yaml/experiment_shop.yaml --seed 42 --until 20 --drain --stdout > records.jsonl
```

**Builder:**

```bash
# Every record of a 20-second run that drains, as JSON lines in a file
desflow run shop.py --seed 42 --until 20 --drain --stdout > records.jsonl
```

**Low-level:**

```bash
# Every record of a 20-second run that drains, as JSON lines in a file
desflow run shop_low_level.py --seed 42 --until 20 --drain --stdout > records.jsonl
```

A low-level model must say which processes start its arrivals, because the drain stops those: its function returns them in a list, as `model` in `shop_low_level.py` does.

With the drain, the last record is the seventh order, packed at 20.502 seconds.

## Help

```text
Usage: desflow run [OPTIONS] {FILE}

  Build the simulation in FILE and run it, or run replications of it.

  FILE is a YAML blueprint, or a Python file with a module-level
  `SimulationContext` or `LowLevelModel`. A Python file is imported, so its `if
  __name__ == "__main__":` block does not run; give the end with --until.

Arguments:
  FILE <file>  The simulation: a YAML blueprint, or a builder or low-level
               Python file.  [required]

Options:
  --until TIME          Simulation time to stop at, in seconds or as a duration
                        such as '10 min'. Overrides run.until in the file.
  --seed N              The random seed. Overrides simulation.random_seed in the
                        file. A run without one logs the seed it drew, with the
                        command that repeats it.
  --drain               At the end time, stop the arrivals and keep running
                        until every entity in the model has left. Sets run.drain
                        in the file to true.
  --replications N      Run N replications unpaced, with seeds spawned from the
                        seed, and print the mean and confidence interval of each
                        statistic.  [x>=2]
  --level <float>       The confidence level of the replications' intervals,
                        between 0 and 1.  [default: 0.95]
  --measure NAME        A statistic to summarise, such as tasks.pack.wait_mean;
                        repeat it for more. Defaults to every statistic the run
                        publishes, at least up to typical.
  --workers N           Replications run at once, each in its own process.
                        [default: 1; x>=1]
  --precision SHARE     Add replications to the first N, which are then 10 or
                        more, until the half-width of every --measure is at most
                        this share of its mean, such as 0.05 for 5%.
  --max-replications N  The most replications --precision runs.  [default: 100]
  --sample N            Print the first N events as JSON lines, unpaced, with no
                        ingress and no real sinks.  [x>=1]
  --stdout              Print every record except the
                        system.simulation.lag_seconds readings as a JSON line,
                        instead of writing to the file's sinks. The lag readings
                        describe the wall clock, not the model.
  --summary PATH        When the run ends, write its statistics to PATH as one
                        JSON file, or with --replications the summary and every
                        replication's values. A single run then keeps its
                        statistics at the typical level or above, so a model
                        with sinks also sends them its statistics telemetry. A
                        file already at PATH is removed when the run starts, and
                        a run that fails or is stopped writes none. A run whose
                        sinks lost records writes it and exits with 1.
  --var NAME=VALUE      Fill ${NAME} in the file and in the files it includes,
                        before the environment does. A Python file reads it with
                        os.environ. Repeat it for more.
  --watch               Run in a child process, and run again whenever the file
                        or a .py file beside it changes. Needs the watch extra.
  --log-level LEVEL     How much desflow logs: debug, info, warning or error.
                        Overrides simulation.log_level in the file. Defaults to
                        info.
  --help                Show this message and exit.

  Examples:

    # Run a blueprint, sending its records to its sinks

    $ desflow run shop.yaml

    # Print the first five events, with no services

    $ desflow run shop.yaml --sample 5

    # Print every record as a JSON line instead of sending it

    $ desflow run shop.yaml --stdout

    # Run 20 replications and print the mean and interval of each statistic

    $ desflow run shop.yaml --replications 20 --seed 7

    # Write the statistics of the run to a JSON file

    $ desflow run shop.yaml --summary result.json

    # Print the first five events again whenever the file changes

    $ desflow run shop.yaml --sample 5 --watch
```

## Full Files

Full files

**YAML:**

Save the second file as `shop.yaml`.

```yaml
# The model of the experiment in experiment.yaml: one hour of the shop.
#
# The YAML version of the shop function in experiment_example.py, which --api builder
# downloads. Two packers, orders every 2.5 seconds on average and a packing time of 4
# seconds on average. It has no sinks and no statistics level: the experiment runs it
# without sinks and keeps the statistics its measures need.
#
# Needs no containers.
# Run the experiment with: desflow experiment experiment.yaml

simulation:
  sim_id: Shop
  factor: 0
  # The experiment gives each run its own seed; 42 is for a run on its own.
  random_seed: 42

resources:
  packers: {current_cap: 2, max_cap: 4}

services:
  # A mean of 4 seconds (shape times scale).
  packing: {dist: gamma, shape: 4, scale: 1}

arrivals:
  # An order every 2.5 s on average (rate 0.4)
  orders: {dist: exponential, rate: 0.4, spawn: pack}

tasks:
  pack:
    service: packing
    resource: packers
    payload: {event_type: order_packed}
```

```yaml
# A small shop for the commands of the Command Line page that need a file with a
# variable and a test. The packers come from PACKERS, 2 when it is not set.
# Run it with: desflow run shop.yaml --sample 5
simulation: {sim_id: Shop, factor: 0, random_seed: 42}

resources:
  packers: {current_cap: "${PACKERS:-2}", max_cap: 5}

services:
  packing: {dist: gamma, shape: 4, scale: 1 s}

arrivals:
  orders: {dist: exponential, rate: 0.4, spawn: pack}

tasks:
  pack:
    service: packing
    resource: packers
    payload: {event_type: order_packed}

stats: basic

run: {until: 10 min}

# desflow test runs the model once at the seed and compares these statistics
tests:
  - name: two packers
    expect:
      tasks.pack.finished: 224
      tasks.pack.wait_mean: {value: 2.299, within: 0.001}
```

**Builder:**

```python
"""The shop of the Command Line pages, builder API: two packers, 4 seconds an order."""

from desflow import ConsoleEgress, SimulationContext


def shop() -> SimulationContext:
    """A new shop: two packers, and an order every 2.5 seconds on average."""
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


# The desflow commands read this context
app = shop()

if __name__ == "__main__":
    app.add_egress(ConsoleEgress(format="json"))
    app.run(until="10 min")
```

**Low-level:**

```python
"""The shop of the Command Line pages, low-level API: two packers, 4 seconds an order."""

import itertools

from desflow import (
    CapacityConfig,
    ConsoleEgress,
    DistributionConfig,
    DynamicResource,
    SimParameter,
    SimulationContext,
)

PARAMS = SimParameter(
    sim_id="Shop",
    arrival={"orders": DistributionConfig(dist="exponential", rate=0.4)},
    # A mean of 4 seconds (shape times scale)
    service={"packing": DistributionConfig(dist="gamma", shape=4, scale=1)},
    resources={"packers": CapacityConfig(current_cap=2, max_cap=4)},
)
SERVICE = "Shop.service.packing"


def pack(env, sampler, packers, task_id):
    """One order. It publishes its records and reports each step to the statistics."""

    def publish(value):
        env.publish_event(f"orders-{task_id + 1}", value, task="pack", instance=task_id)

    step = {"path_id": SERVICE, "sim_id": "Shop", "service": "packing"}
    publish({**step, "status": "queued"})
    env.stats.flow_started("orders")
    env.stats.task_queued("pack", task_id)
    with packers.request() as request:
        yield request
        publish({**step, "status": "started"})
        env.stats.task_started("pack", task_id)
        yield env.timeout(sampler.sample(env.registry.get_config(SERVICE)))
        publish({"event_type": "order_packed"})
        env.stats.task_finished("pack", task_id)
    env.stats.flow_finished("orders")


def orders(env, sampler, packers):
    gap = env.registry.get_config("Shop.arrival.orders")
    for task_id in itertools.count():
        yield env.timeout(sampler.sample(gap))
        env.process(pack(env, sampler, packers, task_id))


def model(env, sampler):
    """Builds the shop in the environment it is given, and returns its arrivals."""
    env.registry.register_sim_parameter(PARAMS)
    packers = DynamicResource(env, "Shop", "packers")
    return [env.process(orders(env, sampler, packers))]


def shop() -> SimulationContext:
    """A new shop, for the commands and for functions such as replicate."""
    app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
    return app.add_low_level(model)


# The desflow commands read this context
app = shop()

if __name__ == "__main__":
    app.add_egress(ConsoleEgress(format="json"))
    app.run(until="10 min")
```
