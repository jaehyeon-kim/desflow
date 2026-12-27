# desflow run

Runs a model. The examples use the [shop in three forms](index.md#shop-of-these-pages): two packers, an order every 2.5 seconds on average, and 4 seconds of packing on average.

=== "YAML"

    ```bash
    desflow run experiment/yaml/experiment_shop.yaml --until 10min
    ```

    The run ends at the time that the file sets under `run`, or at `--until`. With neither, it may run until you stop it with Ctrl+C.

=== "Builder"

    ```bash
    python shop.py
    ```

    `desflow run` takes a builder file only with `--sample`. The whole run starts with `python`, and `app.run(until="10 min")` in the file sets its end.

=== "Low-level"

    ```bash
    python shop_low_level.py
    ```

    `desflow run` does not read a low-level script. `env.run(until=600)` in the file sets the end.


## Look at the First Events

`--sample` prints the first events and stops. It ignores the file's own sinks, so a model that writes to Kafka or a database needs no service:

=== "YAML"

    ```bash
    desflow run experiment/yaml/experiment_shop.yaml --sample 5
    ```

=== "Builder"

    ```bash
    desflow run shop.py --sample 5
    ```

=== "Low-level"

    ```bash
    python shop_low_level.py | head -5
    ```

    The script prints every record, and `head` keeps the first five.

<!-- records: cli-sample -->
```text
{"stream_type":"event","sim_ts":0.7853891641174294,"timestamp":"...","key":"orders-1","task":"pack","instance":0,"value":{"path_id":"Shop.service.packing","sim_id":"Shop","service":"packing","status":"queued"}}
{"stream_type":"event","sim_ts":0.7853891641174294,"timestamp":"...","key":"orders-1","task":"pack","instance":0,"value":{"path_id":"Shop.service.packing","sim_id":"Shop","service":"packing","status":"started"}}
{"stream_type":"event","sim_ts":4.186525464662821,"timestamp":"...","key":"orders-1","task":"pack","instance":0,"value":{"event_type":"order_packed"}}
{"stream_type":"event","sim_ts":6.1679236265239235,"timestamp":"...","key":"orders-2","task":"pack","instance":1,"value":{"path_id":"Shop.service.packing","sim_id":"Shop","service":"packing","status":"queued"}}
{"stream_type":"event","sim_ts":6.1679236265239235,"timestamp":"...","key":"orders-2","task":"pack","instance":1,"value":{"path_id":"Shop.service.packing","sim_id":"Shop","service":"packing","status":"started"}}
```

All three forms print these five records. Each order is `queued` when it joins the queue and `started` when a packer takes it. Without `--sample`, the run uses the model's own settings and sinks.

More options for this command:

=== "YAML"

    `--var NAME=VALUE` fills `${NAME}` in the file. `--watch` runs the file again each time you save it. It needs the `watch` extra, `pip install "desflow[watch]"`, and ends with Ctrl+C. `--log-level` is `debug`, `info`, `warning` or `error`. With `warning`, only the events are printed:

    ```bash
    desflow run shop.yaml --var PACKERS=3 --sample 5
    desflow run shop.yaml --sample 5 --watch
    desflow run shop.yaml --sample 5 --log-level warning
    ```

=== "Builder"

    `--log-level` is `debug`, `info`, `warning` or `error`. With `warning`, only the events are printed:

    ```bash
    desflow run shop.py --sample 5 --log-level warning
    ```

    `--var` and `--watch` are for a blueprint. In Python, give `shop()` an argument in place of a variable.

=== "Low-level"

    The script has no options. Give its functions an argument in place of `--var`, and set the level with `logging.basicConfig(level=logging.WARNING)`.

## Repeat a Run

One run is one possible result. `--replications` runs the model several times, each with another seed, and gives the mean of each statistic with its margin of error:

=== "YAML"

    ```bash
    desflow run experiment/yaml/experiment_shop.yaml --replications 10 --seed 42 --until 1h
    ```

=== "Builder"

    ```python title="docs/snippets/cli/studies.py:replications"
    from shop import shop

    from desflow import replicate

    result = replicate(shop, 10, seed=42, until="1 h")
    print(result.summary_text())
    ```

=== "Low-level"

    ```python title="docs/snippets/cli/studies_low_level.py:replications"
    from shop_low_level import shop

    from desflow import replicate

    MEASURES = ["tasks.pack.wait_mean", "resources.packers.utilization_avg"]
    result = replicate(shop, 10, seed=42, until=3600, measures=MEASURES)
    print(result.summary_text())
    ```

    This shop counts its own steps, so `measures` names the statistics to report.

<!-- records: cli-replications -->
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

The mean wait is 4.354 seconds. The [half-width](../learn/concepts/output-analysis.md#interval-and-half-width) of 0.5143 says that the true mean lies within about 0.51 seconds of it, with 95% confidence. The last line of the command repeats any one of the runs, with its events. In Python, `result.seeds` holds the seeds.

The names tell you what a row measures. `utilization_avg` and `queue_length_avg` are averages over the run. `utilization`, `in_use`, `queue_length`, `in_progress` and `in_system` are readings at the moment the run ended, so they say little about the hour.

`--measure` chooses the statistics, `--level` the confidence, and `--workers` how many runs go on at once. The number of workers does not change the result:

=== "YAML"

    ```bash
    # Two statistics at a 99% level, two replications at a time
    desflow run experiment/yaml/experiment_shop.yaml --replications 10 --seed 42 --until 1h --measure tasks.pack.wait_mean --measure resources.packers.utilization_avg --level 0.99 --workers 2
    ```

=== "Builder"

    ```python title="docs/snippets/cli/studies.py:measures"
    from shop import shop

    from desflow import replicate

    MEASURES = ["tasks.pack.wait_mean", "resources.packers.utilization_avg"]
    # Two statistics at a 99% level
    result = replicate(shop, 10, seed=42, until="1 h", measures=MEASURES, level=0.99)
    print(result.summary_text())
    ```

=== "Low-level"

    ```python title="docs/snippets/cli/studies_low_level.py:measures"
    from shop_low_level import shop

    from desflow import replicate

    MEASURES = ["tasks.pack.wait_mean", "resources.packers.utilization_avg"]
    # Two statistics at a 99% level
    result = replicate(shop, 10, seed=42, until=3600, measures=MEASURES, level=0.99)
    print(result.summary_text())
    ```

`replicate` takes `workers=2` too, in a script whose call stands under `if __name__ == "__main__":`.

<!-- records: cli-measure -->
```text
measure                               n          mean    half-width (99%)
tasks.pack.wait_mean                 10         4.354              0.7389
resources.packers.utilization_avg    10         80.17                2.72

Seed 42; replication seeds: 2684470948, 4091952314, 233227757, 3276785861, 3644269654, 1206282609, 3543069911, 3479688010, 877132087, 1244265337
Repeat one replication with: desflow run experiment/yaml/experiment_shop.yaml --seed <its seed> --until 1h
```

`--precision` chooses the number of runs for you. It adds runs until the half-width of each `--measure` is at most that share of its mean:

=== "YAML"

    ```bash
    # As many replications as a half-width within 10% needs, 200 at most
    desflow run experiment/yaml/experiment_shop.yaml --replications 10 --seed 42 --until 1h --measure tasks.pack.wait_mean --precision 0.1 --max-replications 200
    ```

=== "Builder"

    ```python title="docs/snippets/cli/studies.py:precision"
    from shop import shop

    from desflow import replicate

    WAIT = ["tasks.pack.wait_mean"]
    # As many replications as a half-width within 10% needs, 200 at most
    result = replicate(
        shop, 10, seed=42, until="1 h", measures=WAIT, precision=0.1, max_n=200
    )
    print(result.summary_text())
    ```

=== "Low-level"

    ```python title="docs/snippets/cli/studies_low_level.py:precision"
    from shop_low_level import shop

    from desflow import replicate

    WAIT = ["tasks.pack.wait_mean"]
    # As many replications as a half-width within 10% needs, 200 at most
    result = replicate(
        shop, 10, seed=42, until=3600, measures=WAIT, precision=0.1, max_n=200
    )
    print(result.summary_text())
    ```

<!-- records: cli-precision -->
```text
measure                  n          mean    half-width (95%)
tasks.pack.wait_mean    32         4.496              0.3892

Stopped after 32 replications: each half-width asked for is within 10% of its mean.
```

[Number of Runs and Warm-up](../user-guide/results/replications.md) explains how to read these results.

## Write the Result to a File

`--summary` writes the statistics to a JSON file for another program. [Write the Result to a File](../user-guide/results/replications.md#write-the-result-to-a-file) lists its keys:

=== "YAML"

    ```bash
    desflow run experiment/yaml/experiment_shop.yaml --replications 10 --seed 42 --until 1h --summary results/summary.json
    ```

=== "Builder"

    ```python title="docs/snippets/cli/studies.py:summary"
    import json
    from pathlib import Path

    # result is what replicate returned; summary has a row for each measure
    Path("summary.json").write_text(json.dumps(result.summary, indent=2))
    ```

=== "Low-level"

    ```python title="docs/snippets/cli/studies_low_level.py:summary"
    import json
    from pathlib import Path

    # result is what replicate returned; summary has a row for each measure
    Path("summary.json").write_text(json.dumps(result.summary, indent=2))
    ```

`--stdout` prints every record as a JSON line, in place of writing to the file's sinks. `--drain` stops the arrivals at the end time and runs on until every order has left:

=== "YAML"

    ```bash
    # Every record of a 20-second run that drains, as JSON lines in a file
    desflow run experiment/yaml/experiment_shop.yaml --seed 42 --until 20 --drain --stdout > records.jsonl
    ```

=== "Builder"

    ```python title="docs/snippets/cli/studies.py:drain"
    from shop import shop

    from desflow import ConsoleEgress

    # Every record of a 20-second run that drains, printed as JSON lines
    app = shop().add_egress(ConsoleEgress(format="json"))
    app.run(until=20, drain=True)
    ```

=== "Low-level"

    ```python title="docs/snippets/cli/studies_low_level.py:records"
    from shop_low_level import model

    from desflow import ConsoleEgress, DynamicRealtimeEnvironment, Sampler

    # Every record of a 20-second run, printed as JSON lines
    env = DynamicRealtimeEnvironment(factor=0)
    env.setup_egress([ConsoleEgress(format="json")])
    model(env, Sampler(seed=42))
    env.run(until=20)
    env.teardown()
    ```

    This run stops at 20 seconds, with an order still in the shop. [End Conditions](../learn/first-model/end-conditions.md) drains a low-level shop.

With the drain, the last record is the seventh order, packed at 20.502 seconds. With `--stdout`, the model's ingress connectors still work, so a `KafkaIngress` still creates its topic.

## Help

<!-- help: desflow run -->
