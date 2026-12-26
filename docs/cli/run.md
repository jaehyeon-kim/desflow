# desflow run

Runs a blueprint: `desflow run shop.yaml`. It ends at the time that the file sets under `run`, or at `--until`, such as `--until 1h`. With neither, it may run until you stop it with Ctrl+C. The commands below use the shop of `desflow examples get experiment --api yaml`: two packers, an order every 2.5 seconds on average, and 4 seconds of packing on average.

## Look at the First Events

`--sample` prints the first events and stops. It ignores the file's own sinks, so a model that writes to Kafka or a database needs no service:

```bash
desflow run experiment/yaml/experiment_shop.yaml --sample 5
```

<!-- records: cli-sample -->
```text
{"stream_type":"event","sim_ts":0.7853891641174294,"timestamp":"...","key":"orders-1","task":"pack","instance":0,"value":{"path_id":"Shop.service.packing","sim_id":"Shop","service":"packing","status":"queued"}}
{"stream_type":"event","sim_ts":0.7853891641174294,"timestamp":"...","key":"orders-1","task":"pack","instance":0,"value":{"path_id":"Shop.service.packing","sim_id":"Shop","service":"packing","status":"started"}}
{"stream_type":"event","sim_ts":4.186525464662821,"timestamp":"...","key":"orders-1","task":"pack","instance":0,"value":{"event_type":"order_packed"}}
{"stream_type":"event","sim_ts":6.1679236265239235,"timestamp":"...","key":"orders-2","task":"pack","instance":1,"value":{"path_id":"Shop.service.packing","sim_id":"Shop","service":"packing","status":"queued"}}
{"stream_type":"event","sim_ts":6.1679236265239235,"timestamp":"...","key":"orders-2","task":"pack","instance":1,"value":{"path_id":"Shop.service.packing","sim_id":"Shop","service":"packing","status":"started"}}
```

Each order is `queued` when it joins the queue and `started` when a packer takes it. Without `--sample`, the run uses the model's own settings and sinks.

`--var NAME=VALUE` fills `${NAME}` in the file. `--watch` runs the file again each time you save it. It needs the `watch` extra, `pip install "desflow[watch]"`, and ends with Ctrl+C:

```bash
desflow run shop.yaml --var PACKERS=3 --sample 5
desflow run shop.yaml --sample 5 --watch
```

`--log-level` is `debug`, `info`, `warning` or `error`. With `warning`, only the events are printed:

```bash
desflow run shop.yaml --sample 5 --log-level warning
```

## Repeat a Run

One run is one possible result. `--replications` runs the model several times, each with another seed, and gives the mean of each statistic with its margin of error:

```bash
desflow run experiment/yaml/experiment_shop.yaml --replications 10 --seed 42 --until 1h
```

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

The mean wait is 4.354 seconds. The [half-width](../learn/concepts/output-analysis.md#interval-and-half-width) of 0.5143 says that the true mean lies within about 0.51 seconds of it, with 95% confidence. The last line of the output repeats any one of the runs, with its events.

The names tell you what a row measures. `utilization_avg` and `queue_length_avg` are averages over the run. `utilization`, `in_use`, `queue_length`, `in_progress` and `in_system` are readings at the moment the run ended, so they say little about the hour.

`--measure` chooses the statistics, `--level` the confidence, and `--workers` how many runs go on at once. The number of workers does not change the result:

```bash
# Two statistics at a 99% level, two replications at a time
desflow run experiment/yaml/experiment_shop.yaml --replications 10 --seed 42 --until 1h --measure tasks.pack.wait_mean --measure resources.packers.utilization_avg --level 0.99 --workers 2
```

<!-- records: cli-measure -->
```text
measure                               n          mean    half-width (99%)
tasks.pack.wait_mean                 10         4.354              0.7389
resources.packers.utilization_avg    10         80.17                2.72

Seed 42; replication seeds: 2684470948, 4091952314, 233227757, 3276785861, 3644269654, 1206282609, 3543069911, 3479688010, 877132087, 1244265337
Repeat one replication with: desflow run experiment/yaml/experiment_shop.yaml --seed <its seed> --until 1h
```

`--precision` chooses the number of runs for you. It adds runs until the half-width of each `--measure` is at most that share of its mean:

```bash
# As many replications as a half-width within 10% needs, 200 at most
desflow run experiment/yaml/experiment_shop.yaml --replications 10 --seed 42 --until 1h --measure tasks.pack.wait_mean --precision 0.1 --max-replications 200
```

<!-- records: cli-precision -->
```text
measure                  n          mean    half-width (95%)
tasks.pack.wait_mean    32         4.496              0.3892

Stopped after 32 replications: each half-width asked for is within 10% of its mean.
```

[Replications: Number of Runs and Warm-up](../user-guide/results/replications.md) explains how to read these results.

## Write the Result to a File

`--summary` writes the statistics to a JSON file for another program. [Write the Result to a File](../user-guide/results/replications.md#write-the-result-to-a-file) lists its keys:

```bash
desflow run experiment/yaml/experiment_shop.yaml --replications 10 --seed 42 --until 1h --summary results/summary.json
```

`--stdout` prints every record as a JSON line, in place of writing to the file's sinks. `--drain` stops the arrivals at the end time and runs on until every order has left:

```bash
# Every record of a 20-second run that drains, as JSON lines in a file
desflow run experiment/yaml/experiment_shop.yaml --seed 42 --until 20 --drain --stdout > records.jsonl
```

The last record is the seventh order, packed at 20.502 seconds. With `--stdout`, the model's ingress connectors still work, so a `KafkaIngress` still creates its topic.

## Help

<!-- help: desflow run -->
