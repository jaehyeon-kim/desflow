# desflow explain

Works out how busy each resource will be, without a run. Use it to find the bottleneck before you wait for a long simulation. The examples use the [shop in three forms](https://jaehyeon.me/desflow/latest/cli/#example-model): two packers, an order every 2.5 seconds on average, and 4 seconds of packing on average.

Not for low-level models

`explain` is the one command that cannot read a [low-level model](https://jaehyeon.me/desflow/latest/build-a-model/ways-to-write-it/low-level-api/index.md). It calculates from what a model declares: which task an arrival starts, which resource the task uses, and what comes next. A YAML or a Builder model writes these down. In a low-level model they are lines of your own code, which take effect only when the model runs. Measure such a model with [`desflow run --replications`](https://jaehyeon.me/desflow/latest/cli/run/#repeat-a-run).

**YAML:**

```bash
desflow explain experiment/yaml/experiment_shop.yaml
```

**Builder:**

```bash
desflow explain shop.py
```

It reads what the builder declares, so start your tasks with `spawn=` on the arrival, as `shop.py` does. It cannot read an arrival loop written by hand, and gives no figures for its tasks.

**Low-level:**

Not supported, for the reason above. This measures how busy the packers are:

```bash
desflow run shop_low_level.py --replications 10 --until 1h --measure resources.packers.utilization_avg
```

```text
Shop
`-- orders (arrival, rate 0.4/s)
    `-- spawn -> pack (task, rate 0.4/s)
        +-- uses packers (resource)
        `-- next (share 1) -> exit
Resources
+---------------------------------------------------+
| resource |   λ |    μ | c |   ρ | Wq | L | status |
|----------+-----+------+---+-----+----+---+--------|
| packers  | 0.4 | 0.25 | 2 | 0.8 |  - | - | OK     |
+---------------------------------------------------+
packers by units
+-----------------------+
| c |      ρ | status   |
|---+--------+----------|
| 1 |    1.6 | UNSTABLE |
| 2 |    0.8 | OK       |
| 3 | 0.5333 | OK       |
| 4 |    0.4 | OK       |
+-----------------------+
Bottleneck: packers
Not estimated:
  wait at packers: no closed formula for c > 1 with non-exponential times; run --verify to measure it
Hints for utilisation 0.85:
  packers with 2 units: utilisation 0.8, at most 0.85
  packers with 2 units: utilisation 0.85 at a request every 2.35 seconds (25.5 a minute, 0.425 a second)
```

The blueprint and the builder file give the same output. The packers are busy 80% of the time. The columns have the usual symbols of queueing:

| Column     | Meaning                                                                                                                            | Here                            |
| ---------- | ---------------------------------------------------------------------------------------------------------------------------------- | ------------------------------- |
| λ (lambda) | orders that arrive each second                                                                                                     | 0.4                             |
| μ (mu)     | orders that one packer can pack each second                                                                                        | 0.25                            |
| c          | number of packers                                                                                                                  | 2                               |
| ρ (rho)    | [utilisation](https://jaehyeon.me/desflow/latest/learn/concepts/queueing-basics/#utilisation): the share of the time they are busy | 0.8                             |
| Wq         | mean wait in the queue                                                                                                             | `-`, because no formula applies |
| L          | mean number of orders in the shop                                                                                                  | `-`                             |

The status is `OK` below 0.85, `CONGESTED` from 0.85, and `UNSTABLE` from 1, where the queue grows without end. The table by units shows that one packer would not be enough.

## Target Utilisation

The first hint is the smallest number of packers that keeps the utilisation at or below 0.85. The second keeps the packers you have, and says how often orders, which it calls requests, may come. `--target` aims for another utilisation, also above 1 when you want an overload on purpose. This uses the shop of [Queues and Capacity](https://jaehyeon.me/desflow/latest/learn/first-model/queues-and-capacity/index.md):

**YAML:**

```bash
desflow explain queues_and_capacity.yaml --target 1.2
```

**Builder:**

```bash
desflow explain queues_and_capacity.py --target 1.2
```

**Low-level:**

Work it out by hand: 1.8 orders a second × 1.5 seconds = 2.7 packers' worth of work. With two packers that is a utilisation of 1.35.

```text
Hints for utilisation 1.2:
  packers with 2 units: utilisation 1.35, at least 1.2, for deliberate overload
  packers with 1 unit: utilisation 1.2 at a request every 1.25 seconds (48 a minute, 0.8 a second)
```

## Read a Network of Tasks

In a flow, each task gets its work from the tasks before it, and some work comes back. `explain` adds it all up. Here a checker looks at every packed order and sends one in ten back:

**YAML:**

```yaml
arrivals:
  orders: {dist: exponential, rate: 1.6, spawn: pack_order}

services:
  packing: {dist: constant, value: 1.5 s}
  checking: {dist: exponential, rate: 2.5}  # 0.4 s on average

resources:
  packers: {current_cap: 4, max_cap: 10}
  checkers: {current_cap: 1, max_cap: 4}

tasks:
  pack_order:
    service: packing
    resource: packers
    payload: {event_type: order_packed}
    next: check_order
  check_order:
    service: checking
    resource: checkers
    payload: {event_type: order_checked}
    # Nine in ten pass; the tenth is packed again
    next:
      weights: {ship_order: 9, pack_order: 1}
  ship_order:
    payload: {event_type: order_shipped}
```

**Builder:**

```python
app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
app.add_arrival("orders", dist="exponential", rate=1.6, spawn="pack_order")
app.add_service("packing", dist="constant", value=1.5)
app.add_service("checking", dist="exponential", rate=2.5)  # 0.4 s on average
app.add_resource("packers", current_cap=4, max_cap=10)
app.add_resource("checkers", current_cap=1, max_cap=4)

@app.task(service_id="packing", resource_id="packers", next="check_order")
def pack_order(task_id):
    return {"event_type": "order_packed"}

# Nine in ten pass; the tenth is packed again
@app.task(
    service_id="checking",
    resource_id="checkers",
    next=Next(weights={"ship_order": 9, "pack_order": 1}),
)
def check_order(task_id):
    return {"event_type": "order_checked"}

@app.task()
def ship_order(task_id):
    return {"event_type": "order_shipped"}

# print(render_terminal(app.analyze())) prints what desflow explain prints
```

**Low-level:**

`explain` cannot read a low-level model.

`desflow explain queues_network.yaml` prints, among other lines:

```text
Shop
`-- orders (arrival, rate 1.6/s)
    `-- spawn -> pack_order (task, rate 1.778/s)
        +-- uses packers (resource)
        `-- next (share 1) -> check_order (task, rate 1.778/s)
            +-- uses checkers (resource)
            +-- next (share 0.9) -> ship_order (task, rate 1.6/s)
            |   `-- next (share 1) -> exit
            `-- next (share 0.1) -> pack_order (again)
Resources
+----------------------------------------------------------+
| resource |     λ |      μ | c |      ρ | Wq | L | status |
|----------+-------+--------+---+--------+----+---+--------|
| packers  | 1.778 | 0.6667 | 4 | 0.6667 |  - | - | OK     |
| checkers | 1.778 |    2.5 | 1 | 0.7111 |  - | - | OK     |
+----------------------------------------------------------+
packers by units
+-------------------------+
|  c |      ρ | status    |
|----+--------+-----------|
|  1 |  2.667 | UNSTABLE  |
|  2 |  1.333 | UNSTABLE  |
|  3 | 0.8889 | CONGESTED |
|  4 | 0.6667 | OK        |
|  5 | 0.5333 | OK        |
|  6 | 0.4444 | OK        |
|  7 |  0.381 | OK        |
|  8 | 0.3333 | OK        |
|  9 | 0.2963 | OK        |
| 10 | 0.2667 | OK        |
+-------------------------+
checkers by units
+---------------------+
| c |      ρ | status |
|---+--------+--------|
| 1 | 0.7111 | OK     |
| 2 | 0.3556 | OK     |
| 3 |  0.237 | OK     |
| 4 | 0.1778 | OK     |
+---------------------+
Bottleneck: checkers
Not estimated:
  wait at packers: no closed formula for c > 1 with non-exponential times; run --verify to measure it
  wait at checkers: its input is not one arrival or a Poisson flow, which Kingman's formula needs; run --verify to measure it
```

The packers get 1.778 orders a second, not the 1.6 that arrive, because some come back: 1.6 ÷ 0.9 = 1.778.

The **bottleneck** is the busiest resource. Here it is the checker, at 71%, and the four packers are at 67%. With three packers it would be the packers, at 89%. So a fourth packer helps, but a fifth would not.

## Read a Model with Opening Hours

A shop that opens and closes has no single rate, so there is no formula for its wait. But `explain` shows whether the capacity is enough at each hour. In this shop, orders come from 09:00 to 17:00. There is one packer, and a second one from 12:00 to 14:00. Each order is packed and gets an invoice:

**YAML:**

```yaml
arrivals:
  # Closed until the scenario opens it
  orders:
    dist: exponential
    mean: 5 min
    spawn: order
    active: false
    off_mode: restart

tasks:
  order:
    # Goes on when the two child flows have both ended
    wait:
      all:
        goods: {task: pack}
        invoice: {task: invoice}
    payload: {event_type: order_left}
  pack:
    service: packing
    resource: packers
    payload: {event_type: packed}
  invoice:
    service: invoicing
    resource: printer
    payload: {event_type: invoiced}

scenario:
  - {at: 9 h, activate: orders}
  - {at: 9 h, path: Shop.resources.packers.current_cap, value: 1}
  - {at: 12 h, path: Shop.resources.packers.current_cap, value: 2}
  - {at: 14 h, path: Shop.resources.packers.current_cap, value: 1}
  - {at: 17 h, deactivate: orders}
  - {at: 17 h, path: Shop.resources.packers.current_cap, value: 0}
```

Run `desflow explain explain_opening_hours.yaml`.

**Builder:**

```python
# Closed until the scenario opens it
app.add_arrival(
    "orders",
    dist="exponential",
    mean="5 min",
    spawn="order",
    active=False,
    off_mode="restart",
)


# Goes on when the two child flows have both ended
@app.task(wait=Wait(all={"goods": Wait(task="pack"), "invoice": Wait(task="invoice")}))
def order(task_id):
    return {"event_type": "order_left"}


@app.task(service_id="packing", resource_id="packers")
def pack(task_id):
    return {"event_type": "packed"}


@app.task(service_id="invoicing", resource_id="printer")
def invoice(task_id):
    return {"event_type": "invoiced"}


PACKERS = "Shop.resources.packers.current_cap"
app.add_step("9 h", activate="orders")
app.add_step("9 h", path=PACKERS, value=1)
app.add_step("12 h", path=PACKERS, value=2)
app.add_step("14 h", path=PACKERS, value=1)
app.add_step("17 h", deactivate="orders")
app.add_step("17 h", path=PACKERS, value=0)
```

**Low-level:**

`explain` cannot read a low-level model.

```text
Between scenario steps
+-------------------------------------------------------------+
|  from |    to | resource |        λ | work | c | state      |
|-------+-------+----------+----------+------+---+------------|
|     0 | 32400 | packers  |        0 |    0 | 0 | closed     |
|     0 | 32400 | printer  |        0 |    0 | 1 | OK         |
| 32400 | 43200 | packers  | 0.003333 |  1.2 | 1 | overloaded |
| 32400 | 43200 | printer  | 0.003333 |  0.6 | 1 | OK         |
| 43200 | 50400 | packers  | 0.003333 |  1.2 | 2 | OK         |
| 43200 | 50400 | printer  | 0.003333 |  0.6 | 1 | OK         |
| 50400 | 61200 | packers  | 0.003333 |  1.2 | 1 | overloaded |
| 50400 | 61200 | printer  | 0.003333 |  0.6 | 1 | OK         |
| 61200 | 86400 | packers  |        0 |    0 | 0 | closed     |
| 61200 | 86400 | printer  |        0 |    0 | 1 | OK         |
+-------------------------------------------------------------+
Load over the run
+-------------------------------------------+
| resource | work (h) | capacity (h) | load |
|----------+----------+--------------+------|
| packers  |      9.6 |           10 | 0.96 |
| printer  |      4.8 |           24 |  0.2 |
+-------------------------------------------+
Bottleneck: packers
```

`work` says how many packers the orders need, and `c` how many there are. In the morning the orders need 1.2 packers and there is one, so a queue grows. The second packer clears it.

`Load over the run` is all the work divided by all the open hours: 9.6 hours of work in 10. It is below 1, but **that does not mean that the day ends with nothing left**. The second packer is done with the queue before 14:00 and then waits. From 14:00 to 17:00, one packer again gets more work than they can do.

These are averages, and a real day differs. To measure waits, run the model with replications. The table works when scenario steps only set an arrival, a service or a capacity, or switch an arrival on or off.

## Verify with Runs

`--verify` runs the model and compares the measured figures with the calculated ones:

**YAML:**

```bash
# Ten one-hour runs compared with the analysis, and hints for utilisation 0.9
desflow explain experiment/yaml/experiment_shop.yaml --verify --replications 10 --seed 42 --until 1h --target 0.9
```

**Builder:**

```bash
# Ten one-hour runs compared with the analysis, and hints for utilisation 0.9
desflow explain shop.py --verify --replications 10 --seed 42 --until 1h --target 0.9
```

**Low-level:**

Compare what [`desflow run --replications`](https://jaehyeon.me/desflow/latest/cli/run/#repeat-a-run) measured with your own calculation: 80.17% of the time, plus or minus 1.89, agrees with 80%.

```text
Shop
`-- orders (arrival, rate 0.4/s)
    `-- spawn -> pack (task, rate 0.4/s)
        +-- uses packers (resource)
        `-- next (share 1) -> exit
Resources
+---------------------------------------------------+
| resource |   λ |    μ | c |   ρ | Wq | L | status |
|----------+-----+------+---+-----+----+---+--------|
| packers  | 0.4 | 0.25 | 2 | 0.8 |  - | - | OK     |
+---------------------------------------------------+
packers by units
+-----------------------+
| c |      ρ | status   |
|---+--------+----------|
| 1 |    1.6 | UNSTABLE |
| 2 |    0.8 | OK       |
| 3 | 0.5333 | OK       |
| 4 |    0.4 | OK       |
+-----------------------+
Bottleneck: packers
Not estimated:
  wait at packers: no closed formula for c > 1 with non-exponential times
Hints for utilisation 0.9:
  packers with 2 units: utilisation 0.8, at most 0.9
  packers with 2 units: utilisation 0.9 at a request every 2.22 seconds (27 a minute, 0.45 a second)
Verify: 10 runs to 3600 s, seed 42
+------------------------------------------------------------------------+
| node    | measure      | analysis | measured |        ± | result       |
|---------+--------------+----------+----------+----------+--------------|
| packers | utilization  |      0.8 |   0.8017 |  0.01893 | agrees       |
| packers | queue_length |        - |    1.753 |   0.2404 | not compared |
| pack    | wait         |        - |    4.354 |   0.5143 | not compared |
| orders  | throughput   |      0.4 |   0.3992 | 0.009612 | agrees       |
+------------------------------------------------------------------------+
Not compared:
  packers queue_length: no closed formula for c > 1 with non-exponential times
  pack wait: no closed formula for c > 1 with non-exponential times
--verify checks the implementation against the queueing analysis where it applies; it does not show that the model is close enough to the real system
```

The utilisation and the throughput agree, so the model does what the formulas say. The wait has no formula here, so the runs only measure it: 4.354 seconds.

A row can read `differs` although the model is right. The formulas describe a shop that has run for a long time, and a short run begins with an empty one. So try a longer `--until` before you look for a mistake. [Check Against Theory](https://jaehyeon.me/desflow/latest/run-a-study/check-the-model/check-against-theory/index.md) goes through such a comparison.

### Rules of the Comparison

`--verify` runs the model as one replication does: unpaced, with no ingress or egress, and with the `typical` statistics. It measures from the end of the warm-up to `--until`, or to the blueprint's `run.until` when `--until` is not given. It compares four measures with the analysis: each resource's utilisation and queue length, the wait of each task that holds one resource, and each arrival's throughput. A measure agrees with the analysis:

- For one run, when it is within 10% of the analysis, or measures 0 where the analysis gives 0.
- For replications, when it is within the 95% interval's half-width or 1%, whichever is larger.

A measure is not compared in these cases:

- The analysis has no value for it.
- Its resource is unstable.
- Its wait comes from Kingman's formula as an approximation.
- For a throughput, the arrival starts no task the graph shows, its flow passes a marked task or an unstable resource, or the blueprint has a `run.stop` that can end a run before `until`.
- With scenario steps, a queue length or a wait. Also a utilisation when a resource is closed or overloaded between two steps, its own units change, or the tasks before it take long, and a throughput when the model has no `run.drain: true`, or a resource has no units at the end.
- With a warm-up, every measure but the wait, when the drain lasts longer than 1% of the measured time.

## Calculation Method

`explain` builds the graph from what the model declares: its arrivals, tasks, resources, stores, containers and `next` shares. It builds and runs nothing. In a builder model, code that the model does not declare, such as a hand-written arrival loop or an `add_process` function, becomes an opaque node. The graph also has an edge with no share from a task to each task it starts by an `on:` or `listen` spawn, a `task` branch of any other `wait`, `open` or `subscribe`, a spawn in the `on:` of a signal it fires, and `on_interrupt_next` and `on_interrupt_run`. `next` weights, fixed or computed, end no flow.

### Rates

Each task's arrival rate comes from flow balance: the rate from its arrivals plus the share of each task that sends work to it. A `next` function or a hand-written arrival loop makes the rates unknown, because the graph cannot see where the work goes. A task that waits for all of its child flows, and for nothing else, passes its rate to each of them and to the task after it. A task reached by an edge with no share has no rate either, with the reason `how often <task> starts it is not known before a run` or `the split after <task> depends on the run`.

### Utilisation and Waits

The utilisation ρ is λ ÷ (c × μ): the arrival rate divided by the units times the rate one unit serves. The status follows from it. The wait depends on the units and the input:

- With no unit limit, the wait is 0.
- At one unit, the wait comes from Kingman's formula. It is exact when the input is Poisson, and an approximation when one arrival with other gaps feeds the resource's only task.
- At more than one unit, the wait comes from Erlang C, which needs Poisson arrivals and one exponential service time shared by every task that uses the resource.
- With any other input or times there is no wait, and the output says to run `--verify`.

Little's law then gives the queue length and the number in the system. The bottleneck is the resource with the highest supported utilisation. The hints solve the utilisation alone for the units and the arrival rate that reach `--target`.

### Models Without Formulas

The formulas hold for a plain network of queues:

- Each task holds at most one resource.
- Each queue is `fifo` or `lifo`, which give the same mean wait.
- Nothing blocks, removes, delays or reorders work by priority.

Anything else marks tasks, and the rate of a marked task is unknown. **Three things do that most often:** entities that lose patience, a resource that breaks down, and priorities. This is the whole list:

| What the model has                                                                                                                                                               | What it marks                                                                                                                                                                                                                                                                 |
| -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| a task's `patience`, `balk`, `fail`, `keep`, `get`, `put`, `decide`, `signal`, `subscribe`, `interrupt` or `on` actions, preemption, or several resources held at once           | that task and every task after it                                                                                                                                                                                                                                             |
| a `service_time` that is computed (`computed service time`)                                                                                                                      | that task and every task after it                                                                                                                                                                                                                                             |
| a task that an `interrupt` names, in a task, an `on:` or `listen` entry, or a scenario step (`interruptions (an interrupt names it)`)                                            | that task and every task after it                                                                                                                                                                                                                                             |
| a `wait` other than a single `request` or a wait for all of the task's child flows                                                                                               | that task and every task after it                                                                                                                                                                                                                                             |
| a spawn `count` other than 1, or a resource picked by `key` or `lowest`                                                                                                          | that task and every task after it                                                                                                                                                                                                                                             |
| an arrival with a `gap` (`computed gaps`), a `count`, `keys`, a `key` that can repeat, `max_events` (`limited or repeated arrivals`), a `group` other than 1, or `active: false` | the tasks it starts and every task after them                                                                                                                                                                                                                                 |
| a resource's `queue_limit`, custom type or breakdowns, a resource family, or a capacity that an `on:` entry sets                                                                 | the tasks that use it and every task after them                                                                                                                                                                                                                               |
| an unstable resource                                                                                                                                                             | every task after its tasks. The resource keeps its utilisation and status                                                                                                                                                                                                     |
| a priority queue whose tasks have different priorities                                                                                                                           | every task after its tasks. The resource keeps its utilisation but has no wait                                                                                                                                                                                                |
| an `on:` entry that sets an arrival or a service, live ingress, or an `add_process` function                                                                                     | every arrival and every task                                                                                                                                                                                                                                                  |
| a scenario step                                                                                                                                                                  | every arrival and every task. When the steps only set an arrival, a service or a capacity to a constant, or turn an arrival on or off, `explain` gives the work and the units between the steps, as [Read a Model with Opening Hours](#read-a-model-with-opening-hours) shows |
| a replayed arrival, a hand-written arrival loop or a `next` function                                                                                                             | every rate they could change                                                                                                                                                                                                                                                  |
| a router with a weight that is an expression                                                                                                                                     | it ends no flow and has no shares                                                                                                                                                                                                                                             |
| a task started by an `on:` or `listen` entry, by a branch of any other `wait`, `open` or `subscribe`, or by `on_interrupt_next` or `on_interrupt_run`                            | it has no rate, because how often it starts is known only in a run                                                                                                                                                                                                            |

A resource used by a marked task has no supported utilisation, status or wait, and the output names the reason under `Not estimated`.

## Set a Variable of the File

`explain` has no `--var`. It reads a variable such as `${PACKERS}` of a blueprint from the environment: `PACKERS=3 desflow explain queues_and_capacity.yaml`. A builder file can read the same variable with `os.environ`.

## Use It in a Script

`--json` prints the same as one JSON object. Its shape can change in 1.x, and its `schema_version` changes with it:

**YAML:**

```bash
desflow explain experiment/yaml/experiment_shop.yaml --json > explain.json
```

**Builder:**

```bash
desflow explain shop.py --json > explain.json
```

**Low-level:**

Not available. See the top of the page.

## Help

```text
Usage: desflow explain [OPTIONS] {SOURCE}

  Show the model in SOURCE as a graph, with its utilisation, status, waits and
  tuning hints where the queueing formulas apply, and why where they do not.

Arguments:
  SOURCE <str>  A YAML blueprint, or a builder Python file with a module-level
                SimulationContext, local or a URI such as
                s3://bucket/sims/shop.yaml.  [required]

Options:
  --json            Print the explanation as JSON (schema_version 0,
                    experimental).
  --verify          Also run the model unpaced and compare its statistics with
                    the analysis.
  --until TIME      With --verify: the end of the run, in seconds or as a
                    duration such as '10 min'. Overrides run.until in the file.
  --seed N          With --verify: the run's seed. Overrides the model's own.
  --replications N  With --verify: run N times and compare with each measure's
                    95% interval, instead of one run within 10 percent.  [x>=2]
  --target T        The utilisation the hints aim for, above 0 and at most 10;
                    at 1 or above the hints are for deliberate overload.
                    [default: 0.85]
  --help            Show this message and exit.

  Examples:

    # Show the graph, the utilisation and the bottleneck

    $ desflow explain shop.yaml

    # Size each resource for a utilisation of 0.7

    $ desflow explain shop.yaml --target 0.7

    # Compare the formulas with 10 replications of the model

    $ desflow explain shop.yaml --verify --replications 10

    # Print the result as JSON

    $ desflow explain shop.yaml --json
```

## Full Files

Verify with Runs, and Use It in a Script

**YAML:**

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

Target Utilisation

**YAML:**

```yaml
# The Queues and Capacity tutorial: the shop in its busy hour, as a blueprint.
# Run it once per number of packers, and read the mean wait from the last lines:
#   PACKERS=3 desflow run queues_and_capacity.yaml --stdout | grep wait_mean
simulation:
  sim_id: Shop
  factor: 0  # unpaced: the hour runs in about a second
  random_seed: 42

services:
  packing: {dist: constant, value: 1.5 s}

arrivals:
  # The busy hour: 1.8 orders a second, more than one packer can pack
  orders: {dist: exponential, rate: 1.8, spawn: pack_order}

tasks:
  pack_order:
    service: packing
    resource: packers
    payload: {event_type: order_packed}

egress:
  - {type: Console}

run: {until: 1 h}

resources:
  # The number of packers comes from the PACKERS variable, 1 when it is not set
  packers:
    current_cap: ${PACKERS:-1}
    max_cap: 10

# The mean wait of pack_order, published once an hour and at the end
stats: {level: typical, interval: 1 h}
```

**Builder:**

```python
"""The Queues and Capacity tutorial: the shop's busy hour, with the builder.

Orders arrive at 1.8 a second and each takes 1.5 seconds to pack. `explain` prints
what `desflow explain` prints for the shop. The script runs the hour once for each
number of packers, unpaced, and prints the mean wait of each run. `network` is the
shop with a checker and rework.
"""

from desflow import Next, SimulationContext
from desflow.explain import render_terminal

UNTIL = "1 h"  # the busy hour


def shop(packers: int) -> SimulationContext:
    """The shop in its busy hour, with `packers` packers."""
    app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)  # unpaced
    app.add_service("packing", dist="constant", value=1.5)
    # The busy hour: 1.8 orders a second, more than one packer can pack. Each
    # order starts the task pack_order.
    app.add_arrival("orders", dist="exponential", rate=1.8, spawn="pack_order")
    app.add_resource("packers", current_cap=packers, max_cap=10)
    # The mean wait of pack_order, kept by the run and read at the end
    app.with_stats("typical", interval=3600)

    @app.task(service_id="packing", resource_id="packers")
    def pack_order(task_id):
        return {"event_type": "order_packed"}

    return app


app = shop(1)  # desflow explain and desflow check read this one


def explain(packers: int) -> str:
    """The busy hour with `packers` packers, as `desflow explain` prints it."""
    return render_terminal(shop(packers).analyze())


def network() -> SimulationContext:
    """The busy shop as a network: packed orders are checked, one in ten packed again."""
    app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
    app.add_arrival("orders", dist="exponential", rate=1.6, spawn="pack_order")
    app.add_service("packing", dist="constant", value=1.5)
    app.add_service("checking", dist="exponential", rate=2.5)  # 0.4 s on average
    app.add_resource("packers", current_cap=4, max_cap=10)
    app.add_resource("checkers", current_cap=1, max_cap=4)

    @app.task(service_id="packing", resource_id="packers", next="check_order")
    def pack_order(task_id):
        return {"event_type": "order_packed"}

    # Nine in ten pass; the tenth is packed again
    @app.task(
        service_id="checking",
        resource_id="checkers",
        next=Next(weights={"ship_order": 9, "pack_order": 1}),
    )
    def check_order(task_id):
        return {"event_type": "order_checked"}

    @app.task()
    def ship_order(task_id):
        return {"event_type": "order_shipped"}

    # print(render_terminal(app.analyze())) prints what desflow explain prints
    return app


def mean_wait(packers: int) -> float:
    """Runs the busy hour with `packers` packers and returns the mean wait."""
    app = shop(packers)
    app.run(until=UNTIL)
    return app.env.stats.readings()["Shop.stats.tasks.pack_order.wait_mean"]


if __name__ == "__main__":
    for packers in range(1, 5):
        print(f"packers {packers}: mean wait {mean_wait(packers):8.2f} s")
```

**Low-level:**

Not available. See the top of the page.

Read a Network of Tasks

**YAML:**

```yaml
# Queues and Capacity: the busy shop as a network. Packed orders are checked, and
# one in ten goes back to be packed again.
# Explain it with: desflow explain queues_network.yaml
simulation: {sim_id: Shop, factor: 0, random_seed: 42}

arrivals:
  orders: {dist: exponential, rate: 1.6, spawn: pack_order}

services:
  packing: {dist: constant, value: 1.5 s}
  checking: {dist: exponential, rate: 2.5}  # 0.4 s on average

resources:
  packers: {current_cap: 4, max_cap: 10}
  checkers: {current_cap: 1, max_cap: 4}

tasks:
  pack_order:
    service: packing
    resource: packers
    payload: {event_type: order_packed}
    next: check_order
  check_order:
    service: checking
    resource: checkers
    payload: {event_type: order_checked}
    # Nine in ten pass; the tenth is packed again
    next:
      weights: {ship_order: 9, pack_order: 1}
  ship_order:
    payload: {event_type: order_shipped}

egress:
  - {type: Console}

run: {until: 1 h}
```

**Builder:**

```python
"""The Queues and Capacity tutorial: the shop's busy hour, with the builder.

Orders arrive at 1.8 a second and each takes 1.5 seconds to pack. `explain` prints
what `desflow explain` prints for the shop. The script runs the hour once for each
number of packers, unpaced, and prints the mean wait of each run. `network` is the
shop with a checker and rework.
"""

from desflow import Next, SimulationContext
from desflow.explain import render_terminal

UNTIL = "1 h"  # the busy hour


def shop(packers: int) -> SimulationContext:
    """The shop in its busy hour, with `packers` packers."""
    app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)  # unpaced
    app.add_service("packing", dist="constant", value=1.5)
    # The busy hour: 1.8 orders a second, more than one packer can pack. Each
    # order starts the task pack_order.
    app.add_arrival("orders", dist="exponential", rate=1.8, spawn="pack_order")
    app.add_resource("packers", current_cap=packers, max_cap=10)
    # The mean wait of pack_order, kept by the run and read at the end
    app.with_stats("typical", interval=3600)

    @app.task(service_id="packing", resource_id="packers")
    def pack_order(task_id):
        return {"event_type": "order_packed"}

    return app


app = shop(1)  # desflow explain and desflow check read this one


def explain(packers: int) -> str:
    """The busy hour with `packers` packers, as `desflow explain` prints it."""
    return render_terminal(shop(packers).analyze())


def network() -> SimulationContext:
    """The busy shop as a network: packed orders are checked, one in ten packed again."""
    app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
    app.add_arrival("orders", dist="exponential", rate=1.6, spawn="pack_order")
    app.add_service("packing", dist="constant", value=1.5)
    app.add_service("checking", dist="exponential", rate=2.5)  # 0.4 s on average
    app.add_resource("packers", current_cap=4, max_cap=10)
    app.add_resource("checkers", current_cap=1, max_cap=4)

    @app.task(service_id="packing", resource_id="packers", next="check_order")
    def pack_order(task_id):
        return {"event_type": "order_packed"}

    # Nine in ten pass; the tenth is packed again
    @app.task(
        service_id="checking",
        resource_id="checkers",
        next=Next(weights={"ship_order": 9, "pack_order": 1}),
    )
    def check_order(task_id):
        return {"event_type": "order_checked"}

    @app.task()
    def ship_order(task_id):
        return {"event_type": "order_shipped"}

    # print(render_terminal(app.analyze())) prints what desflow explain prints
    return app


def mean_wait(packers: int) -> float:
    """Runs the busy hour with `packers` packers and returns the mean wait."""
    app = shop(packers)
    app.run(until=UNTIL)
    return app.env.stats.readings()["Shop.stats.tasks.pack_order.wait_mean"]


if __name__ == "__main__":
    for packers in range(1, 5):
        print(f"packers {packers}: mean wait {mean_wait(packers):8.2f} s")
```

**Low-level:**

`explain` cannot read a low-level model.

Read a Model with Opening Hours

**YAML:**

```yaml
# A shop with opening hours, whose load desflow explain gives between scenario steps.
#
# Orders come from 09:00 to 17:00. Each is packed while its invoice is made, and leaves
# when both are done. A second packer helps from 12:00 to 14:00. Run it with:
# desflow run explain_opening_hours.yaml
simulation: {sim_id: Shop, factor: 0, random_seed: 42}

resources:
  packers: {current_cap: 0, max_cap: 2}
  printer: {current_cap: 1}

services:
  packing: {dist: exponential, mean: 6 min}
  invoicing: {dist: exponential, mean: 3 min}

arrivals:
  # Closed until the scenario opens it
  orders:
    dist: exponential
    mean: 5 min
    spawn: order
    active: false
    off_mode: restart

tasks:
  order:
    # Goes on when the two child flows have both ended
    wait:
      all:
        goods: {task: pack}
        invoice: {task: invoice}
    payload: {event_type: order_left}
  pack:
    service: packing
    resource: packers
    payload: {event_type: packed}
  invoice:
    service: invoicing
    resource: printer
    payload: {event_type: invoiced}

scenario:
  - {at: 9 h, activate: orders}
  - {at: 9 h, path: Shop.resources.packers.current_cap, value: 1}
  - {at: 12 h, path: Shop.resources.packers.current_cap, value: 2}
  - {at: 14 h, path: Shop.resources.packers.current_cap, value: 1}
  - {at: 17 h, deactivate: orders}
  - {at: 17 h, path: Shop.resources.packers.current_cap, value: 0}

egress:
  - {type: Console}

run: {until: 1 day}
```

**Builder:**

```python
"""A shop with opening hours, whose load desflow explain gives between scenario steps.

The builder form of explain_opening_hours.yaml. Read it with:
desflow explain explain_opening_hours.py
"""

from desflow import SimulationContext, Wait

app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
app.add_resource("packers", current_cap=0, max_cap=2)
app.add_resource("printer", current_cap=1)
app.add_service("packing", dist="exponential", mean="6 min")
app.add_service("invoicing", dist="exponential", mean="3 min")

# Closed until the scenario opens it
app.add_arrival(
    "orders",
    dist="exponential",
    mean="5 min",
    spawn="order",
    active=False,
    off_mode="restart",
)


# Goes on when the two child flows have both ended
@app.task(wait=Wait(all={"goods": Wait(task="pack"), "invoice": Wait(task="invoice")}))
def order(task_id):
    return {"event_type": "order_left"}


@app.task(service_id="packing", resource_id="packers")
def pack(task_id):
    return {"event_type": "packed"}


@app.task(service_id="invoicing", resource_id="printer")
def invoice(task_id):
    return {"event_type": "invoiced"}


PACKERS = "Shop.resources.packers.current_cap"
app.add_step("9 h", activate="orders")
app.add_step("9 h", path=PACKERS, value=1)
app.add_step("12 h", path=PACKERS, value=2)
app.add_step("14 h", path=PACKERS, value=1)
app.add_step("17 h", deactivate="orders")
app.add_step("17 h", path=PACKERS, value=0)
```

**Low-level:**

`explain` cannot read a low-level model.
