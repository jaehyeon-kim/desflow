# Check Against Theory

Check a model against the queueing formulas, on a queue the formulas describe. A model that agrees is computing what it should. A model that differs has a defect to find.

---

## Before You Start

- [Queues and Capacity](../../learn/first-model/queues-and-capacity.md) explains [utilisation](../../learn/concepts/queueing-basics.md#utilisation) and the waits the formulas give.
- [Checking a Model](../../learn/studies/checking-a-model.md) places this check among the others.
- [Queueing Basics](../../learn/concepts/queueing-basics.md) gives the formulas.

---

## Steps

### Build a Queue the Formulas Describe

The [M/M/1](../../learn/concepts/queueing-basics.md#kendalls-notation) and M/M/c formulas hold when the gaps between arrivals and the service times are exponential, every arrival joins one queue and waits until it is served, and nothing changes while the model runs. This shop has one packer, an order every 1.33 seconds on average (`rate: 0.75`) and a mean packing time of 1 second. Its utilisation is therefore 0.75 × 1 ÷ 1 = 0.75:

=== "YAML"

    ```yaml title="docs/snippets/yaml/check_against_theory.yaml:shop" hl_lines="5 11 15 19"
    simulation:
      sim_id: Shop
      factor: 0
      random_seed: 42
      warmup: 2000  # seconds left out of every measure, while the queue fills

    arrivals:
      # An order every 1.33 s on average (rate 0.75) with one packer; RATE=1.5 with
      # PACKERS=2
      orders:
        dist: exponential
        rate: ${RATE:-0.75}
        spawn: pack_order

    services:
      packing: {dist: exponential, rate: 1}  # 1 second on average

    resources:
      packers:
        current_cap: ${PACKERS:-1}
        max_cap: 4

    tasks:
      pack_order:
        service: packing
        resource: packers
        payload: {event_type: order_packed}

    run: {until: 20000}
    ```

=== "Builder"

    ```python title="docs/snippets/guides/check_against_theory_shop.py:shop"
    # An order every 1.33 s on average (rate 0.75) with one packer; RATE=1.5 with PACKERS=2
    rate = float(os.environ.get("RATE", "0.75"))
    packers = int(os.environ.get("PACKERS", "1"))

    app = (
        # warmup: seconds left out of every measure, while the queue fills
        SimulationContext(sim_id="Shop", factor=0, random_seed=42, warmup=2000)
        .add_arrival("orders", dist="exponential", rate=rate, spawn="pack_order")
        .add_service("packing", dist="exponential", rate=1)  # 1 second on average
        .add_resource("packers", current_cap=packers, max_cap=4)
    )


    @app.task(service_id="packing", resource_id="packers")
    def pack_order(task_id):
        return {"event_type": "order_packed"}
    ```

=== "Low-level"

    The low-level API has no analysis: `explain` and `analyze` read a blueprint or a builder file. Write the model as a [builder file](../../user-guide/writing-a-model/builder-api.md) to check it.

The highlighted lines of the blueprint are the [warm-up](../../learn/concepts/output-analysis.md#one-run-starts-empty) and the three numbers the formulas read: the arrival rate, the service rate and the number of packers. The warm-up leaves out the first 2,000 seconds, while the queue fills from empty. `RATE` and `PACKERS` set the second case below.

Work out the mean wait by hand first. For one packer it is ρ ÷ (1 − ρ) × the mean service time, where ρ is the utilisation. For several packers it is the [Erlang C](../../learn/concepts/queueing-basics.md#several-packers) chance that every packer is busy, divided by (c ÷ the mean service time − the arrival rate):

```python title="docs/snippets/guides/check_against_theory.py:by-hand"
load = rate * service  # packers' worth of work arriving each second
utilisation = load / packers
if packers == 1:
    return utilisation / (1 - utilisation) * service  # M/M/1
# M/M/c: Erlang C, the chance that every packer is busy, over (c / service - rate)
last = load**packers / math.factorial(packers) / (1 - utilisation)
busy = last / (sum(load**k / math.factorial(k) for k in range(packers)) + last)
return busy / (packers / service - rate)
```

With one packer at utilisation 0.75, the mean wait is 0.75 ÷ 0.25 × 1 = 3 seconds. With two packers and 1.5 orders a second, it is 1.286 seconds.

### Verify It

`desflow explain` gives the same values from the blueprint, and `--verify` runs the model and compares. Each pair is a value from the formulas and the same measure from the runs. A pair differs by one of two rules:

- With `--replications 10`, the model runs ten times. A pair differs when the formula's value lies outside the [95% interval](../../learn/concepts/output-analysis.md#interval-and-half-width) of the runs and is more than 1 percent from their mean.
- With one run, a pair differs when the two values are more than 10 percent apart.

The 1 percent matters when every run gives the same value, as with constant times. The interval then has a width of 0, and the last order still being packed at the end would count as a difference. This command runs ten replications. A builder file has no `run.until`, so its command gives the end of each run:

=== "YAML"

    ```bash
    desflow explain check_against_theory.yaml --verify --replications 10
    ```

=== "Builder"

    ```bash
    desflow explain check_against_theory_shop.py --verify --replications 10 --until 20000
    ```

=== "Low-level"

    The low-level API has no analysis: `explain` and `analyze` read a blueprint or a builder file. Write the model as a [builder file](../../user-guide/writing-a-model/builder-api.md) to check it.

Both print the same tables, because they are the same model with the same seed:

<!-- records: theory-one -->
```text
Shop
`-- orders (arrival, rate 0.75/s)
    `-- spawn -> pack_order (task, rate 0.75/s)
        +-- uses packers (resource)
        `-- next (share 1) -> exit
Resources
+--------------------------------------------------+
| resource |    λ | μ | c |    ρ | Wq | L | status |
|----------+------+---+---+------+----+---+--------|
| packers  | 0.75 | 1 | 1 | 0.75 |  3 | 3 | OK     |
+--------------------------------------------------+
packers by units
+---------------------+
| c |      ρ | status |
|---+--------+--------|
| 1 |   0.75 | OK     |
| 2 |  0.375 | OK     |
| 3 |   0.25 | OK     |
| 4 | 0.1875 | OK     |
+---------------------+
Bottleneck: packers
Hints for utilisation 0.85:
  packers with 1 unit: utilisation 0.75, at most 0.85
  packers with 1 unit: utilisation 0.85 at a request every 1.18 seconds (51 a minute, 0.85 a second)
Verify: 10 runs to 20000 s, seed 42
+---------------------------------------------------------------------+
| node       | measure      | analysis | measured |        ± | result |
|------------+--------------+----------+----------+----------+--------|
| packers    | utilization  |     0.75 |   0.7502 | 0.007597 | agrees |
| packers    | queue_length |     2.25 |    2.267 |   0.1765 | agrees |
| pack_order | wait         |        3 |     3.02 |   0.2166 | agrees |
| orders     | throughput   |     0.75 |   0.7501 | 0.005283 | agrees |
+---------------------------------------------------------------------+
--verify checks the implementation against the queueing analysis where it applies; it does not show that the model is close enough to the real system
```

Every measure agrees: the utilisation, the queue length Lq = λ × Wq, the mean wait of 3 seconds and the throughput. With two packers at the same utilisation, the wait comes from Erlang C:

=== "YAML"

    ```bash
    PACKERS=2 RATE=1.5 desflow explain check_against_theory.yaml --verify --replications 10
    ```

=== "Builder"

    ```bash
    # Twice the orders and two packers, checked against the formulas
    PACKERS=2 RATE=1.5 desflow explain check_against_theory_shop.py --verify --replications 10 --until 20000
    ```

=== "Low-level"

    The low-level API has no analysis: `explain` and `analyze` read a blueprint or a builder file. Write the model as a [builder file](../../user-guide/writing-a-model/builder-api.md) to check it.

<!-- records: theory-two -->
```text
Verify: 10 runs to 20000 s, seed 42
+---------------------------------------------------------------------+
| node       | measure      | analysis | measured |        ± | result |
|------------+--------------+----------+----------+----------+--------|
| packers    | utilization  |     0.75 |   0.7488 | 0.005598 | agrees |
| packers    | queue_length |    1.929 |    1.912 |   0.1241 | agrees |
| pack_order | wait         |    1.286 |    1.274 |   0.0761 | agrees |
| orders     | throughput   |      1.5 |      1.5 | 0.008894 | agrees |
+---------------------------------------------------------------------+
--verify checks the implementation against the queueing analysis where it applies; it does not show that the model is close enough to the real system
```

From Python, `analyze(verify=True)` runs the same check and returns it as `explanation.verification`. This function prints each pair:

```python title="docs/snippets/guides/check_against_theory.py:show"
def show(explanation):
    """Prints each pair of the verification: the formula's value and the runs'."""
    for c in explanation.verification.comparisons:
        result = "differs" if c.differs else "agrees"
        print(
            f"{c.node} {c.measure}: analysis {c.analytical:.3f}, "
            f"runs {c.measured:.3f} ± {c.half_width:.3f}, {result}"
        )
```

Each form loads its model from its file and passes the result to `show`:

=== "YAML"

    ```python title="docs/snippets/guides/check_against_theory.py:verify"
    app = SimulationContext.from_yaml(BLUEPRINT)
    explanation = app.analyze(verify=True, replications=10)  # until from run.until
    show(explanation)
    ```

=== "Builder"

    ```python title="docs/snippets/guides/check_against_theory.py:verify-builder"
    app = load_context(SHOP.parent, SHOP.name)  # a new copy for each run needs a file
    explanation = app.analyze(verify=True, until=20000, replications=10)
    show(explanation)
    ```

=== "Low-level"

    The low-level API has no analysis: `explain` and `analyze` read a blueprint or a builder file. Write the model as a [builder file](../../user-guide/writing-a-model/builder-api.md) to check it.

<!-- records: theory-python -->
```text
packers utilization: analysis 0.750, runs 0.750 ± 0.008, agrees
packers queue_length: analysis 2.250, runs 2.267 ± 0.177, agrees
pack_order wait: analysis 3.000, runs 3.020 ± 0.217, agrees
orders throughput: analysis 0.750, runs 0.750 ± 0.005, agrees
```

A context built in a script's own code refuses `verify=True`, because the runs need a new copy of the model, which only a file can give.

`--json` prints the same result as JSON, for a script or a CI job outside Python. Each comparison has `node`, `measure`, `analytical`, `measured`, `half_width` and `differs`. With `jq -e`, this command prints `true` and exits 0 when no pair differs, and exits 1 when one does:

```bash
# Exit with an error when any reading differs from its formula
desflow explain check_against_theory.yaml --verify --replications 10 --json | jq -e '[.verification.comparisons[] | select(.differs)] | length == 0'
```

The JSON shape is experimental through 1.x, as the [Changelog](../../about/changelog.md) says.

---

## Check the Result

Every pair says `agrees` for the shop above. When one says `differs`, read it as follows.

### Read a Difference

A pair that differs on a model the formulas describe points at the model: a wrong rate or unit, a task that holds its resource longer than its service, or a route that sends entities somewhere else.

Chance can also make a pair differ. A short run varies from one run to the next. With replications, each pair's 95% interval misses a correct value about 1 time in 20, so among many pairs one difference is expected now and then. Before looking for a defect, run the check again with more [replications](../../learn/concepts/output-analysis.md#replications), a longer `until` or another seed.

Agreement shows the program computes what the model on paper says. It says nothing about whether the model is close enough to the real shop, which only a comparison with the shop's own records can show, as [Checking a Model](../../learn/studies/checking-a-model.md) does.

### When the Formulas Do Not Apply

`explain` estimates a wait only where a formula holds, and gives the reason where none does. Two packers whose packing always takes 1 second have no closed formula:

=== "YAML"

    ```yaml title="docs/snippets/yaml/check_against_theory_constant.yaml:unsupported"
    simulation: {sim_id: Shop, factor: 0}

    arrivals:
      orders: {dist: exponential, rate: 1.5, spawn: pack_order}

    services:
      packing: {dist: constant, value: 1 s}

    resources:
      packers: {current_cap: 2, max_cap: 4}

    tasks:
      pack_order:
        service: packing
        resource: packers
        payload: {event_type: order_packed}
    ```

    `desflow explain check_against_theory_constant.yaml` prints the same reason under `Not estimated`.

=== "Builder"

    ```python title="docs/snippets/guides/check_against_theory.py:unsupported"
    app = SimulationContext(sim_id="Shop", factor=0)
    app.add_arrival("orders", dist="exponential", rate=1.5, spawn="pack_order")
    app.add_service("packing", dist="constant", value=1)
    app.add_resource("packers", current_cap=2, max_cap=4)
    app.task("packing", "packers", name="pack_order")(lambda task_id: {})
    packers = app.analyze().resources[0]
    print(f"utilisation {packers.utilization}, status {packers.status}")
    print(f"wait: {packers.wait_reason}")
    ```

=== "Low-level"

    The low-level API has no analysis: `explain` and `analyze` read a blueprint or a builder file. Write the model as a [builder file](../../user-guide/writing-a-model/builder-api.md) to check it.

<!-- records: theory-unsupported -->
```text
utilisation 0.75, status OK
wait: no closed formula for c > 1 with non-exponential times; run --verify to measure it
```

The utilisation is still known here, because it needs only the rates. The same rule applies to every model. The formulas hold in a plain network of queues: each task holds at most one resource, each queue serves first come, first served, and nothing blocks, removes, delays or reorders work. Anything else takes the formulas out of use, from the part of the model where it happens to the end of the flow:

- a task's `patience`, `balk`, `fail`, `keep`, `get`, `put`, `signal`, `subscribe`, `interrupt` or `on` actions, preemption, or several resources held at once: that task and every task after it;
- a task that an `interrupt` names (in the `interrupt` of a task, in an `on:` or `listen` entry of a task or a signal, or in a scenario step): that task and every task after it;
- a `wait` other than a single `request` or a wait for all of the task's child flows, such as a wait with two or more requests, or a request that a timeout of the same wait can end: that task and every task after it;
- a spawn `count` other than 1, or a resource picked by `key` or `lowest`: that task and every task after it;
- an arrival with a `group` other than 1 or with `active: false`: that arrival and every task after it;
- a resource's `queue_limit`, custom type or breakdowns: the tasks that use it and every task after them;
- an `on:` entry that sets a resource's capacity, or a resource family: the tasks that use the resource and every task after them;
- an unstable resource: every task after its tasks, though the resource itself keeps its utilisation and status;
- a priority queue whose tasks have different priorities: its wait, and every task after its tasks;
- a scenario step that changes a parameter: every arrival and every task, but `explain` gives the work between the steps, as [Read a Model with Opening Hours](#read-a-model-with-opening-hours) shows;
- an `on:` entry that sets an arrival or a service, live ingress, or an `add_process` function: every arrival and every task;
- a replayed arrival, a hand-written arrival loop or a `next` function: every rate they could change;
- a task started by a `spawn` entry of a task's `on:` or `listen` list, by a `task` branch of any other `wait`, `open` or `subscribe`, by a `spawn` entry in the `on:` list of a signal a task fires, or by `on_interrupt_next` or `on_interrupt_run`: it has no rate, because how often it starts is known only in a run.

A task outside what the formulas cover has no rate, so each resource it uses has no utilisation, status or wait. Such a resource is not ranked as the [bottleneck](../../learn/concepts/queueing-basics.md#flow-balance-and-the-bottleneck). When no resource has a utilisation, `explain` says that no bottleneck can be named, and why. Each unknown value is printed under `Not estimated`, with the first reason found.

One value is given but not compared. With one packer and gaps that are not exponential, such as constant or uniform gaps, [Kingman's formula](../../learn/concepts/queueing-basics.md#variation-lengthens-waits) gives the wait only approximately, so `explain` shows it as an estimate. `--verify` marks that wait and the queue length `not compared`, because a correct model can differ from an approximation.

`--verify` still runs such a model and prints what it measures. It compares only the values the analysis gives. Every other row says `not compared`, with the reason, and a row whose measure did not happen in the run says `no reading`. The interval from replications is then the check, as the experiments of [Checking a Model](../../learn/studies/checking-a-model.md) use it.

### Read a Network of Tasks

In a flow, the work of one task depends on the tasks before it, and work that is sent back comes round again. `explain` adds it all up. In this shop one checker looks at every packed order and sends one in ten back to the packers:

=== "YAML"

    ```yaml title="docs/snippets/yaml/queues_network.yaml:network"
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

=== "Builder"

    ```python title="docs/snippets/tutorials/queues_and_capacity.py:network"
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
        next={"weights": {"ship_order": 9, "pack_order": 1}},
    )
    def check_order(task_id):
        return {"event_type": "order_checked"}

    @app.task()
    def ship_order(task_id):
        return {"event_type": "order_shipped"}

    # print(render_terminal(app.analyze())) prints what desflow explain prints
    ```

=== "Low-level"

    The low-level API has no analysis: `explain` and `analyze` read a blueprint or a builder file.

`desflow explain queues_network.yaml` prints, among other lines:

<!-- records: queues-network -->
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

The packers get 1.778 orders a second, not the 1.6 that arrive, because one in ten comes back: 1.6 ÷ 0.9 = 1.778. This sum is called [flow balance](../../learn/concepts/queueing-basics.md#flow-balance-and-the-bottleneck).

The busiest resource is the **bottleneck**. Here it is the checker, at 71%, with the four packers at 67%. With three packers it would be the packers, at 89%. So a fourth packer helps, and a fifth would not: the checker comes next.

### Read a Model with Opening Hours

A model that opens and closes by scenario steps has no single rate, so the formulas give no wait. `explain` shows each part of the run between two steps when the only changes are scenario steps that set an arrival, a service or a resource's capacity to a constant, or turn an arrival on or off. A step that sets a variable or interrupts a task leaves the model with no estimate. In this shop, orders come from 09:00 to 17:00 with one packer, and a second one from 12:00 to 14:00. Each order starts two child flows, the packing and the invoice, and leaves when both have ended:

=== "YAML"

    ```yaml title="docs/snippets/yaml/explain_opening_hours.yaml:model"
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
        resource: clerks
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

=== "Builder"

    A builder file with [`add_step`](../../user-guide/live-runs-and-connectors/live-parameters.md#script-an-experiment) gives the same tables.

=== "Low-level"

    The low-level API has no analysis: `explain` and `analyze` read a blueprint or a builder file.

<!-- records: theory-hours -->
```text
Between scenario steps
+-------------------------------------------------------------+
|  from |    to | resource |        λ | work | c | state      |
|-------+-------+----------+----------+------+---+------------|
|     0 | 32400 | packers  |        0 |    0 | 0 | closed     |
|     0 | 32400 | clerks   |        0 |    0 | 1 | OK         |
| 32400 | 43200 | packers  | 0.003333 |  1.2 | 1 | overloaded |
| 32400 | 43200 | clerks   | 0.003333 |  0.6 | 1 | OK         |
| 43200 | 50400 | packers  | 0.003333 |  1.2 | 2 | OK         |
| 43200 | 50400 | clerks   | 0.003333 |  0.6 | 1 | OK         |
| 50400 | 61200 | packers  | 0.003333 |  1.2 | 1 | overloaded |
| 50400 | 61200 | clerks   | 0.003333 |  0.6 | 1 | OK         |
| 61200 | 86400 | packers  |        0 |    0 | 0 | closed     |
| 61200 | 86400 | clerks   |        0 |    0 | 1 | OK         |
+-------------------------------------------------------------+
Load over the run
+-------------------------------------------+
| resource | work (h) | capacity (h) | load |
|----------+----------+--------------+------|
| packers  |      9.6 |           10 | 0.96 |
| clerks   |      4.8 |           24 |  0.2 |
+-------------------------------------------+
Bottleneck: packers
```

`work` is how many units the arriving orders keep busy, and `c` is how many there are. With one packer the shop gets more work than the packer can do, 1.2 for 1, so orders wait. The second packer does the work that was left.

`Load over the run` divides all the work by all the open hours. The packers have 9.6 hours of work for 10 open hours. A load below 1 does not mean that the day ends with no work left. With the second packer the work that was left is done before 14:00, and then the packers have time with no work. From 14:00 to 17:00 one packer gets 0.6 hours more work than they can do. A load above 1 means that work is left at the end, whatever the order of the steps.

The table counts work when an order arrives, not when it reaches the resource. These are averages, so a real day differs. To measure waits, run the model with replications.

---

## Full Files

The script reads the blueprint and the builder file from the repository, so run it in a clone:

```bash
# The script and the builder file are in docs/snippets/guides/, the blueprints in docs/snippets/yaml/
git clone https://github.com/jaehyeon-kim/desflow.git
cd desflow/docs/snippets/guides
python check_against_theory.py
```

??? example "Full files"

    === "YAML"

        ```yaml title="docs/snippets/yaml/check_against_theory.yaml"
        # Check Against Theory: a shop the queueing formulas describe exactly. Gaps and
        # packing times are exponential, one queue, no limits, nothing changes during the run.
        # Check it with: desflow explain check_against_theory.yaml --verify --replications 10
        simulation:
          sim_id: Shop
          factor: 0
          random_seed: 42
          warmup: 2000  # seconds left out of every measure, while the queue fills

        arrivals:
          # An order every 1.33 s on average (rate 0.75) with one packer; RATE=1.5 with
          # PACKERS=2
          orders:
            dist: exponential
            rate: ${RATE:-0.75}
            spawn: pack_order

        services:
          packing: {dist: exponential, rate: 1}  # 1 second on average

        resources:
          packers:
            current_cap: ${PACKERS:-1}
            max_cap: 4

        tasks:
          pack_order:
            service: packing
            resource: packers
            payload: {event_type: order_packed}

        run: {until: 20000}

        egress:
          - {type: Console}
        ```

        ```yaml title="docs/snippets/yaml/check_against_theory_constant.yaml"
        # Check Against Theory: two packers whose packing always takes 1 second, which no
        # closed formula describes.
        # Check it with: desflow explain check_against_theory_constant.yaml
        simulation: {sim_id: Shop, factor: 0}

        arrivals:
          orders: {dist: exponential, rate: 1.5, spawn: pack_order}

        services:
          packing: {dist: constant, value: 1 s}

        resources:
          packers: {current_cap: 2, max_cap: 4}

        tasks:
          pack_order:
            service: packing
            resource: packers
            payload: {event_type: order_packed}
        ```

        ```yaml title="docs/snippets/yaml/queues_network.yaml"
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

        The script works out the waits by hand and verifies both the blueprint and the builder file:

        ```python title="docs/snippets/guides/check_against_theory.py"
        """Check Against Theory: a shop the queueing formulas describe, checked against them.

        check_against_theory.yaml, and check_against_theory_shop.py in the builder, are one
        packer with exponential gaps and packing times. The script works out the wait by hand,
        verifies each form against `explain`'s analysis from Python, and shows a shop the
        formulas do not cover, with the reason.
        """

        import math
        from pathlib import Path

        from desflow import SimulationContext, load_context

        BLUEPRINT = Path(__file__).resolve().parents[1] / "yaml" / "check_against_theory.yaml"
        SHOP = Path(__file__).resolve().parent / "check_against_theory_shop.py"


        def by_hand(packers: int, rate: float, service: float = 1.0) -> float:
            """The mean wait in the queue from the M/M/1 and M/M/c formulas."""
            load = rate * service  # packers' worth of work arriving each second
            utilisation = load / packers
            if packers == 1:
                return utilisation / (1 - utilisation) * service  # M/M/1
            # M/M/c: Erlang C, the chance that every packer is busy, over (c / service - rate)
            last = load**packers / math.factorial(packers) / (1 - utilisation)
            busy = last / (sum(load**k / math.factorial(k) for k in range(packers)) + last)
            return busy / (packers / service - rate)


        def show(explanation):
            """Prints each pair of the verification: the formula's value and the runs'."""
            for c in explanation.verification.comparisons:
                result = "differs" if c.differs else "agrees"
                print(
                    f"{c.node} {c.measure}: analysis {c.analytical:.3f}, "
                    f"runs {c.measured:.3f} ± {c.half_width:.3f}, {result}"
                )


        def verify():
            """The blueprint's one packer, verified with 10 runs from Python."""
            app = SimulationContext.from_yaml(BLUEPRINT)
            explanation = app.analyze(verify=True, replications=10)  # until from run.until
            show(explanation)
            return explanation


        def verify_builder():
            """The builder file's one packer, verified with 10 runs from Python."""
            app = load_context(SHOP.parent, SHOP.name)  # a new copy for each run needs a file
            explanation = app.analyze(verify=True, until=20000, replications=10)
            show(explanation)
            return explanation


        def unsupported():
            """Two packers whose packing always takes 1 second: no formula for the wait."""
            app = SimulationContext(sim_id="Shop", factor=0)
            app.add_arrival("orders", dist="exponential", rate=1.5, spawn="pack_order")
            app.add_service("packing", dist="constant", value=1)
            app.add_resource("packers", current_cap=2, max_cap=4)
            app.task("packing", "packers", name="pack_order")(lambda task_id: {})
            packers = app.analyze().resources[0]
            print(f"utilisation {packers.utilization}, status {packers.status}")
            print(f"wait: {packers.wait_reason}")
            return packers


        if __name__ == "__main__":
            print(f"one packer, an order every 1.33 s (rate 0.75): {by_hand(1, 0.75):.3f} s")
            print(f"two packers at 1.5 orders a second: {by_hand(2, 1.5):.3f} s")
            verify()
            verify_builder()
            unsupported()
        ```

    === "Builder"

        ```python title="docs/snippets/guides/check_against_theory_shop.py"
        """Check Against Theory: the shop of check_against_theory.yaml as a builder file.

        Check it with:
        desflow explain check_against_theory_shop.py --verify --replications 10 --until 20000
        """

        import os

        from desflow import SimulationContext

        # An order every 1.33 s on average (rate 0.75) with one packer; RATE=1.5 with PACKERS=2
        rate = float(os.environ.get("RATE", "0.75"))
        packers = int(os.environ.get("PACKERS", "1"))

        app = (
            # warmup: seconds left out of every measure, while the queue fills
            SimulationContext(sim_id="Shop", factor=0, random_seed=42, warmup=2000)
            .add_arrival("orders", dist="exponential", rate=rate, spawn="pack_order")
            .add_service("packing", dist="exponential", rate=1)  # 1 second on average
            .add_resource("packers", current_cap=packers, max_cap=4)
        )


        @app.task(service_id="packing", resource_id="packers")
        def pack_order(task_id):
            return {"event_type": "order_packed"}


        if __name__ == "__main__":
            app.run(until=20000)
        ```

        `check_against_theory.py`, in the YAML tab, verifies this file too, with `verify_builder`.

    === "Low-level"

        The low-level API has no analysis: `explain` and `analyze` read a blueprint or a builder file. Write the model as a [builder file](../../user-guide/writing-a-model/builder-api.md) to check it.
