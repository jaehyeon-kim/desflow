# Check Against Theory

Queueing theory has exact formulas for simple queues. A model that is first built as a simple queue can be compared with them. When the two agree, the model computes what it describes. When they differ, the model has a mistake.

---

## Before You Start

- [Queueing Basics](../../learn/concepts/queueing-basics.md) explains the formulas.
- `desflow explain` reads a blueprint or a builder file. It cannot read a low-level model, so measure that one with [`desflow run --replications`](../../cli/run.md) and compare the results with the formulas.

---

## Steps

### Build a Queue the Formulas Describe

The formulas need a plain queue: gaps and packing times are exponential, all orders wait in one queue until served, and nothing changes during the run. This shop is one, called [M/M/1](../../learn/concepts/queueing-basics.md#kendalls-notation). An order comes every 1.33 seconds on average (`rate: 0.75`), and packing takes 1 second on average. So the packer is busy 75% of the time:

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

    ```python title="docs/snippets/guides/check_against_theory_low_level.py:shop"
    # An order every 1.33 s on average (rate 0.75) with one packer; RATE=1.5 with PACKERS=2
    RATE = float(os.environ.get("RATE", "0.75"))
    PACKERS = int(os.environ.get("PACKERS", "1"))
    PARAMS = SimParameter(
        sim_id="Shop",
        arrival={"orders": DistributionConfig(dist="exponential", rate=RATE)},
        # 1 second on average
        service={"packing": DistributionConfig(dist="exponential", rate=1)},
        resources={"packers": CapacityConfig(current_cap=PACKERS, max_cap=4)},
    )


    def pack_order(env, sampler, packers, number):
        """One order: wait for a packer, then hold the packer while packing."""
        env.stats.task_queued("pack_order", number)
        with packers.request() as request:
            yield request
            env.stats.task_started("pack_order", number)
            packing = env.registry.get_config("Shop.service.packing")
            yield env.timeout(sampler.sample(packing))
        env.stats.task_finished("pack_order", number)


    def orders(env, sampler, packers):
        """Starts one pack_order after each gap."""
        gaps = env.registry.get_config("Shop.arrival.orders")
        number = 0
        while True:
            yield env.timeout(sampler.sample(gaps))
            env.process(pack_order(env, sampler, packers, number))
            number += 1


    def model(env, sampler):
        """Builds the shop in the environment it is given, and returns its arrivals."""
        env.registry.register_sim_parameter(PARAMS)
        packers = DynamicResource(env, "Shop", "packers")
        return [env.process(orders(env, sampler, packers))]


    # warmup: seconds left out of every measure, while the queue fills
    app = SimulationContext(sim_id="Shop", factor=0, random_seed=42, warmup=2000)
    app.add_low_level(model)
    ```

The formulas need only three numbers: the arrival rate, the packing rate and the number of packers. The fourth marked line leaves out the first 2,000 seconds, while the queue is still filling. `RATE` and `PACKERS` change the shop from outside.

First work out the mean wait by hand. For one packer it is ρ ÷ (1 − ρ) × the mean packing time, where ρ is how busy the packer is. For more packers there is a longer formula, [Erlang C](../../learn/concepts/queueing-basics.md#several-packers):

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

One packer: 0.75 ÷ 0.25 × 1 = 3 seconds. Two packers with twice the orders: 1.286 seconds.

### Verify the Model

`desflow explain` works out the same numbers from your file. With `--verify` it also runs the model, here ten times, and compares. A number differs when it is outside the [95% interval](../../learn/concepts/output-analysis.md#interval-and-half-width) of the runs and more than 1% off. With one run, it differs when it is more than 10% off:

=== "YAML"

    ```bash
    desflow explain check_against_theory.yaml --verify --replications 10
    ```

=== "Builder"

    For a builder file, also say when each run ends:

    ```bash
    desflow explain check_against_theory_shop.py --verify --replications 10 --until 20000
    ```

=== "Low-level"

    `explain` cannot read a low-level model, so measure it, and compare the results with the values worked out by hand:

    ```bash
    desflow run check_against_theory_low_level.py --replications 10 --until 20000
    ```

    `resources.packers.utilization_avg` is 75.02 ± 0.76 percent, `resources.packers.queue_length_avg` is 2.267 ± 0.177, and `tasks.pack_order.wait_mean` is 3.02 ± 0.217.

The YAML and the Builder file are the same model with the same seed, so `explain` prints the same tables for both:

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

All four agree: how busy the packer is, the length of the queue, the mean wait of 3 seconds, and the number of orders. Now two packers and twice the orders. `desflow explain` has no `--var`, so the values stand in front of the command. In PowerShell, set them first, with `$env:PACKERS = 2` and `$env:RATE = 1.5`, and take them away afterwards with `Remove-Item Env:PACKERS, Env:RATE`:

=== "YAML"

    ```bash
    PACKERS=2 RATE=1.5 desflow explain check_against_theory.yaml --verify --replications 10
    ```

=== "Builder"

    ```bash
    PACKERS=2 RATE=1.5 desflow explain check_against_theory_shop.py --verify --replications 10 --until 20000
    ```

=== "Low-level"

    ```bash
    PACKERS=2 RATE=1.5 desflow run check_against_theory_low_level.py --replications 10 --until 20000
    ```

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

You can do this from Python too, with `analyze(verify=True)`. This function prints each comparison:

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

Load the model from its file, and pass the result to `show`. It must be a file, because each run needs a new copy of the model:

=== "YAML"

    ```python title="docs/snippets/guides/check_against_theory.py:verify"
    app = SimulationContext.from_yaml(BLUEPRINT)
    explanation = app.analyze(verify=True, replications=10)  # until from run.until
    show(explanation)
    ```

=== "Builder"

    ```python title="docs/snippets/guides/check_against_theory.py:verify-builder"
    app = load_context(HERE, "check_against_theory_shop.py")
    explanation = app.analyze(verify=True, until=20000, replications=10)
    show(explanation)
    ```

=== "Low-level"

    `analyze` cannot read a low-level model. [`replicate`](../../user-guide/results/replications.md) measures it from Python.

<!-- records: theory-python -->
```text
packers utilization: analysis 0.750, runs 0.750 ± 0.008, agrees
packers queue_length: analysis 2.250, runs 2.267 ± 0.177, agrees
pack_order wait: analysis 3.000, runs 3.020 ± 0.217, agrees
orders throughput: analysis 0.750, runs 0.750 ± 0.005, agrees
```

**For a CI job**, `--json` gives the result as JSON. This command prints `true` and exits with 0 when everything agrees, and with 1 when something differs:

=== "YAML"

    ```bash
    # Exit with an error when any reading differs from its formula
    desflow explain check_against_theory.yaml --verify --replications 10 --json | jq -e '[.verification.comparisons[] | select(.differs)] | length == 0'
    ```

=== "Builder"

    ```bash
    # Exit with an error when any reading differs from its formula
    desflow explain check_against_theory_shop.py --verify --replications 10 --until 20000 --json | jq -e '[.verification.comparisons[] | select(.differs)] | length == 0'
    ```

=== "Low-level"

    Write the comparison as a test for pytest, as [Test a Model](test-a-model.md) does.

The form of the JSON may still change in 1.x.

### Read a Network of Tasks

In a flow, each task gets its work from the tasks before it, and some work comes back. `explain` adds it all up. Here a checker looks at every packed order and sends one in ten back:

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
        next=Next(weights={"ship_order": 9, "pack_order": 1}),
    )
    def check_order(task_id):
        return {"event_type": "order_checked"}

    @app.task()
    def ship_order(task_id):
        return {"event_type": "order_shipped"}

    # print(render_terminal(app.analyze())) prints what desflow explain prints
    ```

=== "Low-level"

    `explain` cannot read a low-level model.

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

The packers get 1.778 orders a second, not the 1.6 that arrive, because some come back: 1.6 ÷ 0.9 = 1.778.

The **bottleneck** is the busiest resource. Here it is the checker, at 71%, and the four packers are at 67%. With three packers it would be the packers, at 89%. So a fourth packer helps, but a fifth would not.

### Read a Model with Opening Hours

A shop that opens and closes has no single rate, so there is no formula for its wait. But `explain` shows whether the capacity is enough at each hour. In this shop, orders come from 09:00 to 17:00. There is one packer, and a second one from 12:00 to 14:00. Each order is packed and gets an invoice:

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

=== "Builder"

    ```python title="docs/snippets/full/check-against-theory/explain_opening_hours.py:model"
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

=== "Low-level"

    `explain` cannot read a low-level model.

<!-- records: theory-hours -->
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

### Limits of the Formulas

`explain` gives a wait only where a formula exists, and otherwise says why not. Two packers who always need exactly 1 second are an example without a formula:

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

    `desflow explain check_against_theory_constant.yaml` prints the reason under `Not estimated`.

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

    `explain` cannot read a low-level model.

<!-- records: theory-unsupported -->
```text
utilisation 0.75, status OK
wait: no closed formula for c > 1 with non-exponential times; run --verify to measure it
```

How busy the packers are is still known, because that needs only the rates.

[Formulas](../../user-guide/results/how-explain-works.md#formulas) lists everything that leaves a value out, such as patience, breakdowns and priorities.

A task without a rate leaves its resources without a utilisation, and they cannot be the bottleneck. With one packer and gaps that are not exponential, `explain` gives the wait as an estimate, from [Kingman's formula](../../learn/concepts/queueing-basics.md#variation-lengthens-waits). `--verify` does not compare it, because a correct model may differ from an estimate.

**Without a formula,** `--verify` still runs the model and prints what it measures, with `not compared` where there is no formula. Use replications and look at the interval, as [Checking a Model](../../learn/studies/checking-a-model.md) does.

---

## Check the Result

Every line says `agrees` for the shop above. To run the script, save its files from [Full Files](#full-files) in one folder and run `python check_against_theory.py`.

**If a line says `differs`,** look at the model first: a wrong rate or unit, a task that keeps its resource too long, or a route that leads elsewhere.

It can also be chance. The interval misses a correct value about 1 time in 20. So before you search, run it again with more [replications](../../learn/concepts/output-analysis.md#replications), a longer `until` or another seed.

**If all agree,** the program computes what you wrote down. It does not show that the model is close to the real system, for which you need measured data. See [Checking a Model](../../learn/studies/checking-a-model.md).

**Compare other formulas by hand.** For one packer with urgent orders that take the packer away, exponential times, work of 1 second on average, and 0.25 urgent and 0.5 normal orders a second, the exact mean waits are 0.333 and 4.333 seconds. 200 [replications](../../user-guide/results/replications.md) of that model give 0.3335 ± 0.0019 and 4.326 ± 0.031.

---

## Full Files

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

        HERE = Path(__file__).resolve().parent
        BLUEPRINT = HERE / "check_against_theory.yaml"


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
            app = load_context(HERE, "check_against_theory_shop.py")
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

        ```python title="docs/snippets/guides/check_against_theory_low_level.py"
        """Check Against Theory: the shop of check_against_theory.yaml on the low-level API.

        Measure it with:
        desflow run check_against_theory_low_level.py --replications 10 --until 20000
        """

        import os

        from desflow import (
            CapacityConfig,
            DistributionConfig,
            DynamicResource,
            SimParameter,
            SimulationContext,
        )

        # An order every 1.33 s on average (rate 0.75) with one packer; RATE=1.5 with PACKERS=2
        RATE = float(os.environ.get("RATE", "0.75"))
        PACKERS = int(os.environ.get("PACKERS", "1"))
        PARAMS = SimParameter(
            sim_id="Shop",
            arrival={"orders": DistributionConfig(dist="exponential", rate=RATE)},
            # 1 second on average
            service={"packing": DistributionConfig(dist="exponential", rate=1)},
            resources={"packers": CapacityConfig(current_cap=PACKERS, max_cap=4)},
        )


        def pack_order(env, sampler, packers, number):
            """One order: wait for a packer, then hold the packer while packing."""
            env.stats.task_queued("pack_order", number)
            with packers.request() as request:
                yield request
                env.stats.task_started("pack_order", number)
                packing = env.registry.get_config("Shop.service.packing")
                yield env.timeout(sampler.sample(packing))
            env.stats.task_finished("pack_order", number)


        def orders(env, sampler, packers):
            """Starts one pack_order after each gap."""
            gaps = env.registry.get_config("Shop.arrival.orders")
            number = 0
            while True:
                yield env.timeout(sampler.sample(gaps))
                env.process(pack_order(env, sampler, packers, number))
                number += 1


        def model(env, sampler):
            """Builds the shop in the environment it is given, and returns its arrivals."""
            env.registry.register_sim_parameter(PARAMS)
            packers = DynamicResource(env, "Shop", "packers")
            return [env.process(orders(env, sampler, packers))]


        # warmup: seconds left out of every measure, while the queue fills
        app = SimulationContext(sim_id="Shop", factor=0, random_seed=42, warmup=2000)
        app.add_low_level(model)

        if __name__ == "__main__":
            app.run(until=20000)
        ```

??? example "Read a Network of Tasks"

    === "YAML"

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

    === "Builder"

        ```python title="docs/snippets/tutorials/queues_and_capacity.py"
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

    === "Low-level"

        `explain` cannot read a low-level model.

??? example "Read a Model with Opening Hours"

    === "YAML"

        ```yaml title="docs/snippets/yaml/explain_opening_hours.yaml"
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

    === "Builder"

        ```python title="docs/snippets/full/check-against-theory/explain_opening_hours.py"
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

    === "Low-level"

        `explain` cannot read a low-level model.
