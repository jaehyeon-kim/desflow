# Complete Model

Each page so far answered one small question. This one does a whole study from start to end, with the same tools: **the shop can hire one more person. Should it be a second picker or a fourth packer?**

Today one picker and three packers work in the busy hour. Before you simulate anything, write down how you will decide:

> Recommend the design in which orders wait less than 1 second for the picker, and less than 1 second for a packer. The whole 95% range of each wait has to be below 1 second.

A rule written first keeps you from choosing the result that you like. The model has a stock of boxes and more than one task, so read [Stock](../shop-logic/stock.md) and [A Flow of Tasks](../shop-logic/flow-of-tasks.md) first. The study then has six steps:

1. Fit the inputs to the shop's records.
2. Build the model.
3. Check the model.
4. Choose the warm-up and the number of runs.
5. Compare the designs.
6. Write the report.

---

## Fit the Inputs

For 300 orders the shop wrote down the time since the order before, the time to pick and the time to pack. The records are made up for the tutorial. Save the files from [Full Files](#full-files) in one folder and download the records into it:

```bash
# The observed gaps, picking times and packing times
curl -O https://raw.githubusercontent.com/jaehyeon-kim/desflow/main/docs/snippets/tutorials/complete_model_observed.csv
```

In PowerShell, write `curl.exe` in place of `curl`. Or open the address in a browser and save the page under its name.

Fit each of the three columns, as in [Fitting the Inputs](../inputs/fit-the-inputs.md). This needs the `fit` extra, `pip install "desflow[fit]"`:

=== "YAML"

    ```bash
    # Fit each column and write its best fit to a file
    desflow fit complete_model_observed.csv --column gap_seconds --lower 0 --out fitted/complete_orders.yaml
    desflow fit complete_model_observed.csv --column picking_seconds --lower 0 --out fitted/complete_picking.yaml
    desflow fit complete_model_observed.csv --column packing_seconds --lower 0 --out fitted/complete_packing.yaml
    ```

=== "Builder"

    ```python title="docs/snippets/tutorials/complete_model.py:fit"
    with OBSERVED.open(newline="", encoding="utf-8") as handle:
        rows = list(csv.DictReader(handle))
    columns = {
        "orders": "gap_seconds",
        "picking": "picking_seconds",
        "packing": "packing_seconds",
    }
    # Every column is in seconds, and no time can be below 0
    return {
        name: fit_column([float(row[column]) for row in rows], unit="s", lower=0)
        for name, column in columns.items()
    }
    ```

=== "Low-level"

    ```python title="docs/snippets/tutorials/complete_model_low_level.py:fit"
    with OBSERVED.open(newline="", encoding="utf-8") as handle:
        rows = list(csv.DictReader(handle))
    columns = {
        "orders": "gap_seconds",
        "picking": "picking_seconds",
        "packing": "packing_seconds",
    }
    # Every column is in seconds, and no time can be below 0
    return {
        name: fit_column([float(row[column]) for row in rows], unit="s", lower=0)
        for name, column in columns.items()
    }
    ```

The gaps between orders are exponential, about 1.5 orders a second. That is what you expect when customers do not know of each other. Picking takes 0.44 seconds on average and packing 1.75, and both follow a gamma distribution.

??? example "The fitted files, and all candidates for the packing time"

    ```yaml title="docs/snippets/yaml/fitted/complete_orders.yaml"
    # Fitted by desflow fit from complete_model_observed.csv, column gap_seconds:
    # exponential, from 300 values in s, written in seconds.
    dist: exponential

    rate: 1.50719
    ```

    ```yaml title="docs/snippets/yaml/fitted/complete_picking.yaml"
    # Fitted by desflow fit from complete_model_observed.csv, column picking_seconds: gamma,
    # from 300 values in s, written in seconds.
    dist: gamma

    shape: 4.01421

    scale: 0.110615
    ```

    ```yaml title="docs/snippets/yaml/fitted/complete_packing.yaml"
    # Fitted by desflow fit from complete_model_observed.csv, column packing_seconds: gamma,
    # from 300 values in s, written in seconds.
    dist: gamma

    shape: 8.56765

    scale: 0.204467
    ```

    <!-- records: complete-fit -->
    ```text
    300 rows: 300 used, 0 missing, 0 invalid
    family            status              AIC  KS stat KS p (approx.)  parameters or reason
    exponential       rejected                                         its std is 1.752, the data's is 0.5887: more than 25% apart
    normal            fitted            537.5  0.05413         0.3311  mean=1.7518, std=0.588695 (can draw below the lower bound 0)
    lognormal         fitted            534.3   0.0501         0.4248  mean=1.75783, std=0.643777
    truncated_normal  fitted            536.5  0.05303         0.3552  mean=1.74874, std=0.593237, low=0
    constant          skipped                                          the values are not all equal
    uniform           rejected                                         its std is 0.9093, the data's is 0.5887: more than 25% apart
    triangular        fitted            546.3   0.1169      0.0004971  low=0.465992, mode=1.41, high=3.71725
    gamma *           fitted            523.3  0.02959         0.9484  shape=8.56765, scale=0.204467
    weibull           fitted            534.9  0.05002          0.427  shape=3.1729, scale=1.95579
    empirical         fitted                                           values: 300 numbers
    * best: gamma
    ```

    `AIC` and `KS stat` say how far a curve is from the records, and lower is better. `KS p` near 0, as for `triangular`, means that the curve does not fit. [Fitting the Inputs](../inputs/fit-the-inputs.md) explains them.

---

## Build the Model

The fits go in as the arrivals and the services:

=== "YAML"

    ```yaml title="docs/snippets/yaml/complete_model.yaml:inputs"
    arrivals:
      # The fitted gaps between orders; each order starts with picking
      orders: !include {file: fitted/complete_orders.yaml, spawn: pick_order}
      # A delivery of 1,000 boxes every 10 minutes
      deliveries: {dist: constant, value: 10 min, spawn: restock}

    services:
      # The fitted picking and packing times
      picking: !include fitted/complete_picking.yaml
      packing: !include fitted/complete_packing.yaml
    ```

    The fitted file of the gaps holds only a distribution, and an arrival also needs its `spawn`. `!include {file: ..., spawn: pick_order}` reads the file and adds the other keys to it. [All Fitting Options](../../user-guide/model-parts/input-fitting.md) describes both forms of `!include`.

=== "Builder"

    ```python title="docs/snippets/tutorials/complete_model.py:inputs"
    # The fitted gaps between orders; each order starts with picking
    .add_arrival("orders", **FITS["orders"], spawn="pick_order")
    # A delivery of 1,000 boxes every 10 minutes
    .add_arrival("deliveries", dist="constant", value=600, spawn="restock")
    # The fitted picking and packing times
    .add_service("picking", **FITS["picking"])
    .add_service("packing", **FITS["packing"])
    ```

    `FITS` holds `result.settings()` of each fit. It holds the same numbers as the fitted files that the blueprint reads, so the builder draws the same values as the blueprint.

=== "Low-level"

    ```python title="docs/snippets/tutorials/complete_model_low_level.py:inputs"
    PARAMS = SimParameter(
        sim_id="Shop",
        arrival={
            # The fitted gaps between orders
            "orders": DistributionConfig(**FITS["orders"]),
            # A delivery of 1,000 boxes every 10 minutes
            "deliveries": DistributionConfig(dist="constant", value=600),
        },
        # The fitted picking and packing times
        service={
            "picking": DistributionConfig(**FITS["picking"]),
            "packing": DistributionConfig(**FITS["packing"]),
        },
        # One picker and three packers, as the shop has today
        resources={
            "pickers": CapacityConfig(current_cap=1, max_cap=4),
            "packers": CapacityConfig(current_cap=3, max_cap=10),
        },
        # Shipping boxes: 1,000 on the shelf at the start, and room for 2,000
        containers={"stock": ContainerConfig(current_cap=2000, max_cap=2000, level=1000)},
    )
    ```

The shop has one picker and three packers. There is also a shelf of shipping boxes, because an order cannot leave without one:

=== "YAML"

    ```yaml title="docs/snippets/yaml/complete_model.yaml:resources"
    resources:
      # One picker and three packers, as the shop has today
      pickers: {current_cap: 1, max_cap: 4}
      packers: {current_cap: 3, max_cap: 10}

    containers:
      # Shipping boxes: 1,000 on the shelf at the start, and room for 2,000
      stock: {current_cap: 2000, max_cap: 2000, level: 1000}
    ```

=== "Builder"

    ```python title="docs/snippets/tutorials/complete_model.py:resources"
    # One picker and three packers, as the shop has today
    .add_resource("pickers", current_cap=1, max_cap=4)
    .add_resource("packers", current_cap=3, max_cap=10)
    # Shipping boxes: 1,000 on the shelf at the start, and room for 2,000
    .add_container("stock", current_cap=2000, max_cap=2000, level=1000)
    ```

=== "Low-level"

    The last two entries of `PARAMS`:

    ```python title="docs/snippets/tutorials/complete_model_low_level.py:inputs"
    PARAMS = SimParameter(
        sim_id="Shop",
        arrival={
            # The fitted gaps between orders
            "orders": DistributionConfig(**FITS["orders"]),
            # A delivery of 1,000 boxes every 10 minutes
            "deliveries": DistributionConfig(dist="constant", value=600),
        },
        # The fitted picking and packing times
        service={
            "picking": DistributionConfig(**FITS["picking"]),
            "packing": DistributionConfig(**FITS["packing"]),
        },
        # One picker and three packers, as the shop has today
        resources={
            "pickers": CapacityConfig(current_cap=1, max_cap=4),
            "packers": CapacityConfig(current_cap=3, max_cap=10),
        },
        # Shipping boxes: 1,000 on the shelf at the start, and room for 2,000
        containers={"stock": ContainerConfig(current_cap=2000, max_cap=2000, level=1000)},
    )
    ```

An order is picked, packed and shipped. A delivery brings 1,000 boxes every 10 minutes:

=== "YAML"

    ```yaml title="docs/snippets/yaml/complete_model.yaml:flow"
    tasks:
      pick_order:
        service: picking
        resource: pickers
        payload: {event_type: order_picked}
        next: pack_order
      pack_order:
        service: packing
        resource: packers
        payload: {event_type: order_packed}
        next: ship_order
      ship_order:
        # Each parcel leaves in a box from the shelf; waits while the shelf is empty
        get: {container: stock, amount: 1}
        payload: {event_type: order_shipped}
      restock:
        put: {container: stock, amount: 1000}
        payload: {event_type: stock_delivered}
    ```

=== "Builder"

    ```python title="docs/snippets/tutorials/complete_model.py:flow"
    @app.task(service_id="picking", resource_id="pickers", next="pack_order")
    def pick_order(task_id: int):
        return {"event_type": "order_picked"}

    @app.task(service_id="packing", resource_id="packers", next="ship_order")
    def pack_order(task_id: int):
        return {"event_type": "order_packed"}

    # Each parcel leaves in a box from the shelf; waits while the shelf is empty
    @app.task(get=Transfer(container="stock", amount=1))
    def ship_order(task_id: int):
        return {"event_type": "order_shipped"}

    @app.task(put=Transfer(container="stock", amount=1000))
    def restock(task_id: int):
        return {"event_type": "stock_delivered"}
    ```

=== "Low-level"

    ```python title="docs/snippets/tutorials/complete_model_low_level.py:flow"
    # Each task's service, resource and the task after it; None where it has none
    TASKS = {
        "pick_order": ("picking", "pickers", "pack_order"),
        "pack_order": ("packing", "packers", "ship_order"),
        "ship_order": (None, None, None),
    }
    EVENTS = {
        "pick_order": "order_picked",
        "pack_order": "order_packed",
        "ship_order": "order_shipped",
    }


    def task(env, sampler, shop, name, key, task_id, counters):
        """Runs one task of an order, then the task after it, in the same process."""
        service, resource, following = TASKS[name]
        status = (
            {"path_id": f"Shop.service.{service}", "sim_id": "Shop", "service": service}
            if service
            else {}
        )

        def publish(value):
            env.publish_event(key, value, task=name, instance=task_id)

        if name == "pick_order":
            env.stats.flow_started("orders")  # the order enters the shop
        publish({**status, "status": "queued"})
        env.stats.task_queued(name, task_id)
        if resource is not None:
            with shop[resource].request() as request:
                yield request
                publish({**status, "status": "started"})
                env.stats.task_started(name, task_id)
                yield env.timeout(
                    sampler.sample(env.registry.get_config(status["path_id"]))
                )
                publish({"event_type": EVENTS[name]})
                env.stats.task_finished(name, task_id)
        else:
            # Each parcel leaves in a box from the shelf; waits while the shelf is empty
            yield shop["stock"].get(1)
            publish({"status": "started"})
            env.stats.task_started(name, task_id)
            publish({"event_type": EVENTS[name]})
            env.stats.task_finished(name, task_id)
        if following is None:
            env.stats.flow_finished("orders")  # the order leaves the shop
            return
        instance = next(counters[following])
        yield from task(env, sampler, shop, following, key, instance, counters)


    def restock(env, shop, key, task_id):
        """One delivery: 1,000 boxes onto the shelf, waiting while there is no room."""
        env.stats.flow_started("deliveries")
        yield shop["stock"].put(1000)
        env.publish_event(
            key, {"event_type": "stock_delivered"}, task="restock", instance=task_id
        )
        env.stats.task_finished("restock", task_id)
        env.stats.flow_finished("deliveries")
    ```

    `shop["stock"].get(1)` and `put(1000)` are SimPy's container operations, which [Stock](../shop-logic/stock.md) introduced. `get` waits until the shelf holds a box, and `put` waits until the shelf has room for the boxes.

---

## Check the Model

First against theory, as in [Checking a Model](checking-a-model.md):

=== "YAML"

    ```bash
    desflow explain complete_model.yaml --verify --replications 10
    ```

=== "Builder"

    ```bash
    desflow explain complete_model.py --verify --until "1 h" --replications 10
    ```

    `explain` reads the one `SimulationContext` the file defines at module level, `app`. A builder file has no `run.until`, so `--until` gives the length of each run.

=== "Low-level"

    `desflow explain` does not support low-level models. It reads which arrival starts which task and which resource each task uses, and a low-level model does not declare those links: its SimPy code makes them as it runs.

<!-- records: complete-explain -->
```text
Resources
+---------------------------------------------------------------------+
| resource |     λ |      μ | c |      ρ |     Wq |     L | status    |
|----------+-------+--------+---+--------+--------+-------+-----------|
| pickers  | 1.507 |  2.252 | 1 | 0.6692 | 0.5611 | 1.515 | OK        |
| packers  | 1.507 | 0.5708 | 3 | 0.8801 |      - |     - | CONGESTED |
+---------------------------------------------------------------------+
Bottleneck: packers
Not estimated:
  task ship_order: it has get, which the formulas leave out
  task restock: it has put, which the formulas leave out
  wait at packers: no closed formula for c > 1 with non-exponential times
  container stock: no queueing analysis for a container
Verify: 10 runs to 3600 s, seed 42
+---------------------------------------------------------------------------+
| node       | measure      | analysis | measured |        ± | result       |
|------------+--------------+----------+----------+----------+--------------|
| pickers    | utilization  |   0.6692 |   0.6745 | 0.009403 | agrees       |
| pickers    | queue_length |   0.8457 |   0.8899 |  0.06531 | agrees       |
| packers    | utilization  |   0.8801 |   0.8827 |  0.01191 | agrees       |
| packers    | queue_length |        - |    2.789 |   0.3652 | not compared |
| pick_order | wait         |   0.5611 |   0.5886 |  0.03728 | agrees       |
| pack_order | wait         |        - |    1.842 |   0.2238 | not compared |
| orders     | throughput   |        - |     1.51 |  0.01979 | not compared |
| deliveries | throughput   |        - | 0.001437 |        0 | not compared |
+---------------------------------------------------------------------------+
Not compared:
  packers queue_length: no closed formula for c > 1 with non-exponential times
  pack_order wait: no closed formula for c > 1 with non-exponential times
  orders throughput: task ship_order: it has get, which the formulas leave out
  deliveries throughput: task restock: it has put, which the formulas leave out
--verify checks the implementation against the queueing analysis where it applies; it does not show that the model is close enough to the real system
```

Every number that has a formula agrees with the runs. The table shows something else too: **the packers are the bottleneck.** They are busy 88% of the time and the picker 67%. So you would expect the fourth packer to help more. The study will tell you whether that is right, and how much it is worth.

Then against the real shop. Suppose that in one busy hour the shop measured a wait of 0.57 seconds for picking and 1.9 seconds for packing, with the packers busy 88% of the time. These three numbers were chosen to be close to the model, so here they only show the method and prove nothing. The experiment compares them with today's design:

=== "YAML"

    ```yaml title="docs/snippets/yaml/complete_model_experiment.yaml:observed"
    # Values made from the model's own runs to show the method, not shop records;
    # the real shop runs the current design
    observed: {file: complete_model_outputs.csv, variant: current}
    ```

=== "Builder"

    ```python title="docs/snippets/tutorials/complete_model.py:observed"
    # Values made from the model's own runs to show the method, not shop records;
    # the real shop runs the current design
    observed=Observed(
        file=str(HERE / "complete_model_outputs.csv"),
        variant="current",
    ),
    ```

=== "Low-level"

    ```python title="docs/snippets/tutorials/complete_model_low_level.py:observed"
    # Values made from the model's own runs to show the method, not shop records;
    # the real shop runs the current design
    observed=Observed(
        file=str(HERE / "complete_model_outputs.csv"),
        variant="current",
    ),
    ```

| | Real hour | Lowest and highest of 40 runs |
|---|---|---|
| Wait for picking | 0.57 seconds | 0.45 to 0.70 seconds |
| Wait for packing | 1.9 seconds | 1.19 to 2.76 seconds |
| Packers busy | 88% | 85.4 to 90.7% |

Each real number lies among the single runs, so nothing speaks against the model. Compare one real hour with single runs, as here. The [report](#build-the-report) compares it with the interval of the mean over all runs, which is much narrower, so there two of the three stand as `Inside: no`.

---

## Choose Warm-up and Precision

A busy hour does not start with an empty shop, so the first minutes have to go. Ask how many:

=== "YAML"

    ```bash
    desflow warmup complete_model.yaml --until "1 h" --measure tasks.pick_order.wait_mean --measure tasks.pack_order.wait_mean
    ```

=== "Builder"

    ```python title="docs/snippets/learn/questions.py:complete-warmup"
    from complete_model import shop

    from desflow.analysis import find_warmup

    MEASURES = ["tasks.pick_order.wait_mean", "tasks.pack_order.wait_mean"]
    found = find_warmup(shop, MEASURES, seed=42, until="1 h")
    print(found.text())
    ```

=== "Low-level"

    ```python title="docs/snippets/learn/questions_low_level.py:complete-warmup"
    from complete_model_low_level import SHOP

    from desflow.analysis import find_warmup

    MEASURES = ["tasks.pick_order.wait_mean", "tasks.pack_order.wait_mean"]
    found = find_warmup(SHOP, MEASURES, seed=42, until=3600)
    print(found.text())
    ```

<!-- records: complete-warmup -->
```text
10 replications of 3600 s, in windows of 36 s
measure                          level  settled from
tasks.pick_order.wait_mean      0.5516         108 s
tasks.pack_order.wait_mean       1.778          72 s
Suggested warm-up: 108 s
```

The model leaves out 2 minutes.

How many runs? The rule compares a range with 1 second, so the range must be narrow enough to lie on one side. With 40 runs it is at most ± 0.11 seconds, and none of the three designs comes nearer to 1 second than 0.4. That is enough. If a range did include 1 second, you would add runs.

---

## Compare the Designs

The experiment runs each design 40 times, with the same seeds for all of them:

=== "YAML"

    ```yaml title="docs/snippets/yaml/complete_model_experiment.yaml:model"
    # The busy hour, with its 2-minute warm-up; 40 runs of each design
    model: complete_model.yaml

    until: 1 h

    replications: 40

    seed: 42

    measures: [tasks.pick_order.wait_mean, tasks.pack_order.wait_mean,
               resources.packers.utilization_avg, tasks.ship_order.wait_mean]
    ```

=== "Builder"

    ```python title="docs/snippets/tutorials/complete_model.py:model"
    # The busy hour, with its 2-minute warm-up; 40 replications of each design
    model=shop,
    until="1 h",
    replications=40,
    seed=42,
    measures=[
        "tasks.pick_order.wait_mean",
        "tasks.pack_order.wait_mean",
        "resources.packers.utilization_avg",
        "tasks.ship_order.wait_mean",
    ],
    ```

=== "Low-level"

    ```python title="docs/snippets/tutorials/complete_model_low_level.py:model"
    # The busy hour as a LowLevelModel, and its 2-minute warm-up
    model=SHOP,
    warmup=WARMUP,
    until=3600,
    replications=40,
    seed=42,
    measures=[
        "tasks.pick_order.wait_mean",
        "tasks.pack_order.wait_mean",
        "resources.packers.utilization_avg",
        "tasks.ship_order.wait_mean",
    ],
    ```

Then name the designs and say which to compare:

=== "YAML"

    ```yaml title="docs/snippets/yaml/complete_model_experiment.yaml:designs"
    # Every design runs with the same seeds, so they are compared seed by seed
    pairing: common

    compare:
      - {baseline: current, variant: second-picker}
      - {baseline: current, variant: fourth-packer}

    variants:
      current: {}
      second-picker: {Shop.resources.pickers.current_cap: 2}
      fourth-packer: {Shop.resources.packers.current_cap: 4}
    ```

=== "Builder"

    ```python title="docs/snippets/tutorials/complete_model.py:designs"
    # Every design runs with the same seeds, so they are compared seed by seed
    pairing="common",
    compare=[
        Compare(baseline="current", variant="second-picker"),
        Compare(baseline="current", variant="fourth-packer"),
    ],
    variants={
        "current": {},
        "second-picker": {"Shop.resources.pickers.current_cap": 2},
        "fourth-packer": {"Shop.resources.packers.current_cap": 4},
    ```

=== "Low-level"

    ```python title="docs/snippets/tutorials/complete_model_low_level.py:designs"
    # Every design runs with the same seeds, so they are compared seed by seed
    pairing="common",
    compare=[
        Compare(baseline="current", variant="second-picker"),
        Compare(baseline="current", variant="fourth-packer"),
    ],
    variants={
        "current": {},
        "second-picker": {"Shop.resources.pickers.current_cap": 2},
        "fourth-packer": {"Shop.resources.packers.current_cap": 4},
    ```

The decision rule goes in as checks. Another three make sure that no order waits for a box, because then the shelf would decide and not the people:

=== "YAML"

    ```yaml title="docs/snippets/yaml/complete_model_experiment.yaml:checks"
    checks:
      # The recommended design: the upper end of each wait's interval is under 1 second
      - {measure: tasks.pick_order.wait_mean, variant: fourth-packer, max: 1}
      - {measure: tasks.pack_order.wait_mean, variant: fourth-packer, max: 1}
      # In each of the three designs, no order waits for a shipping box
      - {measure: tasks.ship_order.wait_mean, variant: current, max: 0}
      - {measure: tasks.ship_order.wait_mean, variant: second-picker, max: 0}
      - {measure: tasks.ship_order.wait_mean, variant: fourth-packer, max: 0}
    ```

=== "Builder"

    ```python title="docs/snippets/tutorials/complete_model.py:checks"
    checks=[
        # The recommended design: the upper end of each wait's interval is under 1 s
        Check(measure="tasks.pick_order.wait_mean", variant="fourth-packer", max=1),
        Check(measure="tasks.pack_order.wait_mean", variant="fourth-packer", max=1),
        # In each of the three designs, no order waits for a shipping box
        Check(measure="tasks.ship_order.wait_mean", variant="current", max=0),
        Check(measure="tasks.ship_order.wait_mean", variant="second-picker", max=0),
        Check(measure="tasks.ship_order.wait_mean", variant="fourth-packer", max=0),
    ```

=== "Low-level"

    ```python title="docs/snippets/tutorials/complete_model_low_level.py:checks"
    checks=[
        # The recommended design: the upper end of each wait's interval is under 1 s
        Check(measure="tasks.pick_order.wait_mean", variant="fourth-packer", max=1),
        Check(measure="tasks.pack_order.wait_mean", variant="fourth-packer", max=1),
        # In each of the three designs, no order waits for a shipping box
        Check(measure="tasks.ship_order.wait_mean", variant="current", max=0),
        Check(measure="tasks.ship_order.wait_mean", variant="second-picker", max=0),
        Check(measure="tasks.ship_order.wait_mean", variant="fourth-packer", max=0),
    ```

Run it:

=== "YAML"

    ```bash
    desflow experiment complete_model_experiment.yaml
    ```

=== "Builder"

    ```bash
    python complete_model.py
    ```

=== "Low-level"

    ```bash
    python complete_model_low_level.py
    ```

| Design | Wait for picking | Wait for packing | Packers busy |
|---|---|---|---|
| Today | 0.55 ± 0.02 seconds | 1.73 ± 0.10 seconds | 88% |
| Second picker | 0.04 ± 0.00 seconds | **1.98 ± 0.11** seconds | 88% |
| Fourth packer | 0.55 ± 0.02 seconds | 0.15 ± 0.01 seconds | 66% |

![Mean picking and packing waits of the three designs with their 95% half-widths, beside a line at 1 second. Current: picking 0.55, packing 1.73. Second picker: picking 0.04, packing 1.98. Fourth packer: picking 0.55, packing 0.15.](../../assets/charts/complete-waits.png)

**Hire the fourth packer.** It is the only design that meets the rule.

The second picker is a surprise: orders wait longer for a packer than today. Two pickers hand over orders in quick succession, and the same three packers cannot take them any faster. Help at a place that is not the bottleneck only sends the queue to the next place sooner.

### Test the Sensitivity

The rate of 1.5 orders a second comes from only 300 orders, so the true one could be about 10% higher. Does the answer survive that? Add the recommended design with 10% more orders, and the same rule as a check:

=== "YAML"

    ```yaml title="docs/snippets/yaml/complete_model_experiment.yaml:sensitivity"
    # The recommended design, with orders 10% faster than the fitted rate of 1.50719
    fourth-packer-busier:
      Shop.resources.packers.current_cap: 4
      Shop.arrival.orders.rate: 1.65791
    ```

=== "Builder"

    ```python title="docs/snippets/tutorials/complete_model.py:sensitivity"
    # The recommended design, with orders 10% faster than the fitted rate of 1.50719
    "fourth-packer-busier": {
        "Shop.resources.packers.current_cap": 4,
        "Shop.arrival.orders.rate": 1.65791,
    },
    ```

=== "Low-level"

    ```python title="docs/snippets/tutorials/complete_model_low_level.py:sensitivity"
    # The recommended design, with orders 10% faster than the fitted rate of 1.50719
    "fourth-packer-busier": {
        "Shop.resources.packers.current_cap": 4,
        "Shop.arrival.orders.rate": 1.65791,
    },
    ```

The rule is the same as before, now for the busier hour:

=== "YAML"

    ```yaml title="docs/snippets/yaml/complete_model_experiment.yaml:sensitivity-check"
    # With orders 10% faster, the fourth packer keeps both waits under 1 second
    - {measure: tasks.pick_order.wait_mean, variant: fourth-packer-busier, max: 1}
    - {measure: tasks.pack_order.wait_mean, variant: fourth-packer-busier, max: 1}
    ```

=== "Builder"

    ```python title="docs/snippets/tutorials/complete_model.py:sensitivity-check"
    # With orders 10% faster, the fourth packer keeps both waits under 1 s
    Check(
        measure="tasks.pick_order.wait_mean",
        variant="fourth-packer-busier",
        max=1,
    ),
    Check(
        measure="tasks.pack_order.wait_mean",
        variant="fourth-packer-busier",
        max=1,
    ),
    ```

=== "Low-level"

    ```python title="docs/snippets/tutorials/complete_model_low_level.py:sensitivity-check"
    # With orders 10% faster, the fourth packer keeps both waits under 1 s
    Check(
        measure="tasks.pick_order.wait_mean",
        variant="fourth-packer-busier",
        max=1,
    ),
    Check(
        measure="tasks.pack_order.wait_mean",
        variant="fourth-packer-busier",
        max=1,
    ),
    ```

It does. Orders then wait 0.76 seconds for the picker and 0.23 for a packer.

But the run also shows something new: **orders begin to wait for shipping boxes.** The deliveries bring 1.67 boxes a second and the orders use 1.66, so in some hours the shelf runs empty. If the shop expects to grow, it needs larger deliveries as well as the packer. Nobody asked about boxes, and that is a good reason to model the whole way of an order.

---

## Build the Report

Say in the experiment what you assumed, where the inputs came from and what the study does not cover. All of it goes into the report:

=== "YAML"

    ```yaml title="docs/snippets/yaml/complete_model_experiment.yaml:report"
    assumptions:
      - Orders arrive at random, at a steady rate, through the busy hour.
      - One picker and three packers work the whole hour; nobody takes a break.
      - Every order is one parcel in one shipping box.

    inputs:
      Shop.arrival.orders: gaps between 300 orders observed in the shop, fitted by desflow
        fit
      Shop.service.picking: picking times of the same 300 orders, fitted by desflow fit
      Shop.service.packing: packing times of the same 300 orders, fitted by desflow fit
      Shop.arrival.deliveries: the supplier's schedule, a delivery every 10 minutes

    limits:
      - One busy hour only; the rest of the day is not modelled.
      - The observed values were made from the model's own runs, so comparing with them
        shows the method only.

    output: results/complete-model
    ```

=== "Builder"

    ```python title="docs/snippets/tutorials/complete_model.py:report"
    assumptions=[
        "Orders arrive at random, at a steady rate, through the busy hour.",
        "One picker and three packers work the whole hour; nobody takes a break.",
        "Every order is one parcel in one shipping box.",
    ],
    inputs={
        "Shop.arrival.orders": "gaps between 300 orders observed in the shop, "
        "fitted by fit_column",
        "Shop.service.picking": "picking times of the same 300 orders, "
        "fitted by fit_column",
        "Shop.service.packing": "packing times of the same 300 orders, "
        "fitted by fit_column",
        "Shop.arrival.deliveries": "the supplier's schedule, a delivery every 10 "
        "minutes",
    },
    limits=[
        "One busy hour only; the rest of the day is not modelled.",
        "The observed values were made from the model's own runs, so comparing "
        "with them shows the method only.",
    ],
    output="results/complete-model",
    ```

=== "Low-level"

    ```python title="docs/snippets/tutorials/complete_model_low_level.py:report"
    assumptions=[
        "Orders arrive at random, at a steady rate, through the busy hour.",
        "One picker and three packers work the whole hour; nobody takes a break.",
        "Every order is one parcel in one shipping box.",
    ],
    inputs={
        "Shop.arrival.orders": "gaps between 300 orders observed in the shop, "
        "fitted by fit_column",
        "Shop.service.picking": "picking times of the same 300 orders, "
        "fitted by fit_column",
        "Shop.service.packing": "packing times of the same 300 orders, "
        "fitted by fit_column",
        "Shop.arrival.deliveries": "the supplier's schedule, a delivery every 10 "
        "minutes",
    },
    limits=[
        "One busy hour only; the rest of the day is not modelled.",
        "The observed values were made from the model's own runs, so comparing "
        "with them shows the method only.",
    ],
    output="results/complete-model",
    ```

`results/complete-model/report.md` now holds the whole study, so that somebody else can check it or do it again:

??? example "The part of the report with the answer"

    <!-- records: complete-experiment -->
    ```report
    ## Comparisons

    Each difference is the variant's value minus the baseline's, seed by seed, with the confidence interval of the mean difference.

    | Baseline | Variant | Measure | Difference | Half-width | Interval | Random streams |
    |---|---|---|---|---|---|---|
    | current | second-picker | `tasks.pick_order.wait_mean` | -0.5164 | 0.01466 | -0.531 to -0.5017 | 3 shared |
    | current | second-picker | `tasks.pack_order.wait_mean` | 0.2493 | 0.01344 | 0.2359 to 0.2628 | 3 shared |
    | current | second-picker | `resources.packers.utilization_avg` | 0.00107 | 0.004154 | -0.003084 to 0.005224 | 3 shared |
    | current | second-picker | `tasks.ship_order.wait_mean` | 0 | 0 | 0 to 0 | 3 shared |
    | current | fourth-packer | `tasks.pick_order.wait_mean` | 0 | 0 | 0 to 0 | 3 shared |
    | current | fourth-packer | `tasks.pack_order.wait_mean` | -1.584 | 0.09887 | -1.682 to -1.485 | 3 shared |
    | current | fourth-packer | `resources.packers.utilization_avg` | -21.94 | 0.1045 | -22.04 to -21.83 | 3 shared |
    | current | fourth-packer | `tasks.ship_order.wait_mean` | 0 | 0 | 0 to 0 | 3 shared |

    Each of these 8 intervals holds its true value with 95% confidence. The confidence that all 8 do so at once is at least 60%. With intervals wide enough to claim all of them at 95%, every difference that excludes 0 still does.

    ## Checks

    Checks passed: 7 of 7.

    | Design | Measure | Checked | Bound | Value | Result |
    |---|---|---|---|---|---|
    | fourth-packer | `tasks.pick_order.wait_mean` | the upper end | max 1 | 0.5688 | passed |
    | fourth-packer | `tasks.pack_order.wait_mean` | the upper end | max 1 | 0.1558 | passed |
    | current | `tasks.ship_order.wait_mean` | the upper end | max 0 | 0 | passed |
    | second-picker | `tasks.ship_order.wait_mean` | the upper end | max 0 | 0 | passed |
    | fourth-packer | `tasks.ship_order.wait_mean` | the upper end | max 0 | 0 | passed |
    | fourth-packer-busier | `tasks.pick_order.wait_mean` | the upper end | max 1 | 0.7835 | passed |
    | fourth-packer-busier | `tasks.pack_order.wait_mean` | the upper end | max 1 | 0.2366 | passed |

    ## Observed Comparison

    | Design | Measure | Observed | Unit | Simulated interval | Inside |
    |---|---|---|---|---|---|
    | current | `tasks.pick_order.wait_mean` | 0.57 | s | 0.5377 to 0.5688 | no |
    | current | `tasks.pack_order.wait_mean` | 1.9 | s | 1.629 to 1.837 | no |
    | current | `resources.packers.utilization_avg` | 88 | percent | 87.37 to 88.15 | yes |
    ```

`desflow report results/complete-model` writes the report again from the saved results, without new runs. [Readiness and Reporting](../concepts/readiness-and-reporting.md#reporting-a-study) says what else a reader needs from you.

---

## Key Takeaways

- Write down the rule for the decision before you run anything.
- Each step answers one doubt: are the inputs right, is the program right, is it like the shop, is it luck, does it hold if we are a little wrong.
- Help the bottleneck. Help anywhere else can make things worse.

[A Simulation Study](../concepts/a-simulation-study.md) describes these steps for any study, with more on each.

---

## Full Files

??? example "Full files"

    === "YAML"

        ```yaml title="docs/snippets/yaml/complete_model.yaml"
        # The Complete Model tutorial: the shop's busy hour, from order to shipment, with its
        # inputs fitted to the observed orders.
        # Fit the inputs, then run it:
        #   desflow fit complete_model_observed.csv --column gap_seconds --lower 0 \
        #     --out fitted/complete_orders.yaml
        #   desflow fit complete_model_observed.csv --column picking_seconds --lower 0 \
        #     --out fitted/complete_picking.yaml
        #   desflow fit complete_model_observed.csv --column packing_seconds --lower 0 \
        #     --out fitted/complete_packing.yaml
        #   desflow run complete_model.yaml
        simulation:
          sim_id: Shop
          factor: 0
          random_seed: 42
          # Records and statistics start after the first 2 minutes; 0 keeps everything
          warmup: ${WARMUP:-2 min}

        resources:
          # One picker and three packers, as the shop has today
          pickers: {current_cap: 1, max_cap: 4}
          packers: {current_cap: 3, max_cap: 10}

        containers:
          # Shipping boxes: 1,000 on the shelf at the start, and room for 2,000
          stock: {current_cap: 2000, max_cap: 2000, level: 1000}

        arrivals:
          # The fitted gaps between orders; each order starts with picking
          orders: !include {file: fitted/complete_orders.yaml, spawn: pick_order}
          # A delivery of 1,000 boxes every 10 minutes
          deliveries: {dist: constant, value: 10 min, spawn: restock}

        services:
          # The fitted picking and packing times
          picking: !include fitted/complete_picking.yaml
          packing: !include fitted/complete_packing.yaml

        tasks:
          pick_order:
            service: picking
            resource: pickers
            payload: {event_type: order_picked}
            next: pack_order
          pack_order:
            service: packing
            resource: packers
            payload: {event_type: order_packed}
            next: ship_order
          ship_order:
            # Each parcel leaves in a box from the shelf; waits while the shelf is empty
            get: {container: stock, amount: 1}
            payload: {event_type: order_shipped}
          restock:
            put: {container: stock, amount: 1000}
            payload: {event_type: stock_delivered}

        # Waits, utilisation and the stock's level, published at the end
        stats: {level: typical, interval: 1 h}

        run: {until: 1 h}
        ```

        ```yaml title="docs/snippets/yaml/complete_model_experiment.yaml"
        # The Complete Model tutorial: which shop design should be recommended?
        # Run it with: desflow experiment complete_model_experiment.yaml
        # Rebuild the report from its files with: desflow report results/complete-model
        experiment: complete-model

        question: Which design keeps both mean waits of the busy hour under 1 second?

        # The busy hour, with its 2-minute warm-up; 40 runs of each design
        model: complete_model.yaml

        until: 1 h

        replications: 40

        seed: 42

        measures: [tasks.pick_order.wait_mean, tasks.pack_order.wait_mean,
                   resources.packers.utilization_avg, tasks.ship_order.wait_mean]

        # Values made from the model's own runs to show the method, not shop records;
        # the real shop runs the current design
        observed: {file: complete_model_outputs.csv, variant: current}

        # Every design runs with the same seeds, so they are compared seed by seed
        pairing: common

        compare:
          - {baseline: current, variant: second-picker}
          - {baseline: current, variant: fourth-packer}

        variants:
          current: {}
          second-picker: {Shop.resources.pickers.current_cap: 2}
          fourth-packer: {Shop.resources.packers.current_cap: 4}
          # The recommended design, with orders 10% faster than the fitted rate of 1.50719
          fourth-packer-busier:
            Shop.resources.packers.current_cap: 4
            Shop.arrival.orders.rate: 1.65791

        checks:
          # The recommended design: the upper end of each wait's interval is under 1 second
          - {measure: tasks.pick_order.wait_mean, variant: fourth-packer, max: 1}
          - {measure: tasks.pack_order.wait_mean, variant: fourth-packer, max: 1}
          # In each of the three designs, no order waits for a shipping box
          - {measure: tasks.ship_order.wait_mean, variant: current, max: 0}
          - {measure: tasks.ship_order.wait_mean, variant: second-picker, max: 0}
          - {measure: tasks.ship_order.wait_mean, variant: fourth-packer, max: 0}
          # With orders 10% faster, the fourth packer keeps both waits under 1 second
          - {measure: tasks.pick_order.wait_mean, variant: fourth-packer-busier, max: 1}
          - {measure: tasks.pack_order.wait_mean, variant: fourth-packer-busier, max: 1}

        assumptions:
          - Orders arrive at random, at a steady rate, through the busy hour.
          - One picker and three packers work the whole hour; nobody takes a break.
          - Every order is one parcel in one shipping box.

        inputs:
          Shop.arrival.orders: gaps between 300 orders observed in the shop, fitted by desflow
            fit
          Shop.service.picking: picking times of the same 300 orders, fitted by desflow fit
          Shop.service.packing: packing times of the same 300 orders, fitted by desflow fit
          Shop.arrival.deliveries: the supplier's schedule, a delivery every 10 minutes

        limits:
          - One busy hour only; the rest of the day is not modelled.
          - The observed values were made from the model's own runs, so comparing with them
            shows the method only.

        output: results/complete-model
        ```

        ```csv title="docs/snippets/yaml/complete_model_outputs.csv"
        measure,value,unit,population,horizon
        tasks.pick_order.wait_mean,0.57,s,started instances,58 min
        tasks.pack_order.wait_mean,1.9,s,started instances,58 min
        resources.packers.utilization_avg,88.0,percent,time average,58 min
        ```

    === "Builder"

        ```python title="docs/snippets/tutorials/complete_model.py"
        """The Complete Model tutorial, builder: which shop design should be recommended?

        Fits the gaps between orders and the picking and packing times of 300 observed
        orders, builds the shop's busy hour from the fits, compares three warm-ups, and runs
        the experiment that compares the designs, checks them and writes the report. Explain
        and verify the model with:
        desflow explain complete_model.py --verify --until "1 h" --replications 10
        """

        import csv
        import logging
        from pathlib import Path

        from desflow import (
            Check,
            Compare,
            ExperimentSpec,
            Observed,
            SimulationContext,
            Transfer,
            fit_column,
            replicate,
            run_experiment,
        )

        # Replications and the experiment log only their warnings
        logging.getLogger("desflow").setLevel(logging.WARNING)

        HERE = Path(__file__).resolve().parent
        OBSERVED = HERE / "complete_model_observed.csv"


        def fitted() -> dict:
            """Each input fitted to its column of the observed orders."""
            with OBSERVED.open(newline="", encoding="utf-8") as handle:
                rows = list(csv.DictReader(handle))
            columns = {
                "orders": "gap_seconds",
                "picking": "picking_seconds",
                "packing": "packing_seconds",
            }
            # Every column is in seconds, and no time can be below 0
            return {
                name: fit_column([float(row[column]) for row in rows], unit="s", lower=0)
                for name, column in columns.items()
            }


        # The best fit of each input: dist and its parameters
        FITS = {name: result.settings() for name, result in fitted().items()}


        def shop() -> SimulationContext:
            """A new busy hour, built from the fits."""
            app = (
                SimulationContext(sim_id="Shop", factor=0, random_seed=42, warmup="2 min")
                # One picker and three packers, as the shop has today
                .add_resource("pickers", current_cap=1, max_cap=4)
                .add_resource("packers", current_cap=3, max_cap=10)
                # Shipping boxes: 1,000 on the shelf at the start, and room for 2,000
                .add_container("stock", current_cap=2000, max_cap=2000, level=1000)
                # The fitted gaps between orders; each order starts with picking
                .add_arrival("orders", **FITS["orders"], spawn="pick_order")
                # A delivery of 1,000 boxes every 10 minutes
                .add_arrival("deliveries", dist="constant", value=600, spawn="restock")
                # The fitted picking and packing times
                .add_service("picking", **FITS["picking"])
                .add_service("packing", **FITS["packing"])
                # Waits, utilisation and the stock's level, published at the end
                .with_stats("typical", interval=3600)
            )

            @app.task(service_id="picking", resource_id="pickers", next="pack_order")
            def pick_order(task_id: int):
                return {"event_type": "order_picked"}

            @app.task(service_id="packing", resource_id="packers", next="ship_order")
            def pack_order(task_id: int):
                return {"event_type": "order_packed"}

            # Each parcel leaves in a box from the shelf; waits while the shelf is empty
            @app.task(get=Transfer(container="stock", amount=1))
            def ship_order(task_id: int):
                return {"event_type": "order_shipped"}

            @app.task(put=Transfer(container="stock", amount=1000))
            def restock(task_id: int):
                return {"event_type": "stock_delivered"}

            return app


        # The one context desflow explain complete_model.py reads
        app = shop()

        WAITS = ["tasks.pick_order.wait_mean", "tasks.pack_order.wait_mean"]
        DESIGNS = ["current", "second-picker", "fourth-packer"]


        def warmups() -> dict:
            """The mean waits of 40 replications of today's shop, after three candidate warm-ups."""
            return {
                warmup: replicate(shop, 40, seed=42, until="1 h", warmup=warmup, measures=WAITS)
                for warmup in (0, "2 min", "10 min")
            }


        EXPERIMENT = ExperimentSpec(
            experiment="complete-model",
            question="Which design keeps both mean waits of the busy hour under 1 second?",
            # The busy hour, with its 2-minute warm-up; 40 replications of each design
            model=shop,
            until="1 h",
            replications=40,
            seed=42,
            measures=[
                "tasks.pick_order.wait_mean",
                "tasks.pack_order.wait_mean",
                "resources.packers.utilization_avg",
                "tasks.ship_order.wait_mean",
            ],
            # Values made from the model's own runs to show the method, not shop records;
            # the real shop runs the current design
            observed=Observed(
                file=str(HERE / "complete_model_outputs.csv"),
                variant="current",
            ),
            # Every design runs with the same seeds, so they are compared seed by seed
            pairing="common",
            compare=[
                Compare(baseline="current", variant="second-picker"),
                Compare(baseline="current", variant="fourth-packer"),
            ],
            variants={
                "current": {},
                "second-picker": {"Shop.resources.pickers.current_cap": 2},
                "fourth-packer": {"Shop.resources.packers.current_cap": 4},
                # The recommended design, with orders 10% faster than the fitted rate of 1.50719
                "fourth-packer-busier": {
                    "Shop.resources.packers.current_cap": 4,
                    "Shop.arrival.orders.rate": 1.65791,
                },
            },
            checks=[
                # The recommended design: the upper end of each wait's interval is under 1 s
                Check(measure="tasks.pick_order.wait_mean", variant="fourth-packer", max=1),
                Check(measure="tasks.pack_order.wait_mean", variant="fourth-packer", max=1),
                # In each of the three designs, no order waits for a shipping box
                Check(measure="tasks.ship_order.wait_mean", variant="current", max=0),
                Check(measure="tasks.ship_order.wait_mean", variant="second-picker", max=0),
                Check(measure="tasks.ship_order.wait_mean", variant="fourth-packer", max=0),
                # With orders 10% faster, the fourth packer keeps both waits under 1 s
                Check(
                    measure="tasks.pick_order.wait_mean",
                    variant="fourth-packer-busier",
                    max=1,
                ),
                Check(
                    measure="tasks.pack_order.wait_mean",
                    variant="fourth-packer-busier",
                    max=1,
                ),
            ],
            assumptions=[
                "Orders arrive at random, at a steady rate, through the busy hour.",
                "One picker and three packers work the whole hour; nobody takes a break.",
                "Every order is one parcel in one shipping box.",
            ],
            inputs={
                "Shop.arrival.orders": "gaps between 300 orders observed in the shop, "
                "fitted by fit_column",
                "Shop.service.picking": "picking times of the same 300 orders, "
                "fitted by fit_column",
                "Shop.service.packing": "packing times of the same 300 orders, "
                "fitted by fit_column",
                "Shop.arrival.deliveries": "the supplier's schedule, a delivery every 10 "
                "minutes",
            },
            limits=[
                "One busy hour only; the rest of the day is not modelled.",
                "The observed values were made from the model's own runs, so comparing "
                "with them shows the method only.",
            ],
            output="results/complete-model",
        )


        def experiment(output=None):
            """Runs the designs; raises CheckFailed when a check fails, after writing every file."""
            return run_experiment(EXPERIMENT, output=output)


        def recommended(result) -> list:
            """The designs whose two mean waits both have an upper end under 1 second; the
            sensitivity variant is not a design."""
            upper: dict = {}
            for row in result.summary:
                if row["design"] in DESIGNS and row["statistic"] in WAITS:
                    high = row["mean"] + row["half_width"]
                    upper[row["design"]] = max(upper.get(row["design"], 0), high)
            return [design for design, high in upper.items() if high < 1]


        if __name__ == "__main__":
            for name, result in fitted().items():
                print(f"{name}:\n{result.text()}\n")
            for warmup, result in warmups().items():
                for row in result.summary:
                    print(
                        f"warm-up {warmup}: {row['measure']} {row['mean']:.3f} ± {row['half_width']:.3f}"
                    )
            print(f"recommended: {recommended(experiment())}")
        ```

        ```csv title="docs/snippets/tutorials/complete_model_outputs.csv"
        measure,value,unit,population,horizon
        tasks.pick_order.wait_mean,0.57,s,started instances,58 min
        tasks.pack_order.wait_mean,1.9,s,started instances,58 min
        resources.packers.utilization_avg,88.0,percent,time average,58 min
        ```

    === "Low-level"

        ```python title="docs/snippets/tutorials/complete_model_low_level.py"
        """The Complete Model tutorial, low-level: which shop design should be recommended?

        Fits the gaps between orders and the picking and packing times of 300 observed
        orders, builds the shop's busy hour from the fits, checks it against the queueing
        formulas worked by hand, compares three warm-ups, and runs the experiment that
        compares the designs, checks them and writes the report.
        """

        import csv
        import itertools
        import logging
        from pathlib import Path

        from desflow import (
            CapacityConfig,
            Check,
            Compare,
            ContainerConfig,
            DistributionConfig,
            DynamicContainer,
            DynamicRealtimeEnvironment,
            DynamicResource,
            ExperimentSpec,
            LowLevelModel,
            Observed,
            Sampler,
            SimParameter,
            fit_column,
            replicate,
            run_experiment,
        )

        # Replications and the experiment log only their warnings
        logging.getLogger("desflow").setLevel(logging.WARNING)

        HERE = Path(__file__).resolve().parent
        OBSERVED = HERE / "complete_model_observed.csv"


        def fitted() -> dict:
            """Each input fitted to its column of the observed orders."""
            with OBSERVED.open(newline="", encoding="utf-8") as handle:
                rows = list(csv.DictReader(handle))
            columns = {
                "orders": "gap_seconds",
                "picking": "picking_seconds",
                "packing": "packing_seconds",
            }
            # Every column is in seconds, and no time can be below 0
            return {
                name: fit_column([float(row[column]) for row in rows], unit="s", lower=0)
                for name, column in columns.items()
            }


        # The best fit of each input: dist and its parameters
        FITS = {name: result.settings() for name, result in fitted().items()}

        PARAMS = SimParameter(
            sim_id="Shop",
            arrival={
                # The fitted gaps between orders
                "orders": DistributionConfig(**FITS["orders"]),
                # A delivery of 1,000 boxes every 10 minutes
                "deliveries": DistributionConfig(dist="constant", value=600),
            },
            # The fitted picking and packing times
            service={
                "picking": DistributionConfig(**FITS["picking"]),
                "packing": DistributionConfig(**FITS["packing"]),
            },
            # One picker and three packers, as the shop has today
            resources={
                "pickers": CapacityConfig(current_cap=1, max_cap=4),
                "packers": CapacityConfig(current_cap=3, max_cap=10),
            },
            # Shipping boxes: 1,000 on the shelf at the start, and room for 2,000
            containers={"stock": ContainerConfig(current_cap=2000, max_cap=2000, level=1000)},
        )

        # Records and statistics start after the first 2 minutes
        WARMUP = 120.0

        # Each task's service, resource and the task after it; None where it has none
        TASKS = {
            "pick_order": ("picking", "pickers", "pack_order"),
            "pack_order": ("packing", "packers", "ship_order"),
            "ship_order": (None, None, None),
        }
        EVENTS = {
            "pick_order": "order_picked",
            "pack_order": "order_packed",
            "ship_order": "order_shipped",
        }


        def task(env, sampler, shop, name, key, task_id, counters):
            """Runs one task of an order, then the task after it, in the same process."""
            service, resource, following = TASKS[name]
            status = (
                {"path_id": f"Shop.service.{service}", "sim_id": "Shop", "service": service}
                if service
                else {}
            )

            def publish(value):
                env.publish_event(key, value, task=name, instance=task_id)

            if name == "pick_order":
                env.stats.flow_started("orders")  # the order enters the shop
            publish({**status, "status": "queued"})
            env.stats.task_queued(name, task_id)
            if resource is not None:
                with shop[resource].request() as request:
                    yield request
                    publish({**status, "status": "started"})
                    env.stats.task_started(name, task_id)
                    yield env.timeout(
                        sampler.sample(env.registry.get_config(status["path_id"]))
                    )
                    publish({"event_type": EVENTS[name]})
                    env.stats.task_finished(name, task_id)
            else:
                # Each parcel leaves in a box from the shelf; waits while the shelf is empty
                yield shop["stock"].get(1)
                publish({"status": "started"})
                env.stats.task_started(name, task_id)
                publish({"event_type": EVENTS[name]})
                env.stats.task_finished(name, task_id)
            if following is None:
                env.stats.flow_finished("orders")  # the order leaves the shop
                return
            instance = next(counters[following])
            yield from task(env, sampler, shop, following, key, instance, counters)


        def restock(env, shop, key, task_id):
            """One delivery: 1,000 boxes onto the shelf, waiting while there is no room."""
            env.stats.flow_started("deliveries")
            yield shop["stock"].put(1000)
            env.publish_event(
                key, {"event_type": "stock_delivered"}, task="restock", instance=task_id
            )
            env.stats.task_finished("restock", task_id)
            env.stats.flow_finished("deliveries")


        def order_generator(env, sampler, shop, counters):
            """Starts picking for every order, keyed orders-1, orders-2 and so on."""
            gap = env.registry.get_config("Shop.arrival.orders")
            for number in itertools.count(1):
                yield env.timeout(sampler.sample(gap))
                instance = next(counters["pick_order"])
                env.process(
                    task(
                        env, sampler, shop, "pick_order", f"orders-{number}", instance, counters
                    )
                )


        def delivery_generator(env, sampler, shop):
            gap = env.registry.get_config("Shop.arrival.deliveries")
            for number in itertools.count(1):
                yield env.timeout(sampler.sample(gap))
                env.process(restock(env, shop, f"deliveries-{number}", number - 1))


        def model(env, sampler):
            """The busy hour in a given environment: the runner sets the statistics."""
            env.registry.register_sim_parameter(PARAMS)
            shop = {
                "pickers": DynamicResource(env, "Shop", "pickers"),
                "packers": DynamicResource(env, "Shop", "packers"),
                "stock": DynamicContainer(env, "Shop", "stock"),
            }
            # One counter per task, shared by the arrivals and the next task
            counters = {name: itertools.count() for name in TASKS}
            env.process(order_generator(env, sampler, shop, counters))
            env.process(delivery_generator(env, sampler, shop))


        def run(egress=(), until=3600):
            """One busy hour from the seed 42, its records sent to `egress`."""
            env = DynamicRealtimeEnvironment(factor=0.0)
            # Waits, utilisation and the stock's level, published at the end
            env.setup_stats("Shop", "typical", interval=3600)
            env.setup_egress(list(egress), warmup=WARMUP)
            model(env, Sampler(seed=42))
            try:
                env.run(until=until)
            finally:
                env.teardown()
            return env


        SHOP = LowLevelModel(model, sim_id="Shop")
        WAITS = ["tasks.pick_order.wait_mean", "tasks.pack_order.wait_mean"]
        DESIGNS = ["current", "second-picker", "fourth-packer"]


        def warmups() -> dict:
            """The mean waits of 40 replications of today's shop, after three candidate warm-ups."""
            return {
                warmup: replicate(SHOP, 40, seed=42, until=3600, warmup=warmup, measures=WAITS)
                for warmup in (0, WARMUP, 600)
            }


        EXPERIMENT = ExperimentSpec(
            experiment="complete-model",
            question="Which design keeps both mean waits of the busy hour under 1 second?",
            # The busy hour as a LowLevelModel, and its 2-minute warm-up
            model=SHOP,
            warmup=WARMUP,
            until=3600,
            replications=40,
            seed=42,
            measures=[
                "tasks.pick_order.wait_mean",
                "tasks.pack_order.wait_mean",
                "resources.packers.utilization_avg",
                "tasks.ship_order.wait_mean",
            ],
            # Values made from the model's own runs to show the method, not shop records;
            # the real shop runs the current design
            observed=Observed(
                file=str(HERE / "complete_model_outputs.csv"),
                variant="current",
            ),
            # Every design runs with the same seeds, so they are compared seed by seed
            pairing="common",
            compare=[
                Compare(baseline="current", variant="second-picker"),
                Compare(baseline="current", variant="fourth-packer"),
            ],
            variants={
                "current": {},
                "second-picker": {"Shop.resources.pickers.current_cap": 2},
                "fourth-packer": {"Shop.resources.packers.current_cap": 4},
                # The recommended design, with orders 10% faster than the fitted rate of 1.50719
                "fourth-packer-busier": {
                    "Shop.resources.packers.current_cap": 4,
                    "Shop.arrival.orders.rate": 1.65791,
                },
            },
            checks=[
                # The recommended design: the upper end of each wait's interval is under 1 s
                Check(measure="tasks.pick_order.wait_mean", variant="fourth-packer", max=1),
                Check(measure="tasks.pack_order.wait_mean", variant="fourth-packer", max=1),
                # In each of the three designs, no order waits for a shipping box
                Check(measure="tasks.ship_order.wait_mean", variant="current", max=0),
                Check(measure="tasks.ship_order.wait_mean", variant="second-picker", max=0),
                Check(measure="tasks.ship_order.wait_mean", variant="fourth-packer", max=0),
                # With orders 10% faster, the fourth packer keeps both waits under 1 s
                Check(
                    measure="tasks.pick_order.wait_mean",
                    variant="fourth-packer-busier",
                    max=1,
                ),
                Check(
                    measure="tasks.pack_order.wait_mean",
                    variant="fourth-packer-busier",
                    max=1,
                ),
            ],
            assumptions=[
                "Orders arrive at random, at a steady rate, through the busy hour.",
                "One picker and three packers work the whole hour; nobody takes a break.",
                "Every order is one parcel in one shipping box.",
            ],
            inputs={
                "Shop.arrival.orders": "gaps between 300 orders observed in the shop, "
                "fitted by fit_column",
                "Shop.service.picking": "picking times of the same 300 orders, "
                "fitted by fit_column",
                "Shop.service.packing": "packing times of the same 300 orders, "
                "fitted by fit_column",
                "Shop.arrival.deliveries": "the supplier's schedule, a delivery every 10 "
                "minutes",
            },
            limits=[
                "One busy hour only; the rest of the day is not modelled.",
                "The observed values were made from the model's own runs, so comparing "
                "with them shows the method only.",
            ],
            output="results/complete-model",
        )


        def experiment(output=None):
            """Runs the designs; raises CheckFailed when a check fails, after writing every file."""
            return run_experiment(EXPERIMENT, output=output)


        def recommended(result) -> list:
            """The designs whose two mean waits both have an upper end under 1 second; the
            sensitivity variant is not a design."""
            upper: dict = {}
            for row in result.summary:
                if row["design"] in DESIGNS and row["statistic"] in WAITS:
                    high = row["mean"] + row["half_width"]
                    upper[row["design"]] = max(upper.get(row["design"], 0), high)
            return [design for design, high in upper.items() if high < 1]


        if __name__ == "__main__":
            for warmup, result in warmups().items():
                for row in result.summary:
                    print(
                        f"warm-up {warmup} s: {row['measure']} {row['mean']:.3f} ± {row['half_width']:.3f}"
                    )
            print(f"recommended: {recommended(experiment())}")
        ```

        ```csv title="docs/snippets/tutorials/complete_model_outputs.csv"
        measure,value,unit,population,horizon
        tasks.pick_order.wait_mean,0.57,s,started instances,58 min
        tasks.pack_order.wait_mean,1.9,s,started instances,58 min
        resources.packers.utilization_avg,88.0,percent,time average,58 min
        ```
