# Complete Model

Each page so far answered one small question. This one does a whole study from start to end, with the same tools. The shop can hire one more person, and the study finds whether that should be a second picker or a fourth packer.

Today one picker and three packers work in the busy hour. Before you simulate anything, write down how you will decide:

> Recommend the design in which orders wait less than 1 second for the picker, and less than 1 second for a packer. The whole 95% range of each wait has to be below 1 second.

A rule written before the runs cannot be fitted to their results. The model has a stock of boxes and more than one task, so read [Stock](../shop-logic/stock.md) and [A Flow of Tasks](../shop-logic/flow-of-tasks.md) first. The study then has six steps:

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

    ```python title="docs/snippets/full/complete-model/find_the_warmup.py:question"
    from complete_model import shop

    from desflow.analysis import find_warmup

    MEASURES = ["tasks.pick_order.wait_mean", "tasks.pack_order.wait_mean"]
    found = find_warmup(shop, MEASURES, seed=42, until="1 h")
    print(found.text())
    ```

=== "Low-level"

    ```python title="docs/snippets/full/complete-model/find_the_warmup_low_level.py:question"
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

The rule also sets the number of runs. It compares a range with 1 second, so the range must be narrow enough to lie on one side. With 40 runs it is at most ± 0.11 seconds, and none of the three designs comes nearer to 1 second than 0.4. That is enough. If a range did include 1 second, you would add runs.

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

The decision rule goes in as checks. Another three make sure that no order waits for a box, because then the shelf would limit the shop and not the workers:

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

The rate of 1.5 orders a second comes from only 300 orders, so the true one could be about 10% higher. To see whether the answer still holds then, add the recommended design with 10% more orders, and the same rule as a check:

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

But the run also shows something new: **orders begin to wait for shipping boxes.** The deliveries bring 1.67 boxes a second and the orders use 1.66, so in some hours the shelf runs empty. If the shop expects to grow, it needs larger deliveries as well as the packer. The question was not about boxes. A model of the whole path of an order also shows limits like this one.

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

`results/complete-model/report.md` now holds the whole study, so that others can check and repeat it:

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

        ```text title="docs/snippets/tutorials/complete_model_observed.csv"
        order,gap_seconds,picking_seconds,packing_seconds
        1,0.715,0.63,1.27
        2,0.206,0.28,2.47
        3,3.584,0.35,1.65
        4,0.244,0.41,1.69
        5,0.077,0.65,1.04
        6,1.200,0.81,1.55
        7,0.332,0.26,1.65
        8,0.368,0.39,2.55
        9,0.020,0.40,1.04
        10,0.509,0.79,1.04
        11,0.694,0.29,1.82
        12,0.154,0.34,2.40
        13,1.118,0.23,1.50
        14,0.139,0.37,1.65
        15,0.524,0.65,1.84
        16,0.086,0.42,1.58
        17,0.615,0.19,1.49
        18,0.308,0.41,1.30
        19,0.459,0.86,1.79
        20,1.766,0.47,2.20
        21,0.743,0.55,2.24
        22,0.599,0.31,1.01
        23,1.893,0.56,2.24
        24,1.354,0.26,2.18
        25,0.777,0.63,2.30
        26,0.219,0.15,1.94
        27,0.956,0.51,2.15
        28,0.105,0.34,1.75
        29,5.615,0.22,1.21
        30,0.157,0.32,1.46
        31,1.652,0.67,2.09
        32,1.268,0.40,2.28
        33,0.213,0.73,1.74
        34,1.201,0.20,1.59
        35,0.032,0.59,1.14
        36,0.904,0.15,1.09
        37,0.798,0.77,2.30
        38,0.039,0.20,2.14
        39,0.736,0.67,3.43
        40,2.504,0.54,1.32
        41,0.534,0.83,2.31
        42,0.377,0.66,2.46
        43,0.404,0.37,1.59
        44,0.778,0.71,1.20
        45,0.353,0.27,2.36
        46,0.179,0.60,1.53
        47,0.684,0.36,1.53
        48,0.961,0.14,0.66
        49,0.540,0.47,1.51
        50,1.494,0.59,1.85
        51,0.099,0.30,1.72
        52,0.230,0.55,0.62
        53,0.083,0.50,2.95
        54,0.018,0.23,1.57
        55,0.412,0.60,1.26
        56,0.582,0.35,1.02
        57,1.399,0.68,1.06
        58,0.468,0.28,1.71
        59,0.144,0.44,1.93
        60,0.005,0.42,3.69
        61,0.179,0.56,1.70
        62,0.346,0.34,1.59
        63,0.829,0.29,1.78
        64,0.185,0.51,2.15
        65,0.530,0.31,1.41
        66,0.212,0.45,3.19
        67,1.698,0.28,2.02
        68,3.779,0.42,2.70
        69,0.115,0.21,1.46
        70,0.503,0.28,1.56
        71,0.717,0.79,1.67
        72,0.092,0.49,1.91
        73,0.048,0.42,2.10
        74,0.914,1.06,2.35
        75,1.352,0.35,1.10
        76,0.500,0.32,1.28
        77,0.426,0.37,2.26
        78,0.342,0.95,1.43
        79,0.451,0.78,1.85
        80,1.509,0.43,0.99
        81,0.365,0.59,0.96
        82,0.851,0.47,2.66
        83,0.049,0.36,2.05
        84,1.580,0.44,1.40
        85,0.172,0.25,2.52
        86,0.945,0.16,1.66
        87,0.210,0.56,1.82
        88,0.076,0.48,1.31
        89,0.395,0.29,2.84
        90,0.493,0.53,1.02
        91,0.021,0.50,1.15
        92,0.161,0.39,1.59
        93,0.160,0.75,1.40
        94,0.457,0.26,1.24
        95,1.074,0.45,2.28
        96,0.249,0.47,1.29
        97,0.737,0.34,2.01
        98,1.318,0.10,1.59
        99,0.418,0.42,1.51
        100,0.110,1.08,1.42
        101,2.388,0.22,1.76
        102,1.619,0.70,1.61
        103,0.435,0.57,1.25
        104,0.642,0.47,1.28
        105,0.102,0.29,1.96
        106,0.981,0.19,2.32
        107,0.148,0.38,2.62
        108,0.197,0.47,1.31
        109,0.588,0.22,1.79
        110,2.513,0.55,1.43
        111,0.166,0.84,2.13
        112,0.248,0.27,1.72
        113,0.085,0.79,2.32
        114,0.236,0.30,2.04
        115,0.158,0.56,1.74
        116,0.240,0.20,1.78
        117,0.678,0.96,1.79
        118,1.876,0.66,1.92
        119,0.403,0.66,1.62
        120,1.576,0.60,2.00
        121,0.526,0.71,1.22
        122,0.312,0.22,1.89
        123,0.050,0.73,1.54
        124,0.211,0.30,1.89
        125,0.380,0.17,1.36
        126,0.501,0.76,1.96
        127,0.808,0.47,0.95
        128,0.502,0.47,0.89
        129,1.770,0.64,1.28
        130,1.304,0.65,0.81
        131,0.908,0.45,2.24
        132,2.977,0.38,2.11
        133,0.885,0.68,3.21
        134,0.827,0.45,2.59
        135,0.382,0.50,1.57
        136,0.679,0.58,2.78
        137,0.079,0.42,1.47
        138,1.312,0.13,2.48
        139,0.070,0.39,1.71
        140,0.057,0.58,2.53
        141,0.755,0.65,0.86
        142,0.615,0.28,0.54
        143,0.275,0.25,1.16
        144,0.751,0.22,1.83
        145,1.163,0.04,1.46
        146,0.109,0.35,1.85
        147,1.540,0.17,2.15
        148,0.720,0.31,2.18
        149,0.471,0.50,0.94
        150,0.808,0.25,2.43
        151,0.722,0.97,1.37
        152,1.690,0.48,1.03
        153,0.605,0.41,2.05
        154,0.243,0.18,1.48
        155,0.073,1.08,1.41
        156,1.343,0.41,1.48
        157,0.280,0.44,1.77
        158,1.061,0.36,1.56
        159,1.557,0.59,3.08
        160,0.186,0.90,1.94
        161,0.808,0.35,2.27
        162,0.295,0.26,2.75
        163,0.485,0.35,1.43
        164,1.145,0.95,1.98
        165,0.137,0.35,3.56
        166,1.322,0.13,1.13
        167,0.295,0.65,1.06
        168,0.514,0.32,2.21
        169,0.280,0.57,1.19
        170,0.599,0.51,1.22
        171,0.307,0.42,2.15
        172,1.301,0.27,1.64
        173,0.020,0.14,1.87
        174,0.270,0.30,1.63
        175,0.664,0.45,1.06
        176,0.481,0.22,1.35
        177,1.125,0.33,2.57
        178,0.309,0.17,1.81
        179,0.276,0.67,1.91
        180,1.202,0.36,2.18
        181,0.012,0.45,2.80
        182,0.321,0.11,1.67
        183,0.586,0.94,1.16
        184,0.578,0.72,2.02
        185,0.435,0.33,2.28
        186,1.395,0.61,2.47
        187,0.588,0.31,1.71
        188,1.667,0.25,1.68
        189,0.028,0.24,0.95
        190,0.152,0.22,2.57
        191,0.700,0.47,1.56
        192,2.448,0.26,1.18
        193,0.168,0.62,2.09
        194,0.128,0.22,0.68
        195,0.196,0.52,2.22
        196,0.810,0.35,1.46
        197,0.603,0.27,1.22
        198,0.924,0.14,2.24
        199,0.693,0.31,0.82
        200,1.670,0.02,2.77
        201,0.570,0.31,2.24
        202,0.203,0.30,1.54
        203,0.852,0.09,1.97
        204,0.269,0.22,1.56
        205,0.128,0.85,1.13
        206,1.326,0.30,1.41
        207,0.338,0.21,2.72
        208,0.401,0.41,2.45
        209,0.430,0.65,2.22
        210,0.252,0.33,3.27
        211,0.085,0.26,1.67
        212,0.279,0.29,1.54
        213,1.623,0.66,1.92
        214,0.329,0.62,0.62
        215,0.157,0.75,2.03
        216,1.340,0.47,1.64
        217,0.077,0.21,2.41
        218,0.036,0.47,2.75
        219,0.149,0.55,1.09
        220,1.350,0.38,0.66
        221,0.825,0.31,2.58
        222,0.074,0.65,1.79
        223,0.148,0.72,1.88
        224,0.167,0.19,1.88
        225,0.752,0.21,2.20
        226,1.133,0.73,2.39
        227,1.485,0.29,2.29
        228,0.439,0.45,1.50
        229,0.611,0.44,2.32
        230,0.544,0.30,2.91
        231,0.303,0.45,1.44
        232,0.517,0.26,1.79
        233,0.621,0.46,3.49
        234,0.017,0.23,1.44
        235,0.115,0.64,2.10
        236,0.667,0.27,1.29
        237,0.041,0.40,2.16
        238,0.929,0.34,0.60
        239,0.310,0.36,1.61
        240,0.790,0.36,2.30
        241,0.326,0.35,1.20
        242,0.102,0.28,0.85
        243,1.624,0.16,1.61
        244,0.403,0.39,1.57
        245,0.332,0.20,1.92
        246,0.028,0.42,2.49
        247,0.618,0.93,2.67
        248,1.248,0.21,0.83
        249,0.240,0.76,1.22
        250,0.551,0.28,1.19
        251,0.015,0.07,1.58
        252,0.122,0.63,1.35
        253,0.027,0.43,1.78
        254,0.405,0.54,0.84
        255,0.702,0.19,1.08
        256,0.598,0.32,1.68
        257,0.035,0.40,1.50
        258,0.060,0.24,0.84
        259,2.350,0.28,1.28
        260,0.120,0.39,1.72
        261,0.056,0.29,1.64
        262,2.783,0.67,1.97
        263,0.930,0.35,1.49
        264,1.138,0.46,1.18
        265,0.006,0.45,1.71
        266,0.066,0.51,2.07
        267,2.230,0.54,1.86
        268,1.251,0.47,1.12
        269,0.036,0.36,1.56
        270,1.702,0.20,2.17
        271,1.081,0.39,1.77
        272,0.163,0.55,1.16
        273,0.163,0.71,1.59
        274,0.423,0.41,1.80
        275,0.178,0.32,2.14
        276,1.573,0.63,1.41
        277,0.346,0.33,2.13
        278,0.074,0.43,1.44
        279,0.633,0.85,1.85
        280,0.402,1.86,0.57
        281,0.818,0.33,3.35
        282,0.816,0.59,2.08
        283,0.369,0.28,2.44
        284,0.201,0.42,1.28
        285,0.016,0.78,1.36
        286,0.062,0.23,0.83
        287,0.995,0.46,2.28
        288,0.316,0.47,1.83
        289,1.489,0.51,1.17
        290,0.246,0.18,1.17
        291,1.797,0.46,1.20
        292,0.016,0.37,1.38
        293,0.185,0.75,0.97
        294,0.332,0.27,1.69
        295,0.912,0.49,1.75
        296,0.409,0.34,2.22
        297,1.062,1.05,1.41
        298,1.057,0.42,1.17
        299,0.847,0.59,2.70
        300,1.361,0.21,0.80
        ```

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

        ```text title="docs/snippets/tutorials/complete_model_observed.csv"
        order,gap_seconds,picking_seconds,packing_seconds
        1,0.715,0.63,1.27
        2,0.206,0.28,2.47
        3,3.584,0.35,1.65
        4,0.244,0.41,1.69
        5,0.077,0.65,1.04
        6,1.200,0.81,1.55
        7,0.332,0.26,1.65
        8,0.368,0.39,2.55
        9,0.020,0.40,1.04
        10,0.509,0.79,1.04
        11,0.694,0.29,1.82
        12,0.154,0.34,2.40
        13,1.118,0.23,1.50
        14,0.139,0.37,1.65
        15,0.524,0.65,1.84
        16,0.086,0.42,1.58
        17,0.615,0.19,1.49
        18,0.308,0.41,1.30
        19,0.459,0.86,1.79
        20,1.766,0.47,2.20
        21,0.743,0.55,2.24
        22,0.599,0.31,1.01
        23,1.893,0.56,2.24
        24,1.354,0.26,2.18
        25,0.777,0.63,2.30
        26,0.219,0.15,1.94
        27,0.956,0.51,2.15
        28,0.105,0.34,1.75
        29,5.615,0.22,1.21
        30,0.157,0.32,1.46
        31,1.652,0.67,2.09
        32,1.268,0.40,2.28
        33,0.213,0.73,1.74
        34,1.201,0.20,1.59
        35,0.032,0.59,1.14
        36,0.904,0.15,1.09
        37,0.798,0.77,2.30
        38,0.039,0.20,2.14
        39,0.736,0.67,3.43
        40,2.504,0.54,1.32
        41,0.534,0.83,2.31
        42,0.377,0.66,2.46
        43,0.404,0.37,1.59
        44,0.778,0.71,1.20
        45,0.353,0.27,2.36
        46,0.179,0.60,1.53
        47,0.684,0.36,1.53
        48,0.961,0.14,0.66
        49,0.540,0.47,1.51
        50,1.494,0.59,1.85
        51,0.099,0.30,1.72
        52,0.230,0.55,0.62
        53,0.083,0.50,2.95
        54,0.018,0.23,1.57
        55,0.412,0.60,1.26
        56,0.582,0.35,1.02
        57,1.399,0.68,1.06
        58,0.468,0.28,1.71
        59,0.144,0.44,1.93
        60,0.005,0.42,3.69
        61,0.179,0.56,1.70
        62,0.346,0.34,1.59
        63,0.829,0.29,1.78
        64,0.185,0.51,2.15
        65,0.530,0.31,1.41
        66,0.212,0.45,3.19
        67,1.698,0.28,2.02
        68,3.779,0.42,2.70
        69,0.115,0.21,1.46
        70,0.503,0.28,1.56
        71,0.717,0.79,1.67
        72,0.092,0.49,1.91
        73,0.048,0.42,2.10
        74,0.914,1.06,2.35
        75,1.352,0.35,1.10
        76,0.500,0.32,1.28
        77,0.426,0.37,2.26
        78,0.342,0.95,1.43
        79,0.451,0.78,1.85
        80,1.509,0.43,0.99
        81,0.365,0.59,0.96
        82,0.851,0.47,2.66
        83,0.049,0.36,2.05
        84,1.580,0.44,1.40
        85,0.172,0.25,2.52
        86,0.945,0.16,1.66
        87,0.210,0.56,1.82
        88,0.076,0.48,1.31
        89,0.395,0.29,2.84
        90,0.493,0.53,1.02
        91,0.021,0.50,1.15
        92,0.161,0.39,1.59
        93,0.160,0.75,1.40
        94,0.457,0.26,1.24
        95,1.074,0.45,2.28
        96,0.249,0.47,1.29
        97,0.737,0.34,2.01
        98,1.318,0.10,1.59
        99,0.418,0.42,1.51
        100,0.110,1.08,1.42
        101,2.388,0.22,1.76
        102,1.619,0.70,1.61
        103,0.435,0.57,1.25
        104,0.642,0.47,1.28
        105,0.102,0.29,1.96
        106,0.981,0.19,2.32
        107,0.148,0.38,2.62
        108,0.197,0.47,1.31
        109,0.588,0.22,1.79
        110,2.513,0.55,1.43
        111,0.166,0.84,2.13
        112,0.248,0.27,1.72
        113,0.085,0.79,2.32
        114,0.236,0.30,2.04
        115,0.158,0.56,1.74
        116,0.240,0.20,1.78
        117,0.678,0.96,1.79
        118,1.876,0.66,1.92
        119,0.403,0.66,1.62
        120,1.576,0.60,2.00
        121,0.526,0.71,1.22
        122,0.312,0.22,1.89
        123,0.050,0.73,1.54
        124,0.211,0.30,1.89
        125,0.380,0.17,1.36
        126,0.501,0.76,1.96
        127,0.808,0.47,0.95
        128,0.502,0.47,0.89
        129,1.770,0.64,1.28
        130,1.304,0.65,0.81
        131,0.908,0.45,2.24
        132,2.977,0.38,2.11
        133,0.885,0.68,3.21
        134,0.827,0.45,2.59
        135,0.382,0.50,1.57
        136,0.679,0.58,2.78
        137,0.079,0.42,1.47
        138,1.312,0.13,2.48
        139,0.070,0.39,1.71
        140,0.057,0.58,2.53
        141,0.755,0.65,0.86
        142,0.615,0.28,0.54
        143,0.275,0.25,1.16
        144,0.751,0.22,1.83
        145,1.163,0.04,1.46
        146,0.109,0.35,1.85
        147,1.540,0.17,2.15
        148,0.720,0.31,2.18
        149,0.471,0.50,0.94
        150,0.808,0.25,2.43
        151,0.722,0.97,1.37
        152,1.690,0.48,1.03
        153,0.605,0.41,2.05
        154,0.243,0.18,1.48
        155,0.073,1.08,1.41
        156,1.343,0.41,1.48
        157,0.280,0.44,1.77
        158,1.061,0.36,1.56
        159,1.557,0.59,3.08
        160,0.186,0.90,1.94
        161,0.808,0.35,2.27
        162,0.295,0.26,2.75
        163,0.485,0.35,1.43
        164,1.145,0.95,1.98
        165,0.137,0.35,3.56
        166,1.322,0.13,1.13
        167,0.295,0.65,1.06
        168,0.514,0.32,2.21
        169,0.280,0.57,1.19
        170,0.599,0.51,1.22
        171,0.307,0.42,2.15
        172,1.301,0.27,1.64
        173,0.020,0.14,1.87
        174,0.270,0.30,1.63
        175,0.664,0.45,1.06
        176,0.481,0.22,1.35
        177,1.125,0.33,2.57
        178,0.309,0.17,1.81
        179,0.276,0.67,1.91
        180,1.202,0.36,2.18
        181,0.012,0.45,2.80
        182,0.321,0.11,1.67
        183,0.586,0.94,1.16
        184,0.578,0.72,2.02
        185,0.435,0.33,2.28
        186,1.395,0.61,2.47
        187,0.588,0.31,1.71
        188,1.667,0.25,1.68
        189,0.028,0.24,0.95
        190,0.152,0.22,2.57
        191,0.700,0.47,1.56
        192,2.448,0.26,1.18
        193,0.168,0.62,2.09
        194,0.128,0.22,0.68
        195,0.196,0.52,2.22
        196,0.810,0.35,1.46
        197,0.603,0.27,1.22
        198,0.924,0.14,2.24
        199,0.693,0.31,0.82
        200,1.670,0.02,2.77
        201,0.570,0.31,2.24
        202,0.203,0.30,1.54
        203,0.852,0.09,1.97
        204,0.269,0.22,1.56
        205,0.128,0.85,1.13
        206,1.326,0.30,1.41
        207,0.338,0.21,2.72
        208,0.401,0.41,2.45
        209,0.430,0.65,2.22
        210,0.252,0.33,3.27
        211,0.085,0.26,1.67
        212,0.279,0.29,1.54
        213,1.623,0.66,1.92
        214,0.329,0.62,0.62
        215,0.157,0.75,2.03
        216,1.340,0.47,1.64
        217,0.077,0.21,2.41
        218,0.036,0.47,2.75
        219,0.149,0.55,1.09
        220,1.350,0.38,0.66
        221,0.825,0.31,2.58
        222,0.074,0.65,1.79
        223,0.148,0.72,1.88
        224,0.167,0.19,1.88
        225,0.752,0.21,2.20
        226,1.133,0.73,2.39
        227,1.485,0.29,2.29
        228,0.439,0.45,1.50
        229,0.611,0.44,2.32
        230,0.544,0.30,2.91
        231,0.303,0.45,1.44
        232,0.517,0.26,1.79
        233,0.621,0.46,3.49
        234,0.017,0.23,1.44
        235,0.115,0.64,2.10
        236,0.667,0.27,1.29
        237,0.041,0.40,2.16
        238,0.929,0.34,0.60
        239,0.310,0.36,1.61
        240,0.790,0.36,2.30
        241,0.326,0.35,1.20
        242,0.102,0.28,0.85
        243,1.624,0.16,1.61
        244,0.403,0.39,1.57
        245,0.332,0.20,1.92
        246,0.028,0.42,2.49
        247,0.618,0.93,2.67
        248,1.248,0.21,0.83
        249,0.240,0.76,1.22
        250,0.551,0.28,1.19
        251,0.015,0.07,1.58
        252,0.122,0.63,1.35
        253,0.027,0.43,1.78
        254,0.405,0.54,0.84
        255,0.702,0.19,1.08
        256,0.598,0.32,1.68
        257,0.035,0.40,1.50
        258,0.060,0.24,0.84
        259,2.350,0.28,1.28
        260,0.120,0.39,1.72
        261,0.056,0.29,1.64
        262,2.783,0.67,1.97
        263,0.930,0.35,1.49
        264,1.138,0.46,1.18
        265,0.006,0.45,1.71
        266,0.066,0.51,2.07
        267,2.230,0.54,1.86
        268,1.251,0.47,1.12
        269,0.036,0.36,1.56
        270,1.702,0.20,2.17
        271,1.081,0.39,1.77
        272,0.163,0.55,1.16
        273,0.163,0.71,1.59
        274,0.423,0.41,1.80
        275,0.178,0.32,2.14
        276,1.573,0.63,1.41
        277,0.346,0.33,2.13
        278,0.074,0.43,1.44
        279,0.633,0.85,1.85
        280,0.402,1.86,0.57
        281,0.818,0.33,3.35
        282,0.816,0.59,2.08
        283,0.369,0.28,2.44
        284,0.201,0.42,1.28
        285,0.016,0.78,1.36
        286,0.062,0.23,0.83
        287,0.995,0.46,2.28
        288,0.316,0.47,1.83
        289,1.489,0.51,1.17
        290,0.246,0.18,1.17
        291,1.797,0.46,1.20
        292,0.016,0.37,1.38
        293,0.185,0.75,0.97
        294,0.332,0.27,1.69
        295,0.912,0.49,1.75
        296,0.409,0.34,2.22
        297,1.062,1.05,1.41
        298,1.057,0.42,1.17
        299,0.847,0.59,2.70
        300,1.361,0.21,0.80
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

        ```text title="docs/snippets/tutorials/complete_model_observed.csv"
        order,gap_seconds,picking_seconds,packing_seconds
        1,0.715,0.63,1.27
        2,0.206,0.28,2.47
        3,3.584,0.35,1.65
        4,0.244,0.41,1.69
        5,0.077,0.65,1.04
        6,1.200,0.81,1.55
        7,0.332,0.26,1.65
        8,0.368,0.39,2.55
        9,0.020,0.40,1.04
        10,0.509,0.79,1.04
        11,0.694,0.29,1.82
        12,0.154,0.34,2.40
        13,1.118,0.23,1.50
        14,0.139,0.37,1.65
        15,0.524,0.65,1.84
        16,0.086,0.42,1.58
        17,0.615,0.19,1.49
        18,0.308,0.41,1.30
        19,0.459,0.86,1.79
        20,1.766,0.47,2.20
        21,0.743,0.55,2.24
        22,0.599,0.31,1.01
        23,1.893,0.56,2.24
        24,1.354,0.26,2.18
        25,0.777,0.63,2.30
        26,0.219,0.15,1.94
        27,0.956,0.51,2.15
        28,0.105,0.34,1.75
        29,5.615,0.22,1.21
        30,0.157,0.32,1.46
        31,1.652,0.67,2.09
        32,1.268,0.40,2.28
        33,0.213,0.73,1.74
        34,1.201,0.20,1.59
        35,0.032,0.59,1.14
        36,0.904,0.15,1.09
        37,0.798,0.77,2.30
        38,0.039,0.20,2.14
        39,0.736,0.67,3.43
        40,2.504,0.54,1.32
        41,0.534,0.83,2.31
        42,0.377,0.66,2.46
        43,0.404,0.37,1.59
        44,0.778,0.71,1.20
        45,0.353,0.27,2.36
        46,0.179,0.60,1.53
        47,0.684,0.36,1.53
        48,0.961,0.14,0.66
        49,0.540,0.47,1.51
        50,1.494,0.59,1.85
        51,0.099,0.30,1.72
        52,0.230,0.55,0.62
        53,0.083,0.50,2.95
        54,0.018,0.23,1.57
        55,0.412,0.60,1.26
        56,0.582,0.35,1.02
        57,1.399,0.68,1.06
        58,0.468,0.28,1.71
        59,0.144,0.44,1.93
        60,0.005,0.42,3.69
        61,0.179,0.56,1.70
        62,0.346,0.34,1.59
        63,0.829,0.29,1.78
        64,0.185,0.51,2.15
        65,0.530,0.31,1.41
        66,0.212,0.45,3.19
        67,1.698,0.28,2.02
        68,3.779,0.42,2.70
        69,0.115,0.21,1.46
        70,0.503,0.28,1.56
        71,0.717,0.79,1.67
        72,0.092,0.49,1.91
        73,0.048,0.42,2.10
        74,0.914,1.06,2.35
        75,1.352,0.35,1.10
        76,0.500,0.32,1.28
        77,0.426,0.37,2.26
        78,0.342,0.95,1.43
        79,0.451,0.78,1.85
        80,1.509,0.43,0.99
        81,0.365,0.59,0.96
        82,0.851,0.47,2.66
        83,0.049,0.36,2.05
        84,1.580,0.44,1.40
        85,0.172,0.25,2.52
        86,0.945,0.16,1.66
        87,0.210,0.56,1.82
        88,0.076,0.48,1.31
        89,0.395,0.29,2.84
        90,0.493,0.53,1.02
        91,0.021,0.50,1.15
        92,0.161,0.39,1.59
        93,0.160,0.75,1.40
        94,0.457,0.26,1.24
        95,1.074,0.45,2.28
        96,0.249,0.47,1.29
        97,0.737,0.34,2.01
        98,1.318,0.10,1.59
        99,0.418,0.42,1.51
        100,0.110,1.08,1.42
        101,2.388,0.22,1.76
        102,1.619,0.70,1.61
        103,0.435,0.57,1.25
        104,0.642,0.47,1.28
        105,0.102,0.29,1.96
        106,0.981,0.19,2.32
        107,0.148,0.38,2.62
        108,0.197,0.47,1.31
        109,0.588,0.22,1.79
        110,2.513,0.55,1.43
        111,0.166,0.84,2.13
        112,0.248,0.27,1.72
        113,0.085,0.79,2.32
        114,0.236,0.30,2.04
        115,0.158,0.56,1.74
        116,0.240,0.20,1.78
        117,0.678,0.96,1.79
        118,1.876,0.66,1.92
        119,0.403,0.66,1.62
        120,1.576,0.60,2.00
        121,0.526,0.71,1.22
        122,0.312,0.22,1.89
        123,0.050,0.73,1.54
        124,0.211,0.30,1.89
        125,0.380,0.17,1.36
        126,0.501,0.76,1.96
        127,0.808,0.47,0.95
        128,0.502,0.47,0.89
        129,1.770,0.64,1.28
        130,1.304,0.65,0.81
        131,0.908,0.45,2.24
        132,2.977,0.38,2.11
        133,0.885,0.68,3.21
        134,0.827,0.45,2.59
        135,0.382,0.50,1.57
        136,0.679,0.58,2.78
        137,0.079,0.42,1.47
        138,1.312,0.13,2.48
        139,0.070,0.39,1.71
        140,0.057,0.58,2.53
        141,0.755,0.65,0.86
        142,0.615,0.28,0.54
        143,0.275,0.25,1.16
        144,0.751,0.22,1.83
        145,1.163,0.04,1.46
        146,0.109,0.35,1.85
        147,1.540,0.17,2.15
        148,0.720,0.31,2.18
        149,0.471,0.50,0.94
        150,0.808,0.25,2.43
        151,0.722,0.97,1.37
        152,1.690,0.48,1.03
        153,0.605,0.41,2.05
        154,0.243,0.18,1.48
        155,0.073,1.08,1.41
        156,1.343,0.41,1.48
        157,0.280,0.44,1.77
        158,1.061,0.36,1.56
        159,1.557,0.59,3.08
        160,0.186,0.90,1.94
        161,0.808,0.35,2.27
        162,0.295,0.26,2.75
        163,0.485,0.35,1.43
        164,1.145,0.95,1.98
        165,0.137,0.35,3.56
        166,1.322,0.13,1.13
        167,0.295,0.65,1.06
        168,0.514,0.32,2.21
        169,0.280,0.57,1.19
        170,0.599,0.51,1.22
        171,0.307,0.42,2.15
        172,1.301,0.27,1.64
        173,0.020,0.14,1.87
        174,0.270,0.30,1.63
        175,0.664,0.45,1.06
        176,0.481,0.22,1.35
        177,1.125,0.33,2.57
        178,0.309,0.17,1.81
        179,0.276,0.67,1.91
        180,1.202,0.36,2.18
        181,0.012,0.45,2.80
        182,0.321,0.11,1.67
        183,0.586,0.94,1.16
        184,0.578,0.72,2.02
        185,0.435,0.33,2.28
        186,1.395,0.61,2.47
        187,0.588,0.31,1.71
        188,1.667,0.25,1.68
        189,0.028,0.24,0.95
        190,0.152,0.22,2.57
        191,0.700,0.47,1.56
        192,2.448,0.26,1.18
        193,0.168,0.62,2.09
        194,0.128,0.22,0.68
        195,0.196,0.52,2.22
        196,0.810,0.35,1.46
        197,0.603,0.27,1.22
        198,0.924,0.14,2.24
        199,0.693,0.31,0.82
        200,1.670,0.02,2.77
        201,0.570,0.31,2.24
        202,0.203,0.30,1.54
        203,0.852,0.09,1.97
        204,0.269,0.22,1.56
        205,0.128,0.85,1.13
        206,1.326,0.30,1.41
        207,0.338,0.21,2.72
        208,0.401,0.41,2.45
        209,0.430,0.65,2.22
        210,0.252,0.33,3.27
        211,0.085,0.26,1.67
        212,0.279,0.29,1.54
        213,1.623,0.66,1.92
        214,0.329,0.62,0.62
        215,0.157,0.75,2.03
        216,1.340,0.47,1.64
        217,0.077,0.21,2.41
        218,0.036,0.47,2.75
        219,0.149,0.55,1.09
        220,1.350,0.38,0.66
        221,0.825,0.31,2.58
        222,0.074,0.65,1.79
        223,0.148,0.72,1.88
        224,0.167,0.19,1.88
        225,0.752,0.21,2.20
        226,1.133,0.73,2.39
        227,1.485,0.29,2.29
        228,0.439,0.45,1.50
        229,0.611,0.44,2.32
        230,0.544,0.30,2.91
        231,0.303,0.45,1.44
        232,0.517,0.26,1.79
        233,0.621,0.46,3.49
        234,0.017,0.23,1.44
        235,0.115,0.64,2.10
        236,0.667,0.27,1.29
        237,0.041,0.40,2.16
        238,0.929,0.34,0.60
        239,0.310,0.36,1.61
        240,0.790,0.36,2.30
        241,0.326,0.35,1.20
        242,0.102,0.28,0.85
        243,1.624,0.16,1.61
        244,0.403,0.39,1.57
        245,0.332,0.20,1.92
        246,0.028,0.42,2.49
        247,0.618,0.93,2.67
        248,1.248,0.21,0.83
        249,0.240,0.76,1.22
        250,0.551,0.28,1.19
        251,0.015,0.07,1.58
        252,0.122,0.63,1.35
        253,0.027,0.43,1.78
        254,0.405,0.54,0.84
        255,0.702,0.19,1.08
        256,0.598,0.32,1.68
        257,0.035,0.40,1.50
        258,0.060,0.24,0.84
        259,2.350,0.28,1.28
        260,0.120,0.39,1.72
        261,0.056,0.29,1.64
        262,2.783,0.67,1.97
        263,0.930,0.35,1.49
        264,1.138,0.46,1.18
        265,0.006,0.45,1.71
        266,0.066,0.51,2.07
        267,2.230,0.54,1.86
        268,1.251,0.47,1.12
        269,0.036,0.36,1.56
        270,1.702,0.20,2.17
        271,1.081,0.39,1.77
        272,0.163,0.55,1.16
        273,0.163,0.71,1.59
        274,0.423,0.41,1.80
        275,0.178,0.32,2.14
        276,1.573,0.63,1.41
        277,0.346,0.33,2.13
        278,0.074,0.43,1.44
        279,0.633,0.85,1.85
        280,0.402,1.86,0.57
        281,0.818,0.33,3.35
        282,0.816,0.59,2.08
        283,0.369,0.28,2.44
        284,0.201,0.42,1.28
        285,0.016,0.78,1.36
        286,0.062,0.23,0.83
        287,0.995,0.46,2.28
        288,0.316,0.47,1.83
        289,1.489,0.51,1.17
        290,0.246,0.18,1.17
        291,1.797,0.46,1.20
        292,0.016,0.37,1.38
        293,0.185,0.75,0.97
        294,0.332,0.27,1.69
        295,0.912,0.49,1.75
        296,0.409,0.34,2.22
        297,1.062,1.05,1.41
        298,1.057,0.42,1.17
        299,0.847,0.59,2.70
        300,1.361,0.21,0.80
        ```

??? example "Choose Warm-up and Precision"

    === "YAML"

        The command on the page needs only the model above.

    === "Builder"

        ```python title="docs/snippets/full/complete-model/find_the_warmup.py"
        """Find the time from which the start of the run no longer matters.

        Run it with: python find_the_warmup.py
        """

        from complete_model import shop

        from desflow.analysis import find_warmup

        MEASURES = ["tasks.pick_order.wait_mean", "tasks.pack_order.wait_mean"]
        found = find_warmup(shop, MEASURES, seed=42, until="1 h")
        print(found.text())
        ```

    === "Low-level"

        ```python title="docs/snippets/full/complete-model/find_the_warmup_low_level.py"
        """Find the time from which the start of the run no longer matters.

        Run it with: python find_the_warmup_low_level.py
        """

        from complete_model_low_level import SHOP

        from desflow.analysis import find_warmup

        MEASURES = ["tasks.pick_order.wait_mean", "tasks.pack_order.wait_mean"]
        found = find_warmup(SHOP, MEASURES, seed=42, until=3600)
        print(found.text())
        ```
