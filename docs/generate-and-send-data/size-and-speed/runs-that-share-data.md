# Runs That Share Data

One run uses one processor core. This page splits a large job into four runs that use four cores, while customers change their status and all orders take from one stock. desflow starts the runs, divides the arrivals between them and gives each run the changes of the others.

When no run needs what another one changes, [split the job by hand](long-and-large-runs.md#split-a-large-job): that has no delay and also works on several computers without a service. That page also sets the span and the volume of a large job.

---

## How a Split Job Runs

**Every run simulates the whole period**, such as a month. desflow divides the arrivals, not the days: with four runs, each takes about a quarter of the orders of every day. The days cannot be divided, because a day begins with the stock, the queues and the statuses that the day before has left.

The runs simulate the period in steps, called windows. Within a window each run works independently. At the end of the window every run waits for the others, applies the changes of all runs, and continues with the next window:

![Four runs simulate the same hour, wait at its end, exchange their changes and go on with the next hour](../../assets/diagrams/runs-in-step.png)

So a run sees a change of another run at most one window late, and its own changes at once. All runs apply the changes in the same order, so after each window they hold the same data. Take a stock of 100, from which every order takes one:

| | Run 1 | Run 2 | Run 3 | Run 4 |
|---|---|---|---|---|
| Stock at the start of the window | 100 | 100 | 100 | 100 |
| Sold in the window | 5 | 3 | 2 | 2 |
| Stock each run sees at its end | 95 | 97 | 98 | 98 |
| **After the exchange** | **88** | **88** | **88** | **88** |

**Only changes of shared data are exchanged**: here `-5`, `-3`, `-2` and `-2`. Orders and queues stay in their run, and each run writes its records to the sink itself. Each run keeps its own copy of the shared data in memory and reads only that. On one computer the changes go from process to process in memory. Between [several computers](#use-several-computers) they go through Redis.

The runs wait for each other as in conservative parallel simulation, where the time a run can go ahead alone is called the lookahead. There a run never misses an earlier change of another one. Here it sees that change up to one window late, so a split job comes close to the single run, and closer with a shorter window. [Richard Fujimoto's slides on synchronization](https://sigsim.acm.org/conf/mskr/Courseware/Fujimoto/Slides/FujimotoSlides-05-Synchronization.pdf) explain it, and the Python library [simulus](https://simulus.readthedocs.io/en/latest/parsim-sync.html) synchronizes its simulators in a similar way. In the other known method, optimistic simulation, a run goes ahead without waiting and takes work back when a late change arrives. desflow does not use it, because SimPy cannot take back a step of a process.

---

## Split the Model

`split` sets the number of runs, the length of a window, and what the runs share:

=== "YAML"

    ```yaml title="docs/snippets/yaml/runs_in_step.yaml:split" hl_lines="11-18"
    simulation:
      sim_id: Shop
      factor: 0
      random_seed: 42
      timezone: UTC
      logical_start_time: "2026-01-01T00:00:00+00:00"

    run:
      until: "${DAYS:-10} days"
      split:
        runs: 4
        # A run sees the changes of the others after each simulated hour
        window: 1 hour
        # The newest review of a customer holds, whichever run made it
        share: [tasks.review]
        # The orders of all runs are taken from one stock
        add: [variables.stock]
    ```

=== "Builder"

    ```python title="docs/snippets/guides/runs_in_step.py:split" hl_lines="8-17"
    app = SimulationContext(
        sim_id="Shop",
        factor=0,
        random_seed=42,
        timezone="UTC",
        logical_start_time=datetime(2026, 1, 1, tzinfo=timezone.utc),
    )
    app.split(
        runs=4,
        # A run sees the changes of the others after each simulated hour
        window="1 hour",
        # The newest review of a customer holds, whichever run made it
        share=["tasks.review"],
        # The orders of all runs are taken from one stock
        add=["variables.stock"],
    )
    ```

=== "Low-level"

    ```python title="docs/snippets/guides/runs_in_step_low_level.py:split" hl_lines="4-12"
    model = LowLevelModel(
        shop,
        sim_id="Shop",
        split=Split(
            runs=4,
            # A run sees the changes of the others after each simulated hour
            window="1 hour",
            # The newest status of a customer holds, whichever run gave it
            share=["variables.status"],
            # The orders of all runs are taken from one stock
            add=["variables.stock"],
        ),
    )
    ```

- **`until`** is the period that every run simulates, such as `31 days`. `desflow run --until` changes it.
- **`runs`** is the number of processes. More than the computer has cores gives no gain.
- **`window`** is the time between two exchanges, so it is how late a change may arrive. It is no warm-up, and nothing is simulated ahead of the period: a month of 31 days with a window of an hour has 744 windows. It has no default, because it is part of your model: an hour is suitable for a customer's status, and too long for a payment that must be refused at once.
- **`share`** names the tasks and variables that every run sees. The newest change holds.
- **`add`** names variables whose changes are added up, such as a stock that every order takes from.
- **`own`** names what each run has for itself, such as `resources.packers`. An arrival in `own` starts whole in every run, so four runs make four times its entities.

desflow refuses to start when runs would use something together that has no rule. The message names the part and the lists it can go into.

---

## Write the Model

Each order looks up the newest review of its customer, as [Link Orders to Customers](../related-records/link-orders-to-customers.md) explains. In YAML and with the Builder, the model is the same as for one run. desflow divides the arrivals. The keys, ids and sequences that it counts stay unique over all runs. A low-level model divides its own processes with `part()`, which gives the number of this run, from 0, and the number of runs. It is `(0, 1)` when the model is not split:

=== "YAML"

    ```yaml title="docs/snippets/yaml/runs_in_step.yaml:model"
    variables: {stock: 1000000}

    arrivals:
      reviews: {dist: exponential, rate: 0.05, spawn: review}
      orders: {dist: exponential, rate: 0.95, spawn: place_order}

    tasks:
      review:
        payload:
          customer_id: {gen: integer, bounds: [1, 1000]}
          status: {gen: one_of, choices: [bronze, silver, gold]}
      place_order:
        vars:
          # The newest review of one customer, chosen at random
          customer: {gen: lookup, task: review, latest_by: customer_id}
        payload:
          order_id: {gen: sequence, start: 1}
          customer_id: {gen: expr, expr: "customer['customer_id']"}
          status: {gen: expr, expr: "customer['status']"}
        on:
          - path: Shop.variables.stock
            value: {gen: expr, expr: "registry['Shop.variables.stock'] - 1"}
    ```

=== "Builder"

    ```python title="docs/snippets/guides/runs_in_step.py:model"
    app.add_variable("stock", 1_000_000)
    app.add_arrival("reviews", "exponential", rate=0.05, spawn="review")
    app.add_arrival("orders", "exponential", rate=0.95, spawn="place_order")

    REVIEW = Template(
        {
            "customer_id": {"gen": "integer", "bounds": [1, 1000]},
            "status": {"gen": "one_of", "choices": ["bronze", "silver", "gold"]},
        },
        name="tasks.review",
    )
    # The newest review of one customer, chosen at random
    CUSTOMER = {"gen": "lookup", "task": "review", "latest_by": "customer_id"}
    ORDER = Template(
        {
            "order_id": {"gen": "sequence", "start": 1},
            "customer_id": {"gen": "expr", "expr": "customer['customer_id']"},
            "status": {"gen": "expr", "expr": "customer['status']"},
        },
        name="tasks.place_order",
    )


    @app.task(name="review", history=1_000_000)
    def review(task_id):
        return REVIEW


    @app.task(
        name="place_order",
        vars={"customer": CUSTOMER},
        on=[
            On(
                path="Shop.variables.stock",
                value=generator(
                    {"gen": "expr", "expr": "registry['Shop.variables.stock'] - 1"}
                ),
            )
        ],
    )
    def place_order(task_id):
        return ORDER
    ```

=== "Low-level"

    ```python title="docs/snippets/guides/runs_in_step_low_level.py:model" hl_lines="12-13"
    def shop(env, sampler):
        """The shop of one run. The statuses and the stock are variables, so desflow sees each
        change and gives it to the other runs."""
        registry = env.registry
        registry.register_sim_parameter(
            SimParameter(sim_id="Shop", variables={"status": {}, "stock": 1_000_000})
        )
        env.setup_egress(
            [ParquetStorageEgress(default_path=f"{OUT}/records.parquet")], batch_size=10000
        )
        # This run makes every 4th review and order, counted from its own number
        index, runs = part()
        review_gap = DistributionConfig(dist="exponential", rate=0.05 / runs)
        order_gap = DistributionConfig(dist="exponential", rate=0.95 / runs)
        # Random numbers of their own, which follow from the seed of the run
        draws = sampler.generator("customers and statuses")

        def reviews():
            number = index
            while True:
                yield env.timeout(sampler.sample(review_gap))
                customer = str(1 + int(draws.random() * CUSTOMERS))
                status = STATUSES[int(draws.random() * len(STATUSES))]
                registry.change("Shop.variables.status", status, key=customer)
                review = {"customer_id": customer, "status": status}
                env.publish_event(f"reviews-{number + 1}", review, "review", number)
                number += runs

        def orders():
            number = index
            while True:
                yield env.timeout(sampler.sample(order_gap))
                customer = str(1 + int(draws.random() * CUSTOMERS))
                known = registry.get("Shop.variables.status").value
                stock = registry.get("Shop.variables.stock").value
                registry.update("Shop.variables.stock", stock - 1)
                order = {
                    "order_id": number + 1,
                    "customer_id": customer,
                    "status": known.get(customer, "new"),
                }
                env.publish_event(f"orders-{number + 1}", order, "place_order", number)
                number += runs

        return [env.process(reviews()), env.process(orders())]
    ```

A function under `processes` in YAML or given to `add_process` in the Builder, and an arrival loop with timeouts of its own, start in every run, so divide their work with `part()` too.

Keep data that all runs change in a task's rows or in a variable. A Python dictionary of your own is not shared: each run then has its own copy.

---

## Run It

The example writes Parquet files, so install the extra with `pip install "desflow[parquet]"`:

=== "YAML"

    ```bash
    desflow run runs_in_step.yaml
    ```

=== "Builder"

    ```bash
    python runs_in_step.py
    ```

=== "Low-level"

    ```bash
    desflow run runs_in_step_low_level.py --until "10 days"
    ```

`--split 8` changes the number of runs, `--split 1` runs the model as one, and `--window 10min` changes the window. All runs write into the same folder, and each file has a name of its own.

Each run loads the file again. So build the whole model at the top level of a script, and keep only `app.run()` under `if __name__ == "__main__":`. After a split, `app.run()` returns `None` and `app.env` is not there, because the runs were other processes. For their statistics, add `--summary result.json` to `desflow run`.

When one run fails, the others stop and close their sinks, and the command names the run and ends with exit code 1. Ctrl+C stops all of them.

---

## Give Each Run Its Own Packers

Runs cannot share a queue, because an order that waits needs to know at once when a packer is free. Name the packers in `own` when the work divides into places that do not help each other. Here each of the four runs is one warehouse with two packers, and all warehouses see when an order of a customer was last packed:

=== "YAML"

    ```yaml title="docs/snippets/yaml/own_packers.yaml:split"
    run:
      until: 1 day
      split:
        runs: 4
        window: 10 min
        # Each run has two packers and a queue of its own
        own: [resources.packers]
        # The last time of each customer, whichever run packed the order
        share: [variables.last_packed]

    variables:
      last_packed: {ann: 0, bob: 0, cat: 0}

    resources:
      packers: {current_cap: 2, max_cap: 2}
    ```

=== "Builder"

    ```python title="docs/snippets/guides/own_packers.py:split"
    app.split(
        runs=4,
        window="10 min",
        # Each run has two packers and a queue of its own
        own=["resources.packers"],
        # The last time of each customer, whichever run packed the order
        share=["variables.last_packed"],
    )
    app.add_variable("last_packed", {"ann": 0, "bob": 0, "cat": 0})
    app.add_resource("packers", current_cap=2, max_cap=2)
    ```

=== "Low-level"

    ```python title="docs/snippets/guides/own_packers_low_level.py:split"
    model = LowLevelModel(
        warehouse,
        sim_id="Shop",
        split=Split(
            runs=4,
            window="10 min",
            # Each run has two packers and a queue of its own
            own=["resources.packers"],
            # The last time of each customer, whichever run packed the order
            share=["variables.last_packed"],
        ),
    )
    ```

A run changes the time of one customer when it has packed an order. A change of one key leaves what the other runs changed as it is:

=== "YAML"

    ```yaml title="docs/snippets/yaml/own_packers.yaml:pack"
    tasks:
      pack:
        vars:
          customer: {gen: one_of, choices: [ann, bob, cat]}
        resource: packers
        service_time: 1 min
        payload:
          customer: {gen: expr, expr: customer}
          seconds_since_last:
            gen: expr
            expr: "t - registry['Shop.variables.last_packed'][customer]"
        on:
          # Changes the time of this customer and leaves the others as they are
          - path: Shop.variables.last_packed
            key: {gen: expr, expr: customer}
            value: {gen: expr, expr: t}
    ```

=== "Builder"

    ```python title="docs/snippets/guides/own_packers.py:pack"
    SINCE = "t - registry['Shop.variables.last_packed'][customer]"
    PACKED = Template(
        {
            "customer": {"gen": "expr", "expr": "customer"},
            "seconds_since_last": {"gen": "expr", "expr": SINCE},
        },
        name="tasks.pack",
    )


    @app.task(
        name="pack",
        vars={"customer": {"gen": "one_of", "choices": ["ann", "bob", "cat"]}},
        resource_id="packers",
        service_time="1 min",
        on=[
            # Changes the time of this customer and leaves the others as they are
            On(
                path="Shop.variables.last_packed",
                key=generator({"gen": "expr", "expr": "customer"}),
                value=generator({"gen": "expr", "expr": "t"}),
            )
        ],
    )
    def pack(task_id):
        return PACKED
    ```

=== "Low-level"

    ```python title="docs/snippets/guides/own_packers_low_level.py:pack"
    def warehouse(env, sampler):
        """The warehouse of one run, with its own packers."""
        registry, rng = env.registry, sampler.rng
        registry.register_sim_parameter(
            SimParameter(
                sim_id="Shop",
                variables={"last_packed": dict.fromkeys(CUSTOMERS, 0)},
                resources={"packers": CapacityConfig(current_cap=2, max_cap=2)},
            )
        )
        env.setup_egress(
            [JsonlStorageEgress(default_path=f"{OUT}/packed.jsonl")], batch_size=10000
        )
        packers = DynamicResource(env, "Shop", "packers")

        def pack(number):
            customer = CUSTOMERS[rng.integers(3)]
            with packers.request() as request:
                yield request
                yield env.timeout(60)
            since = env.now - registry.get(LAST_PACKED).value[customer]
            order = {"customer": customer, "seconds_since_last": since}
            env.publish_event(f"orders-{number + 1}", order, "pack", number)
            # Changes the time of this customer and leaves the others as they are
            registry.change(LAST_PACKED, env.now, key=customer)

        def orders():
            number, runs = part()
            while True:
                yield env.timeout(rng.exponential(10 * runs))
                env.process(pack(number))
                number += runs

        return [env.process(orders())]
    ```

There are eight packers in all. An order waits for the two of its own warehouse, also when those of another warehouse are free.

---

## Choose the Window

The model sets the longest window: it is the longest time that a run may go on without the changes of the others. Within that limit, a longer window is faster, because the runs wait for each other less often. At the end of each window all wait for the slowest one, and with few orders in a window the slowest is often far behind.

This table has the records a second of the model [above](#split-the-model) in YAML, with Kafka as its sink. As one run it makes 297,597:

| Window | 4 runs | 8 runs |
|---|---|---|
| 1 minute | 372,830 | 260,052 |
| 10 minutes | 744,964 | 829,259 |
| 1 hour | 842,850 | 1,166,748 |
| 1 day | 855,912 | 1,160,579 |
| 1 hour, with the changes through Redis | 766,413 | 801,966 |

- **1 minute** is too short for this model, which makes about 60 records in it for all runs together. Eight runs are then slower than one. A model with more events in a minute can have a shorter window at the same speed.
- **10 minutes** suits a model that needs the changes early.
- **1 hour** is enough here. A window of a day makes little difference: 4 runs are 2% faster, and 8 are not.
- **Through Redis** an exchange takes longer, so eight runs gain little over four. A longer window has fewer exchanges.

[Speed Figures](../../reference/performance/speed-figures.md#runs-that-share-data) has the computer and the date, and [the reasons](../../reference/performance/speed-figures.md#why-some-rows-are-slower) why 8 runs are not 8 times as fast.

**A short run gains nothing.** Every run first starts Python and loads the model, and a split of a short period spends more time on that than it saves. [`desflow profile --split 4`](../../reference/performance/read-a-profile.md#profile-a-split) shows for your own model what the start, the exchanges and the waits take.

---

## Use Several Computers

Each computer runs one part, and Redis passes the changes. Give every part the same file, the same `--split` and the same job name. Install the extra with `pip install "desflow[redis]"`:

=== "YAML"

    ```bash
    export DESFLOW_SPLIT_STORE=redis://store:6379
    desflow run runs_in_step.yaml --split 2 --part 1 --job january  # on the first computer
    desflow run runs_in_step.yaml --split 2 --part 2 --job january  # on the second
    ```

=== "Builder"

    ```bash
    export DESFLOW_SPLIT_STORE=redis://store:6379
    desflow run runs_in_step.py --until "10 days" --split 2 --part 1 --job january  # on the first computer
    desflow run runs_in_step.py --until "10 days" --split 2 --part 2 --job january  # on the second
    ```

=== "Low-level"

    ```bash
    export DESFLOW_SPLIT_STORE=redis://store:6379
    desflow run runs_in_step_low_level.py --until "10 days" --split 2 --part 1 --job january  # on the first computer
    desflow run runs_in_step_low_level.py --until "10 days" --split 2 --part 2 --job january  # on the second
    ```

A part waits until all the others have started. When one ends early, the others stop and name it, within about 30 seconds when its computer is lost. A job that failed starts again from the beginning. Copy the same model file to each computer, because desflow compares the settings of the parts and not their files.

---

## Limits

- **A second start of the same job gives the same records**, with the same seed, number of runs and window. Another number of runs or another window gives other records, because the draws differ and the changes arrive at other times.
- **Queues are not shared.** Orders that wait for the same packers belong in one run, unless [each run has its own](#give-each-run-its-own-packers).
- **Between two exchanges a run knows only its own changes.** Two orders of one window can show the same stock, and the runs together can sell more than is left before each knows of the others. A shorter window makes the difference smaller. A scenario step that computes its value from shared data uses what the first run knows, and all runs take that value.
- **A key given by your own expression is checked within one run.** An arrival skips an entity whose key is still in use, and it does not see the keys of the other runs. Keys that desflow counts are unique over all runs.
- **In the first window a run knows only its own data.** In the YAML and Builder forms of this shop, an order drawn before the first review of its run is dropped. In the low-level form, an order of a customer without a review has the status `new`.
- **A split job runs at full speed**, with `factor: 0`. It cannot read from a live source, follow the clock, or stop at a condition. To go on live, start one paced run at the end of the history.
- **With `drain`, each run ends when its own entities have left.** A task that a delayed `spawn` would start after that does not start.
- **Each run keeps all shared rows**, so memory grows with the number of runs.
- **Statistics are for each run**, with its number in the name, such as `Shop.runs.2`. `--summary` adds up the counts and lists every statistic of each run. Averages and percentiles of several runs cannot be added up.
- **Only a full run is split.** Replications, `desflow test`, `--sample` and `--stdout` run the model as one, and so does a script that calls `app.start()` and `app.advance()`.

---

## Full Files

??? example "Split the Model"

    === "YAML"

        ```yaml title="docs/snippets/yaml/runs_in_step.yaml"
        # Runs That Share Data: four runs of one shop. A review gives a customer a status, each
        # order reads the newest status of its customer and takes one item from the stock, and
        # every run sees the statuses and the stock of all runs. OUT is the folder of the files.
        # Run it with: desflow run runs_in_step.yaml
        simulation:
          sim_id: Shop
          factor: 0
          random_seed: 42
          timezone: UTC
          logical_start_time: "2026-01-01T00:00:00+00:00"

        run:
          until: "${DAYS:-10} days"
          split:
            runs: 4
            # A run sees the changes of the others after each simulated hour
            window: 1 hour
            # The newest review of a customer holds, whichever run made it
            share: [tasks.review]
            # The orders of all runs are taken from one stock
            add: [variables.stock]

        variables: {stock: 1000000}

        arrivals:
          reviews: {dist: exponential, rate: 0.05, spawn: review}
          orders: {dist: exponential, rate: 0.95, spawn: place_order}

        tasks:
          review:
            payload:
              customer_id: {gen: integer, bounds: [1, 1000]}
              status: {gen: one_of, choices: [bronze, silver, gold]}
          place_order:
            vars:
              # The newest review of one customer, chosen at random
              customer: {gen: lookup, task: review, latest_by: customer_id}
            payload:
              order_id: {gen: sequence, start: 1}
              customer_id: {gen: expr, expr: "customer['customer_id']"}
              status: {gen: expr, expr: "customer['status']"}
            on:
              - path: Shop.variables.stock
                value: {gen: expr, expr: "registry['Shop.variables.stock'] - 1"}

        egress:
          - type: Parquet
            batch_size: 10000
            config:
              default_path: ${OUT:-step_output}/records.parquet
        ```

    === "Builder"

        ```python title="docs/snippets/guides/runs_in_step.py"
        """Runs That Share Data, builder API: four runs of one shop.

        A review gives a customer a status, each order reads the newest status of its customer and
        takes one item from the stock, and every run sees the statuses and the stock of all runs.
        DAYS is the length and OUT the folder of the files. Run it with `python runs_in_step.py`.
        """

        import logging
        import os
        from datetime import datetime, timezone

        from desflow import On, ParquetStorageEgress, SimulationContext
        from desflow.values import Template, generator

        DAYS = os.getenv("DAYS", "10")
        OUT = os.getenv("OUT", "step_output")

        app = SimulationContext(
            sim_id="Shop",
            factor=0,
            random_seed=42,
            timezone="UTC",
            logical_start_time=datetime(2026, 1, 1, tzinfo=timezone.utc),
        )
        app.split(
            runs=4,
            # A run sees the changes of the others after each simulated hour
            window="1 hour",
            # The newest review of a customer holds, whichever run made it
            share=["tasks.review"],
            # The orders of all runs are taken from one stock
            add=["variables.stock"],
        )

        app.add_variable("stock", 1_000_000)
        app.add_arrival("reviews", "exponential", rate=0.05, spawn="review")
        app.add_arrival("orders", "exponential", rate=0.95, spawn="place_order")

        REVIEW = Template(
            {
                "customer_id": {"gen": "integer", "bounds": [1, 1000]},
                "status": {"gen": "one_of", "choices": ["bronze", "silver", "gold"]},
            },
            name="tasks.review",
        )
        # The newest review of one customer, chosen at random
        CUSTOMER = {"gen": "lookup", "task": "review", "latest_by": "customer_id"}
        ORDER = Template(
            {
                "order_id": {"gen": "sequence", "start": 1},
                "customer_id": {"gen": "expr", "expr": "customer['customer_id']"},
                "status": {"gen": "expr", "expr": "customer['status']"},
            },
            name="tasks.place_order",
        )


        @app.task(name="review", history=1_000_000)
        def review(task_id):
            return REVIEW


        @app.task(
            name="place_order",
            vars={"customer": CUSTOMER},
            on=[
                On(
                    path="Shop.variables.stock",
                    value=generator(
                        {"gen": "expr", "expr": "registry['Shop.variables.stock'] - 1"}
                    ),
                )
            ],
        )
        def place_order(task_id):
            return ORDER


        app.add_egress(
            ParquetStorageEgress(default_path=f"{OUT}/records.parquet"), batch_size=10000
        )


        if __name__ == "__main__":
            logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
            app.run(until=f"{DAYS} days")
        ```

    === "Low-level"

        ```python title="docs/snippets/guides/runs_in_step_low_level.py"
        """Runs That Share Data, low-level API: four runs of one shop.

        A review gives a customer a status, each order reads the newest status of its customer and
        takes one item from the stock, and every run sees the statuses and the stock of all runs.
        OUT is the folder of the files. Run it with
        `desflow run runs_in_step_low_level.py --until "10 days"`.
        """

        import os

        from desflow import (
            DistributionConfig,
            LowLevelModel,
            ParquetStorageEgress,
            SimParameter,
            Split,
            part,
        )

        OUT = os.getenv("OUT", "step_output")
        CUSTOMERS = 1000
        STATUSES = ["bronze", "silver", "gold"]


        def shop(env, sampler):
            """The shop of one run. The statuses and the stock are variables, so desflow sees each
            change and gives it to the other runs."""
            registry = env.registry
            registry.register_sim_parameter(
                SimParameter(sim_id="Shop", variables={"status": {}, "stock": 1_000_000})
            )
            env.setup_egress(
                [ParquetStorageEgress(default_path=f"{OUT}/records.parquet")], batch_size=10000
            )
            # This run makes every 4th review and order, counted from its own number
            index, runs = part()
            review_gap = DistributionConfig(dist="exponential", rate=0.05 / runs)
            order_gap = DistributionConfig(dist="exponential", rate=0.95 / runs)
            # Random numbers of their own, which follow from the seed of the run
            draws = sampler.generator("customers and statuses")

            def reviews():
                number = index
                while True:
                    yield env.timeout(sampler.sample(review_gap))
                    customer = str(1 + int(draws.random() * CUSTOMERS))
                    status = STATUSES[int(draws.random() * len(STATUSES))]
                    registry.change("Shop.variables.status", status, key=customer)
                    review = {"customer_id": customer, "status": status}
                    env.publish_event(f"reviews-{number + 1}", review, "review", number)
                    number += runs

            def orders():
                number = index
                while True:
                    yield env.timeout(sampler.sample(order_gap))
                    customer = str(1 + int(draws.random() * CUSTOMERS))
                    known = registry.get("Shop.variables.status").value
                    stock = registry.get("Shop.variables.stock").value
                    registry.update("Shop.variables.stock", stock - 1)
                    order = {
                        "order_id": number + 1,
                        "customer_id": customer,
                        "status": known.get(customer, "new"),
                    }
                    env.publish_event(f"orders-{number + 1}", order, "place_order", number)
                    number += runs

            return [env.process(reviews()), env.process(orders())]


        model = LowLevelModel(
            shop,
            sim_id="Shop",
            split=Split(
                runs=4,
                # A run sees the changes of the others after each simulated hour
                window="1 hour",
                # The newest status of a customer holds, whichever run gave it
                share=["variables.status"],
                # The orders of all runs are taken from one stock
                add=["variables.stock"],
            ),
        )
        ```

??? example "Give Each Run Its Own Packers"

    === "YAML"

        ```yaml title="docs/snippets/yaml/own_packers.yaml"
        # Runs That Share Data: four runs, each a warehouse with two packers of its own. All of
        # them see when an order of a customer was last packed. OUT is the folder of the files.
        # Run it with: desflow run own_packers.yaml
        simulation: {sim_id: Shop, factor: 0, random_seed: 42}

        run:
          until: 1 day
          split:
            runs: 4
            window: 10 min
            # Each run has two packers and a queue of its own
            own: [resources.packers]
            # The last time of each customer, whichever run packed the order
            share: [variables.last_packed]

        variables:
          last_packed: {ann: 0, bob: 0, cat: 0}

        resources:
          packers: {current_cap: 2, max_cap: 2}

        arrivals:
          orders: {dist: exponential, rate: 0.1, spawn: pack}

        tasks:
          pack:
            vars:
              customer: {gen: one_of, choices: [ann, bob, cat]}
            resource: packers
            service_time: 1 min
            payload:
              customer: {gen: expr, expr: customer}
              seconds_since_last:
                gen: expr
                expr: "t - registry['Shop.variables.last_packed'][customer]"
            on:
              # Changes the time of this customer and leaves the others as they are
              - path: Shop.variables.last_packed
                key: {gen: expr, expr: customer}
                value: {gen: expr, expr: t}

        egress:
          - type: Jsonl
            batch_size: 10000
            config:
              default_path: ${OUT:-warehouses}/packed.jsonl
        ```

    === "Builder"

        ```python title="docs/snippets/guides/own_packers.py"
        """Runs That Share Data, builder API: four runs, each a warehouse with two packers of its own.

        All of them see when an order of a customer was last packed. OUT is the folder of the files.
        Run it with `python own_packers.py`.
        """

        import os

        from desflow import JsonlStorageEgress, On, SimulationContext
        from desflow.values import Template, generator

        OUT = os.getenv("OUT", "warehouses")

        app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
        app.split(
            runs=4,
            window="10 min",
            # Each run has two packers and a queue of its own
            own=["resources.packers"],
            # The last time of each customer, whichever run packed the order
            share=["variables.last_packed"],
        )
        app.add_variable("last_packed", {"ann": 0, "bob": 0, "cat": 0})
        app.add_resource("packers", current_cap=2, max_cap=2)
        app.add_arrival("orders", "exponential", rate=0.1, spawn="pack")

        SINCE = "t - registry['Shop.variables.last_packed'][customer]"
        PACKED = Template(
            {
                "customer": {"gen": "expr", "expr": "customer"},
                "seconds_since_last": {"gen": "expr", "expr": SINCE},
            },
            name="tasks.pack",
        )


        @app.task(
            name="pack",
            vars={"customer": {"gen": "one_of", "choices": ["ann", "bob", "cat"]}},
            resource_id="packers",
            service_time="1 min",
            on=[
                # Changes the time of this customer and leaves the others as they are
                On(
                    path="Shop.variables.last_packed",
                    key=generator({"gen": "expr", "expr": "customer"}),
                    value=generator({"gen": "expr", "expr": "t"}),
                )
            ],
        )
        def pack(task_id):
            return PACKED


        app.add_egress(JsonlStorageEgress(default_path=f"{OUT}/packed.jsonl"), batch_size=10000)


        if __name__ == "__main__":
            app.run(until="1 day")
        ```

    === "Low-level"

        ```python title="docs/snippets/guides/own_packers_low_level.py"
        """Runs That Share Data, low-level API: four runs, each a warehouse with two packers of its own.

        All of them see when an order of a customer was last packed. OUT is the folder of the files.
        Run it with `desflow run own_packers_low_level.py --until "1 day"`.
        """

        import os

        from desflow import (
            CapacityConfig,
            DynamicResource,
            JsonlStorageEgress,
            LowLevelModel,
            SimParameter,
            Split,
            part,
        )

        OUT = os.getenv("OUT", "warehouses")
        CUSTOMERS = ["ann", "bob", "cat"]
        LAST_PACKED = "Shop.variables.last_packed"


        def warehouse(env, sampler):
            """The warehouse of one run, with its own packers."""
            registry, rng = env.registry, sampler.rng
            registry.register_sim_parameter(
                SimParameter(
                    sim_id="Shop",
                    variables={"last_packed": dict.fromkeys(CUSTOMERS, 0)},
                    resources={"packers": CapacityConfig(current_cap=2, max_cap=2)},
                )
            )
            env.setup_egress(
                [JsonlStorageEgress(default_path=f"{OUT}/packed.jsonl")], batch_size=10000
            )
            packers = DynamicResource(env, "Shop", "packers")

            def pack(number):
                customer = CUSTOMERS[rng.integers(3)]
                with packers.request() as request:
                    yield request
                    yield env.timeout(60)
                since = env.now - registry.get(LAST_PACKED).value[customer]
                order = {"customer": customer, "seconds_since_last": since}
                env.publish_event(f"orders-{number + 1}", order, "pack", number)
                # Changes the time of this customer and leaves the others as they are
                registry.change(LAST_PACKED, env.now, key=customer)

            def orders():
                number, runs = part()
                while True:
                    yield env.timeout(rng.exponential(10 * runs))
                    env.process(pack(number))
                    number += runs

            return [env.process(orders())]


        model = LowLevelModel(
            warehouse,
            sim_id="Shop",
            split=Split(
                runs=4,
                window="10 min",
                # Each run has two packers and a queue of its own
                own=["resources.packers"],
                # The last time of each customer, whichever run packed the order
                share=["variables.last_packed"],
            ),
        )
        ```
