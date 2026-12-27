# Draft a Model

Describe a process in your own words, and an assistant with the skill turns it into a blueprint. It marks every number it had to assume, checks the load against queueing theory, and runs a study before it gives you an answer.

The picture follows one request, the packing shop of the [Learn tutorial](../learn/first-model/first-simulation.md), through the steps the skill teaches:

![The shop in four steps. You ask how long an order waits with one packer. The assistant drafts a blueprint and marks each number it assumed. It checks the load with desflow explain: the packer is busy 75% of the time and an order waits 2.25 seconds on average. It runs 20 replications, which give a mean wait of 2.18 seconds, with an interval that holds 2.25](../assets/diagrams/agent-skill.png)

The sections below hold each step's text, so you can copy the request and check each answer.

---

## Prompt

A description is the start when there is no data. With the log of the real process, ask for a model of the log, as [Build a Model from a Log](../how-to/analysis/build-from-a-log.md) does by hand. With a few records or a schema, ask for a model that makes such records, as in [Records from Samples or Schema](../how-to/generate-data/payloads-from-your-records.md).

Paste the request into an assistant that has the skill:

```text
A shop packs customer orders.
An order arrives about every 2 seconds.
One packer packs each order in about 1.5 seconds.
How long does an order wait?
```

---

## Draft

The skill tells the assistant to start from the nearest example (`desflow examples list`), and to build the model in stages, running the file after each one. It asks you for the numbers the description does not give. When it has to assume one, it marks it with a comment and lists the assumed numbers first in its reply, because you must confirm them.

It also settles what the records are for, and asks when the description does not say. Records that feed a pipeline, a model or a dashboard come from one task that writes each record in its final form, with no service, wait or resource that no column needs. A question about waits, queues or how busy a resource is needs the steps that change them.

The description does not say whether orders arrive at random or how much the packing time varies. The draft assumes both:

=== "YAML"

    ```yaml title="docs/snippets/ai/drafted_shop.yaml:draft"
    simulation:
      sim_id: Shop
      factor: 0  # no pacing: the run ends as soon as it is done
      random_seed: 42
      # a fixed date, so two runs give the same records
      logical_start_time: '2026-01-05T09:00:00Z'

    resources:
      packers: {current_cap: 1, max_cap: 1}  # said: one packer

    services:
      # said: 1.5 seconds; assumed: every order takes the same time
      packing: {dist: constant, value: 1.5}

    arrivals:
      # said: an order every 2 seconds on average; assumed: orders arrive at random
      orders: {dist: exponential, rate: 0.5, spawn: pack_order}

    tasks:
      pack_order:
        service: packing
        resource: packers
        payload: {event_type: order_packed}
    ```

=== "Builder"

    ```python title="docs/snippets/ai/drafted_shop_builder.py:draft"
    app = (
        SimulationContext(
            sim_id="Shop",
            factor=0,  # no pacing: the run ends as soon as it is done
            random_seed=42,
            # a fixed date, so two runs give the same records
            logical_start_time=datetime(2026, 1, 5, 9, 0, tzinfo=timezone.utc),
        )
        .add_resource("packers", current_cap=1, max_cap=1)  # said: one packer
        # said: 1.5 seconds; assumed: every order takes the same time
        .add_service("packing", dist="constant", value=1.5)
        # said: an order every 2 seconds on average; assumed: orders arrive at random
        .add_arrival("orders", dist="exponential", rate=0.5, spawn="pack_order")
    )


    @app.task(service_id="packing", resource_id="packers")
    def pack_order(task_id: int):
        return {"event_type": "order_packed"}
    ```

=== "Low-level"

    ```python title="docs/snippets/ai/drafted_shop_low_level.py:draft"
    PARAMS = SimParameter(
        sim_id="Shop",
        # said: an order every 2 seconds on average; assumed: orders arrive at random
        arrival={"orders": DistributionConfig(dist="exponential", rate=0.5)},
        # said: 1.5 seconds; assumed: every order takes the same time
        service={"packing": DistributionConfig(dist="constant", value=1.5)},
        resources={"packers": CapacityConfig(current_cap=1, max_cap=1)},  # said: one packer
    )
    SEED = 42
    # a fixed date, so two runs give the same records
    START = datetime(2026, 1, 5, 9, 0, tzinfo=timezone.utc)


    def pack_order(env, sampler, packers, key, task_id):
        """One order: wait for a packer, pack it, release the packer."""
        path_id = "Shop.service.packing"

        def publish(value):
            env.publish_event(key, value, task="pack_order", instance=task_id)

        publish(
            {"path_id": path_id, "sim_id": "Shop", "service": "packing", "status": "queued"}
        )
        env.stats.task_queued("pack_order", task_id)
        with packers.request() as request:
            yield request
            publish(
                {
                    "path_id": path_id,
                    "sim_id": "Shop",
                    "service": "packing",
                    "status": "started",
                }
            )
            env.stats.task_started("pack_order", task_id)
            yield env.timeout(sampler.sample(env.registry.get_config(path_id)))
            publish({"event_type": "order_packed"})
        env.stats.task_finished("pack_order", task_id)


    def order_generator(env, sampler, packers):
        """Starts one pack_order for every arrival, keyed orders-1, orders-2, ..."""
        arrival = env.registry.get_config("Shop.arrival.orders")
        task_id = 0
        while True:
            yield env.timeout(sampler.sample(arrival))
            env.process(pack_order(env, sampler, packers, f"orders-{task_id + 1}", task_id))
            task_id += 1


    def model(env, sampler):
        """Builds the shop in the environment it is given, and returns its arrivals."""
        env.registry.register_sim_parameter(PARAMS)
        packers = DynamicResource(env, "Shop", "packers")
        return [env.process(order_generator(env, sampler, packers))]


    # The desflow commands read this context
    app = SimulationContext(
        sim_id="Shop", factor=0, random_seed=SEED, logical_start_time=START
    ).add_low_level(model)
    ```

---

## Check the Load

Before it runs anything, the assistant checks that the packer can keep up. `desflow explain` gives the queueing formulas' answer:

=== "YAML"

    ```bash
    desflow explain drafted_shop.yaml
    ```

=== "Builder"

    ```bash
    desflow explain drafted_shop_builder.py
    ```

    It prints the same report.

=== "Low-level"

    `desflow explain` cannot read a low-level model, so the assistant works out the load by hand: 0.5 orders a second × 1.5 seconds = 0.75 of one packer.

```text
Shop
`-- orders (arrival, rate 0.5/s)
    `-- spawn -> pack_order (task, rate 0.5/s)
        +-- uses packers (resource)
        `-- next (share 1) -> exit
Resources
+------------------------------------------------------------+
| resource |   λ |      μ | c |    ρ |   Wq |     L | status |
|----------+-----+--------+---+------+------+-------+--------|
| packers  | 0.5 | 0.6667 | 1 | 0.75 | 2.25 | 1.875 | OK     |
+------------------------------------------------------------+
Bottleneck: packers
Hints for utilisation 0.85:
  packers with 1 unit: utilisation 0.75, at most 0.85
  packers with 1 unit: utilisation 0.85 at a request every 1.76 seconds (34 a minute, 0.5667 a second)
```

The packer is busy 75% of the time (`ρ`), so the queue does not grow without limit, and the formulas give a mean wait of 2.25 seconds (`Wq`).

For a model with opening hours, the skill tells the assistant to read `Load over the run`. When a model routes on a variable, `desflow explain` gives no estimate, and the assistant checks the load by hand: the work of one case, times the arrival rate, must fit inside the capacity. [`desflow explain`](../cli/explain.md) describes the command, and [Ask for a Study](run-a-study.md) compares designs.

---

## Answer from Replications

One run is one sample, so the skill tells the assistant to answer from replications. 20 runs of an hour, each with its own seed spawned from 42:

=== "YAML"

    ```bash
    desflow run drafted_shop.yaml --replications 20 | grep -E "^measure|wait_mean"
    ```

=== "Builder"

    ```python title="docs/snippets/ai/drafted_shop_answer.py:answer"
    def shop():
        """A new drafted shop for each run, built from the builder file."""
        return load_context(HERE, "drafted_shop_builder.py")


    WAIT = ["tasks.pack_order.wait_mean"]
    result = replicate(shop, 20, seed=42, until="1 h", measures=WAIT)
    print(result.summary_text())
    ```

    The shop also prints its records, so keep the last two lines:

    ```bash
    python drafted_shop_answer.py | tail -2
    ```

=== "Low-level"

    ```python title="docs/snippets/ai/drafted_shop_answer_low_level.py:answer"
    def model(env, sampler):
        """The drafted shop in a given environment."""
        env.registry.register_sim_parameter(PARAMS)
        packers = DynamicResource(env, "Shop", "packers")
        env.process(order_generator(env, sampler, packers))


    shop = LowLevelModel(model, sim_id="Shop")
    WAIT = ["tasks.pack_order.wait_mean"]
    result = replicate(shop, 20, seed=42, until=3600, measures=WAIT)
    print(result.summary_text())
    ```

    ```bash
    python drafted_shop_answer_low_level.py
    ```

```text
measure                                n          mean    half-width (95%)
tasks.pack_order.wait_mean            20         2.175              0.1305
```

The mean wait is 2.18 ± 0.13 seconds. The interval, 2.05 to 2.31, holds the 2.25 of the formulas, so the model and the theory agree. The run starts with an empty shop and has no warm-up, which [Trusting Results](../learn/studies/trusting-results.md) explains how to choose.

---

## Review the Result

The skill tells the assistant to copy a checklist into its reply and tick each line: every behaviour the request names, the key that makes it, the record that shows it, and a run of the skill's own check on the files. Read the assumed numbers first. Then check that the answer is an interval from replications, not the result of one run.

---

## Full Files

??? example "Full files"

    === "YAML"

        ```yaml title="docs/snippets/ai/drafted_shop.yaml"
        # Drafted from a description of the packing shop. Each value says where it came from:
        # "said" means the description gives it, and "assumed" means the user has not confirmed
        # it.
        # Run it with: desflow run drafted_shop.yaml
        simulation:
          sim_id: Shop
          factor: 0  # no pacing: the run ends as soon as it is done
          random_seed: 42
          # a fixed date, so two runs give the same records
          logical_start_time: '2026-01-05T09:00:00Z'

        resources:
          packers: {current_cap: 1, max_cap: 1}  # said: one packer

        services:
          # said: 1.5 seconds; assumed: every order takes the same time
          packing: {dist: constant, value: 1.5}

        arrivals:
          # said: an order every 2 seconds on average; assumed: orders arrive at random
          orders: {dist: exponential, rate: 0.5, spawn: pack_order}

        tasks:
          pack_order:
            service: packing
            resource: packers
            payload: {event_type: order_packed}

        egress:
          - {type: Console}

        run: {until: 1 hour}  # assumed: one hour answers the question

        tests:
          # From the request: an order every 2 seconds is 18,000 orders in 10 hours. The
          # count varies by about 134 between seeds (the square root of 18,000), so 540 is
          # four standard deviations, and an arrival rate 10% higher, 19,800, fails
          - name: orders_packed_in_10_hours
            until: 10 hours  # long enough that a 10% change is more than the spread
            expect:
              tasks.pack_order.finished: {value: 18000, within: 540}
          # From the request: 1.5 seconds of packing for every 2 seconds is 75% of the
          # packer's time. Over 10 hours it varies by about 0.5 between seeds, so 2 is four
          # standard deviations, and the same 10% higher rate, 82.5%, fails
          - name: packer_busy_three_quarters
            until: 10 hours
            expect:
              resources.packers.utilization_avg: {value: 75, within: 2}
        ```

    === "Builder"

        ```python title="docs/snippets/ai/drafted_shop_builder.py"
        """The drafted packing shop with the SimulationContext builder.

        The Builder form of drafted_shop.yaml: it gives the same records at the same seed.
        Run it with: python drafted_shop_builder.py
        """

        from datetime import datetime, timezone

        from desflow import ConsoleEgress, SimulationContext

        app = (
            SimulationContext(
                sim_id="Shop",
                factor=0,  # no pacing: the run ends as soon as it is done
                random_seed=42,
                # a fixed date, so two runs give the same records
                logical_start_time=datetime(2026, 1, 5, 9, 0, tzinfo=timezone.utc),
            )
            .add_resource("packers", current_cap=1, max_cap=1)  # said: one packer
            # said: 1.5 seconds; assumed: every order takes the same time
            .add_service("packing", dist="constant", value=1.5)
            # said: an order every 2 seconds on average; assumed: orders arrive at random
            .add_arrival("orders", dist="exponential", rate=0.5, spawn="pack_order")
        )


        @app.task(service_id="packing", resource_id="packers")
        def pack_order(task_id: int):
            return {"event_type": "order_packed"}


        app.add_egress(ConsoleEgress(format="json"))

        if __name__ == "__main__":
            app.run(until="1 hour")  # assumed: one hour answers the question
        ```

    === "Low-level"

        ```python title="docs/snippets/ai/drafted_shop_low_level.py"
        """The drafted packing shop on the low-level API.

        The Low-level form of drafted_shop.yaml: it gives the same records at the same seed.
        Times are in seconds. Run it with: python drafted_shop_low_level.py
        """

        from datetime import datetime, timezone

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
            # said: an order every 2 seconds on average; assumed: orders arrive at random
            arrival={"orders": DistributionConfig(dist="exponential", rate=0.5)},
            # said: 1.5 seconds; assumed: every order takes the same time
            service={"packing": DistributionConfig(dist="constant", value=1.5)},
            resources={"packers": CapacityConfig(current_cap=1, max_cap=1)},  # said: one packer
        )
        SEED = 42
        # a fixed date, so two runs give the same records
        START = datetime(2026, 1, 5, 9, 0, tzinfo=timezone.utc)


        def pack_order(env, sampler, packers, key, task_id):
            """One order: wait for a packer, pack it, release the packer."""
            path_id = "Shop.service.packing"

            def publish(value):
                env.publish_event(key, value, task="pack_order", instance=task_id)

            publish(
                {"path_id": path_id, "sim_id": "Shop", "service": "packing", "status": "queued"}
            )
            env.stats.task_queued("pack_order", task_id)
            with packers.request() as request:
                yield request
                publish(
                    {
                        "path_id": path_id,
                        "sim_id": "Shop",
                        "service": "packing",
                        "status": "started",
                    }
                )
                env.stats.task_started("pack_order", task_id)
                yield env.timeout(sampler.sample(env.registry.get_config(path_id)))
                publish({"event_type": "order_packed"})
            env.stats.task_finished("pack_order", task_id)


        def order_generator(env, sampler, packers):
            """Starts one pack_order for every arrival, keyed orders-1, orders-2, ..."""
            arrival = env.registry.get_config("Shop.arrival.orders")
            task_id = 0
            while True:
                yield env.timeout(sampler.sample(arrival))
                env.process(pack_order(env, sampler, packers, f"orders-{task_id + 1}", task_id))
                task_id += 1


        def model(env, sampler):
            """Builds the shop in the environment it is given, and returns its arrivals."""
            env.registry.register_sim_parameter(PARAMS)
            packers = DynamicResource(env, "Shop", "packers")
            return [env.process(order_generator(env, sampler, packers))]


        # The desflow commands read this context
        app = SimulationContext(
            sim_id="Shop", factor=0, random_seed=SEED, logical_start_time=START
        ).add_low_level(model)

        if __name__ == "__main__":
            app.add_egress(ConsoleEgress(format="json"))
            app.run(until="1 h")  # assumed: one hour answers the question
        ```

??? example "Answer from Replications"

    === "YAML"

        The command needs only the blueprint:

        ```yaml title="docs/snippets/ai/drafted_shop.yaml"
        # Drafted from a description of the packing shop. Each value says where it came from:
        # "said" means the description gives it, and "assumed" means the user has not confirmed
        # it.
        # Run it with: desflow run drafted_shop.yaml
        simulation:
          sim_id: Shop
          factor: 0  # no pacing: the run ends as soon as it is done
          random_seed: 42
          # a fixed date, so two runs give the same records
          logical_start_time: '2026-01-05T09:00:00Z'

        resources:
          packers: {current_cap: 1, max_cap: 1}  # said: one packer

        services:
          # said: 1.5 seconds; assumed: every order takes the same time
          packing: {dist: constant, value: 1.5}

        arrivals:
          # said: an order every 2 seconds on average; assumed: orders arrive at random
          orders: {dist: exponential, rate: 0.5, spawn: pack_order}

        tasks:
          pack_order:
            service: packing
            resource: packers
            payload: {event_type: order_packed}

        egress:
          - {type: Console}

        run: {until: 1 hour}  # assumed: one hour answers the question

        tests:
          # From the request: an order every 2 seconds is 18,000 orders in 10 hours. The
          # count varies by about 134 between seeds (the square root of 18,000), so 540 is
          # four standard deviations, and an arrival rate 10% higher, 19,800, fails
          - name: orders_packed_in_10_hours
            until: 10 hours  # long enough that a 10% change is more than the spread
            expect:
              tasks.pack_order.finished: {value: 18000, within: 540}
          # From the request: 1.5 seconds of packing for every 2 seconds is 75% of the
          # packer's time. Over 10 hours it varies by about 0.5 between seeds, so 2 is four
          # standard deviations, and the same 10% higher rate, 82.5%, fails
          - name: packer_busy_three_quarters
            until: 10 hours
            expect:
              resources.packers.utilization_avg: {value: 75, within: 2}
        ```

    === "Builder"

        ```python title="docs/snippets/ai/drafted_shop_answer.py"
        """The mean wait of the drafted shop from 20 runs of an hour.

        Keep it beside drafted_shop_builder.py. Run it with: python drafted_shop_answer.py
        """

        import logging
        from pathlib import Path

        from desflow import load_context, replicate

        logging.getLogger("desflow").setLevel(logging.WARNING)
        HERE = Path(__file__).resolve().parent


        def shop():
            """A new drafted shop for each run, built from the builder file."""
            return load_context(HERE, "drafted_shop_builder.py")


        WAIT = ["tasks.pack_order.wait_mean"]
        result = replicate(shop, 20, seed=42, until="1 h", measures=WAIT)
        print(result.summary_text())
        ```

    === "Low-level"

        ```python title="docs/snippets/ai/drafted_shop_answer_low_level.py"
        """The mean wait of the drafted shop from 20 runs of an hour.

        Keep it beside drafted_shop_low_level.py. Times are in seconds. Run it with:
        python drafted_shop_answer_low_level.py
        """

        import logging

        from drafted_shop_low_level import PARAMS, order_generator

        from desflow import DynamicResource, LowLevelModel, replicate

        logging.getLogger("desflow").setLevel(logging.WARNING)


        def model(env, sampler):
            """The drafted shop in a given environment."""
            env.registry.register_sim_parameter(PARAMS)
            packers = DynamicResource(env, "Shop", "packers")
            env.process(order_generator(env, sampler, packers))


        shop = LowLevelModel(model, sim_id="Shop")
        WAIT = ["tasks.pack_order.wait_mean"]
        result = replicate(shop, 20, seed=42, until=3600, measures=WAIT)
        print(result.summary_text())
        ```
