# Ask for Tests

Ask an assistant for tests when a model will change, so that a change that breaks it is found. An assistant with the skill tests the statistics with `desflow test` and the records with pytest, and makes each test fail when the behaviour it covers changes.

---

## Prompt

```text
Write tests for drafted_shop.yaml.
Take the expected values from the request, not from a run of the model.
```

---

## Steps of the Assistant

The skill's testing guide gives the assistant these rules, each with a wrong and a right example:

- Take each expected value from the request, a hand calculation or `desflow explain`, never from the model under test.
- Set each tolerance from the spread between seeds: four standard deviations.
- Change the number a test is about by a small amount and run the test again. It must fail.
- Run every test unpaced, at a fixed seed and a fixed `logical_start_time`.
- Keep each test independent of the others, so it passes alone and in any order.

For the drafted shop, the request gives two values. An order every 2 seconds is 18,000 orders in 10 hours. 1.5 seconds of packing for every 2 seconds keeps the packer busy 75% of the time. A run of an hour varies too much between seeds for a 10% change to stand out, so the tests run for 10 hours:

=== "YAML"

    ```yaml title="docs/snippets/ai/drafted_shop.yaml:tests"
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

    The same entries stand in a `tests.yaml` beside `drafted_shop_builder.py`:

    ```yaml title="docs/snippets/ai/tests.yaml:tests"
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

=== "Low-level"

    The same entries stand in a `tests.yaml` beside `drafted_shop_low_level.py`:

    ```yaml title="docs/snippets/ai/tests.yaml:tests"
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

Each test runs the shop once, unpaced:

=== "YAML"

    ```bash
    desflow test drafted_shop.yaml
    ```

    ```text
    ok drafted_shop.yaml: orders_packed_in_10_hours
    ok drafted_shop.yaml: packer_busy_three_quarters
    ```

=== "Builder"

    ```bash
    desflow test drafted_shop_builder.py
    ```

    ```text
    ok tests.yaml: orders_packed_in_10_hours
    ok tests.yaml: packer_busy_three_quarters
    ```

=== "Low-level"

    ```bash
    desflow test drafted_shop_low_level.py
    ```

    ```text
    ok tests.yaml: orders_packed_in_10_hours
    ok tests.yaml: packer_busy_three_quarters
    ```

With the arrival rate 10% higher, both tests fail and name what they measured, 19,937 orders and 83% busy, so the tests check the rate they are about.

For the records, the skill gives the assistant a pytest template that runs the model with the `desflow` command at three seeds and checks the records the request names. [Checking a Model](../learn/studies/checking-a-model.md) shows the checks a model needs beyond tests.

---

## Review the Result

Read where each expected value came from. A value copied from a run of the model passes whatever the model does. Ask the assistant to show a test failing on a small change to the number it covers.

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

        ```yaml title="docs/snippets/ai/tests.yaml"
        # The tests of drafted_shop_builder.py and of drafted_shop_low_level.py, which desflow
        # test reads beside them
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

        ```yaml title="docs/snippets/ai/tests.yaml"
        # The tests of drafted_shop_builder.py and of drafted_shop_low_level.py, which desflow
        # test reads beside them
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
