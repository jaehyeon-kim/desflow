# Best Practices

desflow refuses a model that is not valid. It cannot detect a valid formula with the wrong meaning, such as `t / 3600` in place of `t / 86400`. These seven practices make such mistakes easier to find, in YAML and in Python.

---

## Start Small

Build the model in steps. Run it after each one, and look at the records:

1. One arrival and one task: orders appear.
2. One service and one resource: orders wait for a packer.
3. One more rule, such as a second task, a priority or a breakdown.

A wrong number then comes from the last step. [First Simulation](../../learn/first-model/first-simulation.md) starts this way.

---

## Use Stable Names

`packers` is part of the path `Shop.resources.packers.current_cap`. A new name breaks every dashboard, scenario and test that uses it. So name a part after what it is, such as `packers`, and not after its number or its place, such as `resource_2`.

---

## Keep Formulas Short

A long formula is hard to check by reading. Give each step a name, and say in a comment what it means and in which unit:

=== "YAML"

    ```yaml title="docs/snippets/full/best-practices/readable_formulas.yaml:formulas"
    # The size as a weight: the courier counts 5,000 cubic cm as 1 kg
    size_weight: {gen: expr, expr: "length * width * height / 5000"}
    # The courier charges for the larger of the two weights
    charged: {gen: expr, expr: "max(weight, size_weight)"}
    # 1.20 for each kg, but at least 4 and at most 15
    fee: {gen: expr, expr: "clamp(1.2 * charged, 4, 15)"}
    ```

=== "Builder"

    Write the steps in a function, and call it from the task:

    ```python title="docs/snippets/full/best-practices/readable_formulas.py:formulas"
    def courier_fee(length, width, height, weight):
        """The weight charged and the fee, for sizes in cm and a weight in kg."""
        # The size as a weight: the courier counts 5,000 cubic cm as 1 kg
        size_weight = length * width * height / 5000
        # The courier charges for the larger of the two weights
        charged = max(weight, size_weight)
        # 1.20 for each kg, but at least 4 and at most 15
        return charged, min(max(1.2 * charged, 4), 15)
    ```

=== "Low-level"

    Write the steps in a function, and call it from the process:

    ```python title="docs/snippets/full/best-practices/readable_formulas_low_level.py:formulas"
    def courier_fee(length, width, height, weight):
        """The weight charged and the fee, for sizes in cm and a weight in kg."""
        # The size as a weight: the courier counts 5,000 cubic cm as 1 kg
        size_weight = length * width * height / 5000
        # The courier charges for the larger of the two weights
        charged = max(weight, size_weight)
        # 1.20 for each kg, but at least 4 and at most 15
        return charged, min(max(1.2 * charged, 4), 15)
    ```

Each line can then be checked on its own.

A [generator](../../generators/index.md) can say more than a formula: [`wave`](../../generators/time/wave.md) is clearer than a sine. For a loop or many branches, write a Python function. [When to Use Which Form](which-form.md) shows where YAML ends.

---

## Check the File Before a Run

Run [`desflow check`](../../cli/check.md) after each change:

=== "YAML"

    ```bash
    desflow check shop.yaml
    ```

=== "Builder"

    ```bash
    desflow check shop.py
    ```

=== "Low-level"

    ```bash
    desflow check shop_low_level.py
    ```

    It builds the parameters and the resources, but the processes do not start. So a mistake in a process shows only in a run.

It takes a moment. It finds mistakes that a run would find only after hours, such as text added to a number in a branch that is rarely taken. It also warns when a formula has more than 5 operations.

It cannot find a formula that fails only sometimes, such as a division by a number that is zero once in a thousand orders. So also run the model for a short time.

---

## Keep the Draws Repeatable

- **Set a `random_seed`.** Without one, the result cannot be repeated.
- **Do not use Python's `random` in your functions.** It does not follow the seed. Let desflow draw.
- **Give each kind of time its own distribution.** Each has its own random numbers, so a change to packing leaves the arrivals as they were. Two designs are then compared with the same customers.
- **Add new items at the end of a list.** One in the middle changes the random numbers of those after it.

[Randomness and Seeds](../../learn/first-model/randomness-and-seeds.md) shows why.

---

## Put Numbers That Change under Variables

Only a number with a [path](../live-runs-and-connectors/live-parameters.md#find-the-path) can change while the shop runs. A number inside a formula has none. So give a delivery fee a name: `variables: {delivery_fee: 5}` in YAML, or `app.add_variable("delivery_fee", 5)` in the builder. Its path is `Shop.variables.delivery_fee`. [Change Values During a Run](../live-runs-and-connectors/live-parameters.md) shows how to read and change it.

---

## Write a Test

A test states the expected results of the model:

=== "YAML"

    ```yaml title="docs/snippets/yaml/first_shop.yaml:tests"
    tests:
      # Run with: desflow test first_shop.yaml
      - name: seven_orders_in_20_seconds
        expect: {tasks.pack_order.finished: 7}
    ```

    ```bash
    desflow test first_shop.yaml
    ```

=== "Builder"

    The tests stand in a `tests.yaml` beside the file:

    ```yaml title="docs/snippets/learn/tests.yaml"
    # The tests of first_shop.py, which desflow test reads beside it
    tests:
      - name: seven_orders_in_20_seconds
        until: 20
        expect: {tasks.pack_order.finished: 7}
    ```

    ```bash
    desflow test first_shop.py
    ```

=== "Low-level"

    ```python title="docs/snippets/full/first-simulation/test_first_shop.py:test"
    from first_shop_low_level import SINKS, run

    from desflow import InMemoryEgress


    def test_seven_orders_in_20_seconds():
        memory = InMemoryEgress()
        SINKS[:] = [memory]
        run(factor=0)
        types = [row["event_type"] for row in memory.table("events").to_pylist()]
        assert types.count("order_packed") == 7
    ```

    ```bash
    pytest test_first_shop.py
    ```

The test fails when a change moves a result. [`desflow test`](../../cli/test.md) lists what it can expect. [Test a Model](../../how-to/analysis/test-a-model.md) shows more, and how to test [your own Python functions](../../how-to/analysis/test-a-model.md#write-a-unit-test).

[Common Mistakes](../../learn/concepts/common-mistakes.md) covers mistakes in studies, such as a decision from a single run.

---

## Full Files

??? example "Keep Formulas Short"

    === "YAML"

        ```yaml title="docs/snippets/full/best-practices/readable_formulas.yaml"
        # What the courier charges for a parcel, with one short formula for each var.
        #
        # A large, light parcel takes much room in the van, so the courier charges for its size.
        # Lengths are in cm, weights in kg and the fee in dollars.
        #
        # Run it with: desflow run readable_formulas.yaml

        simulation: {sim_id: Shop, factor: 0, random_seed: 7}

        egress:
          - {type: Console}

        arrivals:
          parcels: {gap: 90 s, max_events: 3, spawn: price_parcel}

        tasks:
          price_parcel:
            vars:
              # Measured at the packing bench
              length: {gen: uniform, low: 20, high: 60, decimals: 0}
              width: {gen: uniform, low: 15, high: 40, decimals: 0}
              height: {gen: uniform, low: 5, high: 30, decimals: 0}
              weight: {gen: uniform, low: 0.5, high: 6, decimals: 1}
              # The size as a weight: the courier counts 5,000 cubic cm as 1 kg
              size_weight: {gen: expr, expr: "length * width * height / 5000"}
              # The courier charges for the larger of the two weights
              charged: {gen: expr, expr: "max(weight, size_weight)"}
              # 1.20 for each kg, but at least 4 and at most 15
              fee: {gen: expr, expr: "clamp(1.2 * charged, 4, 15)"}
            payload:
              size_cm: {gen: expr, expr: "[length, width, height]"}
              weight_kg: {gen: var, name: weight}
              charged_kg: {gen: expr, expr: charged, decimals: 2}
              fee: {gen: expr, expr: fee, decimals: 2}
        ```

    === "Builder"

        ```python title="docs/snippets/full/best-practices/readable_formulas.py"
        """What the courier charges for a parcel, with one short line for each step, builder API.

        A large, light parcel takes much room in the van, so the courier charges for its size.
        Run it with: python readable_formulas.py
        """

        from desflow import ConsoleEgress, SimulationContext

        app = SimulationContext(sim_id="Shop", factor=0, random_seed=7)
        app.add_arrival("parcels", gap="90 s", max_events=3, spawn="price_parcel")


        def courier_fee(length, width, height, weight):
            """The weight charged and the fee, for sizes in cm and a weight in kg."""
            # The size as a weight: the courier counts 5,000 cubic cm as 1 kg
            size_weight = length * width * height / 5000
            # The courier charges for the larger of the two weights
            charged = max(weight, size_weight)
            # 1.20 for each kg, but at least 4 and at most 15
            return charged, min(max(1.2 * charged, 4), 15)


        def priced(sampler):
            """One parcel, measured at the packing bench, and what the courier charges."""

            def measure(name, low, high, decimals=None):
                # Each measure has a random sequence of its own
                draws = sampler.generator(f"tasks.price_parcel.vars.{name}")
                return round(draws.uniform(low, high), decimals)

            length = measure("length", 20, 60)
            width = measure("width", 15, 40)
            height = measure("height", 5, 30)
            weight = measure("weight", 0.5, 6, decimals=1)
            charged, fee = courier_fee(length, width, height, weight)
            return {
                "size_cm": [length, width, height],
                "weight_kg": weight,
                "charged_kg": round(charged, 2),
                "fee": round(fee, 2),
            }


        @app.task()
        def price_parcel(task_id, context):
            return priced(context.sampler)


        if __name__ == "__main__":
            app.add_egress(ConsoleEgress(format="json"))
            app.run(until="10 min")
        ```

    === "Low-level"

        ```python title="docs/snippets/full/best-practices/readable_formulas_low_level.py"
        """What the courier charges for a parcel, with one short line for each step, low-level API.

        A large, light parcel takes much room in the van, so the courier charges for its size.
        Run it with: python readable_formulas_low_level.py
        """

        from desflow import ConsoleEgress, SimParameter, SimulationContext


        def courier_fee(length, width, height, weight):
            """The weight charged and the fee, for sizes in cm and a weight in kg."""
            # The size as a weight: the courier counts 5,000 cubic cm as 1 kg
            size_weight = length * width * height / 5000
            # The courier charges for the larger of the two weights
            charged = max(weight, size_weight)
            # 1.20 for each kg, but at least 4 and at most 15
            return charged, min(max(1.2 * charged, 4), 15)


        def priced(sampler):
            """One parcel, measured at the packing bench, and what the courier charges."""

            def measure(name, low, high, decimals=None):
                # Each measure has a random sequence of its own
                draws = sampler.generator(f"tasks.price_parcel.vars.{name}")
                return round(draws.uniform(low, high), decimals)

            length = measure("length", 20, 60)
            width = measure("width", 15, 40)
            height = measure("height", 5, 30)
            weight = measure("weight", 0.5, 6, decimals=1)
            charged, fee = courier_fee(length, width, height, weight)
            return {
                "size_cm": [length, width, height],
                "weight_kg": weight,
                "charged_kg": round(charged, 2),
                "fee": round(fee, 2),
            }


        def parcels(env, sampler):
            """Three parcels, 90 seconds apart, each priced when it comes."""
            for task_id in range(3):
                yield env.timeout(90)
                key = f"parcels-{task_id + 1}"
                env.publish_event(key, priced(sampler), task="price_parcel", instance=task_id)
                env.stats.task_finished("price_parcel", task_id)


        def model(env, sampler):
            """Builds the shop in the environment it is given, and returns its arrivals."""
            env.registry.register_sim_parameter(SimParameter(sim_id="Shop"))
            return [env.process(parcels(env, sampler))]


        app = SimulationContext(sim_id="Shop", factor=0, random_seed=7)
        app.add_low_level(model)

        if __name__ == "__main__":
            app.add_egress(ConsoleEgress(format="json"))
            app.run(until="10 min")
        ```

??? example "Check the File Before a Run"

    === "YAML"

        Save it as `shop.yaml`:

        ```yaml title="docs/snippets/yaml/command_line_shop.yaml"
        # A small shop for the commands of the Command Line page that need a file with a
        # variable and a test. The packers come from PACKERS, 2 when it is not set.
        # Run it with: desflow run shop.yaml --sample 5
        simulation: {sim_id: Shop, factor: 0, random_seed: 42}

        resources:
          packers: {current_cap: "${PACKERS:-2}", max_cap: 5}

        services:
          packing: {dist: gamma, shape: 4, scale: 1 s}

        arrivals:
          orders: {dist: exponential, rate: 0.4, spawn: pack}

        tasks:
          pack:
            service: packing
            resource: packers
            payload: {event_type: order_packed}

        stats: basic

        run: {until: 10 min}

        # desflow test runs the model once at the seed and compares these statistics
        tests:
          - name: two packers
            expect:
              tasks.pack.finished: 224
              tasks.pack.wait_mean: {value: 2.299, within: 0.001}
        ```

    === "Builder"

        ```python title="docs/snippets/cli/shop.py"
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

    === "Low-level"

        ```python title="docs/snippets/cli/shop_low_level.py"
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

??? example "Write a Test"

    === "YAML"

        ```yaml title="docs/snippets/yaml/first_shop.yaml"
        # First Simulation tutorial: the shop as a blueprint.
        # Run it with: desflow run first_shop.yaml
        simulation:
          sim_id: Shop
          factor: 1.0  # 1 simulated second takes 1 real second
          random_seed: 42  # the same arrival times on every run

        resources:
          packers: {current_cap: 1, max_cap: 1}

        services:
          # Every order takes exactly 1.5 seconds to pack
          packing: {dist: constant, value: 1.5}

        arrivals:
          # One order every 2 seconds on average; each arrival spawns pack_order
          orders: {dist: exponential, rate: 0.5, spawn: pack_order}

        tasks:
          pack_order:
            service: packing
            resource: packers
            # The value of the finished event
            payload: {event_type: order_packed}

        egress:
          - {type: Console}

        run: {until: 20}

        tests:
          # Run with: desflow test first_shop.yaml
          - name: seven_orders_in_20_seconds
            expect: {tasks.pack_order.finished: 7}
        ```

    === "Builder"

        ```python title="docs/snippets/tutorials/first_shop.py"
        """The First Simulation tutorial: the shop, with the SimulationContext builder.

        One packer, orders arriving about every 2 seconds, and 1.5 seconds of packing per
        order. Every record is printed to the terminal.
        """

        import logging

        from desflow import ConsoleEgress, SimulationContext

        logging.basicConfig(
            level=logging.INFO, format="%(levelname)s [%(asctime)s] %(message)s"
        )

        app = (
            # 1 simulated second = 1 real second; a seed gives the same arrivals every run
            SimulationContext(sim_id="Shop", factor=1.0, random_seed=42)
            .add_resource("packers", current_cap=1, max_cap=1)
            # Every order takes exactly 1.5 seconds to pack
            .add_service("packing", dist="constant", value=1.5)
            # One order every 2 seconds on average; each arrival spawns pack_order
            .add_arrival("orders", dist="exponential", rate=0.5, spawn="pack_order")
        )


        @app.task(service_id="packing", resource_id="packers")
        def pack_order(task_id: int):
            # Requests a packer, waits the packing time, releases the packer.
            # The returned dictionary is the value of the finished event.
            return {"event_type": "order_packed"}


        app.add_egress(ConsoleEgress())

        if __name__ == "__main__":
            app.run(until=20)
        ```

        ```yaml title="docs/snippets/learn/tests.yaml"
        # The tests of first_shop.py, which desflow test reads beside it
        tests:
          - name: seven_orders_in_20_seconds
            until: 20
            expect: {tasks.pack_order.finished: 7}
        ```

    === "Low-level"

        ```python title="docs/snippets/tutorials/first_shop_low_level.py"
        """The First Simulation tutorial: the shop, on the low-level API.

        One packer, orders arriving about every 2 seconds, and 1.5 seconds of packing per
        order. Every record is printed to the terminal.
        """

        import logging

        from desflow import (
            CapacityConfig,
            ConsoleEgress,
            DistributionConfig,
            DynamicRealtimeEnvironment,
            DynamicResource,
            Sampler,
            SimParameter,
        )

        logging.basicConfig(
            level=logging.INFO, format="%(levelname)s [%(asctime)s] %(message)s"
        )

        PARAMS = SimParameter(
            sim_id="Shop",
            arrival={"orders": DistributionConfig(dist="exponential", rate=0.5)},
            service={"packing": DistributionConfig(dist="constant", value=1.5)},
            resources={"packers": CapacityConfig(current_cap=1, max_cap=1)},
        )
        SEED = 42  # the same arrival times on every run


        def pack_order(env, sampler, packers, key, task_id):
            """One order: wait for a packer, pack it, release the packer."""
            path_id = "Shop.service.packing"

            def publish(value):
                env.publish_event(key, value, task="pack_order", instance=task_id)

            publish(
                {"path_id": path_id, "sim_id": "Shop", "service": "packing", "status": "queued"}
            )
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
                service = env.registry.get_config(path_id)
                yield env.timeout(sampler.sample(service))
                publish({"event_type": "order_packed"})


        def order_generator(env, sampler, packers):
            """Starts one pack_order for every arrival, keyed orders-1, orders-2, ..."""
            arrival = env.registry.get_config("Shop.arrival.orders")
            task_id = 0
            while True:
                yield env.timeout(sampler.sample(arrival))
                key = f"orders-{task_id + 1}"
                env.process(pack_order(env, sampler, packers, key, task_id))
                task_id += 1


        SINKS = [ConsoleEgress()]  # passed to env.setup_egress in run below


        def run(until=20, factor=1.0):
            env = DynamicRealtimeEnvironment(factor=factor, strict=False)
            env.registry.register_sim_parameter(PARAMS)
            env.setup_egress(SINKS)

            packers = DynamicResource(env, "Shop", "packers")
            sampler = Sampler(seed=SEED)

            env.process(order_generator(env, sampler, packers))
            try:
                env.run(until=until)
            finally:
                env.teardown()
            return env


        if __name__ == "__main__":
            run()
        ```

        ```python title="docs/snippets/full/first-simulation/test_first_shop.py"
        """A test of the first shop. Run it with: pytest test_first_shop.py"""

        from first_shop_low_level import SINKS, run

        from desflow import InMemoryEgress


        def test_seven_orders_in_20_seconds():
            memory = InMemoryEgress()
            SINKS[:] = [memory]
            run(factor=0)
            types = [row["event_type"] for row in memory.table("events").to_pylist()]
            assert types.count("order_packed") == 7


        ```
