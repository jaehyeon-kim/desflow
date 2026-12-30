# YAML or Python

A model has three forms: a YAML file, a Python script that uses the builder, or a Python script that uses the low-level API. All three give the same simulation. This page compares them.

---

## Which to Choose

| | YAML Blueprint | Builder API | Low-level API |
|---|---|---|---|
| **You write** | a file that describes the shop | Python that describes the shop | every step yourself, as in SimPy |
| **You run it with** | `desflow run shop.yaml` | `desflow run shop.py`, or `app.run()` in the file | `desflow run shop.py`, or `env.run()` in the file |
| **It is best when** | you change numbers between runs, or others read the model | most of the model is logic of your own, or a loop builds it | the builder cannot do what you need |
| **You give up** | loops and functions, but the file can call Python | the short file | everything that is done for you: queueing, records, statistics. [`desflow explain`](../cli/explain.md) cannot read it |

**For an existing SimPy program,** keep it, and [change one line](../reference/simpy/coming-from-simpy.md#start-with-one-line): it then runs on the low-level API with the same numbers. For a new model, or for the statistics that desflow keeps for you, start with YAML, and take the builder when much of it is Python logic.

The packing of one order looks like this in each:

=== "YAML"

    ```yaml title="docs/snippets/yaml/first_shop.yaml:order"
    tasks:
      pack_order:
        service: packing
        resource: packers
        # The value of the finished event
        payload: {event_type: order_packed}
    ```

    `spawn: pack_order` on the arrival starts the task for every order. `payload` is what the last record says. Every task needs one, and you choose what is in it.

=== "Builder"

    ```python title="docs/snippets/tutorials/first_shop.py:order"
    @app.task(service_id="packing", resource_id="packers")
    def pack_order(task_id: int):
        # Requests a packer, waits the packing time, releases the packer.
        # The returned dictionary is the value of the finished event.
        return {"event_type": "order_packed"}
    ```

    `@app.task` publishes the three events and handles the packer for you. `spawn="pack_order"` on the arrival starts the task for every order.

=== "Low-level"

    ```python title="docs/snippets/tutorials/first_shop_low_level.py:order"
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
    ```

**Start with YAML.** It is the shortest, `desflow check` finds your mistakes before a run, and [it can call Python](../build-a-model/custom-logic-in-code/call-python-from-yaml.md) where you need a function. [When to Use Which Form](../build-a-model/ways-to-write-it/when-to-use-which-form.md) shows, with examples, when to stay in YAML and when to move to Python.

---

## Change the Form Later

The three are layers. A YAML file makes the calls that a builder script would make, and the builder writes what you would write by hand with the low-level API:

![A YAML blueprint makes the builder calls a script would make; the builder's run() compiles a SimParameter, builds the DynamicRealtimeEnvironment and starts the SimPy processes, which is what a low-level script writes by hand](../assets/diagrams/ways-to-write.png)

So you can mix them. A YAML file can use a Python function, and a builder model can run a process written with SimPy. [First Simulation](../learn/first-model/first-simulation.md) shows one model in all three, side by side.

---

## Related Pages

- [YAML Blueprints](../build-a-model/ways-to-write-it/yaml-blueprints.md), [Builder API](../build-a-model/ways-to-write-it/builder-api.md) or [Low-level API](../build-a-model/ways-to-write-it/low-level-api.md), for the way you chose.
- [Best Practices](../build-a-model/best-practices.md), to keep the model easy to read, repeat and test.
- [Drive a Run from Python](../build-a-model/time-and-run-control/drive-a-run-from-python.md#steps-of-run), for what happens during a run.

---

## Full Files

??? example "Full files"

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
