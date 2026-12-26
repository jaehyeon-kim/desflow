# Randomness and Seeds

Run a model twice and you can get two different answers, because its orders arrive at random. **Why do runs differ, and how do you get the same run again?** You need this to check a result, to show it to somebody else, and to compare two versions of a model fairly.

The model is the busy shop from [Queues and Capacity](queues-and-capacity.md) with 3 packers. Packing times now vary too, with `packing: {dist: normal, mean: 1.5 s, std: 0.5 s}`: 1.5 seconds on average, and most of them within half a second of that.

---

## Run Twice

A computer does not make truly random numbers. It works them out one after another from a starting number, the **seed**. The numbers look random, and the same seed always gives the same ones.

So two runs differ when they start from different seeds. If you give no seed, desflow picks a new one for each run and prints it, so that you can still repeat the run later. Save the files from [Full Files](#full-files) in one folder to try it:

=== "YAML"

    Leave `random_seed` out of the `simulation` section and run the blueprint twice. Each run logs its seed with the command that repeats it. Each run draws its own seed, so your number differs from this one:

    <!-- records: seed-line-yaml -->
    ```text
    No random_seed was given, so this run uses 3166812249. Repeat it with: desflow run randomness_and_seeds.yaml --seed 3166812249
    ```

=== "Builder"

    Leave `random_seed` out of `SimulationContext` and run the script twice. Each run logs its seed with the argument that repeats it. Each run draws its own seed, so your number differs from this one:

    <!-- records: seed-line-builder -->
    ```text
    No random_seed was given, so this run uses 3166812249. Pass random_seed=3166812249 to repeat it.
    ```

=== "Low-level"

    The low-level API never draws a seed for you: you pass one to `Sampler`. A `Sampler()` with no seed draws nothing at random, as [Arrivals and Services](../../user-guide/model-parts/arrivals-and-services.md#each-distribution-has-its-own-random-numbers) explains. To start from a new seed each run, draw one yourself, for example with `secrets.randbelow(2**32)`, and print it.

---

## Fix the Seed

Set the seed in the model, and every run is the same run:

=== "YAML"

    ```yaml title="docs/snippets/yaml/randomness_and_seeds.yaml:seed"
    # The same random numbers on every run; leave it out to draw a new seed
    random_seed: 42
    ```

    `desflow run randomness_and_seeds.yaml --seed 7` runs with another seed without editing the file; `--seed` overrides `random_seed`.

=== "Builder"

    ```python title="docs/snippets/tutorials/randomness_and_seeds.py:seed"
    # The same random numbers on every run; leave it out to draw a new seed
    SimulationContext(sim_id="Shop", factor=0, random_seed=42)
    ```

=== "Low-level"

    ```python title="docs/snippets/tutorials/randomness_and_seeds_low_level.py:seed"
    # The same random numbers on every run, passed to Sampler(seed=SEED) in run below
    SEED = 42
    ```

Follow one order to see it. The twelfth order has these three records on every run with the seed 42, on your machine too:

<!-- records: twelfth-order -->
```text
[EVT] {'sim_ts': 7.549626752406978, 'timestamp': '...', 'key': 'orders-12', 'task': 'pack_order', 'instance': 11, 'value': {'path_id': 'Shop.service.packing', 'sim_id': 'Shop', 'service': 'packing', 'status': 'queued'}}
[EVT] {'sim_ts': 7.549626752406978, 'timestamp': '...', 'key': 'orders-12', 'task': 'pack_order', 'instance': 11, 'value': {'path_id': 'Shop.service.packing', 'sim_id': 'Shop', 'service': 'packing', 'status': 'started'}}
[EVT] {'sim_ts': 8.080484400652141, 'timestamp': '...', 'key': 'orders-12', 'task': 'pack_order', 'instance': 11, 'value': {'event_type': 'order_packed'}}
```

It arrives at 7.550, starts at once and is packed at 8.080.

---

## Add Returns

Now change the model. The shop also takes in returned parcels, one every 5 seconds on average, and notes each one as it arrives. The packers have nothing to do with them:

=== "YAML"

    ```yaml title="docs/snippets/yaml/randomness_and_seeds.yaml:returns" hl_lines="4 8 9"
    arrivals:
      orders: {dist: exponential, rate: 1.8, spawn: pack_order}
      # Returned parcels: one every 5 seconds on average
      returns: {dist: exponential, rate: 0.2, spawn: receive_return}

    tasks:
      # A return is recorded as it arrives; it does not use a packer
      receive_return:
        payload: {event_type: return_received}
    ```

=== "Builder"

    ```python title="docs/snippets/tutorials/randomness_and_seeds.py:returns"
    # Returned parcels: one every 5 seconds on average
    app.add_arrival("returns", dist="exponential", rate=0.2)


    @app.task()
    def receive_return(task_id: int):
        # A return is recorded as it arrives; it does not use a packer
        return {"event_type": "return_received"}


    @app.arrival_loop("returns")
    def return_generator(context: SimulationContext):
        task_id = 0
        while True:
            parcel = yield context.wait_for_arrival("returns")
            context.spawn(receive_return(task_id, entity=parcel))
            task_id += 1
    ```

=== "Low-level"

    ```python title="docs/snippets/tutorials/randomness_and_seeds_low_level.py:returns"
    # Returned parcels: one every 5 seconds on average
    PARAMS.arrival["returns"] = DistributionConfig(dist="exponential", rate=0.2)


    def return_generator(env, sampler):
        """Records each return as it arrives; it does not use a packer."""
        # Once registered, the config draws from sampler.generator("arrival.returns")
        arrival = env.registry.get_config("Shop.arrival.returns")
        task_id = 0
        while True:
            yield env.timeout(sampler.sample(arrival))
            key = f"returns-{task_id + 1}"
            value = {"event_type": "return_received"}
            env.publish_event(key, value, task="receive_return", instance=task_id)
            task_id += 1
    ```

    `Sampler(seed=SEED)` makes one generator per name, `sampler.generator("arrival.returns")`, from the seed and the name. The registry names each distribution it registers by its path without the sim id, such as `arrival.returns`. `sampler.sample(config)` draws from the generator of that name. Your own code can take a sequence of its own the same way.

Run it again with the seed 42. `orders-12` has the same three records at the same times. That is not obvious: the returns need random numbers too, so you might expect them to use up numbers that the orders had before.

They do not, because every arrival and every service has a sequence of random numbers of its own, made from the seed and its name:

![With the seed 42, the first run draws arrival.orders and service.packing; the second run, with returns added, draws the same numbers from those two streams and adds a stream of its own, arrival.returns](../../assets/diagrams/seed-sequences.png)

This is what makes a comparison fair. Suppose you add a packer and the wait falls. Both runs had the same orders at the same moments, so the packer caused the difference, and not luck. [Comparing Designs](../studies/comparing-designs.md) builds on this.

One thing to remember: the name is part of the sequence. If you rename the service `packing`, it draws other numbers, and the same seed gives slightly different results.

---

## Key Takeaways

- Runs differ because they start from different seeds. The same seed gives the same run.
- A run without a seed prints the one it picked, so you can repeat it.
- Each arrival and service has random numbers of its own, so adding a part leaves the others as they were. Renaming a part changes its numbers.

[Common Mistakes](../concepts/common-mistakes.md#choosing-a-normal-or-uniform-by-habit) says why the `normal` distribution, used here only to make packing times vary, is a poor choice for a real one. [Arrivals and Services](../../user-guide/model-parts/arrivals-and-services.md#repeat-a-run) has the exact rules for seeds.

---

## Full Files

??? example "Full files"

    === "YAML"

        ```yaml title="docs/snippets/yaml/randomness_and_seeds.yaml"
        # The Randomness and Seeds tutorial: the busy shop, seeded, with returns.
        # Run it with: desflow run randomness_and_seeds.yaml
        simulation:
          sim_id: Shop
          factor: 0
          # The same random numbers on every run; leave it out to draw a new seed
          random_seed: 42

        resources:
          packers: {current_cap: 3, max_cap: 10}

        services:
          # Packing varies: 1.5 seconds on average, with a standard deviation of 0.5
          packing: {dist: normal, mean: 1.5 s, std: 0.5 s}

        arrivals:
          orders: {dist: exponential, rate: 1.8, spawn: pack_order}
          # Returned parcels: one every 5 seconds on average
          returns: {dist: exponential, rate: 0.2, spawn: receive_return}

        tasks:
          # A return is recorded as it arrives; it does not use a packer
          receive_return:
            payload: {event_type: return_received}
          pack_order:
            service: packing
            resource: packers
            payload: {event_type: order_packed}

        egress:
          - {type: Console}

        run: {until: 1 min}
        ```

    === "Builder"

        ```python title="docs/snippets/tutorials/randomness_and_seeds.py"
        """The Randomness and Seeds tutorial: the busy shop, seeded, with returns, builder.

        Orders arrive at 1.8 a second, and three packers pack each in 1.5 seconds on average,
        with a standard deviation of 0.5 seconds. Returned parcels arrive every 5 seconds on
        average and are recorded as they arrive. Every record is printed to the terminal.
        """

        import logging

        from desflow import ConsoleEgress, SimulationContext

        logging.basicConfig(
            level=logging.INFO, format="%(levelname)s [%(asctime)s] %(message)s"
        )

        app = (
            # The same random numbers on every run; leave it out to draw a new seed
            SimulationContext(sim_id="Shop", factor=0, random_seed=42)
            .add_resource("packers", current_cap=3, max_cap=10)
            # Packing varies: 1.5 seconds on average, with a standard deviation of 0.5
            .add_service("packing", dist="normal", mean=1.5, std=0.5)
            .add_arrival("orders", dist="exponential", rate=1.8)
            .add_egress(ConsoleEgress())
        )


        @app.task(service_id="packing", resource_id="packers")
        def pack_order(task_id: int):
            return {"event_type": "order_packed"}


        @app.arrival_loop("orders")
        def order_generator(context: SimulationContext):
            task_id = 0
            while True:
                order = yield context.wait_for_arrival("orders")
                context.spawn(pack_order(task_id, entity=order))
                task_id += 1


        # Returned parcels: one every 5 seconds on average
        app.add_arrival("returns", dist="exponential", rate=0.2)


        @app.task()
        def receive_return(task_id: int):
            # A return is recorded as it arrives; it does not use a packer
            return {"event_type": "return_received"}


        @app.arrival_loop("returns")
        def return_generator(context: SimulationContext):
            task_id = 0
            while True:
                parcel = yield context.wait_for_arrival("returns")
                context.spawn(receive_return(task_id, entity=parcel))
                task_id += 1


        if __name__ == "__main__":
            app.run(until="1 min")
        ```

    === "Low-level"

        ```python title="docs/snippets/tutorials/randomness_and_seeds_low_level.py"
        """The Randomness and Seeds tutorial: the busy shop, seeded, with returns, low-level.

        Orders arrive at 1.8 a second, and three packers pack each in 1.5 seconds on average,
        with a standard deviation of 0.5 seconds. Returned parcels arrive every 5 seconds on
        average and are recorded as they arrive. Every record is printed to the terminal.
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
            arrival={"orders": DistributionConfig(dist="exponential", rate=1.8)},
            # Packing varies: 1.5 seconds on average, with a standard deviation of 0.5
            service={"packing": DistributionConfig(dist="normal", mean=1.5, std=0.5)},
            resources={"packers": CapacityConfig(current_cap=3, max_cap=10)},
        )
        # The same random numbers on every run, passed to Sampler(seed=SEED) in run below
        SEED = 42


        def pack_order(env, sampler, packers, key, task_id):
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
                yield env.timeout(sampler.sample(env.registry.get_config(path_id)))
                publish({"event_type": "order_packed"})


        def order_generator(env, sampler, packers):
            arrival = env.registry.get_config("Shop.arrival.orders")
            task_id = 0
            while True:
                yield env.timeout(sampler.sample(arrival))
                env.process(pack_order(env, sampler, packers, f"orders-{task_id + 1}", task_id))
                task_id += 1


        # Returned parcels: one every 5 seconds on average
        PARAMS.arrival["returns"] = DistributionConfig(dist="exponential", rate=0.2)


        def return_generator(env, sampler):
            """Records each return as it arrives; it does not use a packer."""
            # Once registered, the config draws from sampler.generator("arrival.returns")
            arrival = env.registry.get_config("Shop.arrival.returns")
            task_id = 0
            while True:
                yield env.timeout(sampler.sample(arrival))
                key = f"returns-{task_id + 1}"
                value = {"event_type": "return_received"}
                env.publish_event(key, value, task="receive_return", instance=task_id)
                task_id += 1


        def run(until=60, factor=0.0):
            env = DynamicRealtimeEnvironment(factor=factor)
            env.registry.register_sim_parameter(PARAMS)
            env.setup_egress([ConsoleEgress()])
            packers = DynamicResource(env, "Shop", "packers")
            sampler = Sampler(seed=SEED)
            env.process(order_generator(env, sampler, packers))
            env.process(return_generator(env, sampler))
            try:
                env.run(until=until)
            finally:
                env.teardown()
            return env


        if __name__ == "__main__":
            run()
        ```
