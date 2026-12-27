# Add Resources Mid-run

A resource can be added while the model runs. This page adds gift wrappers to a shop at 12 seconds, in two ways:

- **Resource known before the run:** declare it with no units, and give it units later. This is the usual case.
- **Resource not known before the run:** a process creates it.

A [family of resources](../../user-guide/resources/units-and-queues.md#several-resources-of-one-kind) needs neither: each member is made when it is first used.

---

## Before You Start

- [Low-level API](../../user-guide/writing-a-model/low-level-api.md) explains how to register parameters and create resources.
- [Change Values During a Run](../../user-guide/live-runs-and-connectors/live-parameters.md) explains the registry paths a resource reads.
- [Processes](../../user-guide/tasks-and-processes/processes.md) shows how a blueprint and the builder run a process.

---

## Steps

### Declare the Resource with No Units

This way needs no Python. Declare the wrappers with `current_cap: 0`. An order that needs them waits in the queue. A scenario step gives them units, and the work begins. The `record` of the step writes down when that was:

=== "YAML"

    ```yaml title="docs/snippets/yaml/dynamic_topology_scenario.yaml:scenario"
    resources:
      packers: {current_cap: 1, max_cap: 5}
      # No units yet: an order that asks for one waits
      wrappers: {current_cap: 0, max_cap: 5}

    scenario:
      # At 12 seconds the wrappers get 2 units, and the step records what it did
      - at: 12
        path: Shop.resources.wrappers.current_cap
        value: 2
        record: {status: wrappers_added, capacity: 2}
    ```

=== "Builder"

    ```python title="docs/snippets/guides/dynamic_topology_scenario_builder.py:scenario"
    # No units yet: an order that asks for one waits
    app.add_resource("wrappers", current_cap=0, max_cap=5)
    # At 12 seconds the wrappers get 2 units, and the step records what it did
    app.add_step(
        at=12,
        path="Shop.resources.wrappers.current_cap",
        value=2,
        record={"status": "wrappers_added", "capacity": 2},
    )
    ```

=== "Low-level"

    ```python title="docs/snippets/guides/dynamic_topology_scenario_low_level.py:scenario"
    PARAMS = SimParameter(
        sim_id="Shop",
        resources={
            "packers": CapacityConfig(current_cap=1, max_cap=5),
            # No units yet: an order that asks for one waits
            "wrappers": CapacityConfig(current_cap=0, max_cap=5),
        },
    )
    # At 12 seconds the wrappers get 2 units, and the step records what it did
    SCHEDULE = [
        Step(
            at=12,
            path="Shop.resources.wrappers.current_cap",
            value=2,
            record={"status": "wrappers_added", "capacity": 2},
        )
    ]
    ```

The packers finish orders at 7, 11, 15 and 19 seconds, and the wrappers at 15 and 19.

### Create the Resource in a Process

A process can make a resource that is not known before the run. It does four things:

- It keeps the resources in a dictionary, so that the code that starts new work also finds the new one.
- It registers a `SimParameter` that holds only the new resource. The registry then has its paths, such as `Shop.resources.wrappers.current_cap`.
- It creates the `DynamicResource`, which reads its number of units from those paths, and adds it to the dictionary.
- It starts work on it, as on any other resource.

![A supervisor process registers the new wrappers paths in the registry, creates a DynamicResource for them, and new workers request the wrappers](../../assets/diagrams/topology-change.png)

In YAML and in the Builder, the supervisor is a process that receives the `context`, and `context.env` is the environment. In the low-level API it is a process of the script:

=== "YAML"

    ```yaml title="docs/snippets/yaml/dynamic_topology.yaml:shop"
    simulation: {sim_id: Shop, factor: 0}

    egress:
      - {type: Console}

    resources:
      packers: {current_cap: 1, max_cap: 5}

    processes:
      # Called as supervisor(context); it adds the wrappers during the run
      - {function: !python dynamic_topology_logic.supervisor}

    run: {until: 20 s}
    ```

    `dynamic_topology_logic.py` beside it holds the supervisor:

    ```python title="docs/snippets/yaml/dynamic_topology_logic.py:supervisor"
    def supervisor(context):
        """Starts a task on every resource each round, and adds the wrappers at 12 s."""
        env = context.env  # the environment, as a low-level script has it
        resources = {"packers": context.get_resource("packers")}
        job_id = 0
        while True:
            yield env.timeout(NEW_TASKS_EVERY)
            if env.now >= ADD_WRAPPERS_AT and "wrappers" not in resources:
                env.registry.register_sim_parameter(
                    SimParameter(
                        sim_id="Shop",
                        resources={"wrappers": CapacityConfig(current_cap=2, max_cap=5)},
                    )
                )
                resources["wrappers"] = DynamicResource(env, "Shop", "wrappers")
                env.publish_event(
                    "supervisor",
                    {
                        "status": "wrappers_added",
                        "capacity": resources["wrappers"].capacity,
                    },
                )
            for name in list(resources):
                env.process(worker(env, resources, name, job_id))
            job_id += 1
    ```

=== "Builder"

    ```python title="docs/snippets/guides/dynamic_topology_builder.py:shop"
    app = (
        SimulationContext(sim_id="Shop", factor=0)
        .add_egress(ConsoleEgress())
        .add_resource("packers", current_cap=1, max_cap=5)
        # Called as supervisor(context); it adds the wrappers during the run
        .add_process(supervisor)
    )
    ```

    `supervisor` is the function in `dynamic_topology_logic.py`, which the YAML tab shows.

=== "Low-level"

    ```python title="docs/snippets/guides/dynamic_topology.py:add"
    # Give the gift wrappers their registry paths, then create the resource
    # that reads its capacity from them.
    env.registry.register_sim_parameter(
        SimParameter(
            sim_id="Shop",
            resources={"wrappers": CapacityConfig(current_cap=2, max_cap=5)},
        )
    )
    resources["wrappers"] = DynamicResource(env, "Shop", "wrappers")
    ```

---

## Check the Result

Run `desflow run dynamic_topology.yaml`, `python dynamic_topology_builder.py` or `python dynamic_topology.py`. Each runs 20 simulated seconds at once, and the three print the same events:

- Every 4 seconds the supervisor starts one task on each resource it has. Each task publishes `queued`, `started` and `finished` with the resource it used, and takes 3 seconds.
- At 12 seconds the supervisor publishes `{"status": "wrappers_added", "capacity": 2}`, and `wrappers-2` starts in the same round.

From now on the number of wrappers can be changed like any other value, at `Shop.resources.wrappers.current_cap`. [Change Values During a Run](../../user-guide/live-runs-and-connectors/live-parameters.md) shows how.

---

## Full Files

??? example "Full files"

    === "YAML"

        ```yaml title="docs/snippets/yaml/dynamic_topology.yaml"
        # The Add Resources Mid-run guide: a supervisor adds gift wrappers at 12 seconds.
        # Run it with: desflow run dynamic_topology.yaml, beside dynamic_topology_logic.py
        simulation: {sim_id: Shop, factor: 0}

        egress:
          - {type: Console}

        resources:
          packers: {current_cap: 1, max_cap: 5}

        processes:
          # Called as supervisor(context); it adds the wrappers during the run
          - {function: !python dynamic_topology_logic.supervisor}

        run: {until: 20 s}
        ```

        ```python title="docs/snippets/yaml/dynamic_topology_logic.py"
        """The Add Resources Mid-run guide: the supervisor process of the blueprint and the
        builder, which adds the gift wrappers during the run.

        dynamic_topology.yaml names `supervisor` with !python, and dynamic_topology_builder.py
        adds it with add_process.
        """

        from desflow import CapacityConfig, DynamicResource, SimParameter

        WORK = 3.0  # seconds each task takes
        NEW_TASKS_EVERY = 4.0  # seconds between rounds of new tasks
        ADD_WRAPPERS_AT = 12.0  # simulation time at which the gift wrappers are added


        def worker(env, resources, name, job_id):
            resource = resources[name]
            key = f"{name}-{job_id}"
            env.publish_event(key, {"resource": name, "status": "queued"})
            with resource.request() as req:
                yield req
                env.publish_event(key, {"resource": name, "status": "started"})
                yield env.timeout(WORK)
                env.publish_event(key, {"resource": name, "status": "finished"})


        def supervisor(context):
            """Starts a task on every resource each round, and adds the wrappers at 12 s."""
            env = context.env  # the environment, as a low-level script has it
            resources = {"packers": context.get_resource("packers")}
            job_id = 0
            while True:
                yield env.timeout(NEW_TASKS_EVERY)
                if env.now >= ADD_WRAPPERS_AT and "wrappers" not in resources:
                    env.registry.register_sim_parameter(
                        SimParameter(
                            sim_id="Shop",
                            resources={"wrappers": CapacityConfig(current_cap=2, max_cap=5)},
                        )
                    )
                    resources["wrappers"] = DynamicResource(env, "Shop", "wrappers")
                    env.publish_event(
                        "supervisor",
                        {
                            "status": "wrappers_added",
                            "capacity": resources["wrappers"].capacity,
                        },
                    )
                for name in list(resources):
                    env.process(worker(env, resources, name, job_id))
                job_id += 1


        ```

    === "Builder"

        ```python title="docs/snippets/guides/dynamic_topology_builder.py"
        """The Add Resources Mid-run guide, builder API: a supervisor adds gift wrappers at
        12 seconds.

        Run it with: python dynamic_topology_builder.py, beside dynamic_topology_logic.py
        """

        import logging

        from desflow import ConsoleEgress, SimulationContext
        from dynamic_topology_logic import supervisor

        logging.basicConfig(level=logging.INFO)

        app = (
            SimulationContext(sim_id="Shop", factor=0)
            .add_egress(ConsoleEgress())
            .add_resource("packers", current_cap=1, max_cap=5)
            # Called as supervisor(context); it adds the wrappers during the run
            .add_process(supervisor)
        )

        if __name__ == "__main__":
            app.run(until=20.0)
        ```

        It imports `supervisor` from `dynamic_topology_logic.py`, which the YAML tab shows.

    === "Low-level"

        ```python title="docs/snippets/guides/dynamic_topology.py"
        import logging

        from desflow import (
            CapacityConfig,
            ConsoleEgress,
            DynamicRealtimeEnvironment,
            DynamicResource,
            SimParameter,
        )

        logging.basicConfig(level=logging.INFO)

        WORK = 3.0  # seconds each task takes
        NEW_TASKS_EVERY = 4.0  # seconds between rounds of new tasks
        ADD_WRAPPERS_AT = 12.0  # simulation time at which the gift wrappers are added

        PARAMS = SimParameter(
            sim_id="Shop",
            resources={"packers": CapacityConfig(current_cap=1, max_cap=5)},
        )


        def worker(env, resources, name, job_id):
            resource = resources[name]
            key = f"{name}-{job_id}"
            env.publish_event(key, {"resource": name, "status": "queued"})
            with resource.request() as req:
                yield req
                env.publish_event(key, {"resource": name, "status": "started"})
                yield env.timeout(WORK)
                env.publish_event(key, {"resource": name, "status": "finished"})


        def supervisor(env, resources):
            job_id = 0
            while True:
                yield env.timeout(NEW_TASKS_EVERY)

                if env.now >= ADD_WRAPPERS_AT and "wrappers" not in resources:
                    # Give the gift wrappers their registry paths, then create the resource
                    # that reads its capacity from them.
                    env.registry.register_sim_parameter(
                        SimParameter(
                            sim_id="Shop",
                            resources={"wrappers": CapacityConfig(current_cap=2, max_cap=5)},
                        )
                    )
                    resources["wrappers"] = DynamicResource(env, "Shop", "wrappers")
                    env.publish_event(
                        "supervisor",
                        {
                            "status": "wrappers_added",
                            "capacity": resources["wrappers"].capacity,
                        },
                    )

                # One new task for every resource that exists now.
                for name in list(resources):
                    env.process(worker(env, resources, name, job_id))
                job_id += 1


        def run(until=20.0, factor=0):
            env = DynamicRealtimeEnvironment(factor=factor)
            env.registry.register_sim_parameter(PARAMS)
            env.setup_egress([ConsoleEgress()])

            resources = {"packers": DynamicResource(env, "Shop", "packers")}
            env.process(supervisor(env, resources))
            try:
                env.run(until=until)
            finally:
                env.teardown()  # flushes the buffers and stops the threads
            return resources


        if __name__ == "__main__":
            run()
        ```

??? example "Add the station with a scenario"

    === "YAML"

        ```yaml title="docs/snippets/yaml/dynamic_topology_scenario.yaml"
        # The Add Resources Mid-run guide: the gift wrappers exist from the start with no units,
        # and a scenario step gives them 2 units at 12 seconds. Run it with:
        # desflow run dynamic_topology_scenario.yaml --stdout
        simulation: {sim_id: Shop, factor: 0, random_seed: 42}

        resources:
          packers: {current_cap: 1, max_cap: 5}
          # No units yet: an order that asks for one waits
          wrappers: {current_cap: 0, max_cap: 5}

        scenario:
          # At 12 seconds the wrappers get 2 units, and the step records what it did
          - at: 12
            path: Shop.resources.wrappers.current_cap
            value: 2
            record: {status: wrappers_added, capacity: 2}

        arrivals:
          pack_rounds: {dist: constant, value: 4, spawn: pack_job}
          wrap_rounds: {dist: constant, value: 4, first_at: 12, spawn: wrap_job}

        tasks:
          pack_job:
            resource: packers
            service_time: 3
            payload: {resource: packers, status: finished}
          wrap_job:
            resource: wrappers
            service_time: 3
            payload: {resource: wrappers, status: finished}

        run: {until: 20}
        ```

    === "Builder"

        ```python title="docs/snippets/guides/dynamic_topology_scenario_builder.py"
        """The Add Resources Mid-run guide, builder API: the gift wrappers exist from the start
        with no units, and a scenario step gives them 2 units at 12 seconds.

        `build()` returns the app. Run it with: python dynamic_topology_scenario_builder.py
        """

        from desflow import SimulationContext


        def build() -> SimulationContext:
            app = SimulationContext(sim_id="Shop", factor=0)
            app.add_resource("packers", current_cap=1, max_cap=5)
            # No units yet: an order that asks for one waits
            app.add_resource("wrappers", current_cap=0, max_cap=5)
            # At 12 seconds the wrappers get 2 units, and the step records what it did
            app.add_step(
                at=12,
                path="Shop.resources.wrappers.current_cap",
                value=2,
                record={"status": "wrappers_added", "capacity": 2},
            )
            app.add_arrival("pack_rounds", "constant", value=4, spawn="pack_job")
            app.add_arrival("wrap_rounds", "constant", value=4, first_at=12, spawn="wrap_job")

            @app.task(name="pack_job", resource_id="packers", service_time=3)
            def pack_job(task_id):
                return {"resource": "packers", "status": "finished"}

            @app.task(name="wrap_job", resource_id="wrappers", service_time=3)
            def wrap_job(task_id):
                return {"resource": "wrappers", "status": "finished"}

            return app


        if __name__ == "__main__":
            build().run(until=20)
        ```

    === "Low-level"

        ```python title="docs/snippets/guides/dynamic_topology_scenario_low_level.py"
        """The Add Resources Mid-run guide, low-level API: the gift wrappers exist from the
        start with no units, and `run_scenario` gives them 2 units at 12 seconds.

        `build(env)` starts the processes, and `run()` runs them for 20 seconds.
        """

        from desflow import (
            CapacityConfig,
            ConsoleEgress,
            DynamicRealtimeEnvironment,
            DynamicResource,
            SimParameter,
            Step,
            run_scenario,
        )

        UNTIL = 20
        PARAMS = SimParameter(
            sim_id="Shop",
            resources={
                "packers": CapacityConfig(current_cap=1, max_cap=5),
                # No units yet: an order that asks for one waits
                "wrappers": CapacityConfig(current_cap=0, max_cap=5),
            },
        )
        # At 12 seconds the wrappers get 2 units, and the step records what it did
        SCHEDULE = [
            Step(
                at=12,
                path="Shop.resources.wrappers.current_cap",
                value=2,
                record={"status": "wrappers_added", "capacity": 2},
            )
        ]


        def build(env: DynamicRealtimeEnvironment) -> None:
            resources = {
                "packers": DynamicResource(env, "Shop", "packers"),
                "wrappers": DynamicResource(env, "Shop", "wrappers"),
            }

            def serve(key, name, task, task_id):
                env.publish_event(key, {"status": "queued"}, task=task, instance=task_id)
                with resources[name].request() as request:
                    yield request
                    env.publish_event(key, {"status": "started"}, task=task, instance=task_id)
                    yield env.timeout(3)
                    env.publish_event(
                        key,
                        {"resource": name, "status": "finished"},
                        task=task,
                        instance=task_id,
                    )

            def rounds(arrival, name, task, first):
                yield env.timeout(first)
                number = 0
                while True:
                    env.process(serve(f"{arrival}-{number + 1}", name, task, number))
                    number += 1
                    yield env.timeout(4)

            env.process(rounds("pack_rounds", "packers", "pack_job", 4))
            env.process(rounds("wrap_rounds", "wrappers", "wrap_job", 12))
            env.process(run_scenario(env, SCHEDULE, until=UNTIL))


        def run(egress=None):
            env = DynamicRealtimeEnvironment(factor=0)
            env.registry.register_sim_parameter(PARAMS)
            env.setup_egress(egress or [ConsoleEgress()])
            build(env)
            try:
                env.run(until=UNTIL)
            finally:
                env.teardown()


        if __name__ == "__main__":
            run()
        ```
