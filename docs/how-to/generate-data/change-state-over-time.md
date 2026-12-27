# Change State Over Time

An entity can move between states, each with its own length. This page makes three packing stations that run, slow down and stop. Each record holds the state of its station.

---

## Before You Start

- Copy the YAML or Python file from [Full Files](#full-files), at the end of the page, into a folder of your own, and run the commands there.
- [First Simulation](../../learn/first-model/first-simulation.md) explains arrivals, tasks and records.
- [Task Flow, Routing and Rework](../../user-guide/model-parts/task-flow.md) explains `next` and `weights`.

---

## Steps

### Start the Stations

`initial: 3` starts three stations at once, in the task `running`. `key` names them `station-1` to `station-3`.

=== "YAML"

    ```yaml title="docs/snippets/generate-data/change_state_over_time.yaml:arrivals" hl_lines="3 4"
    arrivals:
      stations:
        initial: 3
        spawn: running
        key: {gen: sequence, start: 1, format: "station-{}"}
    ```

=== "Builder"

    ```python title="docs/snippets/generate-data/change_state_over_time_builder.py:arrival"
    app.add_initial_arrival(
        "stations", 3, spawn="running", key=lambda n: f"station-{n}"
    )
    ```

=== "Low-level"

    ```python title="docs/snippets/generate-data/change_state_over_time_low_level.py:arrival"
    sampler = Sampler(seed=42)
    routers = {
        state: Router(rule, rng=sampler.generator(f"route.{state}"))
        for state, rule in NEXT.items()
        if isinstance(rule, Next)
    }
    counts = {state: 0 for state in DWELL}
    ```

### Write a Task for Each State

**Each state is a task.** `service_time` is how long the state lasts, and `next` sets what follows. After `running` and `slow`, it is chosen by `weights`. After `stopped` it is always `slow`, so a station never goes straight back to full speed.

=== "YAML"

    ```yaml title="docs/snippets/generate-data/change_state_over_time.yaml:tasks" hl_lines="3 8 21"
    tasks:
      running:
        service_time: 300
        payload:
          station: {gen: entity}
          state: running
        next:
          weights: {running: 85, slow: 15}
      slow:
        service_time: 120
        payload:
          station: {gen: entity}
          state: slow
        next:
          weights: {running: 55, slow: 25, stopped: 20}
      stopped:
        service_time: 240
        payload:
          station: {gen: entity}
          state: stopped
        next: slow
    ```

=== "Builder"

    ```python title="docs/snippets/generate-data/change_state_over_time_builder.py:payload"
    def state(name):
        return Template(
            {"station": {"gen": "entity"}, "state": name}, name=f"tasks.{name}"
        )

    running, slow, stopped = state("running"), state("slow"), state("stopped")

    @app.task(
        name="running",
        service_time=300,
        next=Next(weights={"running": 85, "slow": 15}),
    )
    def running_task(task_id):
        """The station is running."""
        return running

    @app.task(
        name="slow",
        service_time=120,
        next=Next(weights={"running": 55, "slow": 25, "stopped": 20}),
    )
    def slow_task(task_id):
        """The station is slow."""
        return slow

    @app.task(name="stopped", service_time=240, next="slow")
    def stopped_task(task_id):
        """The station is stopped."""
        return stopped
    ```

=== "Low-level"

    ```python title="docs/snippets/generate-data/change_state_over_time_low_level.py:states"
    DWELL = {"running": 300, "slow": 120, "stopped": 240}  # seconds in each state
    NEXT = {
        "running": Next(weights={"running": 85, "slow": 15}),
        "slow": Next(weights={"running": 55, "slow": 25, "stopped": 20}),
        "stopped": "slow",
    }
    ```

    ```python title="docs/snippets/generate-data/change_state_over_time_low_level.py:payload"
    def station(number):
        key = f"station-{number}"
        state = "running"
        while True:
            instance = counts[state]
            counts[state] += 1
            env.publish_event(key, {"status": "started"}, task=state, instance=instance)
            yield env.timeout(DWELL[state])
            env.publish_event(
                key, {"station": key, "state": state}, task=state, instance=instance
            )
            if state in routers:
                state = routers[state].choose(
                    Upstream(task_id=0, key=key, attributes={})
                )
            else:
                state = NEXT[state]

    for number in range(1, 4):
        env.process(station(number))
    ```

    The times and the rules are in two dictionaries, and a `Router` draws the next state.

---

## Check the Result

Print the first 8 records. A `started` record comes when a state begins, and one with `state` when it ends:

=== "YAML"

    ```bash
    desflow run change_state_over_time.yaml --sample 8
    ```

=== "Builder"

    ```bash
    python change_state_over_time_builder.py
    ```

    This prints all records of the run, as `[EVT]` lines with the same values.

=== "Low-level"

    ```bash
    python change_state_over_time_low_level.py
    ```

    This prints all records of the run, as `[EVT]` lines with the same values.

<!-- records: gd-change-state-over-time -->
```text
{"stream_type":"event","sim_ts":0.0,"timestamp":"...","key":"station-1","task":"running","instance":0,"value":{"status":"started"}}
{"stream_type":"event","sim_ts":0.0,"timestamp":"...","key":"station-2","task":"running","instance":1,"value":{"status":"started"}}
{"stream_type":"event","sim_ts":0.0,"timestamp":"...","key":"station-3","task":"running","instance":2,"value":{"status":"started"}}
{"stream_type":"event","sim_ts":300.0,"timestamp":"...","key":"station-1","task":"running","instance":0,"value":{"station":"station-1","state":"running"}}
{"stream_type":"event","sim_ts":300.0,"timestamp":"...","key":"station-1","task":"slow","instance":0,"value":{"status":"started"}}
{"stream_type":"event","sim_ts":300.0,"timestamp":"...","key":"station-2","task":"running","instance":1,"value":{"station":"station-2","state":"running"}}
{"stream_type":"event","sim_ts":300.0,"timestamp":"...","key":"station-2","task":"running","instance":3,"value":{"status":"started"}}
{"stream_type":"event","sim_ts":300.0,"timestamp":"...","key":"station-3","task":"running","instance":2,"value":{"station":"station-3","state":"running"}}
```

All three run from the start, and their first state ends at 300 seconds.

---

## Full Files

??? example "Full files"

    === "YAML"

        ```yaml title="docs/snippets/generate-data/change_state_over_time.yaml"
        # Change state over time: packing stations move between running, slow and stopped.
        #
        # Each of 3 stations is a chain of tasks, one for each state. A task holds the station
        # in its state for a time, writes a record of the state when the time ends, and `next`
        # chooses the state that follows: by weights after running or slow, and always slow
        # after stopped, so a station never goes from stopped to running. The run lasts 2 hours.
        #
        # Needs: nothing.
        # Run it with: desflow run docs/snippets/generate-data/change_state_over_time.yaml

        simulation:
          sim_id: Shop
          factor: 0
          random_seed: 42
          logical_start_time: 2026-01-01T00:00:00

        egress:
          - {type: Console}

        arrivals:
          stations:
            initial: 3
            spawn: running
            key: {gen: sequence, start: 1, format: "station-{}"}

        tasks:
          running:
            service_time: 300
            payload:
              station: {gen: entity}
              state: running
            next:
              weights: {running: 85, slow: 15}
          slow:
            service_time: 120
            payload:
              station: {gen: entity}
              state: slow
            next:
              weights: {running: 55, slow: 25, stopped: 20}
          stopped:
            service_time: 240
            payload:
              station: {gen: entity}
              state: stopped
            next: slow

        run: {until: 2 hours}
        ```

    === "Builder"

        ```python title="docs/snippets/generate-data/change_state_over_time_builder.py"
        """Change state over time: stations move between three states, builder API.

        The builder version of `change_state_over_time.yaml`: one task for each state, with a
        dwell time as `service_time` and the next state in `next`.

        Needs: nothing.
        Run it with: python docs/snippets/generate-data/change_state_over_time_builder.py
        """

        import logging
        from datetime import datetime, timezone

        from desflow import ConsoleEgress, Next, SimulationContext
        from desflow.values import Template

        UNTIL = 7200


        def build() -> SimulationContext:
            """Builds the three stations."""
            app = SimulationContext(
                sim_id="Shop",
                factor=0,
                random_seed=42,
                logical_start_time=datetime(2026, 1, 1, tzinfo=timezone.utc),
            )
            app.add_egress(ConsoleEgress())
            app.add_initial_arrival(
                "stations", 3, spawn="running", key=lambda n: f"station-{n}"
            )

            def state(name):
                return Template(
                    {"station": {"gen": "entity"}, "state": name}, name=f"tasks.{name}"
                )

            running, slow, stopped = state("running"), state("slow"), state("stopped")

            @app.task(
                name="running",
                service_time=300,
                next=Next(weights={"running": 85, "slow": 15}),
            )
            def running_task(task_id):
                """The station is running."""
                return running

            @app.task(
                name="slow",
                service_time=120,
                next=Next(weights={"running": 55, "slow": 25, "stopped": 20}),
            )
            def slow_task(task_id):
                """The station is slow."""
                return slow

            @app.task(name="stopped", service_time=240, next="slow")
            def stopped_task(task_id):
                """The station is stopped."""
                return stopped


            return app


        if __name__ == "__main__":
            logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
            build().run(until=UNTIL)
        ```

    === "Low-level"

        ```python title="docs/snippets/generate-data/change_state_over_time_low_level.py"
        """Change state over time: stations move between three states, low-level API.

        The low-level version of `change_state_over_time.yaml`: plain SimPy on a
        `DynamicRealtimeEnvironment`. Each station is one process that holds a state for its
        dwell time, publishes the record of the state, and asks a `Router` for the next state.

        Needs: nothing.
        Run it with: python docs/snippets/generate-data/change_state_over_time_low_level.py
        """

        import logging
        from datetime import datetime, timezone

        from desflow import (
            ConsoleEgress,
            DynamicRealtimeEnvironment,
            Next,
            Router,
            Sampler,
            Upstream,
        )

        UNTIL = 7200
        START = datetime(2026, 1, 1, tzinfo=timezone.utc)
        ENVIRONMENT: dict = {"logical_start_time": START, "timezone": "UTC"}

        DWELL = {"running": 300, "slow": 120, "stopped": 240}  # seconds in each state
        NEXT = {
            "running": Next(weights={"running": 85, "slow": 15}),
            "slow": Next(weights={"running": 55, "slow": 25, "stopped": 20}),
            "stopped": "slow",
        }


        def build(env: DynamicRealtimeEnvironment) -> None:
            """Starts the three stations on `env`."""
            sampler = Sampler(seed=42)
            routers = {
                state: Router(rule, rng=sampler.generator(f"route.{state}"))
                for state, rule in NEXT.items()
                if isinstance(rule, Next)
            }
            counts = {state: 0 for state in DWELL}

            def station(number):
                key = f"station-{number}"
                state = "running"
                while True:
                    instance = counts[state]
                    counts[state] += 1
                    env.publish_event(key, {"status": "started"}, task=state, instance=instance)
                    yield env.timeout(DWELL[state])
                    env.publish_event(
                        key, {"station": key, "state": state}, task=state, instance=instance
                    )
                    if state in routers:
                        state = routers[state].choose(
                            Upstream(task_id=0, key=key, attributes={})
                        )
                    else:
                        state = NEXT[state]

            for number in range(1, 4):
                env.process(station(number))


        def run() -> None:
            """Runs the model unpaced into the console."""
            env = DynamicRealtimeEnvironment(factor=0, **ENVIRONMENT)
            env.setup_egress([ConsoleEgress()])
            build(env)
            try:
                env.run(until=UNTIL)
            finally:
                env.teardown()


        if __name__ == "__main__":
            logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
            run()
        ```
