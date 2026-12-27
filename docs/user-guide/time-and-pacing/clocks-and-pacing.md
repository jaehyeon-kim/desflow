# Dates and Speed of a Run

These settings set the date and time zone of the records and the speed of the run. For the terms simulation time and logical time, read [Three Clocks](index.md#three-clocks) first.

---

## Logical Start Time

`logical_start_time` is the date at which the model starts. If you want a week of history, start a week ago:

=== "YAML"

    `logical_start_time` under `simulation` takes `now`, a signed duration or an ISO datetime. This blueprint starts a week before the file is loaded:

    ```yaml title="docs/snippets/full/clocks-and-pacing/clocks.yaml:logical-start"
    # Read against the moment the file is loaded: a week ago
    logical_start_time: -7d
    ```

=== "Builder"

    ```python title="docs/snippets/full/clocks-and-pacing/clocks.py:logical-start"
    # A week ago
    logical_start_time=datetime.now(timezone.utc) - timedelta(days=7),
    ```

=== "Low-level"

    ```python title="docs/snippets/full/clocks-and-pacing/clocks_low_level.py:logical-start"
    # A week ago
    logical_start_time=datetime.now(timezone.utc) - timedelta(days=7),
    ```

In YAML you write a date, `now`, or a time back from now such as `-7d`. Without the setting, the run starts at the moment you start it.

---

## Time Zone

Set `timezone` to where your process runs. This shop is in Sydney:

=== "YAML"

    ```yaml title="docs/snippets/full/clocks-and-pacing/clocks.yaml:timezone"
    # Timestamps in Sydney time, with its offset; UTC by default
    timezone: Australia/Sydney
    ```

=== "Builder"

    ```python title="docs/snippets/full/clocks-and-pacing/clocks.py:timezone"
    # Timestamps in Sydney time, with its offset; UTC by default
    timezone="Australia/Sydney",
    ```

=== "Low-level"

    ```python title="docs/snippets/full/clocks-and-pacing/clocks_low_level.py:timezone"
    # Timestamps in Sydney time, with its offset; UTC by default
    timezone="Australia/Sydney",
    ```

All timestamps are then written in Sydney time, and dates that you write without an offset are read in it. The default is UTC.

Summer time is no problem. When the clocks go forward in Sydney on 4 October 2026, a run of 24 hours from 12:00 ends at 13:00 the next day.

---

## Factor

`factor` is how many real seconds a simulated second takes. Here it is read from an environment variable, so that one file serves both a test and a live demo:

=== "YAML"

    ```yaml title="docs/snippets/full/clocks-and-pacing/clocks.yaml:factor"
    # Real seconds that a simulated second takes; 0 is as fast as the computer can
    factor: ${SIM_FACTOR:-0}
    ```

=== "Builder"

    ```python title="docs/snippets/full/clocks-and-pacing/clocks.py:factor"
    # Real seconds that a simulated second takes; 0 is as fast as the computer can
    factor=float(os.environ.get("SIM_FACTOR", 0)),
    ```

=== "Low-level"

    ```python title="docs/snippets/full/clocks-and-pacing/clocks_low_level.py:factor"
    # Real seconds that a simulated second takes; 0 is as fast as the computer can
    factor=float(os.environ.get("SIM_FACTOR", 0)),
    ```

| `factor` | The run | Good for |
|---|---|---|
| `0` | goes as fast as your computer can | history, tests, experiments |
| `1.0` | goes in real time | a live dashboard, a demo |
| `0.5` | goes twice as fast as real time | a faster demo |

---

## Go Live

One run can write history at full speed and then continue in real time, for example for a dashboard. Start it a week ago with `factor: 0`, and set `go_live_at` to now:

=== "YAML"

    ```yaml title="docs/snippets/full/clocks-and-pacing/go_live.yaml:go-live"
    # A week of history at factor 0, then 1 simulated second per real second from now
    factor: 0
    logical_start_time: -7d
    go_live_at: now
    ```

=== "Builder"

    ```python title="docs/snippets/full/clocks-and-pacing/go_live.py:go-live"
    go_live_at = datetime.now(timezone.utc)
    app = SimulationContext(
        sim_id="Shop",
        random_seed=42,
        factor=0,  # until go_live_at
        logical_start_time=go_live_at - timedelta(days=7),
        go_live_at=go_live_at,  # from here, 1 simulated second per real second
    )
    ```

=== "Low-level"

    ```python title="docs/snippets/full/clocks-and-pacing/go_live_low_level.py:go-live"
    go_live_at = datetime.now(timezone.utc)
    env = DynamicRealtimeEnvironment(
        factor=0,  # until go_live_at
        logical_start_time=go_live_at - timedelta(days=7),
        go_live_at=go_live_at,  # from here, 1 simulated second per real second
    )
    ```

The run writes a week of history in a few seconds. When its clock reaches `go_live_at`, it goes on in real time. `factor` holds only until then: with `factor: 0.1` the history is paced at ten simulated seconds in each real second, and the live part still runs at one. An ingress [slows a long history](../live-runs-and-connectors/ingress.md#time-of-a-change). The two halves can go to different places:

![From logical_start_time to go_live_at the run writes history at factor 0 to Parquet; from go_live_at to the end it runs at one simulation second per real second and writes to Kafka](../../assets/diagrams/backfill-timeline.png)

| Setting | What it decides |
|---|---|
| `logical_start_time` | where the history starts |
| `go_live_at` | when the run changes to real time |
| `when` on a sink | which records the sink gets: `history` or `live` |

**The live part starts late by the time the history took.** `go_live_at: now` is the moment you start the run. If writing the history takes 70 seconds, the first live record carries a time 70 seconds ago, and the run stays that far behind. For a long history, set `go_live_at` ahead by the time the history takes, such as `+70s`. To find that time, run once with `now` and compare the time in the first live record with the clock. Do not set it further ahead: the run does not wait, so with `+90s` and a history of 70 seconds, every live record is stamped 20 seconds in the future.

**The live part runs until you stop it**, unless you give the run an `until`. A run that was stopped cannot go on. Started again, it writes a new history up to the new now, so empty the targets first, or let them [replace rows with the same key](../../how-to/storage-and-tables/iceberg-tables.md#replace-rows-instead-of-adding).

**One run avoids a gap.** With one run for the history and another for the live part, two copies of the settings have to stay equal, and the two parts overlap or leave a gap.

If `go_live_at` is not after the start, the whole run is in real time, with a warning. [Parquet History, Kafka Live](../../gallery/simulation-models/backfill-live.md) is a complete example.

---

## Lag

A big model may be too slow for real time. The telemetry `system.simulation.lag_seconds` says how many seconds it is behind. If it stays near 0, all is well. If it grows, the model or a sink is too slow. After a [history](#go-live) it counts from the moment the run goes live. The time that the history took is not in it, so the live records can be a minute late while the lag is 0.

=== "YAML"

    ```yaml title="docs/snippets/full/clocks-and-pacing/clocks.yaml:lag"
    # How far the run is behind the real clock, every 10 simulated seconds
    lag_interval: 10 s
    ```

=== "Builder"

    ```python title="docs/snippets/full/clocks-and-pacing/clocks.py:lag"
    # How far the run is behind the real clock, every 10 simulated seconds
    lag_interval="10 s",
    ```

=== "Low-level"

    ```python title="docs/snippets/full/clocks-and-pacing/clocks_low_level.py:lag"
    # How far the run is behind the real clock, every 10 simulated seconds
    env.setup_egress([ConsoleEgress(format="json")], lag_monitor_interval=10)
    ```

It is published every simulated second when the run has a pace, and not at `factor: 0`. The run never leaves out events to catch up.

---

## Strict Pacing

By default, a run that falls behind in real time stops with an error (`Simulation too slow for real time (1.500s).`), as SimPy does. **For a live demo, set `strict: false`.** The run then goes on late:

=== "YAML"

    ```yaml title="docs/snippets/full/clocks-and-pacing/clocks.yaml:strict"
    # true by default for a paced run; false lets it go on when it falls behind
    strict: false
    ```

=== "Builder"

    ```python title="docs/snippets/full/clocks-and-pacing/clocks.py:strict"
    # True by default for a paced run; False lets it go on when it falls behind
    strict=False,
    ```

=== "Low-level"

    ```python title="docs/snippets/full/clocks-and-pacing/clocks_low_level.py:strict"
    # True by default for a paced run; False lets it go on when it falls behind
    strict=False,
    ```

It is checked only while the run has a pace. So a run at `factor: 0` is not strict, and the history before `go_live_at` is not checked.

### Resume After a Pause

After a pause, such as a stop in a debugger, the run is behind by the length of the pause. `resume_pacing()` makes it count from now:

=== "YAML"

    Load the file in Python and run it in parts:

    ```python title="docs/snippets/full/clocks-and-pacing/resume_yaml.py:resume"
    app = SimulationContext.from_yaml("shop.yaml")
    app.start(until=60)
    app.advance(30)
    time.sleep(1)  # a pause, such as a stop in a debugger
    app.env.resume_pacing()  # from here, factor real seconds per simulated second
    app.finish()
    ```

=== "Builder"

    ```python title="docs/snippets/full/clocks-and-pacing/resume.py:resume"
    app.start(until=60)
    app.advance(30)
    time.sleep(1)  # a pause, such as a stop in a debugger
    app.env.resume_pacing()  # from here, factor real seconds per simulated second
    app.finish()
    ```

=== "Low-level"

    ```python title="docs/snippets/full/clocks-and-pacing/resume_low_level.py:resume"
    env.run(until=30)
    time.sleep(1)  # a pause, such as a stop in a debugger
    env.resume_pacing()  # from here, factor real seconds per simulated second
    env.run(until=60)
    ```

SimPy's `env.sync()` is there too, but it moves only the real clock. After it, the next event waits as if nothing had been simulated yet.

---

## Full Files

??? example "Logical Start Time, Time Zone, Factor, Lag and Strict Pacing"

    === "YAML"

        ```yaml title="docs/snippets/full/clocks-and-pacing/clocks.yaml"
        # The date, the time zone and the speed of a run: a shop whose orders are packed for
        # an hour of simulated time. Run it with: desflow run clocks.yaml
        simulation:
          sim_id: Shop
          random_seed: 42
          # Read against the moment the file is loaded: a week ago
          logical_start_time: -7d
          # Timestamps in Sydney time, with its offset; UTC by default
          timezone: Australia/Sydney
          # Real seconds that a simulated second takes; 0 is as fast as the computer can
          factor: ${SIM_FACTOR:-0}
          # How far the run is behind the real clock, every 10 simulated seconds
          lag_interval: 10 s
          # true by default for a paced run; false lets it go on when it falls behind
          strict: false

        resources:
          packers: {current_cap: 1}

        arrivals:
          orders: {dist: exponential, mean: 5 min, spawn: pack_order}

        tasks:
          pack_order:
            resource: packers
            service_time: 4 min
            payload: {event_type: order_packed}

        egress:
          - type: Console
            config: {format: json}

        run: {until: 1 hour}
        ```

    === "Builder"

        ```python title="docs/snippets/full/clocks-and-pacing/clocks.py"
        """The date, the time zone and the speed of a run: a shop whose orders are packed for an
        hour of simulated time. Run it with: python clocks.py
        """

        import os
        from datetime import datetime, timedelta, timezone

        from desflow import ConsoleEgress, SimulationContext

        app = SimulationContext(
            sim_id="Shop",
            random_seed=42,
            # A week ago
            logical_start_time=datetime.now(timezone.utc) - timedelta(days=7),
            # Timestamps in Sydney time, with its offset; UTC by default
            timezone="Australia/Sydney",
            # Real seconds that a simulated second takes; 0 is as fast as the computer can
            factor=float(os.environ.get("SIM_FACTOR", 0)),
            # How far the run is behind the real clock, every 10 simulated seconds
            lag_interval="10 s",
            # True by default for a paced run; False lets it go on when it falls behind
            strict=False,
        )
        app.add_resource("packers", current_cap=1)
        app.add_arrival("orders", dist="exponential", mean="5 min", spawn="pack_order")


        @app.task(resource_id="packers", service_time="4 min")
        def pack_order(task_id):
            return {"event_type": "order_packed"}


        if __name__ == "__main__":
            app.add_egress(ConsoleEgress(format="json"))
            app.run(until="1 hour")
        ```

    === "Low-level"

        ```python title="docs/snippets/full/clocks-and-pacing/clocks_low_level.py"
        """The date, the time zone and the speed of a run: a shop whose orders are packed for an
        hour of simulated time. Run it with: python clocks_low_level.py
        """

        import itertools
        import os
        from datetime import datetime, timedelta, timezone

        from desflow import (
            CapacityConfig,
            ConsoleEgress,
            DistributionConfig,
            DynamicRealtimeEnvironment,
            DynamicResource,
            Sampler,
            SimParameter,
        )

        PARAMS = SimParameter(
            sim_id="Shop",
            arrival={"orders": DistributionConfig(dist="exponential", mean=300)},
            resources={"packers": CapacityConfig(current_cap=1, max_cap=1)},
        )


        def pack_order(env, packers, key):
            with packers.request() as request:
                yield request
                yield env.timeout(240)
            env.publish_event(key, {"event_type": "order_packed"}, task="pack_order")


        def orders(env, sampler, packers):
            gap = env.registry.get_config("Shop.arrival.orders")
            for number in itertools.count(1):
                yield env.timeout(sampler.sample(gap))
                env.process(pack_order(env, packers, f"orders-{number}"))


        def main():
            env = DynamicRealtimeEnvironment(
                # A week ago
                logical_start_time=datetime.now(timezone.utc) - timedelta(days=7),
                # Timestamps in Sydney time, with its offset; UTC by default
                timezone="Australia/Sydney",
                # Real seconds that a simulated second takes; 0 is as fast as the computer can
                factor=float(os.environ.get("SIM_FACTOR", 0)),
                # True by default for a paced run; False lets it go on when it falls behind
                strict=False,
            )
            env.registry.register_sim_parameter(PARAMS)
            # How far the run is behind the real clock, every 10 simulated seconds
            env.setup_egress([ConsoleEgress(format="json")], lag_monitor_interval=10)
            env.process(orders(env, Sampler(seed=42), DynamicResource(env, "Shop", "packers")))
            try:
                env.run(until=3600)
            finally:
                env.teardown()


        if __name__ == "__main__":
            main()
        ```

??? example "Go Live"

    === "YAML"

        ```yaml title="docs/snippets/full/clocks-and-pacing/go_live.yaml"
        # A week of history as fast as the computer can, then live for 10 seconds.
        # Run it with: desflow run go_live.yaml
        simulation:
          sim_id: Shop
          random_seed: 42
          # A week of history at factor 0, then 1 simulated second per real second from now
          factor: 0
          logical_start_time: -7d
          go_live_at: now

        arrivals:
          orders: {dist: exponential, mean: 2 s, spawn: take_order}

        tasks:
          take_order:
            payload: {event_type: order_taken}

        egress:
          - type: Jsonl
            config: {default_path: history/orders.jsonl}
            when: history
          - type: Console
            config: {format: json}
            when: live

        run: {until: 604810}  # 7 days and 10 seconds
        ```

    === "Builder"

        ```python title="docs/snippets/full/clocks-and-pacing/go_live.py"
        """A week of history as fast as the computer can, then live for 10 seconds.

        Run it with: python go_live.py
        """

        from datetime import datetime, timedelta, timezone

        from desflow import ConsoleEgress, JsonlStorageEgress, SimulationContext

        go_live_at = datetime.now(timezone.utc)
        app = SimulationContext(
            sim_id="Shop",
            random_seed=42,
            factor=0,  # until go_live_at
            logical_start_time=go_live_at - timedelta(days=7),
            go_live_at=go_live_at,  # from here, 1 simulated second per real second
        )
        app.add_arrival("orders", dist="exponential", mean="2 s", spawn="take_order")


        @app.task()
        def take_order(task_id):
            return {"event_type": "order_taken"}


        def is_live(record):
            return datetime.fromisoformat(record["timestamp"]) >= go_live_at


        def is_history(record):
            return not is_live(record)


        if __name__ == "__main__":
            app.add_egress(
                JsonlStorageEgress(default_path="history/orders.jsonl"), when=is_history
            )
            app.add_egress(ConsoleEgress(format="json"), when=is_live)
            app.run(until=7 * 86_400 + 10)
        ```

    === "Low-level"

        ```python title="docs/snippets/full/clocks-and-pacing/go_live_low_level.py"
        """A week of history as fast as the computer can, then live for 10 seconds.

        Run it with: python go_live_low_level.py
        """

        import itertools
        from datetime import datetime, timedelta, timezone

        from desflow import (
            ConsoleEgress,
            DistributionConfig,
            DynamicRealtimeEnvironment,
            JsonlStorageEgress,
            Sampler,
        )

        go_live_at = datetime.now(timezone.utc)
        env = DynamicRealtimeEnvironment(
            factor=0,  # until go_live_at
            logical_start_time=go_live_at - timedelta(days=7),
            go_live_at=go_live_at,  # from here, 1 simulated second per real second
        )


        def orders(env, sampler):
            gap = DistributionConfig(dist="exponential", mean=2)
            for number in itertools.count(1):
                yield env.timeout(sampler.sample(gap))
                env.publish_event(f"orders-{number}", {"event_type": "order_taken"})


        def is_live(record):
            return datetime.fromisoformat(record["timestamp"]) >= go_live_at


        def is_history(record):
            return not is_live(record)


        if __name__ == "__main__":
            env.setup_egress(
                [
                    JsonlStorageEgress(default_path="history/orders.jsonl"),
                    ConsoleEgress(format="json"),
                ],
                predicates=[is_history, is_live],
            )
            env.process(orders(env, Sampler(seed=42)))
            try:
                env.run(until=7 * 86_400 + 10)
            finally:
                env.teardown()
        ```

??? example "Resume After a Pause"

    === "YAML"

        ```yaml title="docs/snippets/full/clocks-and-pacing/shop.yaml"
        # A small shop for the scripts that load a blueprint and drive the run themselves. It
        # runs a hundred times faster than real time, so a minute takes 0.6 seconds.
        simulation: {sim_id: Shop, factor: 0.01, strict: false, random_seed: 42}

        resources:
          packers: {current_cap: 1, max_cap: 5}

        arrivals:
          orders: {dist: exponential, rate: 0.5, spawn: pack_order}

        tasks:
          pack_order:
            resource: packers
            service_time: 4
            payload: {event_type: order_packed}
        ```

        ```python title="docs/snippets/full/clocks-and-pacing/resume_yaml.py"
        """Goes on after a pause without catching up the time that the pause took.

        Needs shop.yaml beside it. Run it with: python resume_yaml.py
        """

        import time

        from desflow import SimulationContext

        app = SimulationContext.from_yaml("shop.yaml")
        app.start(until=60)
        app.advance(30)
        time.sleep(1)  # a pause, such as a stop in a debugger
        app.env.resume_pacing()  # from here, factor real seconds per simulated second
        app.finish()
        print(f"ended at {app.env.now}")
        ```

    === "Builder"

        ```python title="docs/snippets/full/clocks-and-pacing/resume.py"
        """Goes on after a pause without catching up the time that the pause took.

        Run it with: python resume.py
        """

        import time

        from desflow import SimulationContext

        # A hundred times faster than real time: a minute takes 0.6 seconds
        app = SimulationContext(sim_id="Shop", factor=0.01, strict=False, random_seed=42)
        app.add_resource("packers", current_cap=1)
        app.add_arrival("orders", dist="exponential", rate=0.5, spawn="pack_order")


        @app.task(resource_id="packers", service_time=4)
        def pack_order(task_id):
            return {"event_type": "order_packed"}


        app.start(until=60)
        app.advance(30)
        time.sleep(1)  # a pause, such as a stop in a debugger
        app.env.resume_pacing()  # from here, factor real seconds per simulated second
        app.finish()
        print(f"ended at {app.env.now}")
        ```

    === "Low-level"

        ```python title="docs/snippets/full/clocks-and-pacing/resume_low_level.py"
        """Goes on after a pause without catching up the time that the pause took.

        Run it with: python resume_low_level.py
        """

        import time

        from desflow import DistributionConfig, DynamicRealtimeEnvironment, Sampler


        def orders(env, sampler):
            gap = DistributionConfig(dist="exponential", rate=0.5)
            while True:
                yield env.timeout(sampler.sample(gap))


        # A hundred times faster than real time: a minute takes 0.6 seconds
        env = DynamicRealtimeEnvironment(factor=0.01, strict=False)
        env.process(orders(env, Sampler(seed=42)))

        env.run(until=30)
        time.sleep(1)  # a pause, such as a stop in a debugger
        env.resume_pacing()  # from here, factor real seconds per simulated second
        env.run(until=60)
        env.teardown()
        print(f"ended at {env.now}")
        ```
