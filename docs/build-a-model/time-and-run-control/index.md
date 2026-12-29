# Time and Run Control

A run has three clocks. This page explains them, sets the date and the time zone of the records, and lists the pages on the start and the end of a run.

---

## Three Clocks

- **Simulation time** counts seconds from 0, and a model uses it for all its times. In a record it is `sim_ts`.
- **Logical time** is the date and time in the model, such as Monday, 09:00. In a record it is `timestamp`.
- **Real time** is the time that the run takes on your machine.

`logical_start_time` connects the first two: it is the date at simulation time 0. `factor` connects the first and the last: 1 means that a simulated second takes a real second, and 0 means that the run goes as fast as it can.

![Simulation time 0 to 3,600 seconds maps to logical time 09:00 to 10:00; on the wall clock it takes an hour at factor 1.0, 30 minutes at 0.5, and no waiting at 0.0](../../assets/diagrams/two-clocks.png)

---

## Pages

| You want to | Read |
|---|---|
| end after a time, or when something happens | [Start, End and Warm-up](start-end-and-warm-up.md) |
| finish the open orders after closing time | [Drain](start-end-and-warm-up.md#drain) |
| leave out the empty start | [Warm-up](start-end-and-warm-up.md#warm-up) |
| start with the orders that are open now | [Start with Open Work](start-with-open-work.md) |
| stop, look and go on from a script | [Drive a Run from Python](drive-a-run-from-python.md) |
| run in real time, or write last week's history and then go on live | [Speed and Pacing](../../run-live/speed-and-pacing.md) |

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

Set `timezone` to the place that you model. This shop is in Sydney:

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

## Rules of the Simulation

The simulation does one thing after the other, even when two are due at the same time. These rules decide what happens:

| Question | Rule | More |
|---|---|---|
| Two events are due at the same time | the one that was planned first runs first | [Order at One Instant](../ways-to-write-it/low-level-api.md#order-at-one-instant) |
| An urgent order takes the packer | the other order goes back to the queue, behind all with its number, and later needs only the time that was left | [Priority and Urgent Orders](../resources-and-queues/priority-and-urgent-orders.md) |
| What counts as a wait | one value for each order and task: the sum of all its waits | [Waits and Services](../../run-a-study/measure-one-run/statistic-definitions.md#tasks) |
| Which random numbers a distribution gets | a stream of its own, made from the seed and its name | [Arrivals and Services](../when-things-happen/arrivals-and-services.md#each-distribution-has-its-own-random-numbers) |

---

## Read the Current Time

An expression reads the simulation time as `t`. For example, orders before 110 seconds go one way, and later ones another: `next: {when: [{condition: "t < 110", task: early}], default: late}`. In Python it is `context.env.now`, or `env.now` in the low-level API.

**Do not wait for a time with a condition.** A condition is checked when something changes, and the passing of time is no change. Use a [`timeout`](../waiting-and-signals/signals-and-waiting.md) instead.

---

## Full Files

??? example "Full files"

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
