# Start, End and Warm-up

When does the run end, and what happens to the orders that are still in the shop? This page also shows where the counting starts, because the first minutes of an empty shop can spoil your numbers.

---

## End After a Time

`until` is the time at which the run ends:

=== "YAML"

    ```yaml title="docs/snippets/yaml/environment.yaml:run-length"
    run:
      # A duration, such as 1 week, or a number of seconds
      until: ${RUN_FOR:-1 hour}
    ```

=== "Builder"

    ```python title="docs/snippets/pages/pacing.py:run-length"
    app.add_resource("packers", current_cap=1, max_cap=1)
    app.run(until="1 week")  # 604,800 simulation seconds; a number is seconds too
    ```

=== "Low-level"

    ```python title="docs/snippets/pages/time_low_level.py:run-length"
    env.run(until=604800)  # one week; seconds only, as SimPy's run takes them
    ```

Write seconds, or a time such as `"10 min"`, `"8 hours"` or `"1 week"`. To try another length without changing the file, use `desflow run shop.yaml --until "10 min"`.

**What is due exactly at `until` does not happen any more.** An order that would arrive at that very second does not arrive.

**Without `until`**, a run ends when nothing is left to happen. An arrival goes on for ever, unless it has `max_events`. So do live changes from outside. Such a run needs an `until`, a `stop` or Ctrl+C.

---

## Stop Early

Sometimes an event ends the day: the last box is gone, or the machine has failed.

- `stop: {condition: level.boxes == 0}` ends the run as soon as this is true.
- `stop: {signal: fire_alarm}` ends it when the [signal](../tasks-and-processes/signals-and-waiting.md) fires. For one signal of a family, write `{signal: {of: gate, key: 3}}`.

You can have `stop` and `until` together. Whichever comes first ends the run.

In the builder, `run(stop=...)` also takes a function that returns a SimPy event, and `run()` returns why it ended: the value of the signal or the event, `True` for a condition, or `None` for `until`. If the signal **fails**, the records are still written, and then `run()` raises `SignalFailed`.

---

## Drain

The shop closes at six, but the orders that came before are still packed. That is a **drain**: no new orders after `until`, and the run goes on until the last one has left:

=== "YAML"

    ```yaml title="examples/yaml/end_conditions.yaml:run"
    run:
      # No new orders after closing time.
      until: 120
      # Then pack the orders in the shop, for at most 60 seconds.
      drain: {limit: 60}
      # Stop at once when the last box is taken.
      stop: {condition: level.boxes == 0}
    ```

=== "Builder"

    ```python title="examples/builder/end_conditions_example.py:run"
    app.run(
        # No new orders after closing time
        until=120,
        # Then pack the orders in the shop, for at most 60 seconds
        drain=Drain(limit=60),
        # Stop at once when the last box is taken
        stop=Stop(condition="level.boxes == 0"),
    )
    ```

    `context.stop_arrivals()` stops the arrival loops by hand, as a drain does at `until`.

=== "Low-level"

    ```python title="examples/low-level/end_conditions_example.py:run"
    def run_to_end(env, shop, source):
        """Runs to closing time, then drains for at most 60 s, or until no boxes are left."""
        out_of_boxes = env.event()

        def check():
            if shop["boxes"].level == 0 and not out_of_boxes.triggered:
                out_of_boxes.succeed()

        env.watch_changes(check)
        # Closing time, unless the boxes run out first, which ends the run at once
        env.run(until=env.timeout(120) | out_of_boxes)
        if out_of_boxes.triggered:
            return
        source.interrupt()  # no new orders after closing time
        packed = env.all_of([p for p in shop["orders"] if p.is_alive])
        env.run(until=packed | env.timeout(60) | out_of_boxes)
    ```

    The low-level API writes a drain as SimPy does: interrupt the source process, then run until all the admitted processes end.

Set `drain: true`, or a limit after which even the open orders are cut off. From the command line, use `desflow run --drain`.

**Give a limit when an order might never leave,** such as one that waits for a signal that nobody sends. `drain: true` waits for it. When nothing else happens in the model, the run ends with a warning that names how many are left. But a resource with a `breakdown` keeps the model busy, and then the run never ends.

**Does it matter?** Yes, if you count waits. Without a drain, the orders with the longest waits are often the ones that are cut off, and your average looks too good. [End Conditions](../../learn/first-model/end-conditions.md) in the tutorial compares the two.

How many are still inside? `flows.<arrival>.in_system` tells you, from the statistics level `basic` on.

---

## Warm-up

At the start no order waits, so the first ones are packed at once. If you want to know how a normal hour looks, leave out the start:

=== "YAML"

    ```yaml title="docs/snippets/yaml/trusting_results.yaml:warmup"
    # Records and statistics start after the first 2 minutes; 0 keeps everything
    warmup: ${WARMUP:-2 min}
    ```

=== "Builder"

    ```python title="docs/snippets/pages/pacing.py:warmup"
    # No sink receives a record stamped before 10 minutes, and the statistics restart then
    measured = SimulationContext(sim_id="Shop", factor=0.0, warmup="10 min")
    # In the low-level API, the warm-up is set with the sinks:
    # env.setup_egress(sinks, warmup=600)
    ```

=== "Low-level"

    The warm-up is an argument of the sinks, because it is the sinks that leave records out: `env.setup_egress(sinks, warmup=600)`. A run with no sink has no records to leave out. When the warm-up is set through the builder, the statistics are also reset at it.

No sink gets a record from before that time, and the statistics start again from 0. [Trusting Results](../../learn/studies/trusting-results.md) shows how long a warm-up should be.

Do not confuse it with [`go_live_at`](clocks-and-pacing.md#go-live), which throws nothing away.

---

## Initial Time

A shift starts at 8 in the morning, and you want the clock to say so:

=== "YAML"

    ```yaml title="docs/snippets/yaml/initial_time.yaml:initial-time"
    simulation:
      sim_id: Shop
      factor: 0
      # The clock starts at 8 h, so the first order at 8 h 10 min is at sim_ts 29400
      initial_time: 8 h
    ```

=== "Builder"

    ```python title="docs/snippets/pages/pacing.py:initial-time"
    # The clock starts at 8 hours: event times, sim_ts and until all read it
    shift = SimulationContext(sim_id="Shop", factor=0.0, initial_time="8 h")
    ```

=== "Low-level"

    ```python title="docs/snippets/pages/pacing.py:low-level-initial-time"
    # The clock starts at 8 hours, in seconds, as in SimPy's Environment(initial_time=)
    morning = DynamicRealtimeEnvironment(factor=0.0, initial_time=8 * 3600)
    ```

Then `until: 16 h` means four in the afternoon, so the run lasts 8 hours. But the times of a `scenario` step and of the `warmup` count from the start of the run:

![A run on its clock: it starts at initial_time 8 h, the 10-minute warm-up ends at 8 h 10 min, a step at 30 min applies at 8.5 h, and until ends the run at 16 h](../../assets/diagrams/run-clock.png)

---

## Set Up Before the Run

Does a folder or a topic have to exist before the first record? `run.before` calls your functions once, when the run starts. In an experiment or with replications, that is once for each run:

=== "YAML"

    ```yaml title="docs/snippets/yaml/run_before.yaml:before"
    run: {until: 1 min, before: [!python run_before_logic.make_output_folder]}
    ```

    ```python title="docs/snippets/yaml/run_before_logic.py"
    """Python for docs/snippets/yaml/run_before.yaml: a setup function."""

    import os


    def make_output_folder() -> None:
        """Called once by run.before, when the run starts, not when the file is loaded."""
        os.makedirs("events", exist_ok=True)
    ```

=== "Builder"

    The builder has no `run.before`. Call your function in the script, before `run()`.

=== "Low-level"

    The low-level API has no `run.before`. Call your function in the script, before `env.run()`.

The usual things need no setup. Kafka topics, PostgreSQL tables and the folders of files are created for you.

Write a function, and do not put the setup at the top of the module. That code would run each time somebody loads the file, even without a run.

---

## Two Things at the Same Moment

You need this only when the order of two events at the same time matters. The one that was planned first goes first:

=== "YAML"

    A blueprint has no way to schedule a bare event. Its `fire` action takes `priority` and `after`, as [Actions on Events](../tasks-and-processes/actions-on-events.md) describes, and the Low-level tab shows the order with three processes.

=== "Builder"

    The builder schedules no bare event either. `Signal.fire(priority=...)` and the `fire` action of `task(on=...)` take the same priority, and the Low-level tab shows the order with three processes.

=== "Low-level"

    ```python title="docs/snippets/pages/pacing.py:same-time"
    ties = DynamicRealtimeEnvironment(factor=0.0)
    packed = []


    def pack(name, seconds):
        yield ties.timeout(seconds)
        packed.append(name)


    ties.process(pack("first", 5))
    ties.process(pack("second", 5))  # due at the same time: runs after "first"
    ties.process(pack("at the horizon", 10))
    ties.run(until=10)
    print(packed)  # ['first', 'second']: nothing due at 10 runs
    ```

**A failure or an urgent order at the moment a service ends** also follows this rule. If it was planned before the service began, it goes first: the order publishes `interrupted` or `preempted`, has 0 seconds left, and is finished at the same moment.

The end of the run goes before all others at that time. A `fire` with a `priority` can go before its neighbours too. This is SimPy's rule. [Scenarios](../live-runs-and-connectors/scenarios.md#script-an-experiment) says when a scenario step comes.

After the last event, desflow publishes the final statistics, waits until all sinks have written, and closes.

---

## Example: End Conditions

The shop closes at 120 seconds, finishes its orders for at most a minute, and stops at once if the boxes run out. It needs no other service and ends on its own.

=== "YAML"

    **Quick Start**

    `desflow examples get` downloads the example at the release you install, into a folder of its own. Pick uv or pip:

    === "uv"

        ```bash
        # 1. Install
        uv tool install desflow

        # 2. Download the example
        desflow examples get end-conditions --api yaml
        cd end-conditions/yaml

        # 3. Run it
        desflow run end_conditions.yaml
        ```

    === "pip"

        ```bash
        # 1. Install
        pip install desflow

        # 2. Download the example
        desflow examples get end-conditions --api yaml
        cd end-conditions/yaml

        # 3. Run it
        desflow run end_conditions.yaml
        ```

    The whole file is [`examples/yaml/end_conditions.yaml`](https://github.com/jaehyeon-kim/desflow/blob/main/examples/yaml/end_conditions.yaml).

=== "Builder"

    **Quick Start**

    `desflow examples get` downloads the example at the release you install, into a folder of its own. Pick uv or pip:

    === "uv"

        ```bash
        # 1. Install
        uv tool install desflow

        # 2. Download the example
        desflow examples get end-conditions --api builder
        cd end-conditions/builder

        # 3. Run it
        uv run --no-project --with desflow end_conditions_example.py
        ```

    === "pip"

        ```bash
        # 1. Install
        pip install desflow

        # 2. Download the example
        desflow examples get end-conditions --api builder
        cd end-conditions/builder

        # 3. Run it
        python end_conditions_example.py
        ```

    The whole file is [`examples/builder/end_conditions_example.py`](https://github.com/jaehyeon-kim/desflow/blob/main/examples/builder/end_conditions_example.py).

=== "Low-level"

    **Quick Start**

    `desflow examples get` downloads the example at the release you install, into a folder of its own. Pick uv or pip:

    === "uv"

        ```bash
        # 1. Install
        uv tool install desflow

        # 2. Download the example
        desflow examples get end-conditions --api low-level
        cd end-conditions/low-level

        # 3. Run it
        uv run --no-project --with desflow end_conditions_example.py
        ```

    === "pip"

        ```bash
        # 1. Install
        pip install desflow

        # 2. Download the example
        desflow examples get end-conditions --api low-level
        cd end-conditions/low-level

        # 3. Run it
        python end_conditions_example.py
        ```

    The whole file is [`examples/low-level/end_conditions_example.py`](https://github.com/jaehyeon-kim/desflow/blob/main/examples/low-level/end_conditions_example.py).
