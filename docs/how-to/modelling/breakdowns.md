# Model Breakdowns

A packing station that fails now and then does not only lose the minutes of the repair. A queue builds up while it is down, and takes time to clear. This page makes a resource fail at random and be repaired, says what happens to the order it was working on, and checks how long it was down.

---

## Before You Start

- [Interruptions](../../learn/shop-logic/interruptions.md) explains `on_interrupt`.
- Does your fault only make the work slower? Then use [Random Incidents](../../user-guide/live-runs-and-connectors/scenarios.md#random-incidents), which stops no work.

---

## Steps

### Give the Resource a Breakdown

A breakdown needs two times: `time_to_failure`, how long the station works before it fails, and `repair`, how long it stays down. This station of two units fails about once a minute (`rate: 0.0167`), and a repair takes 5 to 15 seconds:

=== "YAML"

    ```yaml title="examples/yaml/breakdowns.yaml:station"
    resources:
      station:
        current_cap: 2
        max_cap: 3
        breakdown:
          # Calendar time from a repair, or the start, to the next failure.
          # A failure every 60 s on average (rate 0.0167)
          time_to_failure: {dist: exponential, rate: 0.0167}
          repair: {dist: uniform, low: 5 s, high: 15 s}
          # The orders being packed are interrupted, and follow their on_interrupt.
          work: interrupt
    ```

=== "Builder"

    ```python title="examples/builder/breakdowns_example.py:station"
    .add_resource("station", current_cap=2, max_cap=3)
    .add_breakdown(
        "station",
        # Calendar time from a repair, or the start, to the next failure
        # A failure every 60 s on average (rate 0.0167)
        time_to_failure=DistributionConfig(dist="exponential", rate=0.0167),
        repair=DistributionConfig(dist="uniform", low=5, high=15),
        # The orders being packed are interrupted, and follow their on_interrupt
        work="interrupt",
    )
    ```

=== "Low-level"

    ```python title="examples/low-level/breakdowns_example.py:station"
    breakdowns={
        "station": BreakdownConfig(
            # Calendar time from a repair, or the start, to the next failure
            # A failure every 60 s on average (rate 0.0167)
            time_to_failure=DistributionConfig(dist="exponential", rate=0.0167),
            repair=DistributionConfig(dist="uniform", low=5, high=15),
            # The orders being packed are interrupted
            work="interrupt",
        )
    },
    ```

    The breakdowns run as a SimPy process, started beside the arrivals:

    ```python title="examples/low-level/breakdowns_example.py:processes"
    def processes(env, sampler, station):
        """The breakdowns and the arrivals, in the builder's order."""
        return [
            # A SimPy process: down at each failure, repaired after each repair time
            run_breakdowns(env, station, sampler, work="interrupt"),
            order_generator(env, sampler, station),
        ]
    ```

    An interrupted order catches `simpy.Interrupt`, whose cause is `"breakdown"`, gives back its request and asks again, as the full file shows. `station.fail()` and `station.repair()` put a resource down and back by hand.

All units fail together. Until the repair ends, no order starts. At each failure the station publishes a record with the status `down`, and at each repair one with `repaired`. The key of both is the name of the station.

You can change both times during a run, at `Shop.breakdown.station.time_to_failure` and `Shop.breakdown.station.repair`, for example to see what better maintenance would bring.

If you change the number of units while the station is down, the new number counts from the end of the repair.

### Choose What Happens to the Work in Service

`work` says what happens to the order that is being packed when the station fails:

- `interrupt`, the default, stops it at once.
- `finish` lets it finish. Only new work has to wait.

### Choose What an Interrupted Order Does

With `interrupt`, the task says how it goes on, in `on_interrupt`:

- `resume`: pack what was left, as soon as the order gets the station back.
- `restart`: pack again from the start, as soon as it gets the station back.
- `abandon`: the order is lost.

**An interrupted order goes to the back of the queue.** If the station has a [`queue_limit`](../../user-guide/resources/units-and-queues.md#queue-limit) and the queue is full, the order leaves. After the repair, the station first takes the orders that waited. On many machines the part stays where it is and goes on. For that, let the queue go by the time of arrival: give the arrival `attributes: {came: {gen: expr, expr: t}}`, and the resource `queue: {rank: attr.came}`. The interrupted order came before the ones that wait, so it is first again.

### Count Only the Time the Station Works

Some machines age all the time. Others wear out only while they work. By default the time to failure passes also while the station is idle. With `clock: busy` it passes only while at least one unit is in use.

Here a station fails after 5 seconds of work. One order comes at 10 seconds and takes 8:

=== "YAML"

    ```yaml title="docs/snippets/yaml/breakdowns_busy.yaml:busy"
    resources:
      station:
        current_cap: 1
        breakdown:
          time_to_failure: {dist: constant, value: 5}
          repair: {dist: constant, value: 2}
          work: finish
          # Count the time to failure only while a unit is in use. The default, calendar,
          # counts it from the start or the last repair, busy or idle.
          clock: busy
    ```

=== "Builder"

    ```python title="docs/snippets/guides/breakdowns_busy.py:busy"
    app.add_breakdown(
        "station",
        time_to_failure=DistributionConfig(dist="constant", value=5),
        repair=DistributionConfig(dist="constant", value=2),
        work="finish",
        # Count the time to failure only while a unit is in use. The default,
        # "calendar", counts it from the start or the last repair, busy or idle.
        clock=clock,
    )
    ```

=== "Low-level"

    ```python title="docs/snippets/guides/breakdowns_busy_low_level.py:busy"
    breakdowns={
        "station": BreakdownConfig(
            time_to_failure=DistributionConfig(dist="constant", value=5),
            repair=DistributionConfig(dist="constant", value=2),
            work="finish",
            # Count the time to failure only while a unit is in use. The default,
            # "calendar", counts it from the start or the last repair.
            clock=clock,
        )
    },
    ```

    The process that fails and repairs the station takes the same `clock`:

    ```python title="docs/snippets/guides/breakdowns_busy_low_level.py:process"
    # A SimPy process that puts the station down at each failure and repairs it;
    # clock is passed to it as well as set in the config
    env.process(
        run_breakdowns(env, station, Sampler(seed=42), work="finish", clock=clock)
    )
    ```

The station fails at 15 seconds, 5 seconds into the order: `[(15.0, 'down'), (17.0, 'repaired')]`. With the default, `clock: calendar`, it fails at 5, 12, 19 and 26 seconds, although it has nothing to do most of the time.

In the Builder and Low-level blocks, `clock` is the argument of the function that builds the model: `"busy"` or `"calendar"`.

??? note "Rules for the two times"

    - A time to failure is drawn at the start and after each repair.
    - The two times cannot both always be 0, because the station would fail for ever at one instant. Such a model is refused. If a live change does it, the run stops with an error that names the station.
    - The run also stops after 10,000 failures at one instant, for example with a normal distribution whose mean is far below 0.
    - With `clock: busy`, a `resource`, a `seize`, a `request` in a wait and an `open` unit all count as in use. A time to failure of 0 fails when the first unit is given out.
    - A station that is down keeps the units that its users hold, so it is not idle until they give them back.
    - In a low-level process, `when_busy()` succeeds when the resource next holds a unit after holding none, and `when_idle()` when it next holds none.

---

## Check the Result

Run the example below and read the last values of the station and the task:

| Statistic | Value | It says |
|---|---|---|
| `Shop.stats.resources.station.failures` | 5 | the station failed five times |
| `Shop.stats.resources.station.downtime` | 38.6 | it was down for 38.6 of the 300 seconds, 12.9% |
| `Shop.stats.tasks.pack.interrupted` | 8 | eight orders were stopped |
| `Shop.stats.tasks.pack.resumed` | 8 | and all eight were packed later |

The first failure is at 5.6 seconds and is repaired at 10.9.

Look at the waits beside the downtime. A station that is down 12.9% of the time can do that much less work, and [waits grow quickly](../../learn/first-model/queues-and-capacity.md) when a station is nearly full.

---

## Example

The `breakdowns` example is the model above: two units at a packing station, an order every 1.67 seconds on average (`rate: 0.6`), and every order packed once the station is back. It needs no Docker service and ends on its own after 300 simulation seconds.

=== "YAML"

    **Quick Start**

    `desflow examples get` downloads the example at the release you install, into a folder of its own. Pick uv or pip:

    === "uv"

        ```bash
        # 1. Install
        uv tool install desflow

        # 2. Download the example
        desflow examples get breakdowns --api yaml
        cd breakdowns/yaml

        # 3. Run it
        desflow run breakdowns.yaml
        ```

    === "pip"

        ```bash
        # 1. Install
        pip install desflow

        # 2. Download the example
        desflow examples get breakdowns --api yaml
        cd breakdowns/yaml

        # 3. Run it
        desflow run breakdowns.yaml
        ```

=== "Builder"

    **Quick Start**

    `desflow examples get` downloads the example at the release you install, into a folder of its own. Pick uv or pip:

    === "uv"

        ```bash
        # 1. Install
        uv tool install desflow

        # 2. Download the example
        desflow examples get breakdowns --api builder
        cd breakdowns/builder

        # 3. Run it
        uv run --no-project --with desflow breakdowns_example.py
        ```

    === "pip"

        ```bash
        # 1. Install
        pip install desflow

        # 2. Download the example
        desflow examples get breakdowns --api builder
        cd breakdowns/builder

        # 3. Run it
        python breakdowns_example.py
        ```

=== "Low-level"

    **Quick Start**

    `desflow examples get` downloads the example at the release you install, into a folder of its own. Pick uv or pip:

    === "uv"

        ```bash
        # 1. Install
        uv tool install desflow

        # 2. Download the example
        desflow examples get breakdowns --api low-level
        cd breakdowns/low-level

        # 3. Run it
        uv run --no-project --with desflow breakdowns_example.py
        ```

    === "pip"

        ```bash
        # 1. Install
        pip install desflow

        # 2. Download the example
        desflow examples get breakdowns --api low-level
        cd breakdowns/low-level

        # 3. Run it
        python breakdowns_example.py
        ```
