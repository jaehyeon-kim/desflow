# Dates and Speed of a Run

What date is on your records, and how fast does the run go? These are the settings. If the words simulation time and logical time are new to you, read [Three Clocks](index.md#three-clocks) first.

---

## Logical Start Time

`logical_start_time` is the date at which the model starts. If you want a week of history, start a week ago:

=== "YAML"

    `logical_start_time` under `simulation` takes `now`, a signed duration or an ISO datetime. This blueprint starts a day before the file is loaded:

    ```yaml title="docs/snippets/yaml/environment.yaml:logical-start"
    # Read against the moment the file is loaded: a day of history up to now
    logical_start_time: -1d
    ```

=== "Builder"

    ```python title="docs/snippets/pages/pacing.py:logical-start"
    app = SimulationContext(
        sim_id="Shop",
        factor=0.0,
        logical_start_time=datetime.now(timezone.utc) - timedelta(days=7),  # a week
    )
    ```

=== "Low-level"

    ```python title="docs/snippets/pages/time_low_level.py:logical-start"
    env = DynamicRealtimeEnvironment(
        factor=0.0,
        logical_start_time=datetime.now(timezone.utc) - timedelta(days=7),  # a week
    )
    ```

In YAML you write a date, `now`, or a time back from now such as `-7d`. Without the setting, the run starts at the moment you start it.

---

## Time Zone

Set `timezone` to where your process runs. This shop is in Sydney:

=== "YAML"

    ```yaml title="docs/snippets/yaml/environment.yaml:timezone"
    # Under simulation: timestamps written in Sydney time, with its offset; the
    # start and now are read in it. UTC by default
    timezone: ${SIM_TIMEZONE:-Australia/Sydney}
    ```

=== "Builder"

    ```python title="docs/snippets/pages/pacing.py:timezone"
    # Timestamps in Sydney time, with their offset: 2026-10-03T12:00:00.000+10:00
    sydney = SimulationContext(
        sim_id="Shop",
        factor=0.0,
        timezone="Australia/Sydney",
        logical_start_time=datetime(2026, 10, 3, 12, 0),  # read in Sydney time
    )
    ```

=== "Low-level"

    ```python title="docs/snippets/pages/pacing.py:low-level-timezone"
    zoned = DynamicRealtimeEnvironment(
        factor=0.0,
        timezone="Australia/Sydney",
        logical_start_time=datetime(2026, 10, 3, 12, 0),
    )
    print(zoned.start_datetime)  # 2026-10-03 12:00:00+10:00
    ```

All timestamps are then written in Sydney time, and dates that you write without an offset are read in it. The default is UTC.

Summer time is no problem. When the clocks go forward in Sydney on 4 October 2026, a run of 24 hours from 12:00 ends at 13:00 the next day.

---

## Factor

`factor` is how many real seconds a simulated second takes:

=== "YAML"

    `factor` under `simulation`, here read from an environment variable:

    ```yaml title="docs/snippets/yaml/environment.yaml:factor"
    # An unquoted value is read after the replacement, so this is the number 0
    factor: ${SIM_FACTOR:-0}
    ```

=== "Builder"

    ```python title="docs/snippets/pages/shop_forms.py:factor"
    live = SimulationContext(
        sim_id="Shop", factor=1.0
    )  # 1 simulated second = 1 real second
    twice_as_fast = SimulationContext(sim_id="Shop", factor=0.5)
    unpaced = SimulationContext(sim_id="Shop", factor=0.0)  # takes no real time at all
    ```

=== "Low-level"

    ```python title="docs/snippets/pages/pacing.py:factor"
    live = DynamicRealtimeEnvironment(factor=1.0)  # 1 simulated second takes 1 real second
    twice_as_fast = DynamicRealtimeEnvironment(factor=0.5)  # takes half a real second
    unpaced = DynamicRealtimeEnvironment(factor=0.0)  # takes no real time at all
    ```

| `factor` | The run | Good for |
|---|---|---|
| `0` | goes as fast as your computer can | history, tests, experiments |
| `1.0` | goes in real time | a live dashboard, a demo |
| `0.5` | goes twice as fast as real time | a demo for people in a hurry |

---

## Go Live

You want a dashboard that shows last week and then goes on live. Start the run a week ago with `factor: 0`, and let it go live now:

=== "YAML"

    ```yaml title="docs/snippets/yaml/batching.yaml:go-live"
    # A day of history at factor 0, then 1 simulated second per real second from now;
    # when: history and when: live split the records at this instant
    logical_start_time: -1d
    go_live_at: now
    ```

=== "Builder"

    ```python title="docs/snippets/pages/shop_forms.py:go-live"
    go_live_at = datetime.now(timezone.utc)
    app = SimulationContext(
        sim_id="Shop",
        factor=0.0,  # until go_live_at
        logical_start_time=go_live_at - timedelta(days=7),
        go_live_at=go_live_at,  # from here, 1 simulated second per real second
    )
    ```

=== "Low-level"

    ```python title="docs/snippets/pages/pacing.py:go-live"
    go_live_at = datetime.now(timezone.utc)

    env = DynamicRealtimeEnvironment(
        factor=0.0,  # until go_live_at
        logical_start_time=go_live_at - timedelta(days=7),
        go_live_at=go_live_at,  # from here, 1 simulated second per real second
    )
    ```

The run writes a week of history in a few seconds. When its clock reaches `go_live_at`, it goes on in real time. `factor` holds only until then: with `factor: 0.1` the history is paced at ten simulated seconds in each real second, and the live part still runs at one. An ingress [slows a long history](../live-runs-and-connectors/ingress.md#when-a-change-lands). The two halves can go to different places:

![From logical_start_time to go_live_at the run writes history at factor 0 to Parquet; from go_live_at to the end it runs at one simulation second per real second and writes to Kafka](../../assets/diagrams/backfill-timeline.png)

| Setting | What it decides |
|---|---|
| `logical_start_time` | where the history starts |
| `go_live_at` | when the run changes to real time |
| `when` on a sink | which records the sink gets: `history` or `live` |

**The live part starts late by the time the history took.** `go_live_at: now` is the moment you start the run. If writing the history takes 70 seconds, the first live record carries a time 70 seconds ago, and the run stays that far behind. For a long history, set `go_live_at` ahead by the time the history takes, such as `+70s`. To find that time, run once with `now` and compare the time in the first live record with the clock. Do not set it further ahead: the run does not wait, so with `+90s` and a history of 70 seconds, every live record is stamped 20 seconds in the future.

**The live part runs until you stop it**, unless you give the run an `until`. A run that was stopped cannot go on. Started again, it writes a new history up to the new now, so empty the targets first, or let them [replace rows with the same key](../../how-to/storage-and-tables/iceberg-tables.md#replace-rows-instead-of-adding).

**Why not two runs?** You could write the history with one run and the live part with another. Then you must keep two copies of the settings equal, and the halves overlap or leave a gap. With one run they fit, because it is the same shop.

If `go_live_at` is not after the start, the whole run is in real time, with a warning. [Parquet History, Kafka Live](../../gallery/simulation-models/backfill-live.md) is a complete example.

---

## Lag

A big model may be too slow for real time. The telemetry `system.simulation.lag_seconds` says how many seconds it is behind. If it stays near 0, all is well. If it grows, the model or a sink is too slow. After a [history](#go-live) it counts from the moment the run goes live. The time that the history took is not in it, so the live records can be a minute late while the lag is 0.

=== "YAML"

    ```yaml title="docs/snippets/yaml/environment.yaml:lag"
    # Under simulation: how far the run is behind the wall clock, every 10 s; by
    # default off at factor 0 and every second otherwise, and 0 turns it off
    lag_interval: 10 s
    ```

=== "Builder"

    ```python title="docs/snippets/pages/pacing.py:lag"
    # system.simulation.lag_seconds every 10 simulation seconds; 0 turns it off
    paced = SimulationContext(sim_id="Shop", factor=1.0, lag_interval="10 s")
    ```

=== "Low-level"

    ```python title="docs/snippets/pages/pacing.py:low-level-lag"
    # The low-level API sets it with the sinks; the default "auto" is off at factor 0
    # env.setup_egress(sinks, lag_monitor_interval=10)
    ```

It is published every simulated second when the run has a pace, and not at `factor: 0`. The run never leaves out events to catch up.

---

## Strict Pacing

What should happen when the run falls behind? By default a run in real time stops with an error (`Simulation too slow for real time (1.500s).`), as SimPy does. **For a live demo you rarely want that.** Write `strict: false`, and it goes on late:

=== "YAML"

    ```yaml title="docs/snippets/yaml/environment.yaml:strict"
    # Under simulation: true by default for a paced run and false at factor 0; false
    # lets a live run go on when a slow sink makes it fall behind the wall clock
    strict: false
    ```

=== "Builder"

    ```python title="docs/snippets/pages/pacing.py:strict"
    # A paced run is strict unless it says otherwise; false lets a live run go on when a
    # slow sink makes it fall behind the wall clock
    tolerant = SimulationContext(sim_id="Shop", factor=1.0, strict=False)
    ```

=== "Low-level"

    ```python title="docs/snippets/pages/pacing.py:low-level-strict"
    # Left unset, strict is true at a factor above 0 and false at factor 0, as SimPy's
    # RealtimeEnvironment would raise at the first step of an unpaced script
    raising = DynamicRealtimeEnvironment(factor=1.0)
    unpaced_strict = DynamicRealtimeEnvironment(factor=0.0)
    low_level_tolerant = DynamicRealtimeEnvironment(factor=1.0, strict=False)
    ```

It is checked only while the run has a pace. So a run at `factor: 0` is not strict, and the history before `go_live_at` is not checked.

### Go On After a Pause

You stop in a debugger for a minute, or your script waits for a person. Now the run is a minute behind. `resume_pacing()` tells it to count from now:

=== "YAML"

    Load the file in Python and run it in parts:

    ```python title="docs/snippets/pages/yaml_in_python.py:resume"
    app = SimulationContext.from_yaml("shop.yaml")
    app.start(until=60)
    app.advance(30)
    # ... a pause, such as a stop in a debugger: the wall clock is now ahead of the run
    app.env.resume_pacing()  # from here, factor real seconds per simulation second
    app.finish()
    ```

=== "Builder"

    ```python title="docs/snippets/pages/shop_forms.py:resume"
    app.start(until=60)
    app.advance(30)
    # ... a pause, such as a stop in a debugger: the wall clock is now ahead of the run
    app.env.resume_pacing()  # from here, factor real seconds per simulation second
    app.advance(60)
    ```

=== "Low-level"

    ```python title="docs/snippets/pages/pacing.py:resume-pacing"
    paused = DynamicRealtimeEnvironment(factor=0.01, strict=False)  # 1.0 follows the clock
    paused.run(until=10)
    # ... a pause, such as a stop in a debugger: the wall clock is now ahead of the run
    paused.resume_pacing()  # from here, factor real seconds per simulation second
    paused.run(until=20)
    ```

SimPy's `env.sync()` is there too, but it moves only the real clock. After it, the next event waits as if nothing had been simulated yet.
