# Environment

The clock, the registry of parameters, and the records. [Python API](index.md) lists every name.

## Environment

<!-- prettier-ignore -->
::: desflow.DynamicRealtimeEnvironment
    options:
      heading_level: 3
      show_root_heading: true
      # setup_egress and the publish methods come from the egress and ingress
      # mixins, and mkdocstrings skips inherited members unless asked.
      inherited_members: true
      members:
        - setup_ingress
        - setup_egress
        - publish_telemetry
        - publish_event
        - stream
        - decide
        - watch_changes
        - unwatch_changes
        - notify_queue_change
        - resume_pacing
        - teardown
        - lost_records

### Statistics of a Run

`env.stats.readings()` returns every statistic that the level publishes, as a dictionary from its name to its value. With the builder it is `app.env.stats.readings()`. [Statistic Definitions](../../run-a-study/measure-one-run/statistic-definitions.md) lists the names. A statistic of a task appears once the task has something to count.

## Registry and Parameters

<!-- prettier-ignore -->
::: desflow.SimulationRegistry
    options:
      heading_level: 3

<!-- prettier-ignore -->
::: desflow.DynamicValue
    options:
      heading_level: 3
      show_root_heading: true

<!-- prettier-ignore -->
::: desflow.ParamChange
    options:
      heading_level: 3

<!-- prettier-ignore -->
::: desflow.ParamRejected
    options:
      heading_level: 3

<!-- prettier-ignore -->
::: desflow.SimParameter
    options:
      heading_level: 3

<!-- prettier-ignore -->
::: desflow.CapacityConfig
    options:
      heading_level: 3

<!-- prettier-ignore -->
::: desflow.Unit
    options:
      heading_level: 3

<!-- prettier-ignore -->
::: desflow.DistributionConfig
    options:
      heading_level: 3

<!-- prettier-ignore -->
::: desflow.ContainerConfig
    options:
      heading_level: 3

<!-- prettier-ignore -->
::: desflow.BreakdownConfig
    options:
      heading_level: 3

<!-- prettier-ignore -->
::: desflow.IncidentConfig
    options:
      heading_level: 3

## Data Payloads

<!-- prettier-ignore -->
::: desflow.TelemetryPayload
    options:
      heading_level: 3

<!-- prettier-ignore -->
::: desflow.EventPayload
    options:
      heading_level: 3

<!-- prettier-ignore -->
::: desflow.LabelPayload
    options:
      heading_level: 3

<!-- prettier-ignore -->
::: desflow.models.BaseStreamPayload
    options:
      heading_level: 3

## Breakdowns, Schedules and Replay

The builder and YAML start these SimPy processes and readers for you. Low-level code starts them itself.

<!-- prettier-ignore -->
::: desflow.run_breakdowns
    options:
      heading_level: 3
      show_root_heading: true

<!-- prettier-ignore -->
::: desflow.run_incident
    options:
      heading_level: 3
      show_root_heading: true

<!-- prettier-ignore -->
::: desflow.run_scenario
    options:
      heading_level: 3
      show_root_heading: true

<!-- prettier-ignore -->
::: desflow.read_trace
    options:
      heading_level: 3
      show_root_heading: true

<!-- prettier-ignore -->
::: desflow.replay_rows
    options:
      heading_level: 3
      show_root_heading: true

<!-- prettier-ignore -->
::: desflow.Row
    options:
      heading_level: 3
      show_root_heading: true

## Utilities

<!-- prettier-ignore -->
::: desflow.Sampler
    options:
      heading_level: 3
      members:
        - sample

<!-- prettier-ignore -->
::: desflow.time_to_seconds
    options:
      heading_level: 3
      show_root_heading: true
