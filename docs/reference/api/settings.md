# Setting Classes

The settings of a task, a signal, a scenario and a run, as classes. [Python API](index.md) lists every name.

A class has the names of the YAML keys, and refuses a name that it does not know or a value of the wrong type. `next: {weights: {ship: 9, pack: 1}}` in YAML is `next=Next(weights={"ship": 9, "pack": 1})` in Python. The key `from` is a word of Python itself, so it is `from_` in `Fire` and `Decide`.

## Next Task

<!-- prettier-ignore -->
::: desflow.Next
    options:
      heading_level: 3
      show_root_heading: true

<!-- prettier-ignore -->
::: desflow.Rule
    options:
      heading_level: 3
      show_root_heading: true

## Waiting

<!-- prettier-ignore -->
::: desflow.Wait
    options:
      heading_level: 3
      show_root_heading: true

<!-- prettier-ignore -->
::: desflow.After
    options:
      heading_level: 3
      show_root_heading: true

<!-- prettier-ignore -->
::: desflow.Running
    options:
      heading_level: 3
      show_root_heading: true

<!-- prettier-ignore -->
::: desflow.Group
    options:
      heading_level: 3
      show_root_heading: true

<!-- prettier-ignore -->
::: desflow.Request
    options:
      heading_level: 3
      show_root_heading: true

<!-- prettier-ignore -->
::: desflow.Member
    options:
      heading_level: 3
      show_root_heading: true

<!-- prettier-ignore -->
::: desflow.Listen
    options:
      heading_level: 3
      show_root_heading: true

<!-- prettier-ignore -->
::: desflow.Cancel
    options:
      heading_level: 3
      show_root_heading: true

## Units and Queues

<!-- prettier-ignore -->
::: desflow.Release
    options:
      heading_level: 3
      show_root_heading: true

<!-- prettier-ignore -->
::: desflow.QueueOrder
    options:
      heading_level: 3
      show_root_heading: true

<!-- prettier-ignore -->
::: desflow.PreemptRule
    options:
      heading_level: 3
      show_root_heading: true

<!-- prettier-ignore -->
::: desflow.Batch
    options:
      heading_level: 3
      show_root_heading: true

## Actions

<!-- prettier-ignore -->
::: desflow.On
    options:
      heading_level: 3
      show_root_heading: true

<!-- prettier-ignore -->
::: desflow.Fire
    options:
      heading_level: 3
      show_root_heading: true

<!-- prettier-ignore -->
::: desflow.Spawn
    options:
      heading_level: 3
      show_root_heading: true

<!-- prettier-ignore -->
::: desflow.Interrupt
    options:
      heading_level: 3
      show_root_heading: true

<!-- prettier-ignore -->
::: desflow.Resume
    options:
      heading_level: 3
      show_root_heading: true

## Decisions

<!-- prettier-ignore -->
::: desflow.Decide
    options:
      heading_level: 3
      show_root_heading: true

## Runs and Scenarios

<!-- prettier-ignore -->
::: desflow.Step
    options:
      heading_level: 3
      show_root_heading: true

<!-- prettier-ignore -->
::: desflow.Stop
    options:
      heading_level: 3
      show_root_heading: true

<!-- prettier-ignore -->
::: desflow.Drain
    options:
      heading_level: 3
      show_root_heading: true

<!-- prettier-ignore -->
::: desflow.Segment
    options:
      heading_level: 3
      show_root_heading: true

<!-- prettier-ignore -->
::: desflow.Split
    options:
      heading_level: 3
      show_root_heading: true

<!-- prettier-ignore -->
::: desflow.part
    options:
      heading_level: 3
      show_root_heading: true

<!-- prettier-ignore -->
::: desflow.StartEntity
    options:
      heading_level: 3
      show_root_heading: true

<!-- prettier-ignore -->
::: desflow.StartPlace
    options:
      heading_level: 3
      show_root_heading: true
