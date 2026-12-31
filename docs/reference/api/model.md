# Model Classes

Build a model in Python, load one from a file, and control the flow of a task. [Python API](index.md) lists every name.

## Simulation Context

<!-- prettier-ignore -->
::: desflow.SimulationContext
    options:
      heading_level: 3
      show_root_heading: true

## Task Flow

A task's flow is built from the classes below. The signals and failures here are shared between tasks.

<!-- prettier-ignore -->
::: desflow.Signal
    options:
      heading_level: 3
      show_root_heading: true

<!-- prettier-ignore -->
::: desflow.SignalFailed
    options:
      heading_level: 3
      show_root_heading: true

<!-- prettier-ignore -->
::: desflow.TaskFailed
    options:
      heading_level: 3
      show_root_heading: true

<!-- prettier-ignore -->
::: desflow.NO_RECORD
    options:
      heading_level: 3
      show_root_heading: true

<!-- prettier-ignore -->
::: desflow.Entity
    options:
      heading_level: 3
      show_root_heading: true

<!-- prettier-ignore -->
::: desflow.Upstream
    options:
      heading_level: 3
      show_root_heading: true

<!-- prettier-ignore -->
::: desflow.Router
    options:
      heading_level: 3
      show_root_heading: true

<!-- prettier-ignore -->
::: desflow.Transfer
    options:
      heading_level: 3
      show_root_heading: true

<!-- prettier-ignore -->
::: desflow.Expression
    options:
      heading_level: 3
      show_root_heading: true

<!-- prettier-ignore -->
::: desflow.Scope
    options:
      heading_level: 3
      show_root_heading: true

## Loading a Model

`SimulationContext.from_yaml` is the usual entry point for a blueprint. `from_yaml` calls `build`, which returns the context and the `run` section. `load_context` loads a blueprint or a Python file, in the builder or the low-level form, from a folder, local or in object storage, in the way `desflow run` loads a blueprint. `desflow run --sample` and `--stdout` pass a `Preview` to these functions. `preview_builder` changes a context that a Python file defines, so that it runs as such a preview. `check_model` checks a blueprint or a Python file as `desflow check` does and returns a `ModelCheck`.

<!-- prettier-ignore -->
::: desflow.load_context
    options:
      heading_level: 3
      show_root_heading: true

<!-- prettier-ignore -->
::: desflow.blueprint.build.build
    options:
      heading_level: 3
      heading: desflow.blueprint.build
      separate_signature: true
      show_root_heading: true

<!-- prettier-ignore -->
::: desflow.blueprint.Preview
    options:
      heading_level: 3
      show_root_heading: true

<!-- prettier-ignore -->
::: desflow.blueprint.preview_builder
    options:
      heading_level: 3
      show_root_heading: true

<!-- prettier-ignore -->
::: desflow.blueprint.check_model
    options:
      heading_level: 3
      show_root_heading: true

<!-- prettier-ignore -->
::: desflow.blueprint.ModelCheck
    options:
      heading_level: 3
      show_root_heading: true

<!-- prettier-ignore -->
::: desflow.blueprint.Run
    options:
      heading_level: 3
      show_root_heading: true

<!-- prettier-ignore -->
::: desflow.blueprint.RunSegment
    options:
      heading_level: 3
      show_root_heading: true

<!-- prettier-ignore -->
::: desflow.blueprint.SegmentEvery
    options:
      heading_level: 3
      show_root_heading: true

<!-- prettier-ignore -->
::: desflow.blueprint.Drain
    options:
      heading_level: 3
      show_root_heading: true

<!-- prettier-ignore -->
::: desflow.blueprint.SplitSpec
    options:
      heading_level: 3
      show_root_heading: true

<!-- prettier-ignore -->
::: desflow.blueprint.BlueprintError
    options:
      heading_level: 3
      show_root_heading: true
