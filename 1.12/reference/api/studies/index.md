# Study Functions

Run a model many times, compare designs, and fit measured times. [Python API](https://jaehyeon.me/desflow/latest/reference/api/index.md) lists every name.

## Replications

### desflow.replicate

```python
replicate(
    model,
    n,
    *,
    seed,
    until=None,
    warmup=None,
    measures=None,
    level=0.95,
    workers=1,
    overrides=None,
    stop=None,
    drain=None,
    precision=None,
    max_n=100,
)
```

Runs a model `n` times with spawned seeds and summarises its statistics.

Each replication runs unpaced, with no ingress and no egress, and reads the built-in statistics at its end. When the model has sinks (a blueprint's `egress`, or a builder's `add_egress`), they receive the summary as telemetry once, at the end: each replication's value and the mean, half-width and count of each measure.

Parameters:

| Name        | Type                          | Description                                                                                                                                                                                                                                      | Default    |
| ----------- | ----------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ | ---------- |
| `model`     | `Model`                       | The path of a YAML, builder or low-level file, a builder factory (a function with no arguments returning a new SimulationContext), or a LowLevelModel.                                                                                           | *required* |
| `n`         | `int`                         | How many replications, 2 or more.                                                                                                                                                                                                                | *required* |
| `seed`      | `Optional[int]`               | The seed the replications' seeds are spawned from. None draws one and logs it.                                                                                                                                                                   | *required* |
| `until`     | `Union[float, str, None]`     | Where each replication's arrivals stop, in seconds or as a duration such as "1 h"; the replication ends there unless stop ends it earlier or drain runs on. None uses a blueprint's run.until.                                                   | `None`     |
| `warmup`    | `Union[float, str, None]`     | The end of each replication's warm-up; None keeps the model's own.                                                                                                                                                                               | `None`     |
| `measures`  | `Optional[Sequence[str]]`     | Statistic names without the sim id, such as tasks.pack.wait_mean. None summarises every statistic the run publishes, at least up to typical.                                                                                                     | `None`     |
| `level`     | `float`                       | The confidence level of the half-widths. Defaults to 0.95.                                                                                                                                                                                       | `0.95`     |
| `workers`   | `int`                         | Replications run at once, each in its own process. Above 1 the model must be a path or a function defined at the top of a module.                                                                                                                | `1`        |
| `overrides` | `Optional[Mapping[str, Any]]` | Registry paths and the values they take in every replication.                                                                                                                                                                                    | `None`     |
| `stop`      | `Any`                         | Ends each replication before until when it happens, as for SimulationContext.run: a Stop, or a signal's name; for a LowLevelModel, a function of the environment returning the event that ends the run. None keeps a blueprint's run.stop.       | `None`     |
| `drain`     | `Any`                         | At until, stop the arrivals and run each replication on until no entity is left: True, or Drain(limit=duration). None keeps a blueprint's run.drain. A LowLevelModel is drained when its function returns the processes that start its arrivals. | `None`     |
| `precision` | `Optional[float]`             | Adds replications to the first n, which are then 10 or more, until the half-width of every measure is at most this share of its mean, such as 0.05, for six replications in a row. It needs measures.                                            | `None`     |
| `max_n`     | `int`                         | The most replications a precision runs. Defaults to 100.                                                                                                                                                                                         | `100`      |

Returns:

| Name           | Type           | Description                                 |
| -------------- | -------------- | ------------------------------------------- |
| `Replications` | `Replications` | Every value with its seed, and the summary. |

Raises:

| Type         | Description                                                                                                                                                                                                                                                              |
| ------------ | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `ValueError` | If n is below 2, until is missing, the level is not between 0 and 1, a precision comes without measures or cannot be used, measures is an empty list, a measure is not a statistic of the model, or the model cannot be sent to another process when workers is above 1. |

Source code in `src/desflow/analysis/runner.py`

```python
@reads_once()
@warns_once()
def replicate(
    model: Model,
    n: int,
    *,
    seed: Optional[int],
    until: Union[float, str, None] = None,
    warmup: Union[float, str, None] = None,
    measures: Optional[Sequence[str]] = None,
    level: float = 0.95,
    workers: int = 1,
    overrides: Optional[Mapping[str, Any]] = None,
    stop: Any = None,
    drain: Any = None,
    precision: Optional[float] = None,
    max_n: int = 100,
) -> Replications:
    """
    Runs a model `n` times with spawned seeds and summarises its statistics.

    Each replication runs unpaced, with no ingress and no egress, and reads the
    built-in statistics at its end. When the model has sinks (a blueprint's
    `egress`, or a builder's `add_egress`), they receive the summary as telemetry
    once, at the end: each replication's value and the mean, half-width and count of
    each measure.

    Args:
        model: The path of a YAML, builder or low-level file, a builder factory (a
            function with no arguments returning a new `SimulationContext`), or a
            `LowLevelModel`.
        n: How many replications, 2 or more.
        seed: The seed the replications' seeds are spawned from. None draws one and
            logs it.
        until: Where each replication's arrivals stop, in seconds or as a duration
            such as `"1 h"`; the replication ends there unless `stop` ends it
            earlier or `drain` runs on. None uses a blueprint's `run.until`.
        warmup: The end of each replication's warm-up; None keeps the model's own.
        measures: Statistic names without the sim id, such as
            `tasks.pack.wait_mean`. None summarises every statistic the run
            publishes, at least up to `typical`.
        level: The confidence level of the half-widths. Defaults to 0.95.
        workers: Replications run at once, each in its own process. Above 1 the
            model must be a path or a function defined at the top of a module.
        overrides: Registry paths and the values they take in every replication.
        stop: Ends each replication before `until` when it happens, as for
            `SimulationContext.run`: a `Stop`, or a signal's name; for a `LowLevelModel`, a function of the
            environment returning the event that ends the run. None keeps a
            blueprint's `run.stop`.
        drain: At `until`, stop the arrivals and run each replication on until no
            entity is left: True, or `Drain(limit=duration)`. None keeps a
            blueprint's `run.drain`. A `LowLevelModel` is drained when its function
            returns the processes that start its arrivals.
        precision: Adds replications to the first `n`, which are then 10 or more, until
            the half-width of every measure is at most this share of its mean, such as
            0.05, for six replications in a row. It needs `measures`.
        max_n: The most replications a `precision` runs. Defaults to 100.

    Returns:
        Replications: Every value with its seed, and the summary.

    Raises:
        ValueError: If `n` is below 2, `until` is missing, the level is not between
            0 and 1, a `precision` comes without `measures` or cannot be used, `measures` is an empty list, a measure is not a statistic of the
            model, or the model cannot be sent to another process when `workers` is
            above 1.
    """
    if n < 2:
        raise ValueError(f"replications need n of 2 or more, got {n}")
    if measures is not None and len(measures) == 0:
        raise ValueError(
            "measures is empty, so nothing would be measured; name the statistics, "
            "or pass None for every one"
        )
    if not 0.0 < level < 1.0:
        raise ValueError(f"level must be between 0 and 1, got {level}")
    if seed is not None:
        checked_whole(seed, "seed", 0)
    else:
        seed = secrets.randbelow(2**32)
        logger.info(f"No seed was given, so the replications use {seed}.")
    _warn_of_written(model, overrides or {})
    ended = None
    if precision is None:
        seeds = spawn_seeds(seed, n)
        results = run_replications(
            model,
            seeds,
            until=until,
            warmup=warmup,
            stats=level_for(measures),
            workers=workers,
            overrides=overrides,
            stop=stop,
            drain=drain,
        )
    else:
        if measures is None:
            raise ValueError(
                "precision needs measures: name the statistics that must be precise"
            )
        check_precision(precision, n, max_n)
        design = found.Design(
            "", "", {}, dict(overrides or {}), spawn_seeds(seed, max_n)
        )
        ended = _run_precisely(
            model,
            [design],
            measures,
            relative=precision,
            n=n,
            most=max_n,
            level=level,
            workers=workers,
            until=until,
            warmup=warmup,
            stats=level_for(measures),
            stop=stop,
            drain=drain,
        )
        for row in ended["missed"]:
            del row["design"]
        seeds, results = design.seeds, design.runs
    names = select_measures(results, measures)
    replications = Replications(
        sim_id=results[0].sim_id,
        seeds=seeds,
        measures=names,
        values={m: values_of(results, m) for m in names},
        level=level,
        streams=[r.streams for r in results],
        precision=ended,
    )
    try:
        _publish(model, replications, until)
    except Exception as exc:  # the runs can have taken hours, and a sink can fail in
        # any way
        logger.error(
            "The summary could not be sent to the model's sinks: %s: %s",
            type(exc).__name__,
            exc,
        )
    return replications
```

### desflow.Replications

```python
Replications(
    sim_id,
    seeds,
    measures,
    values,
    level=0.95,
    streams=list(),
    precision=None,
)
```

The result of `replicate`: every value with its seed, and a summary per measure.

Attributes:

| Name        | Type                       | Description                                                                                                                                                                                                |
| ----------- | -------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `sim_id`    | `str`                      | The model's sim id.                                                                                                                                                                                        |
| `seeds`     | `List[int]`                | The seed of each replication, in order. Replication i (from 1) ran with seeds[i - 1].                                                                                                                      |
| `measures`  | `List[str]`                | The statistics summarised, such as tasks.pack.wait_mean.                                                                                                                                                   |
| `values`    | `Dict[str, List[float]]`   | Each measure's value in each replication.                                                                                                                                                                  |
| `level`     | `float`                    | The confidence level of the half-widths.                                                                                                                                                                   |
| `streams`   | `List[List[str]]`          | The random streams each replication drew from.                                                                                                                                                             |
| `precision` | `Optional[Dict[str, Any]]` | Where a call with a precision ended: relative, max_replications, replications, reached, and missed, a row with measure and relative for each measure that is not precise enough. None without a precision. |

#### Attributes

##### summary

```python
summary
```

One row per measure: `measure`, `n`, `mean`, `half_width` and `level`.

##### table

```python
table
```

One row per replication and measure: `replication` (from 1), `seed`, `measure` and `value`.

#### Methods:

##### summary_text

```python
summary_text()
```

The summary as a table: each measure's n, mean and half-width, then where a call with a precision ended.

Source code in `src/desflow/analysis/runner.py`

```python
def summary_text(self) -> str:
    """The summary as a table: each measure's n, mean and half-width, then where a
    call with a precision ended."""
    rows = self.summary
    width = max([len("measure"), *(len(row["measure"]) for row in rows)])
    heading = f"half-width ({self.level * 100:g}%)"
    lines = [f"{'measure':<{width}}  {'n':>4}  {'mean':>12}  {heading:>18}"]
    for row in rows:
        lines.append(
            f"{row['measure']:<{width}}  {row['n']:>4}  {row['mean']:>12.4g}  "
            f"{row['half_width']:>18.4g}"
        )
    if self.precision is not None:
        lines += ["", precision_text(self.precision)]
    return "\n".join(lines)
```

##### telemetry

```python
telemetry()
```

The telemetry records the sinks receive, as `(path_id, value)` pairs.

One per measure and replication, `<sim_id>.stats.<measure>.replication.<i>`, then the mean, half-width and count across replications, `<sim_id>.stats.<measure>.mean`, `.half_width` and `.n`.

Source code in `src/desflow/analysis/runner.py`

```python
def telemetry(self) -> List[tuple]:
    """
    The telemetry records the sinks receive, as `(path_id, value)` pairs.

    One per measure and replication, `<sim_id>.stats.<measure>.replication.<i>`,
    then the mean, half-width and count across replications,
    `<sim_id>.stats.<measure>.mean`, `.half_width` and `.n`.
    """
    records: List[tuple] = []
    prefix = f"{self.sim_id}.stats"
    for row in self.table:
        name = f"{prefix}.{row['measure']}.replication.{row['replication']}"
        records.append((name, row["value"]))
    for row in self.summary:
        for key in ("mean", "half_width", "n"):
            records.append((f"{prefix}.{row['measure']}.{key}", row[key]))
    return records
```

### desflow.analysis.find_warmup

```python
find_warmup(
    model,
    measures,
    *,
    seed,
    until=None,
    replications=10,
    windows=100,
    workers=1,
    overrides=None,
)
```

Suggests a warm-up: the time from which each measure has settled.

Every replication starts with the model empty and without the model's own warm-up. It is cut into equal windows, and each measure is taken in every window on its own.

Parameters:

| Name           | Type                          | Description                                                                                             | Default    |
| -------------- | ----------------------------- | ------------------------------------------------------------------------------------------------------- | ---------- |
| `model`        | `Model`                       | The path of a model file, a builder factory or a LowLevelModel.                                         | *required* |
| `measures`     | `Sequence[str]`               | The statistics the study will report, such as tasks.pack.wait_mean.                                     | *required* |
| `seed`         | `Optional[int]`               | The seed the replications' seeds are spawned from. None draws one and logs it.                          | *required* |
| `until`        | `Union[float, str, None]`     | The end of each run. It should be many times the warm-up you expect. None uses a blueprint's run.until. | `None`     |
| `replications` | `int`                         | How many runs each window is the mean of, 5 or more.                                                    | `10`       |
| `windows`      | `int`                         | How many windows a run is cut into, 20 or more.                                                         | `100`      |
| `workers`      | `int`                         | Replications run at once, each in its own process.                                                      | `1`        |
| `overrides`    | `Optional[Mapping[str, Any]]` | Registry paths and the values they take in every replication.                                           | `None`     |

Returns:

| Name     | Type     | Description                                   |
| -------- | -------- | --------------------------------------------- |
| `Warmup` | `Warmup` | The curve and the suggestion of each measure. |

Raises:

| Type         | Description                                                                                                                                                                          |
| ------------ | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `ValueError` | If no measure is given, a measure is not a statistic of the model, replications or windows is too small, until is missing, a run ends before until, or too few windows have a value. |

Source code in `src/desflow/analysis/warmup.py`

```python
def find_warmup(
    model: Model,
    measures: Sequence[str],
    *,
    seed: Optional[int],
    until: Union[float, str, None] = None,
    replications: int = 10,
    windows: int = 100,
    workers: int = 1,
    overrides: Optional[Mapping[str, Any]] = None,
) -> Warmup:
    """
    Suggests a warm-up: the time from which each measure has settled.

    Every replication starts with the model empty and without the model's own warm-up. It
    is cut into equal windows, and each measure is taken in every window on its own.

    Args:
        model: The path of a model file, a builder factory or a `LowLevelModel`.
        measures: The statistics the study will report, such as `tasks.pack.wait_mean`.
        seed: The seed the replications' seeds are spawned from. None draws one and
            logs it.
        until: The end of each run. It should be many times the warm-up you expect. None
            uses a blueprint's `run.until`.
        replications: How many runs each window is the mean of, 5 or more.
        windows: How many windows a run is cut into, 20 or more.
        workers: Replications run at once, each in its own process.
        overrides: Registry paths and the values they take in every replication.

    Returns:
        Warmup: The curve and the suggestion of each measure.

    Raises:
        ValueError: If no measure is given, a measure is not a statistic of the model,
            `replications` or `windows` is too small, `until` is missing, a run ends
            before `until`, or too few windows have a value.
    """
    if not measures:
        raise ValueError("measures is empty; name the statistics the study reports")
    checked_whole(replications, "replications", 5)
    checked_whole(windows, "windows", _FEWEST)
    if seed is not None:
        checked_whole(seed, "seed", 0)
    else:
        seed = secrets.randbelow(2**32)
        logger.info(f"No seed was given, so the replications use {seed}.")
    end = seconds(until)
    if end is None:
        end = seconds(default_until(model), "run.until")
    if end is None:
        raise ValueError("a warm-up needs an end time: pass until, or set run.until")
    seeds = spawn_seeds(seed, replications)
    results = run_replications(
        model,
        seeds,
        until=end,
        warmup=0.0,
        stats=level_for(measures),
        workers=workers,
        overrides=overrides,
        drain=False,
        windows=windows,
    )
    for result in results:
        if len(result.windows) < windows:
            raise ValueError(
                f"a run ended at {result.ended_at:g} s, before until ({end:g} s). A model "
                f"that ends by itself has no settled state, so it needs no warm-up"
            )
    names = select_measures(
        [
            RunResult(readings=window, streams=[], sim_id=result.sim_id)
            for result in results
            for window in result.windows
        ],
        measures,
    )
    found = Warmup(
        sim_id=results[0].sim_id,
        until=end,
        every=(end - results[0].started_at) / windows,
        seeds=seeds,
        curves={name: _curve(results, name, windows) for name in names},
    )
    for name, curve in found.curves.items():
        known = [(i, v) for i, v in enumerate(curve) if v is not None]
        if len(known) < _FEWEST:
            raise ValueError(
                f"{name} has a value in {len(known)} of the {windows} windows, too few to "
                f"show a curve; run longer, or use fewer windows"
            )
        values = [v for _, v in known]
        found.levels[name] = fmean(values[len(values) // 2 :])
        place = _settled(values, found.levels[name])
        # The windows without a value count too: one after the middle of the run is late
        window = None if place is None else known[place][0]
        if window is not None and window > windows // 2:
            window = None
        found.suggestions[name] = None if window is None else window * found.every
    return found
```

### desflow.analysis.Warmup

```python
Warmup(
    sim_id,
    until,
    every,
    seeds,
    curves,
    levels=dict(),
    suggestions=dict(),
)
```

The result of `find_warmup`: the curve of each measure and the warm-up it suggests.

Attributes:

| Name          | Type                               | Description                                                                                                                                     |
| ------------- | ---------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------- |
| `sim_id`      | `str`                              | The model's sim id.                                                                                                                             |
| `until`       | `float`                            | The clock's reading at the end of each run.                                                                                                     |
| `every`       | `float`                            | The length of a window, in simulation seconds.                                                                                                  |
| `seeds`       | `List[int]`                        | The seed of each replication.                                                                                                                   |
| `curves`      | `Dict[str, List[Optional[float]]]` | For each measure its value in each window, as the mean over the replications; None where no replication had one.                                |
| `levels`      | `Dict[str, float]`                 | For each measure the mean of the second half of its curve, which the suggestion takes as the settled level.                                     |
| `suggestions` | `Dict[str, Optional[float]]`       | For each measure the time from which it has settled, in simulation seconds after the start of the run; None when it has not by half of the run. |

#### Attributes

##### warmup

```python
warmup
```

The longest suggestion of the measures, or None when one has none.

#### Methods:

##### plot

```python
plot(path)
```

Draws the curve of each measure, smoothed and not, with its suggestion, as a PNG.

Parameters:

| Name   | Type               | Description         | Default    |
| ------ | ------------------ | ------------------- | ---------- |
| `path` | `Union[str, Path]` | The image to write. | *required* |

Returns:

| Name   | Type   | Description        |
| ------ | ------ | ------------------ |
| `Path` | `Path` | The image written. |

Raises:

| Type          | Description                                                  |
| ------------- | ------------------------------------------------------------ |
| `ImportError` | If the fit extra, which brings matplotlib, is not installed. |

Source code in `src/desflow/analysis/warmup.py`

```python
def plot(self, path: Union[str, Path]) -> Path:
    """
    Draws the curve of each measure, smoothed and not, with its suggestion, as a PNG.

    Args:
        path: The image to write.

    Returns:
        Path: The image written.

    Raises:
        ImportError: If the fit extra, which brings matplotlib, is not installed.
    """
    try:
        from matplotlib.backends.backend_agg import FigureCanvasAgg
        from matplotlib.figure import Figure
    except ImportError:
        raise ImportError(FIT_EXTRA) from None
    figure = Figure(figsize=(9, 3.0 * len(self.curves)))
    FigureCanvasAgg(figure)
    for number, (name, curve) in enumerate(self.curves.items(), start=1):
        panel = figure.add_subplot(len(self.curves), 1, number)
        known = [(i, v) for i, v in enumerate(curve) if v is not None]
        # Each value stands in the middle of its window
        times = [(i + 0.5) * self.every for i, _ in known]
        values = [v for _, v in known]
        panel.plot(times, values, linewidth=0.8, alpha=0.5, label="each window")
        panel.plot(times, _smooth(values), linewidth=2, label="smoothed")
        panel.axhline(
            self.levels[name],
            color="0.4",
            linestyle=":",
            linewidth=1,
            label="settled level",
        )
        suggestion = self.suggestions[name]
        if suggestion is not None:
            panel.axvline(
                suggestion,
                color="black",
                linestyle="--",
                linewidth=1,
                label="settled from",
            )
        panel.set_title(name)
        panel.set_xlabel("time since the start of the run (s)")
        # Beside the panel, where it covers no curve
        panel.legend(frameon=False, loc="center left", bbox_to_anchor=(1.01, 0.5))
    figure.tight_layout()
    path = Path(path)
    figure.savefig(path)
    return path
```

##### text

```python
text()
```

The suggestion of each measure as a table, and the warm-up for all of them.

Source code in `src/desflow/analysis/warmup.py`

```python
def text(self) -> str:
    """The suggestion of each measure as a table, and the warm-up for all of them."""
    width = max(len("measure"), *(len(name) for name in self.curves))
    windows = len(next(iter(self.curves.values())))
    lines = [
        f"{len(self.seeds)} replications of {self.every * windows:g} s, in windows "
        f"of {self.every:g} s",
        f"{'measure':<{width}}  {'level':>10}  {'settled from':>12}",
    ]
    for name, value in self.suggestions.items():
        settled = "not settled" if value is None else f"{value:g} s"
        lines.append(f"{name:<{width}}  {self.levels[name]:>10.4g}  {settled:>12}")
    lines.append(
        "No warm-up is suggested: a measure had not settled by half of the run. Run "
        "longer. A model that keeps changing, such as one with more work than it can "
        "do, never settles."
        if self.warmup is None
        else f"Suggested warm-up: {self.warmup:g} s"
    )
    return "\n".join(lines)
```

### desflow.LowLevelModel

```python
LowLevelModel(function, sim_id)
```

A model written with the low-level API, for `replicate`, `run_experiment` and the `desflow` commands, which find one at the top level of a Python file.

Attributes:

| Name       | Type       | Description                                                                                                                                                                                                                                                                                                                                                                                                                                                     |
| ---------- | ---------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `function` | `Callable` | Called as function(env, sampler) once per run. It registers the parameters, builds the resources and starts the processes, and draws every random number from sampler. It does not set up the statistics or the sinks: the runner does. To be drained, it returns the processes that start its arrivals, which a drain interrupts at until, and reports its entities with env.stats.flow_started and flow_finished, so the drain knows when the model is empty. |
| `sim_id`   | `str`      | The sim id the parameters are registered under, which the statistics' names start with.                                                                                                                                                                                                                                                                                                                                                                         |

### desflow.analysis.interval

```python
interval(values, level=0.95)
```

Returns the mean of `values` and the Student t half-width of its interval.

The half-width is `t × s / √n`, where `s` is the sample standard deviation and `t` the quantile at `(1 + level) / 2` with `n - 1` degrees of freedom.

Parameters:

| Name     | Type              | Description                                                      | Default    |
| -------- | ----------------- | ---------------------------------------------------------------- | ---------- |
| `values` | `Sequence[float]` | Independent values, such as one statistic from each replication. | *required* |
| `level`  | `float`           | The confidence level, between 0 and 1. Defaults to 0.95.         | `0.95`     |

Returns:

| Name       | Type       | Description                                                                                                        |
| ---------- | ---------- | ------------------------------------------------------------------------------------------------------------------ |
| `Interval` | `Interval` | The mean and its half-width. If a value is infinite or NaN, the mean is infinite or NaN and the half-width is NaN. |

Raises:

| Type         | Description                                                           |
| ------------ | --------------------------------------------------------------------- |
| `ValueError` | If there are fewer than 2 values or the level is not between 0 and 1. |

Source code in `src/desflow/analysis/intervals.py`

```python
def interval(values: Sequence[float], level: float = 0.95) -> Interval:
    """
    Returns the mean of `values` and the Student t half-width of its interval.

    The half-width is `t × s / √n`, where `s` is the sample standard deviation and
    `t` the quantile at `(1 + level) / 2` with `n - 1` degrees of freedom.

    Args:
        values: Independent values, such as one statistic from each replication.
        level: The confidence level, between 0 and 1. Defaults to 0.95.

    Returns:
        Interval: The mean and its half-width. If a value is infinite or NaN, the mean
            is infinite or NaN and the half-width is NaN.

    Raises:
        ValueError: If there are fewer than 2 values or the level is not between 0
            and 1.
    """
    if not 0.0 < level < 1.0:
        raise ValueError(f"level must be between 0 and 1, got {level}")
    n = len(values)
    if n < 2:
        raise ValueError(f"an interval needs at least 2 values, got {n}")
    if not all(math.isfinite(value) for value in values):
        # An infinite measure, such as the capacity of an unbounded store, has no
        # spread: its mean is infinite (or NaN) and its half-width is NaN
        return Interval(
            n=n, mean=fmean(values), std=math.nan, half_width=math.nan, level=level
        )
    spread = stdev(values)
    quantile = t_quantile((1.0 + level) / 2.0, n - 1)
    return Interval(
        n=n,
        mean=fmean(values),
        std=spread,
        half_width=quantile * spread / math.sqrt(n),
        level=level,
    )
```

### desflow.analysis.Interval

```python
Interval(n, mean, std, half_width, level)
```

A mean and the half-width of its confidence interval.

Attributes:

| Name         | Type    | Description                         |
| ------------ | ------- | ----------------------------------- |
| `n`          | `int`   | How many values the mean is of.     |
| `mean`       | `float` | Their mean.                         |
| `std`        | `float` | Their sample standard deviation.    |
| `half_width` | `float` | The Student t half-width at level.  |
| `level`      | `float` | The confidence level, such as 0.95. |

#### Attributes

##### high

```python
high
```

The upper bound, `mean + half_width`.

##### low

```python
low
```

The lower bound, `mean - half_width`.

### desflow.analysis.t_quantile

```python
t_quantile(p, df)
```

Returns the value a Student t variable is at most with probability `p`.

Parameters:

| Name | Type    | Description                       | Default    |
| ---- | ------- | --------------------------------- | ---------- |
| `p`  | `float` | The probability, between 0 and 1. | *required* |
| `df` | `float` | The degrees of freedom, above 0.  | *required* |

Returns:

| Name    | Type    | Description                                       |
| ------- | ------- | ------------------------------------------------- |
| `float` | `float` | The quantile, such as 2.262 for p=0.975 and df=9. |

Raises:

| Type         | Description                                        |
| ------------ | -------------------------------------------------- |
| `ValueError` | If p is not between 0 and 1, or df is not above 0. |

Source code in `src/desflow/analysis/intervals.py`

```python
@functools.lru_cache(maxsize=1024)
def t_quantile(p: float, df: float) -> float:
    """
    Returns the value a Student t variable is at most with probability `p`.

    Args:
        p: The probability, between 0 and 1.
        df: The degrees of freedom, above 0.

    Returns:
        float: The quantile, such as 2.262 for `p=0.975` and `df=9`.

    Raises:
        ValueError: If `p` is not between 0 and 1, or `df` is not above 0.
    """
    if not 0.0 < p < 1.0:
        raise ValueError(f"p must be between 0 and 1, got {p}")
    if not df > 0:
        raise ValueError(f"degrees of freedom must be above 0, got {df}")
    if p == 0.5:
        return 0.0
    if p < 0.5:
        return -t_quantile(1.0 - p, df)
    low, high = 0.0, 1.0
    while _t_cdf(high, df) < p:
        low, high = high, high * 2.0
    # Halving the bracket until it stops shrinking gives the closest float
    while True:
        middle = (low + high) / 2.0
        if middle in (low, high):
            return high
        if _t_cdf(middle, df) < p:
            low = middle
        else:
            high = middle
```

## Experiments

### desflow.run_experiment

```python
run_experiment(spec, *, raise_on_failure=True, output=None)
```

Runs an experiment: its variants and sweep, replications, comparisons and checks.

Every artifact is written to the experiment's `output` folder before anything is raised: `experiment.json` (settings and evidence), `results.csv`, `summary.csv`, `comparisons.csv`, `checks.csv` and `report.md`. A sweep of two values each adds `effects.csv`, uncertain inputs `uncertainty.csv`, and a search `trials.csv` and `best.yaml`, whose limits are the checks of its answer.

Parameters:

| Name               | Type                                       | Description                                                                                                                                                                      | Default    |
| ------------------ | ------------------------------------------ | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ---------- |
| `spec`             | `Union[str, Path, Mapping[str, Any], Any]` | An experiment file, a mapping of the same settings, or an ExperimentSpec. Relative paths in a file are read from the file's folder, and in a mapping from the working directory. | *required* |
| `raise_on_failure` | `bool`                                     | When True, a failed check raises CheckFailed, which carries the result.                                                                                                          | `True`     |
| `output`           | `Union[str, Path, None]`                   | The folder to write the artifacts to, in place of the experiment's output.                                                                                                       | `None`     |

Returns:

| Name               | Type  | Description                |
| ------------------ | ----- | -------------------------- |
| `ExperimentResult` | `Any` | What the experiment found. |

Raises:

| Type             | Description                                                                                                                                                                                           |
| ---------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `BlueprintError` | If the experiment file is invalid, or the model or observed file it names does not exist, naming the file and line.                                                                                   |
| `ValueError`     | If the settings are invalid, a variant sets a path the model does not have, or the observed values do not match the measures; for settings given as a mapping, also a missing model or observed file. |
| `CheckFailed`    | If a check failed and raise_on_failure is True.                                                                                                                                                       |

Source code in `src/desflow/analysis/runner.py`

```python
@reads_once()
@warns_once()
def run_experiment(
    spec: Union[str, Path, Mapping[str, Any], Any],
    *,
    raise_on_failure: bool = True,
    output: Union[str, Path, None] = None,
) -> Any:
    """
    Runs an experiment: its variants and sweep, replications, comparisons and checks.

    Every artifact is written to the experiment's `output` folder before anything is
    raised: `experiment.json` (settings and evidence), `results.csv`, `summary.csv`,
    `comparisons.csv`, `checks.csv` and `report.md`. A sweep of two values each adds
    `effects.csv`, uncertain inputs `uncertainty.csv`, and a search `trials.csv` and
    `best.yaml`, whose limits are the checks of its answer.

    Args:
        spec: An experiment file, a mapping of the same settings, or an
            `ExperimentSpec`.
            Relative paths in a file are read from the file's folder, and in a
            mapping from the working directory.
        raise_on_failure: When True, a failed check raises `CheckFailed`, which
            carries the result.
        output: The folder to write the artifacts to, in place of the experiment's
            `output`.

    Returns:
        ExperimentResult: What the experiment found.

    Raises:
        BlueprintError: If the experiment file is invalid, or the model or observed file
            it names does not exist, naming the file and line.
        ValueError: If the settings are invalid, a variant sets a path the model
            does not have, or the observed values do not match the measures; for
            settings given as a mapping, also a missing model or observed file.
        CheckFailed: If a check failed and `raise_on_failure` is True.
    """
    checked = _checked_settings(spec)
    settings, model, all_designs = checked.settings, checked.model, checked.designs
    stats = level_for(settings.measures)
    tried: List[Trial] = []
    try:
        if settings.search is not None:
            checked = _searched(checked, stats, tried)
        if settings.precision is not None:
            checked = _precise(checked, stats)
            all_designs = []
        # One set of processes for every design, because each start loads the model
        several = any(len(design.seeds) > 1 for design in all_designs)
        with _worker_pool(model, settings.workers if several else 1) as pool:
            for design in all_designs:
                try:
                    design.runs = run_replications(
                        model,
                        design.seeds,
                        until=settings.until,
                        warmup=settings.warmup,
                        stats=stats,
                        pool=pool,
                        overrides=design.overrides,
                        stop=settings.stop,
                        drain=settings.drain,
                        inputs=design.inputs,
                    )
                except ParamRejected as exc:
                    if not design.inputs:
                        raise
                    # Each end of a range was tried alone, and two values can exclude each
                    # other
                    raise ValueError(
                        f"{design.name}: the model refuses values drawn from inputs_range "
                        f"together: {exc}. Choose ranges of which every pair is allowed"
                    ) from None
    except BaseException:
        # Also after Ctrl+C: the designs that ended can have taken hours
        try:
            _keep_what_ended(checked, tried, output)
        except Exception as exc:
            # It must not hide the error that ended the experiment
            logger.error("The values of the runs could not be written: %s", exc)
        raise
    result = _write_artifacts(checked, output)
    if result.failed and raise_on_failure:
        raise found.CheckFailed(result)
    return result
```

### desflow.ExperimentSpec

Bases: `_Model`

A whole experiment file, or the same settings given in Python.

`model` is the path of a YAML, builder or low-level file, a builder factory (a function with no arguments returning a new `SimulationContext`), a `LowLevelModel`, or in an experiment file a mapping of a low-level `function` and its `sim_id`. Relative paths are read from the experiment file's folder. `until` is where each replication's arrivals stop; `stop` and `drain` end each replication as `SimulationContext.run` does, and when they are not set a blueprint's own `run.stop` and `run.drain` apply.

### desflow.Check

Bases: `_Model`

A `checks` entry: a bound on one measure of one variant, or of every variant.

`on: interval`, the default, checks the far end of the confidence interval (the upper end against `max`, the lower against `min`), so noise cannot pass a check; `on: mean` checks the mean only. A bound on a time takes seconds or a duration such as `10 min`.

### desflow.Compare

Bases: `_Model`

A `compare` entry: two variants compared run by run with the same seeds.

### desflow.Observed

Bases: `_Model`

The `observed` section: a CSV of values measured on the real system.

Its columns are `measure`, `value`, `unit`, `population` and `horizon`. Each row is compared with the simulated measure of `variant`, the first variant when it is not given.

### desflow.Precision

Bases: `_Model`

The `precision` section: adds replications until the measures are precise.

A measure is precise when the half-width of its interval is at most the share `relative` of its mean. The replications go on until each measure of each design is, for six replications in a row, or `max_replications` have run. `measures` names the ones the rule asks for, every measure when it is not given.

### desflow.Search

Bases: `_Model`

The `search` section: the controls to change, and what to look for.

`minimize` and `maximize` take a measure, or measures and controls with their weights. `match` takes measures of the observed file with their weights, and looks for the settings that come closest to them. `keep` holds limits in the form of `checks`.

#### Attributes

##### goal

```python
goal
```

Which of the three keys is set, and its weight for each name.

### desflow.Control

Bases: `Range`

A `controls` entry of a search: the values a registry path may take.

Without `step` it may take any value from `low` to `high`; a path that holds whole numbers, such as a capacity, needs one.

### desflow.Range

Bases: `_Model`

An `inputs_range` entry: the lowest and highest value an uncertain input may have.

### desflow.analysis.load_experiment

```python
load_experiment(path)
```

Reads and validates an experiment file.

Parameters:

| Name   | Type               | Description          | Default    |
| ------ | ------------------ | -------------------- | ---------- |
| `path` | `Union[str, Path]` | The experiment file. | *required* |

Returns:

| Type                               | Description                                          |
| ---------------------------------- | ---------------------------------------------------- |
| `tuple[ExperimentSpec, SourceMap]` | The settings, and the map from each key to its line. |

Raises:

| Type             | Description                                                  |
| ---------------- | ------------------------------------------------------------ |
| `BlueprintError` | If the file is invalid; the message names the file and line. |

Source code in `src/desflow/analysis/spec.py`

```python
def load_experiment(path: Union[str, Path]) -> "tuple[ExperimentSpec, SourceMap]":
    """
    Reads and validates an experiment file.

    Args:
        path: The experiment file.

    Returns:
        The settings, and the map from each key to its line.

    Raises:
        BlueprintError: If the file is invalid; the message names the file and line.
    """
    data, source = read_document(path)
    try:
        spec = ExperimentSpec.model_validate(data)
    except ValidationError as exc:
        raise _error(exc, source) from None
    return spec, source
```

### desflow.analysis.SourceMap

```python
SourceMap(path, lines)
```

Maps a location in the document, such as `("tasks", "pack", "service")`, to a line.

Validation errors and cross-reference errors carry a location rather than a line, so this is what turns them into `file:line` messages a reader can act on.

Source code in `src/desflow/blueprint/loader.py`

```python
def __init__(self, path: Path, lines: Dict[Location, int]):
    self.path = path
    self._lines = lines
    # The place of a collection that an alias repeats, mapped to the place of its
    # anchor, which is the one the lines are recorded under
    self._aliases: Dict[Location, Location] = {}
```

#### Methods:

##### anchor

```python
anchor(location)
```

Returns `location` with a part under an alias moved to its anchor.

Parameters:

| Name       | Type                        | Description                                        | Default    |
| ---------- | --------------------------- | -------------------------------------------------- | ---------- |
| `location` | `Iterable[Union[str, int]]` | The keys and list indexes from the document's top. | *required* |

Returns:

| Name       | Type       | Description                                                                                                      |
| ---------- | ---------- | ---------------------------------------------------------------------------------------------------------------- |
| `Location` | `Location` | The place of the same value in the anchor's collection, or location itself when no part of it is under an alias. |

Source code in `src/desflow/blueprint/loader.py`

```python
def anchor(self, location: Iterable[Union[str, int]]) -> Location:
    """Returns `location` with a part under an alias moved to its anchor.

    Args:
        location: The keys and list indexes from the document's top.

    Returns:
        Location: The place of the same value in the anchor's collection, or
            `location` itself when no part of it is under an alias.
    """
    location = tuple(location)
    for end in range(len(location), -1, -1):
        if location[:end] in self._aliases:
            return self._aliases[location[:end]] + location[end:]
    return location
```

##### error

```python
error(location, message)
```

Builds a `BlueprintError` pointing at `location`.

Parameters:

| Name       | Type                        | Description                                           | Default    |
| ---------- | --------------------------- | ----------------------------------------------------- | ---------- |
| `location` | `Iterable[Union[str, int]]` | The keys and list positions from the document's root. | *required* |
| `message`  | `str`                       | What is wrong, and how to fix it.                     | *required* |

Returns:

| Name             | Type             | Description                                        |
| ---------------- | ---------------- | -------------------------------------------------- |
| `BlueprintError` | `BlueprintError` | An error whose text starts with the file and line. |

Source code in `src/desflow/blueprint/loader.py`

```python
def error(
    self, location: Iterable[Union[str, int]], message: str
) -> BlueprintError:
    """Builds a `BlueprintError` pointing at `location`.

    Args:
        location: The keys and list positions from the document's root.
        message: What is wrong, and how to fix it.

    Returns:
        BlueprintError: An error whose text starts with the file and line.
    """
    return BlueprintError(f"{self.path}:{self.line(location)}: {message}")
```

##### has

```python
has(location)
```

Whether the document has a key or list item at exactly `location`.

Parameters:

| Name       | Type                        | Description                                        | Default    |
| ---------- | --------------------------- | -------------------------------------------------- | ---------- |
| `location` | `Iterable[Union[str, int]]` | The keys and list indexes from the document's top. | *required* |

Source code in `src/desflow/blueprint/loader.py`

```python
def has(self, location: Iterable[Union[str, int]]) -> bool:
    """Whether the document has a key or list item at exactly `location`.

    Args:
        location: The keys and list indexes from the document's top.
    """
    return tuple(location) in self._lines
```

##### keys

```python
keys(location)
```

The keys the document writes directly under `location`, as written.

Parameters:

| Name       | Type                        | Description                                        | Default    |
| ---------- | --------------------------- | -------------------------------------------------- | ---------- |
| `location` | `Iterable[Union[str, int]]` | The keys and list indexes from the document's top. | *required* |

Source code in `src/desflow/blueprint/loader.py`

```python
def keys(self, location: Iterable[Union[str, int]]) -> List[str]:
    """The keys the document writes directly under `location`, as written.

    Args:
        location: The keys and list indexes from the document's top.
    """
    parent = tuple(location)
    return [
        key[-1]
        for key in self._lines
        if len(key) == len(parent) + 1
        and key[:-1] == parent
        and isinstance(key[-1], str)
    ]
```

##### line

```python
line(location)
```

Returns the line of the deepest part of `location` the document has.

Parameters:

| Name       | Type                        | Description                                                                                 | Default    |
| ---------- | --------------------------- | ------------------------------------------------------------------------------------------- | ---------- |
| `location` | `Iterable[Union[str, int]]` | The keys and list positions from the document's root, such as ("tasks", "pack", "service"). | *required* |

Returns:

| Name  | Type  | Description                                                         |
| ----- | ----- | ------------------------------------------------------------------- |
| `int` | `int` | The line, counting from 1; 1 when no part of the location is found. |

Source code in `src/desflow/blueprint/loader.py`

```python
def line(self, location: Iterable[Union[str, int]]) -> int:
    """Returns the line of the deepest part of `location` the document has.

    Args:
        location: The keys and list positions from the document's root, such as
            `("tasks", "pack", "service")`.

    Returns:
        int: The line, counting from 1; 1 when no part of the location is found.
    """
    location = tuple(location)
    for end in range(len(location), -1, -1):
        if location[:end] in self._lines:
            return self._lines[location[:end]]
    return 1
```

### desflow.ExperimentResult

```python
ExperimentResult(
    spec,
    output,
    designs,
    results,
    summary,
    comparisons,
    checks,
    observed,
    report,
    search=None,
    effects=list(),
    uncertainty=list(),
    precision=None,
)
```

What an experiment found, as `run_experiment` returns it and its artifacts hold it.

Attributes:

| Name          | Type                     | Description                                                                                                                                                                                   |
| ------------- | ------------------------ | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `spec`        | `ExperimentSpec`         | The experiment's settings.                                                                                                                                                                    |
| `output`      | `Path`                   | The folder the artifacts were written to.                                                                                                                                                     |
| `designs`     | `List[Design]`           | Each variant at each sweep point, with its seeds.                                                                                                                                             |
| `results`     | `List[Dict]`             | One row per design, replication and statistic.                                                                                                                                                |
| `summary`     | `List[Dict]`             | One row per design and statistic.                                                                                                                                                             |
| `comparisons` | `List[Dict]`             | One row per compared pair, point and measure.                                                                                                                                                 |
| `checks`      | `List[Dict]`             | One row per check, design and bound.                                                                                                                                                          |
| `observed`    | `List[Dict]`             | Each observed value beside its simulated interval.                                                                                                                                            |
| `report`      | `str`                    | The Markdown report.                                                                                                                                                                          |
| `search`      | `Optional[SearchResult]` | What the search found, for an experiment with one.                                                                                                                                            |
| `effects`     | `List[Dict]`             | One row per effect of a sweep of two values each.                                                                                                                                             |
| `uncertainty` | `List[Dict]`             | One row per design, measure and uncertain input.                                                                                                                                              |
| `precision`   | `Optional[Dict]`         | Where the replications of an experiment with a precision ended: relative, max_replications, replications, reached, and missed, a row for each measure of a design that is not precise enough. |

#### Attributes

##### failed

```python
failed
```

The check rows that failed.

### desflow.analysis.SearchResult

```python
SearchResult(best, trials, summary)
```

What a search found, as `run_experiment` returns it in `ExperimentResult.search`.

Attributes:

| Name      | Type                         | Description                                                                                                                                                                                     |
| --------- | ---------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `best`    | `Optional[Dict[str, float]]` | The answer: the value of each control, by registry path, as best.yaml holds it. None when no setting kept the limits.                                                                           |
| `trials`  | `List[Dict]`                 | One row per setting tried, as in trials.csv.                                                                                                                                                    |
| `summary` | `Dict[str, Any]`             | What experiment.json holds under search: the goal, the settings run again, the limits that hold the answer back, and for a calibration the remaining differences and the range of each control. |

### desflow.analysis.Design

```python
Design(
    name,
    variant,
    point,
    overrides,
    seeds,
    runs=list(),
    inputs=list(),
)
```

One variant at one point of the sweep, with the seeds its replications use.

Attributes:

| Name        | Type                     | Description                                                                                   |
| ----------- | ------------------------ | --------------------------------------------------------------------------------------------- |
| `name`      | `str`                    | The variant's name, followed by the swept values, such as three Shop.arrival.orders.rate=0.5. |
| `variant`   | `str`                    | The variant's name.                                                                           |
| `point`     | `Dict[str, Any]`         | The swept path and value, by path; empty without a sweep.                                     |
| `overrides` | `Dict[str, Any]`         | Every registry path the design sets.                                                          |
| `seeds`     | `List[int]`              | The seed of each replication.                                                                 |
| `runs`      | `List[RunResult]`        | What each replication measured.                                                               |
| `inputs`    | `List[Dict[str, float]]` | The uncertain inputs each replication drew; empty without inputs_range.                       |

### desflow.analysis.RunResult

```python
RunResult(
    readings,
    streams,
    sim_id,
    parameters=dict(),
    ended_at=0.0,
    windows=list(),
    started_at=0.0,
)
```

What one unpaced run of a model measured.

Attributes:

| Name         | Type                   | Description                                                                                                              |
| ------------ | ---------------------- | ------------------------------------------------------------------------------------------------------------------------ |
| `readings`   | `Dict[str, Any]`       | Every statistic, by its published name.                                                                                  |
| `streams`    | `List[str]`            | The names of the random streams the run drew from.                                                                       |
| `sim_id`     | `str`                  | The model's sim id.                                                                                                      |
| `parameters` | `Dict[str, Any]`       | Every distribution and capacity by registry path, as the run started, after its overrides.                               |
| `ended_at`   | `float`                | The clock's reading at the end of the run, after a drain.                                                                |
| `windows`    | `List[Dict[str, Any]]` | The statistics of each window of the run on its own, for a run that was cut into windows; readings is then the last one. |
| `started_at` | `float`                | The clock's reading at the start of the run.                                                                             |

### desflow.CheckFailed

```python
CheckFailed(result)
```

Bases: `Exception`

An experiment's check failed. The artifacts are written before it is raised.

Attributes:

| Name     | Type               | Description                               |
| -------- | ------------------ | ----------------------------------------- |
| `result` | `ExperimentResult` | The whole result, failed checks included. |

Source code in `src/desflow/analysis/results.py`

```python
def __init__(self, result: ExperimentResult):
    self.result = result
    names = "; ".join(
        f"{row['design']}: {row['measure']} {row['bound']} {row['limit']:g} "
        f"(checked {row['value']:.4g})"
        for row in result.failed
    )
    count = len(result.failed)
    super().__init__(
        f"{'a check' if count == 1 else f'{count} checks'} failed: {names}"
    )
```

## Input Fitting

### desflow.fit_column

```python
fit_column(
    values,
    *,
    unit="s",
    candidates=None,
    lower=None,
    upper=None,
    bins=None,
    min_count=20,
    tolerance=0.25,
    drop_invalid=False,
)
```

Fits a column of measured times to desflow's distribution families.

Parameters:

| Name           | Type                      | Description                                                                                                                                               | Default    |
| -------------- | ------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------- | ---------- |
| `values`       | `Sequence[Any]`           | The data, as numbers or text; an empty cell or None is missing.                                                                                           | *required* |
| `unit`         | `str`                     | The data's unit: ms, s, min or h. Settings are in seconds.                                                                                                | `'s'`      |
| `candidates`   | `Optional[Sequence[str]]` | The families to try; None tries every family of times (not poisson or geometric, which count). empirical is always offered unless the list leaves it out. | `None`     |
| `lower`        | `Optional[float]`         | The lowest plausible value, in the data's unit; a value below it is invalid, and a family that can draw below it is flagged.                              | `None`     |
| `upper`        | `Optional[float]`         | The highest plausible value, in the same way.                                                                                                             | `None`     |
| `bins`         | `Optional[int]`           | Offer the empirical distribution as a histogram with this many bins, rather than as the values themselves.                                                | `None`     |
| `min_count`    | `int`                     | The fewest values a family is fitted to. Defaults to 20.                                                                                                  | `20`       |
| `tolerance`    | `float`                   | How far a fitted family's mean and standard deviation may be from the data's, as a share of the data's. Defaults to 0.25.                                 | `0.25`     |
| `drop_invalid` | `bool`                    | Leave invalid values out rather than raising.                                                                                                             | `False`    |

Returns:

| Name        | Type        | Description                              |
| ----------- | ----------- | ---------------------------------------- |
| `FitResult` | `FitResult` | Every candidate's outcome, and the best. |

Raises:

| Type          | Description                                                                             |
| ------------- | --------------------------------------------------------------------------------------- |
| `ValueError`  | If the unit or a candidate is unknown, or a value is invalid and drop_invalid is False. |
| `ImportError` | If the fit extra is not installed.                                                      |

Source code in `src/desflow/analysis/fit.py`

```python
def fit_column(
    values: Sequence[Any],
    *,
    unit: str = "s",
    candidates: Optional[Sequence[str]] = None,
    lower: Optional[float] = None,
    upper: Optional[float] = None,
    bins: Optional[int] = None,
    min_count: int = 20,
    tolerance: float = 0.25,
    drop_invalid: bool = False,
) -> FitResult:
    """
    Fits a column of measured times to desflow's distribution families.

    Args:
        values: The data, as numbers or text; an empty cell or None is missing.
        unit: The data's unit: `ms`, `s`, `min` or `h`. Settings are in seconds.
        candidates: The families to try; None tries every family of times (not `poisson`
            or `geometric`, which count). `empirical` is
            always offered unless the list leaves it out.
        lower: The lowest plausible value, in the data's unit; a value below it is
            invalid, and a family that can draw below it is flagged.
        upper: The highest plausible value, in the same way.
        bins: Offer the empirical distribution as a histogram with this many bins,
            rather than as the values themselves.
        min_count: The fewest values a family is fitted to. Defaults to 20.
        tolerance: How far a fitted family's mean and standard deviation may be from
            the data's, as a share of the data's. Defaults to 0.25.
        drop_invalid: Leave invalid values out rather than raising.

    Returns:
        FitResult: Every candidate's outcome, and the best.

    Raises:
        ValueError: If the unit or a candidate is unknown, or a value is invalid
            and `drop_invalid` is False.
        ImportError: If the fit extra is not installed.
    """
    if unit not in _UNITS:
        raise ValueError(f"unit must be one of {', '.join(_UNITS)}, got {unit!r}")
    _check_settings(tolerance, lower, upper)
    names = (
        list(candidates)
        if candidates is not None
        else [n for n in DISTRIBUTIONS if n in _FITS or n == "empirical"]
    )
    unknown = [n for n in names if n not in DISTRIBUTIONS]
    if unknown:
        raise ValueError(
            f"no family called {', '.join(repr(n) for n in unknown)}; choose from "
            f"{', '.join(DISTRIBUTIONS)}"
        )
    scale = _UNITS[unit]
    data, missing, invalid = _clean(values, scale, lower, upper, drop_invalid)
    low = None if lower is None else lower * scale
    high = None if upper is None else upper * scale
    scipy = _scipy()
    x = np.asarray(data, dtype=float)
    found = []
    for name in names:
        if name == "empirical":
            continue
        reason = _skip(name, x, min_count, low)
        if reason:
            found.append(Candidate(name, "skipped", reason))
            continue
        try:
            parameters, k = _FITS[name](scipy, x, low)
        except Exception as exc:  # noqa: BLE001 - every failure is a table row
            found.append(Candidate(name, "did not fit", f"{type(exc).__name__}: {exc}"))
            continue
        found.append(_checked(scipy, name, parameters, k, x, tolerance, low, high))
    if "empirical" in names:
        found.append(_empirical(x, bins))
    return FitResult(
        candidates=found,
        values=list(data),
        unit=unit,
        rows=len(values),
        missing=missing,
        invalid=invalid,
        lower=low,
        upper=high,
    )
```

### desflow.FitResult

```python
FitResult(
    candidates,
    values,
    unit="s",
    rows=0,
    missing=0,
    invalid=0,
    lower=None,
    upper=None,
)
```

The outcome of fitting one column: every candidate, the best and the data.

Attributes:

| Name         | Type              | Description                                                                                 |
| ------------ | ----------------- | ------------------------------------------------------------------------------------------- |
| `candidates` | `List[Candidate]` | One per family tried, empirical last.                                                       |
| `values`     | `List[float]`     | The values fitted, in seconds.                                                              |
| `unit`       | `str`             | The unit the data was written in.                                                           |
| `rows`       | `int`             | Rows read.                                                                                  |
| `missing`    | `int`             | Empty cells, left out.                                                                      |
| `invalid`    | `int`             | Values that are not numbers, not finite, or outside the bounds; left out with drop_invalid. |
| `lower`      | `Optional[float]` | The lowest plausible value, in seconds, or None.                                            |
| `upper`      | `Optional[float]` | The highest plausible value, in seconds, or None.                                           |

#### Attributes

##### best

```python
best
```

The fitted family with the lowest AIC that cannot draw outside the bounds; `constant` when every value is the same. When no family within the bounds fitted, the empirical distribution of the data, which stays within them; then the fitted family with the lowest AIC; None when nothing is usable.

##### table

```python
table
```

One row per candidate, with its status, reason, parameters and diagnostics, and whether it is the best.

##### warnings

```python
warnings
```

What the order of the values says against drawing them independently from one distribution: a trend along the rows, neighbours that are alike, or a sorted file, whose order is lost. Empty when nothing is found, or below 20 values.

#### Methods:

##### plot

```python
plot(path, kind=None)
```

Draws the data against values generated from a candidate, as a PNG.

The left panel puts the histogram of the data over the histogram of generated values; the right is a Q-Q plot, each sorted data value against the generated value at the same quantile. The generated values come from desflow's `Sampler`, as a run draws them, with the same smallest delay.

Parameters:

| Name   | Type               | Description                      | Default    |
| ------ | ------------------ | -------------------------------- | ---------- |
| `path` | `Union[str, Path]` | The image to write.              | *required* |
| `kind` | `Optional[str]`    | The family; None takes the best. | `None`     |

Returns:

| Name   | Type   | Description        |
| ------ | ------ | ------------------ |
| `Path` | `Path` | The image written. |

Source code in `src/desflow/analysis/fit.py`

```python
def plot(self, path: Union[str, Path], kind: Optional[str] = None) -> Path:
    """
    Draws the data against values generated from a candidate, as a PNG.

    The left panel puts the histogram of the data over the histogram of
    generated values; the right is a Q-Q plot, each sorted data value against
    the generated value at the same quantile. The generated values come from
    desflow's `Sampler`, as a run draws them, with the same smallest delay.

    Args:
        path: The image to write.
        kind: The family; None takes the best.

    Returns:
        Path: The image written.
    """
    try:
        from matplotlib.backends.backend_agg import FigureCanvasAgg
        from matplotlib.figure import Figure
    except ImportError:
        raise ImportError(FIT_EXTRA) from None
    settings = self.settings(kind)
    generated = _generate(settings, max(10_000, 10 * len(self.values)))
    observed = np.sort(np.asarray(self.values))
    probabilities = (np.arange(1, len(observed) + 1) - 0.5) / len(observed)
    expected = np.quantile(generated, probabilities)

    figure = Figure(figsize=(9, 3.6))
    FigureCanvasAgg(figure)
    histogram, qq = figure.subplots(1, 2)
    bins = np.histogram_bin_edges(np.concatenate([observed, generated]), bins=30)
    histogram.hist(generated, bins=bins, density=True, alpha=0.5, label="generated")
    histogram.hist(observed, bins=bins, density=True, alpha=0.7, label="observed")
    histogram.set_xlabel("seconds")
    histogram.set_ylabel("density")
    histogram.legend(frameon=False)
    histogram.set_title(f"Observed and generated: {settings['dist']}")
    qq.plot(expected, observed, "o", markersize=3)
    ends = [min(expected[0], observed[0]), max(expected[-1], observed[-1])]
    qq.plot(ends, ends, linestyle="--", linewidth=1)
    qq.set_xlabel("generated quantile (s)")
    qq.set_ylabel("observed value (s)")
    qq.set_title("Q-Q")
    figure.tight_layout()
    path = Path(path)
    figure.savefig(path)
    return path
```

##### settings

```python
settings(kind=None)
```

Returns a usable candidate's settings, for `add_service(name, **settings)`.

Parameters:

| Name   | Type            | Description                      | Default |
| ------ | --------------- | -------------------------------- | ------- |
| `kind` | `Optional[str]` | The family; None takes the best. | `None`  |

Returns:

| Type             | Description                                                                                                                                                                                                                                                                                                                                                                                                                                                                         |
| ---------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `Dict[str, Any]` | Dict\[str, Any\]: dist and the family's parameters, in seconds. A number has six significant digits, unless rounding would make the settings fail to load or move the mean or std by more than a thousandth of the std; then every digit is kept. The lists of an empirical fit (values, edges and counts) keep every digit, because rounding makes close values equal. These are the numbers yaml writes, so a script and a blueprint that load the same fit draw the same values. |

Raises:

| Type         | Description                                            |
| ------------ | ------------------------------------------------------ |
| `ValueError` | If no candidate is usable, or kind is not one that is. |

Source code in `src/desflow/analysis/fit.py`

```python
def settings(self, kind: Optional[str] = None) -> Dict[str, Any]:
    """
    Returns a usable candidate's settings, for `add_service(name, **settings)`.

    Args:
        kind: The family; None takes the best.

    Returns:
        Dict[str, Any]: `dist` and the family's parameters, in seconds. A number
            has six significant digits, unless rounding would make the settings
            fail to load or move the mean or std by more than a thousandth of
            the std; then every digit is kept. The lists of an empirical fit
            (`values`, `edges` and `counts`) keep every digit, because rounding
            makes close values equal. These are the numbers `yaml` writes, so a
            script and a blueprint that load the same fit draw the same values.

    Raises:
        ValueError: If no candidate is usable, or `kind` is not one that is.
    """
    name = kind or self.best
    for candidate in self.candidates:
        if candidate.family == name and candidate.usable:
            return {"dist": name, **settings_digits(name, candidate.parameters)}
    usable = [c.family for c in self.candidates if c.usable]
    if not usable:
        raise ValueError(
            "no candidate is usable; the table says why for each. empirical "
            "fits any values, so give the column values, or keep empirical in "
            "the candidates (--candidates)"
        )
    raise ValueError(f"{name} is not usable; choose one of {', '.join(usable)}")
```

##### text

```python
text()
```

The table as text: one line per candidate, the best marked.

Source code in `src/desflow/analysis/fit.py`

```python
def text(self) -> str:
    """The table as text: one line per candidate, the best marked."""
    lines = [
        f"{self.rows} rows: {len(self.values)} used, {self.missing} missing, "
        f"{self.invalid} invalid",
        f"{'family':<17} {'status':<12} {'AIC':>10} "
        f"{'KS stat':>8} {'KS p (approx.)':>14}"
        "  parameters or reason",
    ]
    best = self.best
    for c in self.candidates:
        detail = (
            ", ".join(
                f"{k}: {len(v)} numbers"
                if isinstance(v, list)
                else f"{k}={_short(v)}"
                for k, v in c.parameters.items()
            )
            if c.usable
            else c.reason
        )
        if c.bounds:
            detail += f" ({c.bounds})"
        lines.append(
            f"{c.family + (' *' if c.family == best else ''):<17} {c.status:<12} "
            f"{_number(c.aic):>10} {_number(c.ks_statistic):>8} "
            f"{_number(c.ks_p_value):>14}  {detail}"
        )
    lines.append(f"* best: {best}" if best else "No candidate is usable.")
    lines.extend(f"Warning: {warning}" for warning in self.warnings)
    return "\n".join(lines)
```

##### yaml

```python
yaml(kind=None, source='')
```

The settings as a YAML mapping a blueprint loads with `!include`.

Parameters:

| Name     | Type            | Description                                           | Default |
| -------- | --------------- | ----------------------------------------------------- | ------- |
| `kind`   | `Optional[str]` | The family; None takes the best.                      | `None`  |
| `source` | `str`           | Where the data came from, for the comment at the top. | `''`    |

Returns:

| Name  | Type  | Description                                                                                                                                                                                                                                        |
| ----- | ----- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `str` | `str` | A comment, then dist and each parameter with the numbers settings returns, in the layout of the repository's blueprint files (CONTRIBUTING.md, Blueprint Layout): no line over 88 characters where its words allow, and a blank line between keys. |

Source code in `src/desflow/analysis/fit.py`

```python
def yaml(self, kind: Optional[str] = None, source: str = "") -> str:
    """
    The settings as a YAML mapping a blueprint loads with `!include`.

    Args:
        kind: The family; None takes the best.
        source: Where the data came from, for the comment at the top.

    Returns:
        str: A comment, then `dist` and each parameter with the numbers
            `settings` returns, in the layout of the repository's blueprint
            files (`CONTRIBUTING.md`, Blueprint Layout): no line over 88
            characters where its words allow, and a blank line between keys.
    """
    settings = self.settings(kind)
    header = (
        f"Fitted by desflow fit{' from ' + source if source else ''}: "
        f"{settings['dist']}, from {len(self.values)} values in {self.unit}, "
        "written in seconds."
    )
    lines = [
        f"# {part}"
        for part in textwrap.wrap(
            header,
            width=_WIDTH - 2,
            break_long_words=False,
            break_on_hyphens=False,
        )
    ]
    for index, (key, value) in enumerate(settings.items()):
        if index:
            lines.append("")
        if isinstance(value, list):
            lines.extend(_flow_list(key, [repr(v) for v in value]))
        else:
            lines.append(
                f"{key}: {repr(value) if isinstance(value, float) else value}"
            )
    return "\n".join(lines) + "\n"
```

### desflow.analysis.Candidate

```python
Candidate(
    family,
    status,
    reason="",
    parameters=dict(),
    log_likelihood=None,
    aic=None,
    ks_statistic=None,
    ks_p_value=None,
    bounds="",
)
```

One family's outcome: its parameters, diagnostics and status.

Attributes:

| Name             | Type              | Description                                                                                              |
| ---------------- | ----------------- | -------------------------------------------------------------------------------------------------------- |
| `family`         | `str`             | The family, as dist names it.                                                                            |
| `status`         | `str`             | fitted, rejected, did not fit or skipped.                                                                |
| `reason`         | `str`             | Why it was rejected, did not fit or was skipped; empty when fitted.                                      |
| `parameters`     | `Dict[str, Any]`  | desflow's parameters, in seconds.                                                                        |
| `log_likelihood` | `Optional[float]` | The log-likelihood of the data.                                                                          |
| `aic`            | `Optional[float]` | Akaike's information criterion, 2k minus twice the log-likelihood, where k counts the fitted parameters. |
| `ks_statistic`   | `Optional[float]` | The Kolmogorov-Smirnov distance between the data and the fitted family.                                  |
| `ks_p_value`     | `Optional[float]` | Its p-value. It is approximate, because the parameters were estimated from the same data.                |
| `bounds`         | `str`             | Where the family can draw outside lower or upper; empty when it cannot.                                  |

#### Attributes

##### usable

```python
usable
```

True when the family was fitted and its result passed every check.

### desflow.analysis.read_column

```python
read_column(path, column)
```

Reads one column of a CSV file, as text, in row order.

Parameters:

| Name     | Type               | Description                      | Default    |
| -------- | ------------------ | -------------------------------- | ---------- |
| `path`   | `Union[str, Path]` | A CSV file with a header row.    | *required* |
| `column` | `str`              | The column's name in the header. | *required* |

Returns:

| Type        | Description                                                                  |
| ----------- | ---------------------------------------------------------------------------- |
| `List[str]` | List\[str\]: Each row's cell, empty where the cell is empty, for fit_column. |

Raises:

| Type         | Description                                                     |
| ------------ | --------------------------------------------------------------- |
| `ValueError` | If the file has no such column, or a row cannot be read as CSV. |

Source code in `src/desflow/analysis/fit.py`

```python
def read_column(path: Union[str, Path], column: str) -> List[str]:
    """
    Reads one column of a CSV file, as text, in row order.

    Args:
        path: A CSV file with a header row.
        column: The column's name in the header.

    Returns:
        List[str]: Each row's cell, empty where the cell is empty, for `fit_column`.

    Raises:
        ValueError: If the file has no such column, or a row cannot be read as CSV.
    """
    # utf-8-sig drops the byte order mark that Excel's "CSV UTF-8" writes
    with Path(path).open(newline="", encoding="utf-8-sig") as handle:
        reader = csv.DictReader(handle)
        if column not in (reader.fieldnames or []):
            raise ValueError(
                f"{path} has no column {column!r}; it has "
                f"{', '.join(reader.fieldnames or [])}"
            )
        try:
            return [row[column] for row in reader]
        except csv.Error as error:
            # The number of `DictReader` is that of the last row it gave
            line = reader.reader.line_num
            raise ValueError(f"{path}, line {line}: {error}") from None
```
