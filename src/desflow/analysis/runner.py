"""Replications and experiments: one model run with many seeds, and summarised.

`replicate` runs a model N times with seeds spawned from one seed, each unpaced with
no ingress and no egress, and reads the built-in statistics at the end of each run.
It returns every value with its seed, and the mean and Student t half-width of each
measure. `run_experiment` runs each design of an experiment the same way, then
compares and checks them and writes the experiment's artifacts.
"""

import contextlib
import hashlib
import inspect
import json
import logging
import math
import multiprocessing
import sys
import os
import platform
import re
import secrets
import threading
from concurrent.futures import FIRST_EXCEPTION, ProcessPoolExecutor, wait
from dataclasses import dataclass, field, replace
from pathlib import Path
from typing import (
    Any,
    Dict,
    Iterable,
    Iterator,
    List,
    Mapping,
    Optional,
    Sequence,
    Union,
)

import yaml

from desflow.analysis import results as found
from desflow.analysis.effects import (
    drawn_inputs,
    effect_rows,
    has_effects,
    uncertainty_rows,
)
from desflow.analysis.intervals import interval
from desflow.analysis.models import (
    LowLevelModel,
    Model,
    RunResult,
    check_importable,
    context_of,
    default_until,
    describe,
    inspect_model,
    run_in_worker,
    run_once,
    seconds,
    spawn_seeds,
    values_of,
    warns_once,
)
from desflow.analysis.precision import (
    check_precision,
    precision_text,
    run_to_precision,
)
from desflow.analysis.report import build_report
from desflow.analysis.search import (
    SearchResult,
    Trial,
    plain,
    run_search,
    trial_rows,
)
from desflow.analysis.spec import Control, ExperimentSpec, Range, load_experiment
from desflow.builder.context import parts_of, warn_of_streams
from desflow.config import STATS_LEVELS
from desflow.core.registry import ParamRejected
from desflow.core.replay import read_records, reads_once, share_reads
from desflow.core.statistics import published_value
from desflow.loading import forget_module
from desflow.utils import checked_whole, is_builder_file, suggestion

logger = logging.getLogger(__name__)

# A statistic's level, read from its name: means and maxima of waits and services
# need `typical`, percentiles need `all`; every other statistic is at `basic` or
# below. Names that no level publishes are refused after the first replication.
_TYPICAL_NAME = re.compile(r"\.(wait|service)_(mean|max)$")
_ALL_NAME = re.compile(r"\.(wait|service)_p\d+$")


def level_for(measures: Optional[Iterable[str]]) -> str:
    """
    Returns the lowest statistics level that publishes every measure.

    Args:
        measures: Statistic names such as `tasks.pack.wait_mean`; None means every
            statistic the run publishes, at least up to `typical`.

    Returns:
        str: `basic`, `typical` or `all`.
    """
    if measures is None:
        return "typical"
    if isinstance(measures, str):
        raise ValueError(f"measures is a list of statistic names; write [{measures!r}]")
    level = "basic"
    for name in measures:
        needed = (
            "all"
            if _ALL_NAME.search(name)
            else "typical"
            if _TYPICAL_NAME.search(name)
            else "basic"
        )
        if STATS_LEVELS.index(needed) > STATS_LEVELS.index(level):
            level = needed
    return level


@dataclass
class Replications:
    """
    The result of `replicate`: every value with its seed, and a summary per measure.

    Attributes:
        sim_id (str): The model's sim id.
        seeds (List[int]): The seed of each replication, in order. Replication `i`
            (from 1) ran with `seeds[i - 1]`.
        measures (List[str]): The statistics summarised, such as
            `tasks.pack.wait_mean`.
        values (Dict[str, List[float]]): Each measure's value in each replication.
        level (float): The confidence level of the half-widths.
        streams (List[List[str]]): The random streams each replication drew from.
        precision (Optional[Dict[str, Any]]): Where a call with a precision ended:
            `relative`, `max_replications`, `replications`, `reached`, and `missed`, a row
            with `measure` and `relative` for each measure that is not precise enough.
            None without a precision.
    """

    sim_id: str
    seeds: List[int]
    measures: List[str]
    values: Dict[str, List[float]]
    level: float = 0.95
    streams: List[List[str]] = field(default_factory=list)
    precision: Optional[Dict[str, Any]] = None

    @property
    def table(self) -> List[Dict[str, Any]]:
        """One row per replication and measure: `replication` (from 1), `seed`,
        `measure` and `value`."""
        return [
            {"replication": i, "seed": seed, "measure": measure, "value": value}
            for measure in self.measures
            for i, (seed, value) in enumerate(
                zip(self.seeds, self.values[measure]), start=1
            )
        ]

    @property
    def summary(self) -> List[Dict[str, Any]]:
        """One row per measure: `measure`, `n`, `mean`, `half_width` and `level`."""
        rows = []
        for measure in self.measures:
            result = interval(self.values[measure], self.level)
            rows.append(
                {
                    "measure": measure,
                    "n": result.n,
                    "mean": result.mean,
                    "half_width": result.half_width,
                    "level": self.level,
                }
            )
        return rows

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


def _run_precisely(
    model: Model,
    all_designs: Sequence[found.Design],
    measures: Sequence[str],
    *,
    relative: float,
    n: int,
    most: int,
    level: float,
    workers: int,
    until: Union[float, str, None],
    **options: Any,
) -> Dict[str, Any]:
    """Runs every design until each measure is as precise as asked, and gives where that
    was. Each design gets the same number of runs, and keeps the seeds it used."""
    end = seconds(until)
    if end is None:
        # Read once here, not at each step
        end = seconds(default_until(model), "run.until")
    with _worker_pool(model, workers) as pool:

        def add(first: int, last: int) -> None:
            for design in all_designs:
                design.runs += run_replications(
                    model,
                    design.seeds[first:last],
                    until=end,
                    overrides=design.overrides,
                    pool=pool,
                    **options,
                )

        def series() -> Dict[tuple, List[float]]:
            runs = [run for design in all_designs for run in design.runs]
            select_measures(runs, measures)
            seen = {name for run in runs for name in run.readings}
            return {
                (design.name, measure): values_of(design.runs, measure, seen)
                for design in all_designs
                for measure in measures
            }

        ended = run_to_precision(
            add,
            series,
            relative=relative,
            level=level,
            n=n,
            most=most,
            batch=workers,
        )
    for design in all_designs:
        design.runs = design.runs[: ended["replications"]]
        design.seeds = design.seeds[: ended["replications"]]
    return {
        "relative": relative,
        "max_replications": most,
        "replications": ended["replications"],
        "reached": ended["reached"],
        "missed": [
            {
                "design": design,
                "measure": measure,
                # A mean of 0 has no share, and JSON has no infinity
                "relative": share if math.isfinite(share) else None,
            }
            for (design, measure), share in ended["missed"].items()
        ],
    }


def _prepare_workers(model: Model) -> None:
    """Does here what the runs of worker processes cannot: warns of streams, because a
    worker's log may reach nobody, and reads what the replays take from a query or
    from object storage, inside `reads_once`, so the workers are sent the rows."""
    context = context_of(model)
    if context is None:
        return
    arrivals = parts_of(context).arrivals
    warn_of_streams(context.sim_id, tuple(arrivals.streams))
    for spec in arrivals.replays.values():
        if spec["query"] is not None or spec["filesystem"] is not None:
            read_records(spec["source"], spec["filesystem"], spec["query"], spec["dsn"])


def _can_start_anew() -> bool:
    """Whether a new process can read the program again, as `spawn` does. It cannot read
    one that came from the standard input, whose file is named `<stdin>`."""
    file = getattr(sys.modules.get("__main__"), "__file__", None)
    return file is None or Path(file).exists()


@contextlib.contextmanager
def _worker_pool(model: Model, workers: int) -> Iterator[Optional[ProcessPoolExecutor]]:
    """The processes that run replications of a model, or None for one worker.

    A failure ends them at once. Cancelling drops only the runs that were not sent to a
    worker, so each worker would still start the run it was sent, and the process cannot
    exit until that ends. They are killed, not terminated: a worker forked while `desflow
    run` handles SIGTERM as Ctrl+C inherits that handler, and would stop only its current
    run.
    """
    if workers <= 1:
        yield None
        return
    check_importable(model)
    with reads_once() as read:
        _prepare_workers(model)
    # Only a model that reads a query or object storage has rows to share
    shared: Dict[str, Any] = (
        dict(initializer=share_reads, initargs=(read,)) if read else {}
    )
    # A process forked while other threads run can wait forever for a lock that one of
    # them held, as when an AI agent's tool asks for the replications
    if threading.active_count() > 1 and _can_start_anew():
        shared["mp_context"] = multiprocessing.get_context("spawn")
    pool = ProcessPoolExecutor(max_workers=workers, **shared)
    try:
        yield pool
    except BaseException:
        workers_running = list((getattr(pool, "_processes", None) or {}).values())
        pool.shutdown(wait=False, cancel_futures=True)
        for process in workers_running:
            process.kill()
        raise
    pool.shutdown()


@reads_once()
@warns_once()
def run_replications(
    model: Model,
    seeds: Sequence[int],
    *,
    until: Union[float, str, None],
    warmup: Union[float, str, None] = None,
    stats: str = "basic",
    workers: int = 1,
    overrides: Optional[Mapping[str, Any]] = None,
    stop: Any = None,
    drain: Any = None,
    inputs: Optional[Sequence[Mapping[str, Any]]] = None,
    pool: Optional[ProcessPoolExecutor] = None,
    windows: int = 0,
) -> List[RunResult]:
    """
    Runs a model once per seed and returns what each run measured, in seed order.

    Args:
        model: The path of a model file, a builder factory or a `LowLevelModel`.
        seeds: One seed per run.
        until: Where each run's arrivals stop, and the run too unless `stop` or
            `drain` ends it otherwise; None uses a blueprint's `run.until`.
        warmup: The end of each run's warm-up; None keeps the model's own.
        stats: The lowest statistics level each run keeps.
        workers: Runs at once, each in its own process.
        overrides: Registry paths and the values they take in every run.
        stop: As for `replicate`.
        drain: As for `replicate`.
        inputs: Registry paths and values of each run alone, one mapping per seed.
        pool: The processes to use, which the caller ends; None starts `workers` of them
            for this call.
        windows: Cuts each run into this many equal windows with statistics of their own.

    Returns:
        List[RunResult]: One per seed.

    Raises:
        ValueError: If `until` is missing, or the model cannot be sent to another
            process when `workers` is above 1.
    """
    end = seconds(until)
    if end is None:
        end = seconds(default_until(model), "run.until")
    if end is None:
        raise ValueError(
            "replications need an end time: pass until, or set run.until in the "
            "blueprint"
        )
    options = dict(
        until=end,
        warmup=seconds(warmup, "warmup"),
        stats=stats,
        stop=stop,
        drain=drain,
        windows=windows,
    )
    shared = dict(overrides or {})
    each: List[Dict[str, Any]] = [
        dict(seed=s, overrides=shared | dict(own))
        for s, own in zip(seeds, inputs or [{}] * len(seeds))
    ]
    if pool is not None:
        return _run_in(pool, model, each, options)
    if workers > 1 and len(seeds) > 1:
        with _worker_pool(model, workers) as own_pool:
            assert own_pool is not None
            return _run_in(own_pool, model, each, options)
    return [run_once(model, **one, **options) for one in each]  # type: ignore[arg-type]


def _run_in(
    pool: ProcessPoolExecutor,
    model: Model,
    each: Sequence[Mapping[str, Any]],
    options: Mapping[str, Any],
) -> List[RunResult]:
    """Runs a model once for each mapping of settings in the processes of `pool`; the
    first failure is raised at once."""
    futures = [pool.submit(run_in_worker, model, **one, **options) for one in each]
    wait(futures, return_when=FIRST_EXCEPTION)
    for future in futures:
        if future.done() and not future.cancelled() and future.exception() is not None:
            for other in futures:
                # A search goes on with its next setting in the same processes
                other.cancel()
            future.result()
    return [future.result() for future in futures]


def select_measures(
    results: Sequence[RunResult], measures: Optional[Sequence[str]]
) -> List[str]:
    """
    Returns the measures to summarise, refusing one no run published.

    A count the statistics leave out while it is 0, such as `reneged`, is published
    for this purpose when a run published another statistic of its task or flow
    (`published_value`).

    Args:
        results: The runs.
        measures: The requested names, or None for every statistic that has a value
            in each run, in the order of the first run. A warning names the others,
            such as the mean wait of a task that did not start in one of the runs.

    Returns:
        List[str]: The names without the sim id.

    Raises:
        ValueError: If a requested measure is not a statistic of any run.
    """
    prefix = f"{results[0].sim_id}.stats."
    published: Dict[str, None] = {}
    for result in results:
        for name, value in result.readings.items():
            if isinstance(value, (int, float)) and not isinstance(value, bool):
                published.setdefault(name.removeprefix(prefix), None)
    if measures is None:
        seen = {name for result in results for name in result.readings}
        lacking = [
            name
            for name in published
            if any(
                published_value(result.readings, prefix + name, seen, prefix=prefix)
                is None
                for result in results
            )
        ]
        if lacking:
            logger.warning(
                "Left out, because nothing they measure happened in at least one of "
                "the %d runs: %s. A longer run gives them a value.",
                len(results),
                ", ".join(lacking),
            )
        return [name for name in published if name not in lacking]
    # A count left out while it is 0 in every run is still a statistic of the model
    unknown = [
        m
        for m in measures
        if m not in published and published_value({}, m, published) is None
    ]
    if unknown:
        raise ValueError(
            f"no statistic called {', '.join(unknown)}; this model publishes "
            f"{', '.join(published)}"
        )
    return list(dict.fromkeys(measures))


def _publish(model: Model, replications: Replications, until: Any) -> None:
    """Sends the summary to the model's sinks, once, stamped at the end time.

    A model with sinks is built again with them, without its ingress, and never
    run. A model without sinks, low-level models included, is not built again.
    """
    if isinstance(model, LowLevelModel):
        return
    context = context_of(model)
    assert context is not None
    if not parts_of(context).sinks.egress:
        return
    stop = seconds(until)
    if stop is None:
        stop = default_until(model)
    context.factor = 0.0
    context.go_live_at = None
    context.strict = None
    context.warmup = None
    context.initial_time = float(stop or 0.0)
    # The clock never moves, so the run is started with no end of its own: its
    # until is the start, which SimPy and start() refuse as an end time
    context.start(
        seed=replications.seeds[0], egress=True, ingress=False, run_settings=False
    )
    # Only the summary is sent: the model's own statistics are not published
    context.env.stats.configure(replications.sim_id, "none")
    try:
        for path_id, value in replications.telemetry():
            context.env.publish_telemetry(path_id, value)
    finally:
        context.close()


def run_summary(
    file: Union[str, Path],
    settings: Mapping[str, Any],
    result: Union[RunResult, Replications],
    end_time: Optional[float] = None,
) -> Dict[str, Any]:
    """
    Returns the document `desflow run --summary` writes for one run or for replications.

    It holds `command`, then the `model` and `versions` blocks of `experiment.json`,
    then `settings`. For one run, `end_time` and `statistics` follow, one row per
    statistic with its value. For replications, `seeds`, `summary` and `results`
    follow, whose rows have the columns of `summary.csv` and `results.csv` that apply
    to one design, after `precision` when the replications had one.

    Args:
        file: The blueprint file, as the user gave it.
        settings: The run's settings: `until`, `drain`, `seed`, `replications`,
            `level`, `measures`, `workers` and `variables`.
        result: What one run measured, or the replications.
        end_time: The simulation time one run ended at; unused for replications.

    Returns:
        Dict[str, Any]: The document, in key order.
    """
    head = {
        "command": "desflow run",
        **_provenance(str(file), str(file), result.sim_id),
        "settings": dict(settings),
    }
    if isinstance(result, RunResult):
        prefix = f"{result.sim_id}.stats."
        statistics = [
            {**_labels(name), "value": result.readings[prefix + name]}
            for name in select_measures([result], None)
        ]
        return head | {"end_time": end_time, "statistics": statistics}
    summary = []
    for measure in result.measures:
        found_interval = interval(result.values[measure], result.level)
        summary.append(
            {
                **_labels(measure),
                "n": found_interval.n,
                "mean": found_interval.mean,
                "half_width": found_interval.half_width,
                "low": found_interval.low,
                "high": found_interval.high,
                "level": result.level,
            }
        )
    results = [
        {
            "replication": row["replication"],
            "seed": row["seed"],
            **_labels(row["measure"]),
            "value": row["value"],
        }
        for row in result.table
    ]
    if result.precision is not None:
        head["precision"] = result.precision
    return head | {"seeds": result.seeds, "summary": summary, "results": results}


def split_summary(
    file: Union[str, Path],
    settings: Mapping[str, Any],
    runs: Sequence[RunResult],
    first: int = 1,
) -> Dict[str, Any]:
    """
    Returns the document `desflow run --summary` writes for a job whose model is split.

    It starts as `run_summary` does. `statistics` then holds the sums over the runs, only
    of the counts, because a mean or a percentile of parts does not add up to that of the
    whole. `runs` holds every statistic of each run.

    Args:
        file: The model file, as the user gave it.
        settings: As for `run_summary`, with `split`.
        runs: What each run measured, in the order of the runs.
        first: The number of the first of them, for a part of a job on several
            computers, which knows its own run only.

    Returns:
        Dict[str, Any]: The document, in key order.
    """
    prefix = f"{runs[0].sim_id}.stats."
    totals: Dict[str, Any] = {}
    each = []
    for number, result in enumerate(runs, start=first):
        rows = []
        for name in select_measures([result], None):
            value = result.readings[prefix + name]
            rows.append({**_labels(name), "value": value})
            if _adds_up(name):
                totals[name] = totals.get(name, 0) + value
        each.append({"run": number, "end_time": result.ended_at, "statistics": rows})
    return {
        "command": "desflow run",
        **_provenance(str(file), str(file), runs[0].sim_id),
        "settings": dict(settings),
        "end_time": max(result.ended_at for result in runs),
        "statistics": [
            {**_labels(name), "value": value} for name, value in totals.items()
        ],
        "runs": each,
    }


def _adds_up(name: str) -> bool:
    """Whether the values that parts of a job have of a statistic add up to its value of
    the job: a count of what happened, or of what is still in the model."""
    if found.unit_of(name) != "count" or name.endswith(("_avg", "_max")):
        return False
    return name.split(".")[0] in ("tasks", "flows") or name == "in_system"


def _labels(name: str) -> Dict[str, str]:
    """A statistic's name with its unit and population, as the result files hold them."""
    return {
        "statistic": name,
        "unit": found.unit_of(name),
        "population": found.population_of(name),
    }


def write_run_summary(path: Union[str, Path], document: Mapping[str, Any]) -> None:
    """
    Writes a run summary so a reader never sees half a file.

    The document goes to a temporary file in the same folder, which then replaces
    `path` in one step. A missing folder is created.

    Args:
        path: Where the summary goes.
        document: The summary, from `run_summary`.

    Raises:
        OSError: If the folder cannot be created or the file cannot be written.
    """
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    # Named by the process, not made with tempfile.mkstemp, whose file is readable by
    # its owner alone and would keep that mode after the replace
    temporary = path.with_name(f".{path.name}.{os.getpid()}.tmp")
    try:
        # Opened with "x", so an entry already at the name, such as a link another
        # user made in a shared folder, fails the write instead of being written to
        with open(temporary, "x", encoding="utf-8") as handle:
            handle.write(json.dumps(dict(document), indent=2, default=str) + "\n")
        os.replace(temporary, path)
    except BaseException:
        temporary.unlink(missing_ok=True)
        raise


@dataclass(frozen=True)
class _Checked:
    """An experiment's settings once checked: what its runs and artifacts read.

    The record is frozen, but `run_experiment` gives each of its designs its runs.
    """

    settings: ExperimentSpec
    folder: Path
    model: Model
    parameters: Dict[str, Any]
    designs: List[found.Design]
    observed: List[Dict[str, Any]]
    search: Optional[SearchResult] = None
    precision: Optional[Dict[str, Any]] = None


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


def _keep_what_ended(
    checked: _Checked, tried: Sequence[Trial], output: Union[str, Path, None]
) -> None:
    """Writes the runs of the designs, or the trials of the search, that ended before
    the experiment did, and logs where they are."""
    trials = [trial for trial in tried if trial.values]
    if trials:
        path = _output_of(checked, output) / found.PARTIAL_TRIALS_FILE
        path.parent.mkdir(parents=True, exist_ok=True)
        rows = trial_rows(trials, checked.settings.measures)
        found.write_csv(path, rows, list(rows[0]))
        logger.warning(
            "The search stopped after %d trials. They are in %s", len(trials), path
        )
    ended = [design for design in checked.designs if design.runs]
    if ended:
        path = _keep_results(checked, ended, output)
        logger.warning(
            "The experiment stopped after %d of %d designs had runs. Their values are "
            "in %s",
            len(ended),
            len(checked.designs),
            path,
        )


def _precise(checked: _Checked, stats: str) -> _Checked:
    """Runs the designs of an experiment until their measures are as precise as asked."""
    settings = checked.settings
    assert settings.precision is not None
    ended = _run_precisely(
        checked.model,
        checked.designs,
        settings.precision.measures or settings.measures,
        relative=settings.precision.relative,
        n=settings.replications,
        most=settings.precision.max_replications,
        level=settings.level,
        workers=settings.workers,
        until=settings.until,
        warmup=settings.warmup,
        stats=stats,
        stop=settings.stop,
        drain=settings.drain,
    )
    return replace(checked, precision=ended)


def _searched(checked: _Checked, stats: str, tried: List[Trial]) -> _Checked:
    """Runs the search of an experiment; its designs are the settings run again, and the
    limits it keeps are the checks of the best of them. `tried` takes each trial."""
    settings, model = checked.settings, checked.model
    assert settings.search is not None
    observed = {row["measure"]: row["value"] for row in checked.observed}
    with _worker_pool(model, settings.workers) as pool:

        def run(overrides: Mapping[str, Any], seeds: Sequence[int]) -> List[RunResult]:
            # Refused here, a setting costs its place; in a worker it would end them all
            inspect_model(model, overrides)
            return run_replications(
                model,
                seeds,
                until=settings.until,
                warmup=settings.warmup,
                stats=stats,
                overrides=overrides,
                stop=settings.stop,
                drain=settings.drain,
                pool=pool,
            )

        search, designs = run_search(settings, observed, run, select_measures, tried)
    first = designs[0].name
    return replace(
        checked,
        settings=settings.model_copy(
            update={
                "checks": [
                    check.model_copy(update={"variant": first})
                    for check in settings.search.keep
                ],
                "observed": settings.observed
                and settings.observed.model_copy(update={"variant": first}),
            }
        ),
        designs=designs,
        search=search,
    )


def _check_control(
    model: Model, path: str, control: Range, written: Mapping[str, str]
) -> None:
    """Refuses a control, or the range of an input, that the model cannot take.

    Its ends are set on the model, and one value between them, which a path of whole
    numbers refuses.
    """
    if path in written:
        raise ValueError(
            f"{path} is also written by {written[path]}, which would undo the value; let "
            f"that write a variable, and name the variable here"
        )
    for value in (control.low, control.high):
        inspect_model(model, {path: plain(value)})
    step = control.step if isinstance(control, Control) else None
    between = plain(control.low + (step or (control.high - control.low) * 0.381966))
    try:
        inspect_model(model, {path: between})
    except ParamRejected as exc:
        if step is not None:
            raise
        advice = (
            "give the control a step"
            if isinstance(control, Control)
            else "sweep it instead"
        )
        raise ValueError(
            f"{path} does not take every number: {exc}; {advice}"
        ) from None


def _written_paths(model: Model) -> Dict[str, str]:
    """Each registry path that a scenario step or an incident sets, and which one does."""
    context = context_of(model)
    if context is None:
        return {}
    parts = parts_of(context)
    written = {
        step["path"]: "a scenario step"
        for step in parts.scenario_steps
        if step.get("path")
    }
    for name, incident in parts.incidents.items():
        if incident.factor is None:
            written.update(dict.fromkeys(incident.targets, f"incident '{name}'"))
    return written


def _warn_of_written(model: Model, paths: Iterable[str]) -> None:
    """Warns of each setting of a study that the model writes again during the run."""
    paths = list(dict.fromkeys(paths))
    written = _written_paths(model) if paths else {}
    for path in paths:
        if path not in written:
            continue
        advice = "let that write a variable, and set the variable here"
        if path.endswith(".current_cap"):
            advice = (
                f"to take units away, set {path.removesuffix('current_cap')}max_cap; "
                f"otherwise {advice}"
            )
        logger.warning(
            f"{path} is also written by {written[path]}, so the value set here holds "
            f"only until then: {advice}"
        )


def _checked_settings(spec: Union[str, Path, Mapping[str, Any], Any]) -> _Checked:
    """Reads an experiment's settings and checks them against its model and files,
    before any run."""
    source = None
    if isinstance(spec, (str, Path)):
        path = Path(spec)
        settings, source = load_experiment(path)
        folder = path.resolve().parent
    else:
        settings = (
            spec
            if isinstance(spec, ExperimentSpec)
            else ExperimentSpec.model_validate(spec)
        )
        folder = Path.cwd()

    def located(where: tuple, message: str) -> Exception:
        return source.error(where, message) if source else ValueError(message)

    model = settings.model
    if isinstance(model, str):
        model = str((folder / model).resolve())
        if not Path(model).is_file():
            raise located(
                ("model",),
                f"model {settings.model}: no such file; give a path from the "
                f"experiment file's folder",
            )
    if settings.observed is not None:
        observed_file = folder / settings.observed.file
        if not observed_file.is_file():
            raise located(
                ("observed", "file"),
                f"observed file {settings.observed.file}: no such file; give a path "
                f"from the experiment file's folder",
            )

    parameters = inspect_model(model, {})
    for name in settings.inputs:
        if name not in parameters or "dist" not in parameters[name]:
            raise located(
                ("inputs", name),
                f"inputs names {name}, which is not a distribution"
                + (
                    suggestion(name, [p for p, v in parameters.items() if "dist" in v])
                    or "; name a distribution's path, such as Shop.service.packing"
                ),
            )
    ranges: List[tuple] = [
        (("inputs_range", path), path, each)
        for path, each in settings.inputs_range.items()
    ]
    if settings.search is not None:
        ranges += [
            (("search", "controls", path), path, control)
            for path, control in settings.search.controls.items()
        ]
    written = _written_paths(model) if ranges else {}
    for where, path, each in ranges:
        try:
            _check_control(model, path, each, written)
        except ValueError as exc:
            raise located(where, str(exc)) from None
    all_designs = [] if settings.search is not None else found.designs(settings)
    for number, design in enumerate(all_designs):
        design.inputs = drawn_inputs(settings, number)
        try:
            inspect_model(model, design.overrides)
        except ValueError as exc:
            # The registry's refusal carries the path it refused; its text may quote
            # a nearby valid path as well
            bad = exc.path if isinstance(exc, ParamRejected) else None
            where = (
                ("sweep", bad)
                if bad in settings.sweep
                else ("variants", design.variant, bad or "")
            )
            raise located(where, f"{design.name}: {exc}") from None
    _warn_of_written(model, (path for each in all_designs for path in each.overrides))
    context = context_of(model)
    # `until` is a time on the clock, which starts here
    start = context.initial_time if context is not None else 0.0
    if settings.warmup is None:
        # The model's own warm-up, so the measured horizon is stated correctly
        own = context.warmup if context is not None else None
        if own is not None and start + own >= settings.until:
            raise located(
                ("until",),
                f"until ({settings.until:g} s) must be after the model's own warm-up "
                f"({start + own:g} s); the measured window is until minus the warm-up",
            )
        settings = settings.model_copy(update={"warmup": own})
    elif start + settings.warmup >= settings.until:
        raise located(
            ("warmup",),
            f"the warm-up ends at {start + settings.warmup:g} s, because the clock "
            f"starts at {start:g} s, and that must be before until "
            f"({settings.until:g} s)",
        )
    observed = found.read_observed(settings, folder, start)
    if settings.search is not None and settings.search.match is not None:
        values = {row["measure"]: row["value"] for row in observed}
        for name in settings.search.match:
            rows = [row for row in observed if row["measure"] == name]
            if len(rows) != 1:
                raise located(
                    ("search", "match", name),
                    f"match needs one observed value of {name}, and the observed file "
                    f"has {len(rows)}",
                )
            if values[name] == 0:
                raise located(
                    ("search", "match", name),
                    f"{name} was observed as 0, so no relative difference from it exists; "
                    f"match another measure, or limit this one under keep",
                )
    return _Checked(
        settings=settings,
        folder=folder,
        model=model,
        parameters=parameters,
        designs=all_designs,
        observed=observed,
    )


def _output_of(checked: _Checked, output: Union[str, Path, None]) -> Path:
    """The folder of an experiment's artifacts."""
    settings = checked.settings
    if output is None:
        output = checked.folder / (settings.output or f"results/{settings.experiment}")
    return Path(output)


def _keep_results(
    checked: _Checked,
    all_designs: Sequence[found.Design],
    output: Union[str, Path, None],
) -> Path:
    """Writes the values the runs gave, for an experiment that ends with an error, and
    gives the path. It is not `results.csv`, which belongs to the report of a complete
    experiment."""
    settings = checked.settings
    counts = found.count_names([run for each in all_designs for run in each.runs])
    rows = found.result_rows(
        all_designs,
        settings.measures,
        [name for name in counts if name not in settings.measures],
        partial=True,
    )
    path = _output_of(checked, output) / found.PARTIAL_RESULTS_FILE
    path.parent.mkdir(parents=True, exist_ok=True)
    found.write_csv(path, rows, found.columns(list(settings.sweep), found.RESULTS_FILE))
    return path


def _write_artifacts(
    checked: _Checked, output: Union[str, Path, None]
) -> found.ExperimentResult:
    """Summarises the runs of every design, writes the experiment's artifacts and
    gives its `ExperimentResult`."""
    settings, model, all_designs = checked.settings, checked.model, checked.designs
    runs = [run for design in all_designs for run in design.runs]
    select_measures(runs, settings.measures)
    # A count that is also a measure is summarised once, as a measure
    counts = [c for c in found.count_names(runs) if c not in settings.measures]
    output = _output_of(checked, output)
    try:
        rows = found.result_rows(all_designs, settings.measures, counts)
    except ValueError as exc:
        # The runs can have taken hours, so what they gave is kept
        path = _keep_results(checked, all_designs, output)
        raise ValueError(f"{exc}. The values of the runs are in {path}") from None
    summary = found.summary_rows(
        all_designs, rows, [*settings.measures, *counts], settings.level
    )
    comparisons = found.comparison_rows(settings, all_designs, rows)
    checks = found.check_rows(settings, summary)
    observed_rows = found.observed_rows(settings, checked.observed, summary)
    effects = effect_rows(settings, all_designs, rows)
    uncertainty = uncertainty_rows(settings, all_designs, rows)

    output.mkdir(parents=True, exist_ok=True)
    found.write_json(
        output / found.EXPERIMENT_FILE,
        _evidence(settings, model, runs[0].sim_id, checked.parameters, all_designs)
        | {"counts": counts, "observed": observed_rows}
        | ({"precision": checked.precision} if checked.precision else {})
        | ({"search": checked.search.summary} if checked.search else {}),
    )
    sweep = list(settings.sweep)
    for name, data in (
        (found.RESULTS_FILE, rows),
        (found.SUMMARY_FILE, summary),
        (found.COMPARISONS_FILE, comparisons),
        (found.CHECKS_FILE, checks),
    ):
        found.write_csv(output / name, data, found.columns(sweep, name))
    # A folder keeps no file of an earlier experiment that this one does not write
    for name, data, wanted in (
        (found.EFFECTS_FILE, effects, has_effects(settings)),
        (found.UNCERTAINTY_FILE, uncertainty, bool(settings.inputs_range)),
    ):
        (output / name).unlink(missing_ok=True)
        if wanted:
            found.write_csv(output / name, data, found.columns(sweep, name))
    _write_search(output, checked.search)
    for name in (found.PARTIAL_RESULTS_FILE, found.PARTIAL_TRIALS_FILE):
        (output / name).unlink(missing_ok=True)
    report = build_report(output)
    (output / found.REPORT_FILE).write_text(report, encoding="utf-8")

    return found.ExperimentResult(
        spec=settings,
        output=output,
        designs=all_designs,
        results=rows,
        summary=summary,
        comparisons=comparisons,
        checks=checks,
        observed=observed_rows,
        report=report,
        search=checked.search,
        effects=effects,
        uncertainty=uncertainty,
        precision=checked.precision,
    )


def _write_search(output: Path, search: Optional[SearchResult]) -> None:
    """Writes `trials.csv`, and `best.yaml` when the search has an answer."""
    for name in (found.TRIALS_FILE, found.BEST_FILE):
        (output / name).unlink(missing_ok=True)
    if search is None:
        return
    found.write_csv(output / found.TRIALS_FILE, search.trials, list(search.trials[0]))
    if search.best is not None:
        text = yaml.safe_dump(search.best, sort_keys=False)
        (output / found.BEST_FILE).write_text(text, encoding="utf-8")


def _evidence(
    settings: Any,
    model: Model,
    sim_id: str,
    parameters: Dict[str, Any],
    all_designs: Sequence[Any],
) -> Dict[str, Any]:
    """The settings and evidence `experiment.json` holds, apart from the results."""
    context = context_of(model)
    start = context.initial_time if context is not None else 0.0
    return {
        "experiment": settings.experiment,
        "question": settings.question,
        "assumptions": settings.assumptions,
        "inputs": settings.inputs,
        "limits": settings.limits,
        **_provenance(model, str(settings.model), sim_id),
        "settings": {
            "until": settings.until,
            "stop": settings.stop
            if not callable(settings.stop)
            else describe(settings.stop),
            "drain": settings.drain,
            "warmup": settings.warmup,
            **({"initial_time": start} if start else {}),
            "replications": settings.replications,
            "seed": settings.seed,
            "level": settings.level,
            "pairing": settings.pairing,
            "measures": settings.measures,
            "workers": settings.workers,
        },
        "variants": settings.variants,
        "sweep": settings.sweep,
        "compare": [entry.model_dump() for entry in settings.compare],
        "checks": [check.model_dump() for check in settings.checks],
        **(
            {
                "inputs_range": {
                    k: v.model_dump() for k, v in settings.inputs_range.items()
                }
            }
            if settings.inputs_range
            else {}
        ),
        "parameters": parameters,
        "designs": [
            {
                "name": d.name,
                "variant": d.variant,
                "point": d.point,
                "overrides": d.overrides,
                "seeds": d.seeds,
                **({"inputs": d.inputs} if d.inputs else {}),
                "streams": [run.streams for run in d.runs],
            }
            for d in all_designs
        ],
    }


def _form_of(path: str) -> str:
    """The form a model file is written in, as `experiment.json` names it."""
    if not is_builder_file(path):
        return "yaml"
    context = context_of(path)
    assert context is not None  # a path always gives one
    forget_module(context)
    return "builder" if parts_of(context).low_level is None else "low-level"


def _provenance(model: Model, source: str, sim_id: str) -> Dict[str, Any]:
    """The `model` and `versions` blocks of `experiment.json` and of a run summary.

    `model` holds the model's form, its source, the SHA-256 of the file that builds it
    and its sim id; `versions` the versions of desflow, SimPy, NumPy and Python. The
    source of a model file is `source`, the path as the user gave it.
    """
    from importlib.metadata import version

    import desflow

    source_file: Optional[Path]
    if isinstance(model, str):
        form, source_file = _form_of(model), Path(model)
    else:
        form = "low-level" if isinstance(model, LowLevelModel) else "builder"
        source = describe(model)
        target = model.function if isinstance(model, LowLevelModel) else model
        try:
            name = inspect.getsourcefile(target) if callable(target) else None
        except TypeError:
            # A `functools.partial` or an object with `__call__` has no source file
            name = None
        source_file = Path(name) if name else None
    digest = (
        hashlib.sha256(source_file.read_bytes()).hexdigest()
        if source_file is not None and source_file.is_file()
        else None
    )
    return {
        "model": {"form": form, "source": source, "sha256": digest, "sim_id": sim_id},
        "versions": {
            "desflow": desflow.__version__,
            "simpy": version("simpy"),
            "numpy": version("numpy"),
            "python": platform.python_version(),
        },
    }
