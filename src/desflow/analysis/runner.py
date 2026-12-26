"""Replications and experiments: one model run with many seeds, and summarised.

`replicate` runs a model N times with seeds spawned from one seed, each unpaced with
no ingress and no egress, and reads the built-in statistics at the end of each run.
It returns every value with its seed, and the mean and Student t half-width of each
measure. `run_experiment` runs each design of an experiment the same way, then
compares and checks them and writes the experiment's artifacts.
"""

import hashlib
import inspect
import json
import logging
import os
import platform
import re
import secrets
from concurrent.futures import FIRST_EXCEPTION, ProcessPoolExecutor, wait
from dataclasses import dataclass, field
from pathlib import Path
from typing import (
    Any,
    Dict,
    Iterable,
    List,
    Mapping,
    Optional,
    Sequence,
    Union,
)

from desflow.config import STATS_LEVELS
from desflow.analysis.intervals import interval
from desflow.analysis import results as found
from desflow.analysis.models import (
    LowLevelModel,
    Model,
    RunResult,
    check_importable,
    context_of,
    default_until,
    describe,
    inspect_model,
    python_file_refusal,
    run_once,
    seconds,
    spawn_seeds,
    values_of,
)
from desflow.analysis.report import build_report
from desflow.analysis.spec import ExperimentSpec, load_experiment
from desflow.builder.context import parts_of, warn_of_streams
from desflow.core.registry import ParamRejected
from desflow.core.replay import read_records, reads_once, share_reads
from desflow.core.statistics import published_value
from desflow.utils import checked_whole, suggestion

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
    """

    sim_id: str
    seeds: List[int]
    measures: List[str]
    values: Dict[str, List[float]]
    level: float = 0.95
    streams: List[List[str]] = field(default_factory=list)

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
        """The summary as a table: each measure's n, mean and half-width."""
        rows = self.summary
        width = max([len("measure"), *(len(row["measure"]) for row in rows)])
        heading = f"half-width ({self.level * 100:g}%)"
        lines = [f"{'measure':<{width}}  {'n':>4}  {'mean':>12}  {heading:>18}"]
        for row in rows:
            lines.append(
                f"{row['measure']:<{width}}  {row['n']:>4}  {row['mean']:>12.4g}  "
                f"{row['half_width']:>18.4g}"
            )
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
) -> Replications:
    """
    Runs a model `n` times with spawned seeds and summarises its statistics.

    Each replication runs unpaced, with no ingress and no egress, and reads the
    built-in statistics at its end. When the model has sinks (a blueprint's
    `egress`, or a builder's `add_egress`), they receive the summary as telemetry
    once, at the end: each replication's value and the mean, half-width and count of
    each measure.

    Args:
        model: A YAML blueprint path, a builder factory (a function with no
            arguments returning a new `SimulationContext`), or a `LowLevelModel`.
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
            `SimulationContext.run`: `{"signal": name}`, a signal's name or
            `{"condition": "..."}`; for a `LowLevelModel`, a function of the
            environment returning the event that ends the run. None keeps a
            blueprint's `run.stop`.
        drain: At `until`, stop the arrivals and run each replication on until no
            entity is left: True, or `{"limit": duration}`. None keeps a
            blueprint's `run.drain`. A `LowLevelModel` is drained when its function
            returns the processes that start its arrivals.

    Returns:
        Replications: Every value with its seed, and the summary.

    Raises:
        ValueError: If `n` is below 2, `until` is missing, the level is not between
            0 and 1, `measures` is an empty list, a measure is not a statistic of the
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
    names = select_measures(results, measures)
    replications = Replications(
        sim_id=results[0].sim_id,
        seeds=seeds,
        measures=names,
        values={m: values_of(results, m) for m in names},
        level=level,
        streams=[r.streams for r in results],
    )
    _publish(model, replications, until)
    return replications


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


@reads_once()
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
) -> List[RunResult]:
    """
    Runs a model once per seed and returns what each run measured, in seed order.

    Args:
        model: A YAML path, a builder factory or a `LowLevelModel`.
        seeds: One seed per run.
        until: Where each run's arrivals stop, and the run too unless `stop` or
            `drain` ends it otherwise; None uses a blueprint's `run.until`.
        warmup: The end of each run's warm-up; None keeps the model's own.
        stats: The lowest statistics level each run keeps.
        workers: Runs at once, each in its own process.
        overrides: Registry paths and the values they take in every run.
        stop: As for `replicate`.
        drain: As for `replicate`.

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
        overrides=dict(overrides or {}),
        stop=stop,
        drain=drain,
    )
    if workers > 1 and len(seeds) > 1:
        check_importable(model)
        with reads_once() as read:
            _prepare_workers(model)
        # Only a model that reads a query or object storage has rows to share
        shared: Dict[str, Any] = (
            dict(initializer=share_reads, initargs=(read,)) if read else {}
        )
        pool = ProcessPoolExecutor(max_workers=workers, **shared)
        try:
            futures = [
                pool.submit(run_once, model, seed=s, **options)  # type: ignore[arg-type]
                for s in seeds
            ]
            wait(futures, return_when=FIRST_EXCEPTION)
            for future in futures:
                if (
                    future.done()
                    and not future.cancelled()
                    and (future.exception() is not None)
                ):
                    future.result()
            results = [future.result() for future in futures]
        except BaseException:
            # The first failure is raised now. Cancelling drops only the runs that
            # were not sent to a worker, so the workers are ended too: each would
            # start the run it was sent, and the process cannot exit until it ends.
            # They are killed, not terminated: a worker forked while `desflow run`
            # handles SIGTERM as Ctrl+C inherits that handler, and would stop only
            # its current run.
            workers_running = list((getattr(pool, "_processes", None) or {}).values())
            pool.shutdown(wait=False, cancel_futures=True)
            for process in workers_running:
                process.kill()
            raise
        pool.shutdown()
        return results
    return [run_once(model, seed=s, **options) for s in seeds]  # type: ignore[arg-type]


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
        measures: The requested names, or None for every statistic the runs
            published, in the order of the first run.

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
        return list(published)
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
    to one design.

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
    return head | {"seeds": result.seeds, "summary": summary, "results": results}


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


@reads_once()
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
    `comparisons.csv`, `checks.csv` and `report.md`.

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
    for design in all_designs:
        design.runs = run_replications(
            model,
            design.seeds,
            until=settings.until,
            warmup=settings.warmup,
            stats=stats,
            workers=settings.workers,
            overrides=design.overrides,
            stop=settings.stop,
            drain=settings.drain,
        )
    result = _write_artifacts(checked, output)
    if result.failed and raise_on_failure:
        raise found.CheckFailed(result)
    return result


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
        refusal = python_file_refusal(settings.model)
        if refusal:
            raise located(("model",), refusal)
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
    all_designs = found.designs(settings)
    for design in all_designs:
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
    if settings.warmup is None:
        # The model's own warm-up, so the measured horizon is stated correctly
        context = context_of(model)
        own = context.warmup if context is not None else None
        if own is not None and own >= settings.until:
            raise located(
                ("until",),
                f"until ({settings.until:g} s) must be after the model's own warm-up "
                f"({own:g} s); the measured window is until minus the warm-up",
            )
        settings = settings.model_copy(update={"warmup": own})
    observed = found.read_observed(settings, folder)
    return _Checked(
        settings=settings,
        folder=folder,
        model=model,
        parameters=parameters,
        designs=all_designs,
        observed=observed,
    )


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
    rows = found.result_rows(all_designs, settings.measures, counts)
    summary = found.summary_rows(
        all_designs, rows, [*settings.measures, *counts], settings.level
    )
    comparisons = found.comparison_rows(settings, all_designs, rows)
    checks = found.check_rows(settings, summary)
    observed_rows = found.observed_rows(settings, checked.observed, summary)

    if output is None:
        output = checked.folder / (settings.output or f"results/{settings.experiment}")
    output = Path(output)
    output.mkdir(parents=True, exist_ok=True)
    found.write_json(
        output / found.EXPERIMENT_FILE,
        _evidence(settings, model, runs[0].sim_id, checked.parameters, all_designs)
        | {"counts": counts, "observed": observed_rows},
    )
    sweep = list(settings.sweep)
    for name, data in (
        (found.RESULTS_FILE, rows),
        (found.SUMMARY_FILE, summary),
        (found.COMPARISONS_FILE, comparisons),
        (found.CHECKS_FILE, checks),
    ):
        found.write_csv(output / name, data, found.columns(sweep, name))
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
    )


def _evidence(
    settings: Any,
    model: Model,
    sim_id: str,
    parameters: Dict[str, Any],
    all_designs: Sequence[Any],
) -> Dict[str, Any]:
    """The settings and evidence `experiment.json` holds, apart from the results."""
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
        "parameters": parameters,
        "designs": [
            {
                "name": d.name,
                "variant": d.variant,
                "point": d.point,
                "overrides": d.overrides,
                "seeds": d.seeds,
                "streams": [run.streams for run in d.runs],
            }
            for d in all_designs
        ],
    }


def _provenance(model: Model, source: str, sim_id: str) -> Dict[str, Any]:
    """The `model` and `versions` blocks of `experiment.json` and of a run summary.

    `model` holds the model's form, its source, the SHA-256 of the file that builds it
    and its sim id; `versions` the versions of desflow, SimPy, NumPy and Python. A YAML
    model's source is `source`, the path as the user gave it.
    """
    from importlib.metadata import version

    import desflow

    source_file: Optional[Path]
    if isinstance(model, str):
        form, source_file = "yaml", Path(model)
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
