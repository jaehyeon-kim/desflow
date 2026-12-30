"""An experiment's designs, results, comparisons, checks and artifacts.

A design is one variant at one point of the sweep. Each design runs the experiment's
replications; this module turns those runs into rows (one per run and statistic,
one per design and statistic, one per comparison and one per check), reads the
observed values an experiment compares with, and writes and reads the artifact files a
report is built from.
"""

import csv
import itertools
import json
import math
import re
from dataclasses import dataclass, field
from pathlib import Path
from typing import TYPE_CHECKING, Any, Dict, List, Optional, Sequence, Set, Tuple

import numpy as np

from desflow.analysis.intervals import interval
from desflow.analysis.models import RunResult, spawn_seeds, values_of
from desflow.core.statistics import LEFT_OUT_AT_ZERO, published_value
from desflow.analysis.spec import ExperimentSpec
from desflow.utils import time_to_seconds

if TYPE_CHECKING:
    from desflow.analysis.search import SearchResult

EXPERIMENT_FILE = "experiment.json"
TRIALS_FILE = "trials.csv"
# What an experiment that ended with an error had
PARTIAL_RESULTS_FILE = "results.partial.csv"
PARTIAL_TRIALS_FILE = "trials.partial.csv"
BEST_FILE = "best.yaml"
RESULTS_FILE = "results.csv"
SUMMARY_FILE = "summary.csv"
COMPARISONS_FILE = "comparisons.csv"
CHECKS_FILE = "checks.csv"
EFFECTS_FILE = "effects.csv"
UNCERTAINTY_FILE = "uncertainty.csv"
REPORT_FILE = "report.md"

# The unit and the population of each statistic, read from its name. A wait is
# measured on the instances that started work, a service on those that finished; a
# time average over the horizon; a count over the horizon; any other reading at the
# end of the run.
_DURATION = re.compile(r"\.(wait|service)_(mean|max|p\d+)$")
_AVERAGE = re.compile(r"_avg$")
_PERCENT = re.compile(r"\.utilization(_avg)?$")
# The seconds a resource was down, summed over the measured horizon
_DOWNTIME = re.compile(r"^resources\..*\.downtime$")
_AMOUNT = re.compile(r"^containers\..*\.(capacity|level|level_avg)$")
_UNITS = {
    "s": "s",
    "sec": "s",
    "second": "s",
    "seconds": "s",
    "%": "percent",
    "percent": "percent",
    "count": "count",
    "counts": "count",
    "amount": "amount",
}


def is_duration(measure: str) -> bool:
    """Returns whether a statistic has no value in a run where nothing started, such as a
    mean wait.

    Args:
        measure: The statistic's name without the sim id.

    Returns:
        bool: True for the waits and the services of a task.
    """
    return _DURATION.search(measure) is not None


def unit_of(measure: str) -> str:
    """Returns the unit of a statistic: `s`, `percent`, `amount` or `count`.

    Args:
        measure: The statistic's name without the sim id, such as
            `tasks.pack.wait_mean`.

    Returns:
        str: The unit.
    """
    if _DURATION.search(measure) or _DOWNTIME.search(measure):
        return "s"
    if _PERCENT.search(measure):
        return "percent"
    if _AMOUNT.search(measure):
        return "amount"
    return "count"


def population_of(measure: str) -> str:
    """Returns what a statistic is measured on.

    A wait is measured on `started instances`, because it is recorded when an
    instance starts work, and a service on `finished instances`, because it is
    recorded when the instance finishes. The others are a `time average`, a `sum over
    the horizon` (a resource's downtime), a `count over the horizon`, or `end of run`,
    which includes `in_system` and `in_progress`, the entities and instances still in
    the model when the run ends.

    Args:
        measure: The statistic's name without the sim id, such as
            `tasks.pack.wait_mean`.

    Returns:
        str: The population.
    """
    if _DURATION.search(measure):
        # The statistic is the last part, so a task whose name holds `.wait_` reads
        # as any other
        return (
            "started instances"
            if measure.rpartition(".")[2].startswith("wait_")
            else "finished instances"
        )
    if _AVERAGE.search(measure):
        return "time average"
    if _DOWNTIME.search(measure):
        return "sum over the horizon"
    # Entities and instances still in the model are read when the run ends
    if measure.endswith((".in_system", ".in_progress")):
        return "end of run"
    if measure.split(".")[0] in ("tasks", "flows"):
        return "count over the horizon"
    return "end of run"


@dataclass
class Design:
    """
    One variant at one point of the sweep, with the seeds its replications use.

    Attributes:
        name (str): The variant's name, followed by the swept values, such as
            `three Shop.arrival.orders.rate=0.5`.
        variant (str): The variant's name.
        point (Dict[str, Any]): The swept path and value, by path; empty without a
            sweep.
        overrides (Dict[str, Any]): Every registry path the design sets.
        seeds (List[int]): The seed of each replication.
        runs (List[RunResult]): What each replication measured.
        inputs (List[Dict[str, float]]): The uncertain inputs each replication drew;
            empty without `inputs_range`.
    """

    name: str
    variant: str
    point: Dict[str, Any]
    overrides: Dict[str, Any]
    seeds: List[int]
    runs: List[RunResult] = field(default_factory=list, repr=False)
    inputs: List[Dict[str, float]] = field(default_factory=list, repr=False)


def designs(spec: ExperimentSpec) -> List[Design]:
    """Returns every design of an experiment: each variant at each point of the sweep.

    With common pairing every design uses the same seeds, spawned from the experiment's
    seed; with independent pairing each design's seeds are spawned from a seed of
    its own.

    Args:
        spec: The experiment's settings.

    Returns:
        List[Design]: The designs, variants in order and the sweep's points within
            each.
    """
    paths = list(spec.sweep)
    points = [
        dict(zip(paths, values))
        for values in itertools.product(*(spec.sweep[p] for p in paths))
    ]
    found = []
    for variant, settings in spec.variants.items():
        for point in points:
            name = " ".join(
                [variant, *(f"{path}={value}" for path, value in point.items())]
            )
            found.append(Design(name, variant, point, {**settings, **point}, []))
    # A longer list of seeds starts with the shorter one, so a precision only adds runs
    count = spec.precision.max_replications if spec.precision else spec.replications
    if spec.pairing == "common":
        seeds = spawn_seeds(spec.seed, count)
        for design in found:
            design.seeds = list(seeds)
    else:
        children = np.random.SeedSequence(spec.seed).spawn(len(found))
        for design, child in zip(found, children):
            design.seeds = [
                int(grandchild.generate_state(1)[0])
                for grandchild in child.spawn(count)
            ]
    return found


def count_names(runs: Sequence[RunResult]) -> List[str]:
    """Returns every count the runs published: the task and flow statistics of
    `LEFT_OUT_AT_ZERO`.

    Args:
        runs: The runs of every design.

    Returns:
        List[str]: The statistics' names without the sim id, in the order first seen.
    """
    names: Dict[str, None] = {}
    for run in runs:
        prefix = f"{run.sim_id}.stats."
        for name, value in run.readings.items():
            short = name.removeprefix(prefix)
            parts = short.split(".")
            if parts[-1] in LEFT_OUT_AT_ZERO.get(parts[0], ()):
                names.setdefault(short, None)
    return list(names)


def _count(run: RunResult, name: str, seen: Set[str]) -> int:
    """A count of `count_names` in one run; one the run left out while it was 0 is
    0, because `seen`, the names every run published, names its task or flow."""
    return int(
        published_value(
            run.readings,
            f"{run.sim_id}.stats.{name}",
            seen,
            prefix=f"{run.sim_id}.stats.",
        )
    )


def result_rows(
    all_designs: Sequence[Design],
    measures: Sequence[str],
    counts: Sequence[str],
    partial: bool = False,
) -> List[Dict[str, Any]]:
    """Returns one row per design, replication and statistic, measures then counts.

    Args:
        all_designs: The designs, with their runs.
        measures: The experiment's measures.
        counts: The counts to add, from `count_names`.
        partial: True to leave out a value that a run does not have, in place of an
            error.

    Returns:
        List[Dict[str, Any]]: The rows of `results.csv`.

    Raises:
        ValueError: If a measure has no value in one of the runs.
    """
    rows = []
    seen = {name for design in all_designs for r in design.runs for name in r.readings}
    for design in all_designs:
        values: Dict[str, List[Any]] = {}
        for m in measures:
            if not partial:
                values[m] = values_of(design.runs, m, seen)
                continue
            values[m] = []
            for run in design.runs:
                try:
                    values[m] += values_of([run], m, seen)
                except ValueError:
                    values[m].append(None)
        values.update({c: [_count(r, c, seen) for r in design.runs] for c in counts})
        for name, series in values.items():
            for i, (seed, value) in enumerate(zip(design.seeds, series), start=1):
                if value is None:
                    continue
                rows.append(
                    {
                        "design": design.name,
                        "variant": design.variant,
                        **design.point,
                        "replication": i,
                        "seed": seed,
                        "statistic": name,
                        "kind": "measure" if name in measures else "count",
                        "unit": unit_of(name),
                        "population": population_of(name),
                        "value": value,
                    }
                )
    return rows


def series_of(rows: Sequence[Dict[str, Any]]) -> Dict[Tuple[str, str], List[float]]:
    """Returns the values of each statistic of each design, read from the rows once.

    Args:
        rows: The rows from `result_rows`.

    Returns:
        Dict[Tuple[str, str], List[float]]: For a design's name and a statistic's name,
            the values in the order of the replications.
    """
    found: Dict[Tuple[str, str], List[float]] = {}
    for row in rows:
        key = (row["design"], row["statistic"])
        found.setdefault(key, []).append(float(row["value"]))
    return found


def summary_rows(
    all_designs: Sequence[Design],
    rows: Sequence[Dict[str, Any]],
    names: Sequence[str],
    level: float,
) -> List[Dict[str, Any]]:
    """Returns one row per design and statistic: n, mean, half-width and bounds.

    Args:
        all_designs: The designs.
        rows: The rows from `result_rows`.
        names: The statistics to summarise.
        level: The confidence level of the intervals, between 0 and 1.

    Returns:
        List[Dict[str, Any]]: The rows of `summary.csv`.
    """
    found = []
    values = series_of(rows)
    for design in all_designs:
        for name in names:
            result = interval(values[design.name, name], level)
            found.append(
                {
                    "design": design.name,
                    "variant": design.variant,
                    **design.point,
                    "statistic": name,
                    "unit": unit_of(name),
                    "population": population_of(name),
                    "n": result.n,
                    "mean": result.mean,
                    "half_width": result.half_width,
                    "low": result.low,
                    "high": result.high,
                    "level": level,
                }
            )
    return found


def comparison_rows(
    spec: ExperimentSpec,
    all_designs: Sequence[Design],
    rows: Sequence[Dict[str, Any]],
) -> List[Dict[str, Any]]:
    """Returns one row per compared pair, sweep point and measure.

    The difference is the variant's value minus the baseline's, seed by seed, and
    its interval is a Student t interval on those differences. The random streams
    each side drew from are listed, so a reader sees whether the two used the same
    ones.

    Args:
        spec: The experiment's settings, with its `compare` pairs.
        all_designs: The designs, with their runs.
        rows: The rows from `result_rows`.

    Returns:
        List[Dict[str, Any]]: The rows of `comparisons.csv`.
    """
    found = []
    values = series_of(rows)
    by_key = {(d.variant, tuple(d.point.items())): d for d in all_designs}
    for entry in spec.compare:
        for (variant, point), design in by_key.items():
            if variant != entry.variant:
                continue
            baseline = by_key[(entry.baseline, point)]
            ours = set(itertools.chain.from_iterable(r.streams for r in design.runs))
            theirs = set(
                itertools.chain.from_iterable(r.streams for r in baseline.runs)
            )
            for measure in spec.measures:
                before = values[baseline.name, measure]
                after = values[design.name, measure]
                result = interval([a - b for a, b in zip(after, before)], spec.level)
                found.append(
                    {
                        "baseline": baseline.name,
                        "variant": design.name,
                        **dict(point),
                        "measure": measure,
                        "n": result.n,
                        "baseline_mean": sum(before) / len(before),
                        "variant_mean": sum(after) / len(after),
                        "difference": result.mean,
                        "half_width": result.half_width,
                        "low": result.low,
                        "high": result.high,
                        "level": spec.level,
                        "streams_both": ";".join(sorted(ours & theirs)),
                        "streams_baseline_only": ";".join(sorted(theirs - ours)),
                        "streams_variant_only": ";".join(sorted(ours - theirs)),
                    }
                )
    return found


def check_rows(
    spec: ExperimentSpec, summary: Sequence[Dict[str, Any]]
) -> List[Dict[str, Any]]:
    """Returns one row per check, design and bound.

    `on: interval` compares the far end of the interval with the bound: the upper
    end with `max`, the lower end with `min`. `on: mean` compares the mean.

    Args:
        spec: The experiment's settings, with its checks.
        summary: The rows from `summary_rows`.

    Returns:
        List[Dict[str, Any]]: The rows of `checks.csv`, each with `passed`.
    """
    found = []
    for check in spec.checks:
        for row in summary:
            if row["statistic"] != check.measure:
                continue
            if check.variant is not None and row["variant"] != check.variant:
                continue
            for bound, limit in (("max", check.max), ("min", check.min)):
                if limit is None:
                    continue
                if check.on == "mean":
                    value = row["mean"]
                else:
                    value = row["high"] if bound == "max" else row["low"]
                passed = value <= limit if bound == "max" else value >= limit
                found.append(
                    {
                        "design": row["design"],
                        "variant": row["variant"],
                        **{k: row[k] for k in spec.sweep},
                        "measure": check.measure,
                        "on": check.on,
                        "bound": bound,
                        "limit": limit,
                        "value": value,
                        "passed": passed,
                    }
                )
    return found


def read_observed(
    spec: ExperimentSpec, folder: Path, start: float = 0.0
) -> List[Dict[str, Any]]:
    """Reads the observed CSV and checks each row against the measure it names.

    Args:
        spec: The experiment's settings, which name the file.
        folder: The folder a relative path is read from.
        start: Where the model's clock starts, in seconds.

    Returns:
        List[Dict[str, Any]]: The observed rows, checked.

    Raises:
        ValueError: If a column is missing, the file has no rows, a measure is not one of the experiment's,
            a row has more or fewer cells than the header, a value is not a finite
            number, a horizon is not a number or a duration, or a row's unit,
            population or horizon differs from the simulated measure's.
    """
    if spec.observed is None:
        return []
    path = folder / spec.observed.file
    # utf-8-sig skips the byte order mark that Excel's "CSV UTF-8" writes
    with path.open(newline="", encoding="utf-8-sig") as handle:
        reader = csv.DictReader(handle)
        rows = list(reader)
    needed = ("measure", "value", "unit", "population", "horizon")
    if any(column not in (reader.fieldnames or []) for column in needed):
        raise ValueError(
            f"{path} needs the columns {', '.join(needed)}; add the missing ones"
        )
    if not rows:
        raise ValueError(
            f"{path} has no rows; add the observed values, or remove observed"
        )
    horizon = spec.until - start - (spec.warmup or 0.0)
    begins = f" minus the clock's start at {start:g} s" if start else ""
    found = []
    for number, row in enumerate(rows, start=2):
        where = f"{path}:{number}"
        if None in row or any(cell is None for cell in row.values()):
            raise ValueError(
                f"{where}: the row has more or fewer cells than the header has columns"
            )
        measure = row["measure"].strip()
        if measure not in spec.measures:
            raise ValueError(
                f"{where}: {measure} is not one of the experiment's measures; add "
                f"it to measures, or remove the row"
            )
        unit = _UNITS.get(row["unit"].strip().lower())
        if unit != unit_of(measure):
            raise ValueError(
                f"{where}: {measure} is in {unit_of(measure)}, not {row['unit']!r}; "
                f"convert the observed value"
            )
        population = row["population"].strip()
        if population != population_of(measure):
            raise ValueError(
                f"{where}: {measure} is measured on {population_of(measure)!r}, not "
                f"{population!r}; give the observed value for "
                f"{population_of(measure)!r}"
            )
        text = row["horizon"].strip()
        seconds = _horizon_seconds(text, where)
        if not math.isclose(seconds, horizon):
            raise ValueError(
                f"{where}: the observed horizon is {seconds:g} s, but the experiment "
                f"measures {horizon:g} s (until minus warmup{begins}, for a run that ends at "
                f"until); give the observed horizon of the same period"
            )
        found.append(
            {
                "measure": measure,
                "value": _observed_value(row["value"], where),
                "unit": unit,
                "population": population,
                "horizon": horizon,
            }
        )
    return found


def _observed_value(text: str, where: str) -> float:
    """An observed value as a finite number; the refusal names the file and row."""
    try:
        value = float(text)
    except ValueError:
        value = math.nan
    if not math.isfinite(value):
        raise ValueError(f"{where}: the observed value {text!r} is not a finite number")
    return value


def _horizon_seconds(text: str, where: str) -> float:
    """A horizon written as a number of seconds, such as `600` or `6e2`, or as a
    duration in any case, such as `10 min`; the refusal names the file and row."""
    try:
        return float(text)
    except ValueError:
        pass
    try:
        return time_to_seconds(text.lower())
    except ValueError:
        raise ValueError(
            f"{where}: the observed horizon {text!r} is not a number of seconds or "
            f"a duration such as 10 min"
        ) from None


def observed_rows(
    spec: ExperimentSpec, observed: Sequence[Dict[str, Any]], summary: Sequence[Dict]
) -> List[Dict[str, Any]]:
    """Returns each observed value beside the observed variant's simulated interval.

    Args:
        spec: The experiment's settings.
        observed: The rows from `read_observed`.
        summary: The rows from `summary_rows`.

    Returns:
        List[Dict[str, Any]]: One row per observed value, with the simulated mean
            and interval and whether the value is inside it.
    """
    if spec.observed is None:
        return []
    variant = spec.observed.variant or next(iter(spec.variants))
    found = []
    for item in observed:
        for row in summary:
            if row["variant"] != variant or row["statistic"] != item["measure"]:
                continue
            found.append(
                {
                    **item,
                    "design": row["design"],
                    "mean": row["mean"],
                    "half_width": row["half_width"],
                    "low": row["low"],
                    "high": row["high"],
                    "inside": row["low"] <= item["value"] <= row["high"],
                }
            )
    return found


def write_csv(path: Path, rows: Sequence[Dict[str, Any]], columns: Sequence[str]):
    """Writes rows with these columns, in this order.

    Args:
        path: The file.
        rows: The rows.
        columns: The columns, in order.
    """
    with path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=list(columns))
        writer.writeheader()
        for row in rows:
            writer.writerow({c: row.get(c, "") for c in columns})


def read_csv(path: Path) -> List[Dict[str, str]]:
    """Reads a CSV the experiment wrote; a missing file has no rows.

    Args:
        path: The file.

    Returns:
        List[Dict[str, str]]: The rows, values as text.
    """
    if not path.exists():
        return []
    with path.open(newline="", encoding="utf-8") as handle:
        return list(csv.DictReader(handle))


def write_json(path: Path, data: Dict[str, Any]) -> None:
    """Writes the experiment's settings and evidence, indented, keys in order.

    Args:
        path: The file.
        data: The settings and evidence.
    """
    path.write_text(json.dumps(data, indent=2, default=str) + "\n", encoding="utf-8")


def read_json(path: Path) -> Dict[str, Any]:
    """Reads `experiment.json`.

    Args:
        path: The file.

    Returns:
        Dict[str, Any]: The settings and evidence.
    """
    return json.loads(path.read_text(encoding="utf-8"))


def columns(spec_sweep: Sequence[str], kind: str) -> List[str]:
    """Returns the columns of one artifact file, with the swept paths after the variant.

    Args:
        spec_sweep: The registry paths the experiment sweeps.
        kind: The file's name: `results.csv`, `summary.csv`, `comparisons.csv`,
            `checks.csv`, `effects.csv` or `uncertainty.csv`.

    Returns:
        List[str]: The columns, in order.
    """
    sweep = list(spec_sweep)
    return {
        RESULTS_FILE: ["design", "variant", *sweep, "replication", "seed"]
        + ["statistic", "kind", "unit", "population", "value"],
        SUMMARY_FILE: ["design", "variant", *sweep, "statistic", "unit"]
        + ["population", "n", "mean", "half_width", "low", "high", "level"],
        COMPARISONS_FILE: ["baseline", "variant", *sweep, "measure", "n"]
        + ["baseline_mean", "variant_mean", "difference", "half_width", "low"]
        + ["high", "level", "streams_both", "streams_baseline_only"]
        + ["streams_variant_only"],
        CHECKS_FILE: ["design", "variant", *sweep, "measure", "on", "bound"]
        + ["limit", "value", "passed"],
        EFFECTS_FILE: ["variant", "measure", "path", "with", "first", "second", "n"]
        + ["effect", "half_width", "low", "high", "level"],
        UNCERTAINTY_FILE: ["design", "measure", "low", "high", "input"]
        + ["rank_correlation", "beyond_chance"],
    }[kind]


@dataclass
class ExperimentResult:
    """
    What an experiment found, as `run_experiment` returns it and its artifacts hold it.

    Attributes:
        spec (ExperimentSpec): The experiment's settings.
        output (Path): The folder the artifacts were written to.
        designs (List[Design]): Each variant at each sweep point, with its seeds.
        results (List[Dict]): One row per design, replication and statistic.
        summary (List[Dict]): One row per design and statistic.
        comparisons (List[Dict]): One row per compared pair, point and measure.
        checks (List[Dict]): One row per check, design and bound.
        observed (List[Dict]): Each observed value beside its simulated interval.
        report (str): The Markdown report.
        search (Optional[SearchResult]): What the search found, for an experiment with
            one.
        effects (List[Dict]): One row per effect of a sweep of two values each.
        uncertainty (List[Dict]): One row per design, measure and uncertain input.
        precision (Optional[Dict]): Where the replications of an experiment with a
            `precision` ended: `relative`, `max_replications`, `replications`, `reached`,
            and `missed`, a row for each measure of a design that is not precise enough.
    """

    spec: ExperimentSpec
    output: Path
    designs: List[Design]
    results: List[Dict[str, Any]]
    summary: List[Dict[str, Any]]
    comparisons: List[Dict[str, Any]]
    checks: List[Dict[str, Any]]
    observed: List[Dict[str, Any]]
    report: str
    search: Optional["SearchResult"] = None
    effects: List[Dict[str, Any]] = field(default_factory=list)
    uncertainty: List[Dict[str, Any]] = field(default_factory=list)
    precision: Optional[Dict[str, Any]] = None

    @property
    def failed(self) -> List[Dict[str, Any]]:
        """The check rows that failed."""
        return [row for row in self.checks if not row["passed"]]


class CheckFailed(Exception):
    """
    An experiment's check failed. The artifacts are written before it is raised.

    Attributes:
        result (ExperimentResult): The whole result, failed checks included.
    """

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
