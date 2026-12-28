"""The experiment report: a Markdown file built only from the experiment's saved
artifacts.

`run_experiment` writes the artifacts and then this report, and `desflow report` builds
it again from the same files, so the two never differ. Every section says so when
it has nothing to report, rather than inventing content; those of a search, of effects and
of uncertain inputs are left out of an experiment that has none.
"""

import json
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Callable, Dict, List, Sequence, Tuple, Union

from desflow.analysis.intervals import widened
from desflow.analysis.precision import precision_text
from desflow.analysis.results import (
    BEST_FILE,
    CHECKS_FILE,
    COMPARISONS_FILE,
    EFFECTS_FILE,
    REPORT_FILE,
    EXPERIMENT_FILE,
    SUMMARY_FILE,
    TRIALS_FILE,
    UNCERTAINTY_FILE,
    read_csv,
    read_json,
)

_FORMS = {
    "yaml": "YAML blueprint",
    "builder": "builder factory",
    "low-level": "low-level function",
}


def _number(value: Any) -> str:
    """A value with four significant digits, as a reader compares them."""
    try:
        number = float(value)
    except (TypeError, ValueError):
        return str(value)
    if number.is_integer() and abs(number) < 1e15:
        return str(int(number))
    return f"{number:.4g}"


def _cell(value: Any) -> str:
    """A table cell, with each `|` escaped so it stays inside its cell."""
    return str(value).replace("|", "\\|")


def _table(heading: Sequence[str], rows: Sequence[Sequence[Any]]) -> List[str]:
    lines = ["| " + " | ".join(map(_cell, heading)) + " |", "|" + "---|" * len(heading)]
    lines += ["| " + " | ".join(map(_cell, row)) + " |" for row in rows]
    return lines


def _items(values: Sequence[str], empty: str) -> List[str]:
    return [f"- {value}" for value in values] if values else [empty]


def _interval(row: Dict[str, str]) -> str:
    return f"{_number(row['low'])} to {_number(row['high'])}"


def _distributions(experiment: Dict[str, Any]) -> Dict[str, Dict[str, Any]]:
    return {
        path: values
        for path, values in experiment["parameters"].items()
        if isinstance(values, dict) and "dist" in values
    }


def _end_setting(value: Any, unset: str) -> str:
    """A stop or drain setting as the report shows it; unset, the model's own."""
    if value is None:
        return f"{unset} unless the model's own run sets one"
    if value is True:
        return "yes"
    if value is False:
        return "no"
    return f"`{value}`"


def _missing_inputs(experiment: Dict[str, Any]) -> List[str]:
    """What the experiment does not state: each is named, never filled in."""
    missing = []
    if not experiment.get("question"):
        missing.append("The question the experiment answers is not stated.")
    if not experiment.get("assumptions"):
        missing.append("No assumptions are stated.")
    for path in _distributions(experiment):
        if path not in experiment.get("inputs", {}):
            missing.append(f"The provenance of `{path}` is not stated.")
    if not experiment.get("observed"):
        missing.append(
            "No observed values are given, so the model's output is not compared "
            "with the real system."
        )
    if not experiment.get("limits"):
        missing.append("No limits are stated.")
    return missing


class _MissingRow(KeyError):
    """A row or a file that the report reads is missing from the saved artifacts."""


@dataclass(frozen=True)
class _Artifacts:
    """What the report reads from an experiment's saved artifacts."""

    experiment: Dict[str, Any]
    settings: Dict[str, Any]
    summary: List[Dict[str, str]]
    comparisons: List[Dict[str, str]]
    checks: List[Dict[str, str]]
    effects: List[Dict[str, str]]
    uncertainty: List[Dict[str, str]]
    measures: List[str]
    counts: List[str]
    designs: List[str]
    model: Dict[str, Any]
    versions: Dict[str, str]


def _rows(folder: Path, name: str, listed: bool) -> List[Dict[str, str]]:
    """The rows of one CSV file; a file that `experiment.json` says holds rows but
    has none, or a row with a cell fewer than the header, raises `_MissingRow`."""
    rows = read_csv(folder / name)
    if listed and not rows:
        raise _MissingRow(f"{name} has no rows, but experiment.json lists entries")
    for number, row in enumerate(rows, start=2):
        if None in row or any(cell is None for cell in row.values()):
            raise _MissingRow(f"{name} line {number} has fewer cells than its header")
    return rows


def _artifacts(folder: Path) -> _Artifacts:
    """Reads the artifacts in `folder` that the report is built from."""
    experiment = read_json(folder / EXPERIMENT_FILE)
    settings = experiment["settings"]
    return _Artifacts(
        experiment=experiment,
        settings=settings,
        summary=_rows(folder, SUMMARY_FILE, False),
        comparisons=_rows(folder, COMPARISONS_FILE, bool(experiment.get("compare"))),
        checks=_rows(folder, CHECKS_FILE, bool(experiment.get("checks"))),
        effects=_rows(folder, EFFECTS_FILE, False),
        uncertainty=_rows(
            folder, UNCERTAINTY_FILE, bool(experiment.get("inputs_range"))
        ),
        measures=settings["measures"],
        counts=experiment["counts"],
        designs=[d["name"] for d in experiment["designs"]],
        model=experiment["model"],
        versions=experiment["versions"],
    )


def _question(artifacts: _Artifacts) -> List[str]:
    """The lines of the Question section, below its heading."""
    return [artifacts.experiment.get("question") or "Not stated."]


def _model(artifacts: _Artifacts) -> List[str]:
    """The lines of the Model section, below its heading."""
    model = artifacts.model
    return [
        f"- Source: `{model['source']}`, a {_FORMS[model['form']]}"
        + (f", SHA-256 `{model['sha256']}`" if model.get("sha256") else ""),
        f"- Sim id: `{model['sim_id']}`",
        "- Versions: "
        + ", ".join(
            f"{name} {version}" for name, version in artifacts.versions.items()
        ),
    ]


def _assumptions(artifacts: _Artifacts) -> List[str]:
    """The lines of the Assumptions section, below its heading."""
    return _items(artifacts.experiment.get("assumptions", []), "None stated.")


def _inputs(artifacts: _Artifacts) -> List[str]:
    """The lines of the Inputs and Provenance section, below its heading."""
    experiment = artifacts.experiment
    lines: List[str] = []
    distributions = _distributions(experiment)
    if distributions:
        rows = []
        for path, values in distributions.items():
            parameters = ", ".join(f"{k}={v}" for k, v in values.items() if k != "dist")
            provenance = experiment.get("inputs", {}).get(path, "not stated")
            rows.append([f"`{path}`", values["dist"], parameters, provenance])
        lines += _table(["Input", "Family", "Parameters", "Provenance"], rows)
    else:
        lines.append("The model registers no distributions.")
    return lines


def _run_settings(artifacts: _Artifacts) -> List[str]:
    """The lines of the Run Settings section, below its heading."""
    experiment = artifacts.experiment
    settings = artifacts.settings
    lines: List[str] = []
    warmup = settings.get("warmup") or 0
    start = settings.get("initial_time") or 0
    horizon = settings["until"] - start - warmup
    pairing = (
        "common: every design runs with the same seeds"
        if settings["pairing"] == "common"
        else "independent: each design runs with seeds of its own"
    )
    lines += _table(
        ["Setting", "Value"],
        [
            *([["Start of the clock", f"{_number(start)} s"]] if start else []),
            ["Until, where arrivals stop", f"{_number(settings['until'])} s"],
            ["Stop", _end_setting(settings.get("stop"), "none")],
            ["Drain", _end_setting(settings.get("drain"), "no")],
            ["Warm-up", f"{_number(warmup)} s"],
            [
                "Measured horizon",
                f"{_number(horizon)} s, until minus "
                + ("the start and " if start else "")
                + "the warm-up, for a run that ends at until",
            ],
            ["Replications", _replications(artifacts)],
            [
                "Seed",
                f"{settings['seed']}, which the replications' seeds are spawned from",
            ],
            ["Pairing", pairing],
            ["Confidence level", f"{settings['level'] * 100:g}%"],
        ],
    )
    lines += [""]
    lines += _table(
        ["Design", "Registry values it sets"],
        [
            [
                d["name"],
                ", ".join(f"`{k}` = {v}" for k, v in d["overrides"].items())
                or "none: the model as written",
            ]
            for d in experiment["designs"]
        ],
    )
    return lines


def _replications(artifacts: _Artifacts) -> str:
    """How often each design ran, and for a search each trial."""
    precision = artifacts.experiment.get("precision")
    if precision is not None:
        return (
            f"{precision['replications']} per design: {artifacts.settings['replications']} "
            f"to begin with, then more until the precision was reached, "
            f"{precision['max_replications']} at most"
        )
    search = artifacts.experiment.get("search")
    if search is None:
        return f"{artifacts.settings['replications']} per design"
    return (
        f"{search['replications']} per trial, and {search['run_again_replications']} with "
        f"new seeds for each setting that was run again"
    )


def _settings(settings: Dict[str, Any]) -> str:
    """The value of each control, as a table cell."""
    return ", ".join(f"`{path}` = {_number(v)}" for path, v in settings.items())


def _limit(row: Dict[str, Any]) -> str:
    return f"`{row['measure']}` {row['bound']} {_number(row['limit'])}"


def _search(artifacts: _Artifacts) -> List[str]:
    """The lines of the Search section, below its heading."""
    search = artifacts.experiment["search"]
    kind, weights = search["goal"]["kind"], search["goal"]["weights"]
    names = ", ".join(
        f"`{name}`"
        + (f" with the weight {_number(weight)}" if len(weights) > 1 else "")
        for name, weight in weights.items()
    )
    limits = [
        _limit(check | {"bound": bound, "limit": check[bound]})
        for check in search["keep"]
        for bound in ("max", "min")
        if check[bound] is not None
    ]
    label = "Distance" if kind == "match" else "Goal"
    lines = [
        (
            "Match the observed values of "
            if kind == "match"
            else f"{kind.capitalize()} "
        )
        + names
        + (f", and keep {' and '.join(limits)}" if limits else "")
        + ".",
        "",
    ]
    tried = f"The search tried {search['trials']} settings"
    if search["complete"]:
        lines.append(f"{tried}, which are all there are.")
    elif search["settings"] is not None:
        lines.append(f"{tried} of {search['settings']}, so a better one may exist.")
    else:
        lines.append(f"{tried} of a continuous range, so a better one may exist.")
    lines[-1] += f" `{TRIALS_FILE}` has a row for each."
    again = search["run_again"]
    chosen = again[0]
    found = search["answer"] is not None
    lines += ["", "**Answer:** " + _settings(chosen["settings"]) + "." if found else ""]
    if not found:
        lines[-1] = (
            f"**No setting kept the limits.** The closest, trial {chosen['trial']}, has "
            f"{_settings(chosen['settings'])}."
        )
    else:
        lines[-1] += f" `{BEST_FILE}` holds it."
    lines += [
        "",
        f"The best settings were run again with new seeds, {search['run_again_replications']} "
        f"replications each, because the best of many trials is partly luck:",
        "",
    ]
    lines += _table(
        ["Trial", "Setting", label, "Interval", "Limits"],
        [
            [
                each["trial"],
                _settings(each["settings"]),
                _number(each["goal"]),
                _interval(each),
                "; ".join(
                    f"{_limit(row)}: {_number(row['value'])}, "
                    + ("kept" if row["passed"] else "broken")
                    for row in each["limits"]
                )
                or "none",
            ]
            for each in again
        ],
    )
    notes = [
        f"{_limit(row)} holds the answer back: {row['trials']} of the trials had a better "
        f"{label.lower()} and broke it."
        for row in search.get("held_by", [])
    ]
    notes += [
        f"`{path}` is at the {'lowest' if end == 'low' else 'highest'} value the search "
        f"allowed, so a better setting may lie beyond it."
        for path, end in search.get("at_end", {}).items()
    ]
    if notes:
        lines += ["", *(f"- {note}" for note in notes)]
    if kind == "match":
        lines += ["", *_calibration(search)]
    return lines


def _calibration(search: Dict[str, Any]) -> List[str]:
    """What a calibration leaves: the difference of each measure, and the range of each
    control that explains the observed values as well."""
    lines = _table(
        ["Measure", "Observed", "Simulated", "Difference"],
        [
            [
                f"`{row['measure']}`",
                _number(row["observed"]),
                _number(row["simulated"]),
                f"{row['difference'] * 100:+.1f}%",
            ]
            for row in search["matched"]
        ],
    )
    lines += [
        "",
        "The trials below come as close to the observed values as the best one, within the "
        "noise of the replications. A wide range says that the observed values do not "
        "settle the control, or that two controls can take each other's place. A range "
        "ends at the nearest value tried that fits worse, or at the end of what was "
        "searched, so few trials leave it wide.",
        "",
    ]
    lines += _table(
        ["Control", "Searched", "As close as the best", "Trials"],
        [
            [
                f"`{path}`",
                _interval(search["controls"][path]),
                _interval(row),
                row["trials"],
            ]
            for path, row in search["ranges"].items()
        ],
    )
    return lines


def _effects(artifacts: _Artifacts) -> List[str]:
    """The lines of the Effects section, below its heading."""
    lines = [
        "The effect of a path is the change of the measure from its first value to its "
        "second, as the mean over the other paths. An interaction says how much the "
        "effect of one path depends on the other: half the difference between its effect "
        "at the other's second value and at its first.",
        "",
    ]
    several = len({row["variant"] for row in artifacts.effects}) > 1
    lines += _table(
        [*(["Variant"] if several else []), "Measure", "Effect of", "Change", "Effect"]
        + ["Interval"],
        [
            [
                *([row["variant"]] if several else []),
                f"`{row['measure']}`",
                f"`{row['path']}`" + (f" with `{row['with']}`" if row["with"] else ""),
                "interaction"
                if row["with"]
                else f"{_number(row['first'])} to {_number(row['second'])}",
                _number(row["effect"]),
                _interval(row),
            ]
            for row in artifacts.effects
        ],
    )
    return lines


def _uncertainty(artifacts: _Artifacts) -> List[str]:
    """The lines of the Uncertain Inputs section, below its heading."""
    ranges = artifacts.experiment["inputs_range"]
    lines = [
        "Each replication drew its own value of these inputs: "
        + ", ".join(f"`{path}` from {_interval(each)}" for path, each in ranges.items())
        + ". The range from 5% to 95% of the replications holds what the inputs leave "
        "open and the luck of single runs. For the part of the luck, run the experiment "
        "without `inputs_range` and compare. More replications do not make the range "
        "narrower, as they do the interval of a mean.",
        "",
        "The rank correlation, from -1 to 1, says how closely the measure follows the "
        "input. One that is not beyond chance could come from an input without an effect.",
        "",
    ]
    lines += _table(
        [
            "Design",
            "Measure",
            "5% to 95%",
            "Input",
            "Rank correlation",
            "Beyond chance",
        ],
        [
            [
                row["design"],
                f"`{row['measure']}`",
                _interval(row),
                f"`{row['input']}`",
                f"{float(row['rank_correlation']):.2f}",
                "yes" if row["beyond_chance"] == "True" else "no",
            ]
            for row in artifacts.uncertainty
        ],
    )
    return lines


def _mean_cell(means: Dict[Tuple[str, str], str], design: str, name: str) -> str:
    """The mean of a count for a design, as a table cell; a row that `summary.csv`
    lacks raises `_MissingRow`, which names the file and the row."""
    if (design, name) not in means:
        raise _MissingRow(
            f"{SUMMARY_FILE} has no row for design {design!r} and statistic {name!r}"
        )
    return _number(means[design, name])


def _counts(artifacts: _Artifacts) -> List[str]:
    """The lines of the Counts section, below its heading."""
    summary = artifacts.summary
    counts = artifacts.counts
    designs = artifacts.designs
    lines: List[str] = []
    if counts:
        lines.append(
            "The mean over the replications of each count the statistics publish. "
            "`started` and `finished` count from the warm-up to the end of the run: "
            "`until`, the stop, or the end of the drain; `in_system` "
            "and `in_progress` are read at the end of the run, the entities and "
            "task instances still in the model, which finished counts leave out. "
            "Without a warm-up, `started` is `finished` plus `in_system` plus the "
            "entities that balked, reneged, failed or were abandoned."
        )
        lines.append("")
        means = {(r["design"], r["statistic"]): r["mean"] for r in summary}
        rows = []
        for design in designs:
            cells = [_mean_cell(means, design, name) for name in counts]
            rows.append([design, *cells])
        lines += _table(["Design", *(f"`{c}`" for c in counts)], rows)
    else:
        lines.append("The statistics published no counts of tasks or flows.")
    return lines


def _results(artifacts: _Artifacts) -> List[str]:
    """The lines of the Results section, below its heading."""
    settings = artifacts.settings
    summary = artifacts.summary
    measures = artifacts.measures
    lines: List[str] = []
    lines.append(
        f"Each measure's mean over the replications, with its {settings['level'] * 100:g}% "
        "confidence interval."
    )
    lines.append("")
    lines += _table(
        ["Design", "Measure", "Population", "Mean", "Half-width", "Interval", "n"],
        [
            [
                r["design"],
                f"`{r['statistic']}`",
                r.get("population", ""),
                _number(r["mean"]),
                _number(r["half_width"]),
                _interval(r),
                r["n"],
            ]
            for r in summary
            if r["statistic"] in measures
        ],
    )
    count = len([r for r in summary if r["statistic"] in measures])
    if count > 1:
        lines += ["", _together(count, settings["level"])]
    precision = artifacts.experiment.get("precision")
    if precision is not None:
        lines += ["", precision_text(precision)]
    return lines


def _together(count: int, level: float) -> str:
    """What `count` intervals at `level` claim one by one and all at once."""
    alone, share = f"{level * 100:g}%", 1 - count * (1 - level)
    return (
        f"Each of these {count} intervals holds its true value with {alone} confidence. "
        + (
            f"The confidence that all {count} do so at once is at least {share * 100:.3g}%."
            if share > 0
            else f"Nothing is certain for all {count} at once: expect one or more to miss."
        )
    )


def _still_apart(rows: Sequence[Dict[str, str]], level: float) -> List[str]:
    """Whether the differences that exclude 0 one by one still do when all the comparisons
    are claimed together."""
    apart, lost = 0, []
    for row in rows:
        difference, half = float(row["difference"]), float(row["half_width"])
        if not abs(difference) > half:
            continue
        apart += 1
        if abs(difference) <= widened(half, int(row["n"]), level, len(rows)):
            lost.append(f"`{row['measure']}` of {row['variant']}")
    if not apart:
        return []
    wide = f"With intervals wide enough to claim all of them at {level * 100:g}%, "
    if not lost:
        return [f"{wide}every difference that excludes 0 still does."]
    return [
        f"{wide}{'this difference no longer excludes' if len(lost) == 1 else 'these differences no longer exclude'} "
        f"0: {', '.join(lost)}. Run more replications before you rely on "
        f"{'it' if len(lost) == 1 else 'them'}."
    ]


def _comparisons(artifacts: _Artifacts) -> List[str]:
    """The lines of the Comparisons section, below its heading."""
    comparisons = artifacts.comparisons
    lines: List[str] = []
    if comparisons:
        lines.append(
            "Each difference is the variant's value minus the baseline's, seed by "
            "seed, with the confidence interval of the mean difference."
        )
        lines.append("")
        rows = []
        for r in comparisons:
            only = [
                f"only the baseline: {r['streams_baseline_only']}"
                if r["streams_baseline_only"]
                else "",
                f"only the variant: {r['streams_variant_only']}"
                if r["streams_variant_only"]
                else "",
            ]
            only = [o for o in only if o]
            both = len([s for s in r["streams_both"].split(";") if s])
            streams = f"{both} shared" + (f"; {'; '.join(only)}" if only else "")
            rows.append(
                [
                    r["baseline"],
                    r["variant"],
                    f"`{r['measure']}`",
                    _number(r["difference"]),
                    _number(r["half_width"]),
                    _interval(r),
                    streams,
                ]
            )
        lines += _table(
            [
                "Baseline",
                "Variant",
                "Measure",
                "Difference",
                "Half-width",
                "Interval",
                "Random streams",
            ],
            rows,
        )
        if len(comparisons) > 1:
            level = artifacts.settings["level"]
            told = [
                _together(len(comparisons), level),
                *_still_apart(comparisons, level),
            ]
            lines += ["", " ".join(told)]
    else:
        lines.append("No comparisons were requested.")
    return lines


def _checks(artifacts: _Artifacts) -> List[str]:
    """The lines of the Checks section, below its heading."""
    checks = artifacts.checks
    lines: List[str] = []
    if checks:
        passed = len([r for r in checks if r["passed"] == "True"])
        lines.append(f"Checks passed: {passed} of {len(checks)}.")
        lines.append("")
        lines += _table(
            ["Design", "Measure", "Checked", "Bound", "Value", "Result"],
            [
                [
                    r["design"],
                    f"`{r['measure']}`",
                    "the mean"
                    if r["on"] == "mean"
                    else ("the upper end" if r["bound"] == "max" else "the lower end"),
                    f"{r['bound']} {_number(r['limit'])}",
                    _number(r["value"]),
                    "passed" if r["passed"] == "True" else "failed",
                ]
                for r in checks
            ],
        )
    else:
        lines.append("No checks were requested.")
    return lines


def _observed(artifacts: _Artifacts) -> List[str]:
    """The lines of the Observed Comparison section, below its heading."""
    experiment = artifacts.experiment
    lines: List[str] = []
    observed = experiment.get("observed") or []
    if observed:
        lines += _table(
            ["Design", "Measure", "Observed", "Unit", "Simulated interval", "Inside"],
            [
                [
                    r["design"],
                    f"`{r['measure']}`",
                    _number(r["value"]),
                    r["unit"],
                    _interval(r),
                    "yes" if r["inside"] else "no",
                ]
                for r in observed
            ],
        )
    else:
        lines.append("No observed values were given.")
    return lines


def _limits(artifacts: _Artifacts) -> List[str]:
    """The lines of the Limits section, below its heading."""
    return _items(artifacts.experiment.get("limits", []), "None stated.")


def _missing(artifacts: _Artifacts) -> List[str]:
    """The lines of the Missing Inputs section, below its heading."""
    return _items(_missing_inputs(artifacts.experiment), "None.")


# The report's sections, in order, each with the function that gives its lines
_SECTIONS: Tuple[Tuple[str, Callable[[_Artifacts], List[str]]], ...] = (
    ("Question", _question),
    ("Model", _model),
    ("Assumptions", _assumptions),
    ("Inputs and Provenance", _inputs),
    ("Run Settings", _run_settings),
    ("Search", _search),
    ("Counts", _counts),
    ("Results", _results),
    ("Uncertain Inputs", _uncertainty),
    ("Effects", _effects),
    ("Comparisons", _comparisons),
    ("Checks", _checks),
    ("Observed Comparison", _observed),
    ("Limits", _limits),
    ("Missing Inputs", _missing),
)


def _left_out(artifacts: _Artifacts) -> List[str]:
    """The sections of what only some experiments have, for one without it."""
    has = {
        "Search": "search" in artifacts.experiment,
        "Uncertain Inputs": bool(artifacts.uncertainty),
        "Effects": bool(artifacts.effects),
    }
    return [heading for heading, present in has.items() if not present]


def build_report(folder: Union[str, Path]) -> str:
    """
    Builds the report of the experiment whose artifacts are in `folder`.

    Args:
        folder: The experiment's output folder, holding `experiment.json` and the
            CSV files.

    Returns:
        str: The report, as Markdown.

    Raises:
        FileNotFoundError: If the folder has no `experiment.json`.
        ValueError: If `experiment.json` is not valid JSON, or it or a CSV file lacks
            what the report reads, as a file cut off while it was written does.
    """
    path = Path(folder) / EXPERIMENT_FILE
    try:
        artifacts = _artifacts(Path(folder))
        lines = [f"# Experiment: {artifacts.experiment['experiment']}"]
        left_out = _left_out(artifacts)
        for heading, section in _SECTIONS:
            if heading in left_out:
                continue
            lines += ["", f"## {heading}", "", *section(artifacts)]
    except json.JSONDecodeError as exc:
        raise ValueError(
            f"{path} is not an experiment's evidence file: it is not valid JSON ({exc})"
        ) from None
    except _MissingRow as exc:
        raise ValueError(
            f"{folder} does not hold an experiment's evidence: {exc.args[0]}"
        ) from None
    except KeyError as exc:
        raise ValueError(
            f"{folder} does not hold an experiment's evidence: {exc.args[0]!r} is "
            f"missing from its files"
        ) from None
    except (AttributeError, TypeError) as exc:
        raise ValueError(
            f"{folder} does not hold an experiment's evidence: a value in its files "
            f"has the wrong form ({exc})"
        ) from None
    return "\n".join(lines) + "\n"


def write_report(folder: Union[str, Path]) -> Path:
    """
    Builds the report from the experiment's artifacts and writes it beside them.

    Args:
        folder: The experiment's output folder.

    Returns:
        Path: The `report.md` written.
    """
    path = Path(folder) / REPORT_FILE
    path.write_text(build_report(folder), encoding="utf-8")
    return path
