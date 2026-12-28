"""The search of an experiment: which settings to try, how to rank them, and which one is
the answer.

`explore` picks the settings: every one when there are few, otherwise a Latin hypercube
over the controls and then moves from the best setting so far. `Goal` turns the runs of
one setting into its place in the ranking. `run_search` puts the two together, runs the
best settings again with new seeds, and describes what it found for the artifacts.
"""

import itertools
import math
from collections import Counter
from concurrent.futures import BrokenExecutor
from dataclasses import dataclass, field
from statistics import fmean
from typing import Any, Callable, Dict, List, Mapping, Optional, Sequence, Set, Tuple

import numpy as np

from desflow.analysis.intervals import interval
from desflow.analysis.models import RunResult, spawn_seeds, values_of
from desflow.analysis.results import Design, is_duration
from desflow.analysis.spec import Check, Control, ExperimentSpec
from desflow.core.registry import ParamRejected

# The positions of a continuous control, and the shortest move between them: a 64th of
# its range, so that a search of few trials does not spend them all beside one setting
_POSITIONS = 1001
_SHORTEST = 16
# How often the replications are drawn again for the noise of a distance
_RESAMPLES = 2000
# Settings that are run again: the best ones, those whose mean alone keeps the limits,
# and the most there are when none of these keeps them
_BEST, _NEAR, _MOST = 3, 3, 10
# Replications of a setting that is run again, for each one of a trial
CONFIRMED = 3

Cell = Tuple[int, ...]
Values = Mapping[str, Sequence[float]]


@dataclass(frozen=True)
class Axis:
    """
    One control of a search, with its values numbered from 0.

    Attributes:
        path (str): The registry path.
        control (Control): Its lowest and highest value and its step.
    """

    path: str
    control: Control

    @property
    def count(self) -> int:
        """How many values the search tells apart."""
        control = self.control
        if control.step is None:
            return _POSITIONS
        return round((control.high - control.low) / control.step) + 1

    @property
    def shortest(self) -> int:
        """The shortest move, in values."""
        return _SHORTEST if self.control.step is None else 1

    def value(self, index: int) -> float:
        """Returns the value at an index, whole where it is a whole number.

        Args:
            index: The index, from 0 to `count - 1`.

        Returns:
            float: The value, without the last digits that adding steps leaves.
        """
        control = self.control
        step = control.step or (control.high - control.low) / (_POSITIONS - 1)
        return plain(control.low + index * step)


def plain(value: float) -> float:
    """Returns a value without the last digits that a sum leaves, as an `int` where it is
    a whole number.

    Args:
        value: The value.

    Returns:
        float: Such as 0.3 for 0.30000000000000004, and 2 for 2.0.
    """
    value = float(f"{value:.12g}")
    return int(value) if value.is_integer() else value


def explore(
    axes: Sequence[Axis],
    score: Callable[[Cell, str], tuple],
    trials: int,
    seed: int,
) -> Dict[Cell, tuple]:
    """
    Tries at most `trials` settings and returns them with their scores.

    Args:
        axes: The controls.
        score: Runs one setting, given its indexes and the stage (`all`, `spread` or
            `move`), and returns its score, where a smaller one is better.
        trials: The most settings to try.
        seed: The seed of the first settings.

    Returns:
        Dict[Cell, tuple]: Each setting tried and its score, in the order tried.
    """
    seen: Dict[Cell, tuple] = {}
    if settings_count(axes) <= trials:
        for cell in itertools.product(*(range(axis.count) for axis in axes)):
            seen[cell] = score(cell, "all")
        return seen
    for cell in _spread(axes, max(1, trials // 3), seed):
        if cell not in seen:
            seen[cell] = score(cell, "spread")
    started: Set[Cell] = set()
    while len(seen) < trials:
        left = [cell for cell in seen if cell not in started]
        if not left:
            break
        best = min(left, key=lambda cell: seen[cell])
        started.add(best)
        distances = [max(a.shortest, round((a.count - 1) / 4)) for a in axes]
        while True:
            better = None
            for cell in _moves(axes, best, distances):
                if cell not in seen:
                    if len(seen) >= trials:
                        return seen
                    seen[cell] = score(cell, "move")
                if seen[cell] < seen[best]:
                    better = cell
                    break
            if better is not None:
                best = better
                started.add(best)
            elif any(d > a.shortest for d, a in zip(distances, axes)):
                distances = [max(a.shortest, d // 2) for d, a in zip(distances, axes)]
            else:
                break
    return seen


def settings_count(axes: Sequence[Axis]) -> float:
    """Returns how many settings the controls have, infinity with a continuous one.

    Args:
        axes: The controls.

    Returns:
        float: The number.
    """
    if any(axis.control.step is None for axis in axes):
        return math.inf
    return math.prod(axis.count for axis in axes)


def latin_hypercube(points: int, dimensions: int, rng: np.random.Generator) -> Any:
    """Returns points in the unit cube, each dimension's evenly spread.

    Args:
        points: How many points.
        dimensions: How many values each has.
        rng: The generator to draw with.

    Returns:
        numpy.ndarray: An array of `points` rows, each value from 0 up to 1.
    """
    strata = np.stack([rng.permutation(points) for _ in range(dimensions)], axis=1)
    return (strata + rng.random((points, dimensions))) / points


def _spread(axes: Sequence[Axis], points: int, seed: int) -> List[Cell]:
    rng = np.random.default_rng([seed, 1])
    unit = latin_hypercube(points, len(axes), rng)
    return [
        tuple(min(int(u * a.count), a.count - 1) for u, a in zip(row, axes))
        for row in unit
    ]


def _moves(axes: Sequence[Axis], cell: Cell, distances: Sequence[int]) -> List[Cell]:
    """The settings one move away: one control up or down by its distance, then two
    controls against each other by one or two of the shortest moves, or both down."""
    moves: List[Dict[int, int]] = []
    for i, distance in enumerate(distances):
        moves += [{i: distance}, {i: -distance}]
    for i, j in itertools.combinations(range(len(axes)), 2):
        a, b = axes[i].shortest, axes[j].shortest
        for down, up in ((1, 1), (1, 2), (2, 1)):
            moves += [{i: -down * a, j: up * b}, {i: up * a, j: -down * b}]
        moves.append({i: -a, j: -b})
    found = []
    for move in moves:
        moved = tuple(
            min(max(index + move.get(i, 0), 0), axes[i].count - 1)
            for i, index in enumerate(cell)
        )
        if moved != cell:
            found.append(moved)
    return found


@dataclass
class Trial:
    """
    One setting of a search, with what its runs gave.

    Attributes:
        number (int): Its number, from 1, in the order tried.
        stage (str): `all`, `spread` or `move`: how the search came to it.
        cell (Cell): The index of each control's value.
        settings (Dict[str, float]): The value of each control, by registry path.
        values (Dict[str, List[float]]): Each measure's value in each replication; empty
            when the setting has no result.
        note (str): Why it has no result.
        goal (float): The goal, or for `match` the distance; NaN without a result.
        low (float): The lower end of the goal's interval.
        high (float): The upper end.
        excess (float): How far it breaks the limits, 0 or less when it keeps them all.
        mean_excess (float): The same, read from the means alone.
        broken (List[Tuple[str, str, float]]): The limits it breaks: the measure, `max`
            or `min`, and the limit.
    """

    number: int
    stage: str
    cell: Cell
    settings: Dict[str, float]
    values: Dict[str, List[float]] = field(default_factory=dict)
    note: str = ""
    goal: float = math.nan
    low: float = math.nan
    high: float = math.nan
    excess: float = math.inf
    mean_excess: float = math.inf
    broken: List[Tuple[str, str, float]] = field(default_factory=list)

    @property
    def keeps(self) -> bool:
        """Whether it has a result and keeps every limit."""
        return bool(self.values) and not self.broken


class Goal:
    """
    What a search looks for: it judges the runs of a setting and ranks settings.

    Args:
        spec: The experiment's settings, with a `search`.
        observed: The observed value of each measure of `match`.
    """

    def __init__(self, spec: ExperimentSpec, observed: Mapping[str, float]):
        assert spec.search is not None
        self.kind, self.weights = spec.search.goal
        self.keep = spec.search.keep
        self.level = spec.level
        self.observed = observed

    def judge(self, trial: Trial) -> None:
        """Fills in a trial's goal, its interval and its limits from its values.

        Args:
            trial: The trial, with its settings and values.
        """
        if self.kind == "match":
            trial.goal = float(self.distance(trial.values))
            spread = self.distances(trial.values)
            tail = (1.0 - self.level) / 2.0
            trial.low, trial.high = map(float, np.quantile(spread, [tail, 1.0 - tail]))
        else:
            runs = len(next(iter(trial.values.values())))
            parts = [
                [weight * trial.settings[name]] * runs
                if name in trial.settings
                else [weight * value for value in trial.values[name]]
                for name, weight in self.weights.items()
            ]
            found = interval([math.fsum(each) for each in zip(*parts)], self.level)
            trial.goal, trial.low, trial.high = found.mean, found.low, found.high
        if not math.isfinite(trial.goal):
            trial.values, trial.note = {}, "the goal is not a finite number"
            return
        rows = [row for check in self.keep for row in self.bounds(check, trial.values)]
        trial.broken = [
            (row["measure"], row["bound"], row["limit"])
            for row in rows
            if not row["passed"]
        ]
        trial.excess = _together([row["excess"] for row in rows])
        trial.mean_excess = _together([row["mean_excess"] for row in rows])

    def bounds(self, check: Check, values: Values) -> List[Dict[str, Any]]:
        """Compares one measure with the limits of a `keep` entry.

        Args:
            check: The entry.
            values: Each measure's value in each replication.

        Returns:
            List[Dict[str, Any]]: For `max` and `min`, the value compared, whether it
                keeps the limit, and by how much it breaks it.
        """
        found = interval(values[check.measure], self.level)
        rows = []
        for bound, limit in (("max", check.max), ("min", check.min)):
            if limit is None:
                continue
            sign = 1.0 if bound == "max" else -1.0
            far = found.high if bound == "max" else found.low
            value = found.mean if check.on == "mean" else far
            excess, mean_excess = (
                sign * (each - limit) / (abs(limit) or 1.0)
                for each in (value, found.mean)
            )
            rows.append(
                {
                    "measure": check.measure,
                    "bound": bound,
                    "limit": limit,
                    "value": value,
                    "passed": excess <= 0,
                    # An infinite measure has no interval, so it keeps no limit
                    "excess": math.inf if math.isnan(excess) else excess,
                    "mean_excess": math.inf if math.isnan(mean_excess) else mean_excess,
                }
            )
        return rows

    def distance(self, values: Values, pick: Any = slice(None)) -> Any:
        """Returns the weighted mean of the relative differences from the observed values.

        Args:
            values: Each measure's value in each replication.
            pick: The replications to use: every one, or an array with a row of indexes
                for each distance wanted.

        Returns:
            Any: The distance, or one for each row of `pick`.
        """
        total: Any = 0.0
        for name, weight in self.weights.items():
            mean = np.asarray(values[name], dtype=float)[pick].mean(axis=-1)
            truth = self.observed[name]
            total = total + weight * np.abs(mean - truth) / abs(truth)
        return total / math.fsum(self.weights.values())

    def distances(self, values: Values) -> Any:
        """Returns the distance for many draws of the replications, the same draws for
        each setting, so that two settings are compared seed by seed.

        Args:
            values: Each measure's value in each replication.

        Returns:
            numpy.ndarray: The distances.
        """
        runs = len(next(iter(values.values())))
        rng = np.random.default_rng([runs, 2])
        return self.distance(values, rng.integers(0, runs, size=(_RESAMPLES, runs)))

    def rank(self, trial: Trial) -> tuple:
        """Returns a trial's place: the smaller of two is the better trial.

        Args:
            trial: The trial, judged.

        Returns:
            tuple: The trials that keep the limits come first, by their goal, then those
                that break one, by how far, then those without a result.
        """
        if not trial.values:
            return (2,)
        # Two settings of one cost may differ in the last digit of a sum
        goal = float(f"{self.order(trial):.12g}")
        if trial.keeps:
            return (0, goal, trial.excess)
        return (1, trial.excess, goal)

    def order(self, trial: Trial) -> float:
        """Returns the goal with the sign that makes a smaller value better.

        Args:
            trial: The trial, judged.

        Returns:
            float: The goal, or its negative for `maximize`.
        """
        return -trial.goal if self.kind == "maximize" else trial.goal


def _together(excesses: Sequence[float]) -> float:
    """The sum of what breaks the limits, or, when none is broken, the closest one."""
    over = [each for each in excesses if each > 0]
    return math.fsum(over) if over else max(excesses, default=0.0)


@dataclass
class SearchResult:
    """
    What a search found, as `run_experiment` returns it in `ExperimentResult.search`.

    Attributes:
        best (Optional[Dict[str, float]]): The answer: the value of each control, by
            registry path, as `best.yaml` holds it. None when no setting kept the limits.
        trials (List[Dict]): One row per setting tried, as in `trials.csv`.
        summary (Dict[str, Any]): What `experiment.json` holds under `search`: the goal,
            the settings run again, the limits that hold the answer back, and for a
            calibration the remaining differences and the range of each control.
    """

    best: Optional[Dict[str, float]]
    trials: List[Dict[str, Any]]
    summary: Dict[str, Any]


def run_search(
    spec: ExperimentSpec,
    observed: Mapping[str, float],
    run: Callable[[Mapping[str, Any], Sequence[int]], List[RunResult]],
    known: Callable[[Sequence[RunResult], Sequence[str]], Any],
    trials: List[Trial],
) -> Tuple[SearchResult, List[Design]]:
    """
    Searches the controls of an experiment.

    Args:
        spec: The experiment's settings, with a `search`.
        observed: The observed value of each measure of `match`.
        run: Runs the model with these registry values, once per seed. An error leaves
            the setting without a result.
        known: Raises a `ValueError` when the runs publish no statistic of a name.
        trials: An empty list that takes each trial, so the caller has those that ended
            when an error stops the search.

    Returns:
        Tuple[SearchResult, List[Design]]: What was found, and the settings run again
            with their runs, the answer first.

    Raises:
        ValueError: If a measure is not a statistic of the model, or no setting has a
            result.
    """
    assert spec.search is not None
    goal = Goal(spec, observed)
    axes = [Axis(path, control) for path, control in spec.search.controls.items()]
    seeds = spawn_seeds(spec.seed, spec.replications * (1 + CONFIRMED))
    first, again = seeds[: spec.replications], seeds[spec.replications :]
    seen: Set[str] = set()
    early: List[RunResult] = []

    def fill(trial: Trial, use: Sequence[int]) -> List[RunResult]:
        try:
            runs = run(trial.settings, use)
        except ParamRejected as exc:
            trial.note = str(exc)
            return []
        except BrokenExecutor:
            # No later trial can run either, whatever its settings are
            raise
        except Exception as exc:
            # A setting with which the model fails is not the answer, and no reason to
            # lose the other trials
            trial.note = f"{type(exc).__name__}: {exc}"
            return []
        if not early:
            early.extend(runs)
            # A name that a part of the model with other statistics does not have. A part
            # without any may be one where nothing arrived in this trial
            stats = f"{runs[0].sim_id}.stats."
            shown = {name.rpartition(".")[0] for each in runs for name in each.readings}
            known(
                runs,
                [
                    m
                    for m in spec.measures
                    if not is_duration(m) and (stats + m).rpartition(".")[0] in shown
                ],
            )
        seen.update(name for each in runs for name in each.readings)
        try:
            trial.values = {m: values_of(runs, m, seen) for m in spec.measures}
        except ValueError as exc:
            trial.note = str(exc)
            return runs
        goal.judge(trial)
        return runs

    def score(cell: Cell, stage: str) -> tuple:
        settings = {axis.path: axis.value(i) for axis, i in zip(axes, cell)}
        trial = Trial(len(trials) + 1, stage, cell, settings)
        trials.append(trial)
        fill(trial, first)
        if len(trials) == max(2, limit // 3):
            refuse_unknown()
        return goal.rank(trial)

    def refuse_unknown() -> None:
        # A mean wait has no value where nothing started, and a task no statistic where
        # nothing arrived, so one trial does not show that the model lacks it; several do
        if early and not any(trial.values for trial in trials):
            prefix = f"{early[0].sim_id}.stats."
            known(early, [m for m in spec.measures if prefix + m not in seen])

    limit = spec.search.trials
    explore(axes, score, limit, spec.seed)
    refuse_unknown()
    ranked = sorted((t for t in trials if t.values), key=goal.rank)
    if not ranked:
        raise ValueError(f"no setting has a result; the first says: {trials[0].note}")
    confirmed, designs = _confirm(goal, ranked, again, fill)
    answer = confirmed[0] if confirmed[0].keeps else None
    return (
        SearchResult(
            best=dict(answer.settings) if answer else None,
            trials=[_row(t, spec.measures, confirmed, answer) for t in trials],
            summary=_summary(spec, goal, axes, trials, confirmed, answer),
        ),
        designs,
    )


def _confirm(
    goal: Goal,
    ranked: Sequence[Trial],
    seeds: Sequence[int],
    fill: Callable[[Trial, Sequence[int]], List[RunResult]],
) -> Tuple[List[Trial], List[Design]]:
    """Runs the best settings again with new seeds, and gives them best first."""
    order = list(ranked[:_BEST])
    if goal.keep:
        # The best setting may fail in few replications by the width of its interval
        best = goal.order(ranked[0]) if ranked[0].keeps else math.inf
        near = [
            t
            for t in ranked[_BEST:]
            if not t.keeps and t.mean_excess <= 0 and goal.order(t) < best
        ]
        order += sorted(near, key=goal.order)[:_NEAR]
    wanted = len(order)
    order += [t for t in ranked if t not in order]
    found: List[Tuple[Trial, Design]] = []
    for index, trial in enumerate(order[:_MOST]):
        if index >= wanted and (not goal.keep or any(t.keeps for t, _ in found)):
            break
        fresh = Trial(trial.number, trial.stage, trial.cell, trial.settings)
        runs = fill(fresh, seeds)
        if not fresh.values:
            continue
        name = f"trial {trial.number}"
        design = Design(name, name, {}, dict(trial.settings), list(seeds), runs)
        found.append((fresh, design))
    if not found:
        raise ValueError(
            f"no setting has a result in {len(seeds)} replications, although "
            f"{len(ranked)} had one in fewer. Run longer, or choose other measures"
        )
    found.sort(key=lambda each: goal.rank(each[0]))
    return [trial for trial, _ in found], [design for _, design in found]


def trial_rows(
    trials: Sequence[Trial], measures: Sequence[str]
) -> List[Dict[str, Any]]:
    """
    The rows of the trials of a search that has no answer yet.

    Args:
        trials: The trials.
        measures: The measures of the experiment.

    Returns:
        List[Dict[str, Any]]: One row per trial, as in `trials.csv`.
    """
    return [_row(trial, measures, [], None) for trial in trials]


def _row(
    trial: Trial,
    measures: Sequence[str],
    confirmed: Sequence[Trial],
    answer: Optional[Trial],
) -> Dict[str, Any]:
    """The row of a trial in `trials.csv`."""
    has = bool(trial.values)
    return {
        "trial": trial.number,
        "stage": trial.stage,
        **trial.settings,
        "goal": trial.goal if has else "",
        "low": trial.low if has else "",
        "high": trial.high if has else "",
        "keeps_limits": trial.keeps if has else "",
        **{m: fmean(trial.values[m]) if has else "" for m in measures},
        "run_again": any(each.number == trial.number for each in confirmed),
        "answer": answer is not None and answer.number == trial.number,
        "note": trial.note,
    }


def _summary(
    spec: ExperimentSpec,
    goal: Goal,
    axes: Sequence[Axis],
    trials: Sequence[Trial],
    confirmed: Sequence[Trial],
    answer: Optional[Trial],
) -> Dict[str, Any]:
    """What `experiment.json` holds under `search`."""
    assert spec.search is not None
    count = settings_count(axes)
    summary: Dict[str, Any] = {
        "goal": {"kind": goal.kind, "weights": goal.weights},
        "keep": [check.model_dump(exclude={"variant"}) for check in goal.keep],
        "controls": {a.path: a.control.model_dump() for a in axes},
        "trials": len(trials),
        "settings": count if math.isfinite(count) else None,
        "complete": len(trials) == count,
        "replications": spec.replications,
        "run_again_replications": spec.replications * CONFIRMED,
        "run_again": [
            {
                "trial": trial.number,
                "settings": trial.settings,
                "goal": trial.goal,
                "low": trial.low,
                "high": trial.high,
                "keeps_limits": trial.keeps,
                "limits": [
                    {
                        k: row[k]
                        for k in ("measure", "bound", "limit", "value", "passed")
                    }
                    for check in goal.keep
                    for row in goal.bounds(check, trial.values)
                ],
            }
            for trial in confirmed
        ],
        "answer": None if answer is None else answer.number,
    }
    if answer is not None:
        ends = {a.path: (i, a.count - 1) for a, i in zip(axes, answer.cell)}
        summary["at_end"] = {
            path: "low" if i == 0 else "high"
            for path, (i, last) in ends.items()
            if i in (0, last)
        }
        held = Counter(
            limit
            for trial in trials
            if trial.values and goal.order(trial) < goal.order(answer)
            for limit in dict.fromkeys(trial.broken)
        )
        summary["held_by"] = [
            {"measure": measure, "bound": bound, "limit": limit, "trials": number}
            for (measure, bound, limit), number in held.most_common()
        ]
    if goal.kind == "match":
        chosen = confirmed[0]
        summary["matched"] = [
            {
                "measure": name,
                "observed": goal.observed[name],
                "simulated": fmean(chosen.values[name]),
                "difference": fmean(chosen.values[name]) / goal.observed[name] - 1.0,
            }
            for name in goal.weights
        ]
        summary["ranges"] = _ranges(goal, axes, trials, chosen)
    return summary


def _ranges(
    goal: Goal, axes: Sequence[Axis], trials: Sequence[Trial], chosen: Trial
) -> Dict[str, Dict[str, float]]:
    """The range of each control that explains the observed values as well as the chosen
    trial, within the noise. It ends where a trial fits worse, or at the end of the
    control: the values between two trials were not tried, so they are not ruled out."""
    best = next(trial for trial in trials if trial.number == chosen.number)
    base = goal.distances(best.values)
    tail = (1.0 - goal.level) / 2.0
    close = [
        trial
        for trial in trials
        if trial.values
        and float(np.quantile(goal.distances(trial.values) - base, tail)) <= 0
    ]
    ranges = {}
    for at, axis in enumerate(axes):
        inside = {trial.cell[at] for trial in close}
        others = {trial.cell[at] for trial in trials if trial.values} - inside
        # With a step, the value next to one that fits worse is the first not ruled out
        next_to = 0 if axis.control.step is None else 1
        low = max((i + next_to for i in others if i < min(inside)), default=0)
        high = min(
            (i - next_to for i in others if i > max(inside)), default=axis.count - 1
        )
        ranges[axis.path] = {
            "low": axis.value(low),
            "high": axis.value(high),
            "trials": len(close),
        }
    return ranges
