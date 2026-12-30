"""Chooses the settings of a discovery on one part of a log, and scores them on another.

Each stage tries a few values of one or two settings and looks at one distance. Tuning a
model part by part, the arrivals and the order before the resources and the delays, is the
idea of Simod (github.com/AutomatedProcessImprovement/Simod). None of its code was used.
"""

import csv
import functools
import math
import multiprocessing
import os
import pickle
import signal
import statistics
import tempfile
import textwrap
import threading
import time
from bisect import bisect_left
from concurrent.futures import ProcessPoolExecutor
from dataclasses import dataclass, field, replace
from datetime import datetime, tzinfo
from pathlib import Path
from typing import (
    Any,
    Callable,
    Collection,
    Dict,
    Iterable,
    List,
    Mapping,
    Optional,
    Sequence,
    Tuple,
    Union,
)

import numpy as np

from desflow.analysis.intervals import interval
from desflow.analysis.models import spawn_seeds
from desflow.mining.blueprint import to_yaml
from desflow.mining.compare import compare_logs
from desflow.mining.discover import SEED, Discovery, discover, run_of, trial_sections
from desflow.mining.events import EventLog
from desflow.mining.measure import Measured, measure
from desflow.mining.numbers import Arrivals, measure_arrivals, short
from desflow.mining.pools import Pools, pool_table
from desflow.mining.settings import PERIODS, Settings, value_text
from desflow.mining.timetable import Replay
from desflow.mining.week import DAY, HOUR, WEEK, Clocks, moment_at
from desflow.utils import checked_seconds

_FEWEST_CASES = 200
_TEST = 0.2
_VALIDATION = 0.2
# The runs of each value at first, and of the best one and the present one at the end
_FIRST_RUNS = 3
_RUNS = 10
# A new value must take away at least this share of the distance
_GAIN = 0.05
# The letters of a reason that are shown
_LONGEST = 200
# A run in which fewer than this share of the cases ended is not compared
_ENDED = 0.5

Model = Union[Discovery, Measured]
# The mean distance of each measure of a comparison, by the title of its row
Distances = Mapping[str, float]
_COLUMNS = ("At first", "Tuned", "Exponential")


@dataclass(frozen=True)
class Stage:
    """What one stage of the tuning did.

    Attributes:
        name: What it tunes.
        measure: The distance that decides.
        before: The distance with the settings that the stage began with, or None when
            the stage did not measure it.
        after: The distance with the settings that it chose.
        noise: The distance between two halves of the part that decides, or None.
        note: Why it stopped, or what it chose.
    """

    name: str
    measure: str
    before: Optional[float] = None
    after: Optional[float] = None
    noise: Optional[float] = None
    note: str = ""


@dataclass(frozen=True)
class Score:
    """One measure on the part of the log that was not used before.

    Attributes:
        measure: Its name.
        unit: Its unit, or empty for a share.
        noise: The distance between two halves of that part, or None.
        default: The mean with the default settings and half of its 95% interval.
        tuned: The same with the chosen settings.
        simple: The same with exponential times at the measured means.
    """

    measure: str
    unit: str
    noise: Optional[float]
    default: Optional[Tuple[float, float]]
    tuned: Optional[Tuple[float, float]]
    simple: Optional[Tuple[float, float]]


@dataclass(frozen=True)
class Tuned:
    """A model with the settings that fit a log best.

    Attributes:
        model: The model, from the training and the validation part.
        settings: The settings that were chosen.
        start: The settings that the tuning began with.
        cases: The cases for training, for choosing and for the test.
        stages: The stages.
        scores: The measures on the test part.
        runs: How many runs chose the settings.
        since: The first arrival that was used, when it was not the first of the log.
        score_runs: How many runs scored each model.
        no_score: Each column of the score that is empty, and why.
    """

    model: Model
    settings: Settings
    start: Settings
    cases: Tuple[int, int, int]
    stages: Tuple[Stage, ...]
    scores: Tuple[Score, ...]
    runs: int
    since: Optional[datetime] = None
    score_runs: int = _RUNS
    no_score: Tuple[Tuple[str, str], ...] = ()


@dataclass(frozen=True)
class Given:
    """A blueprint of the user, whose numbers are measured.

    Attributes:
        blueprint: Its sections.
        names: The task of an activity, where the names do not show it.
    """

    blueprint: Mapping[str, Any]
    names: Mapping[str, str] = field(default_factory=dict)


def tune(
    log: EventLog,
    *,
    given: Optional[Given] = None,
    settings: Settings = Settings(),
    fixed: Collection[str] = (),
    source: str = "",
    payloads: bool = True,
    runs: int = 100,
    workers: int = 1,
    score_runs: int = _RUNS,
    say: Callable[[str], None] = lambda text: None,
) -> Tuned:
    """
    Chooses the settings of a discovery.

    Args:
        log: The log.
        given: A blueprint whose tasks and routes are kept, or None to discover one.
        settings: The settings to begin with.
        fixed: The names of the settings that stay as they are.
        source: The name of the log, for the comment at the top of the blueprint.
        payloads: As for `discover`.
        runs: The most runs that choose the settings.
        workers: How many runs go on at once, each in a process of its own.
        score_runs: How many runs score each of three models, 2 to 10.
        say: Gets a line of text about the progress.

    Returns:
        Tuned: The model, the settings, and how good the model is.

    Raises:
        ValueError: If the log has too few cases, or the blueprint cannot be tuned.
    """
    parts = _Parts.of(log)
    maker = _Maker(given, source, payloads)
    with tempfile.TemporaryDirectory() as folder, _Runner(workers, runs, say) as runner:
        path = Path(folder) / "arrivals.csv"
        search = _Search(
            parts, maker, runner, parts.replay(path), set(fixed), given is None
        )
        chosen, stages = search.run(settings)
        used = runner.used
        known = parts.known
        model = maker.model(known, chosen, run=True)
        scores, no_score = _scores(parts, maker, runner, (settings, chosen), score_runs)
    arrivals = model.arrivals
    since = None
    if arrivals.first > min(each.arrived for each in known.activities):
        since = moment_at(arrivals.first, log.zone)
    return Tuned(
        model,
        chosen,
        settings,
        parts.sizes,
        tuple(stages),
        scores,
        used,
        since,
        score_runs,
        no_score,
    )


# The parts of the log


@dataclass(frozen=True)
class _Parts:
    """The cases of a log in the order in which they arrived, in three parts."""

    training: EventLog
    validation: EventLog
    test: EventLog
    # The validation part, with the cases that were at work when it began
    warm: Tuple[float, ...]
    cut: float
    # Longer than 95% of the training cases
    cycle: float

    @classmethod
    def of(cls, log: EventLog) -> "_Parts":
        cases = sorted(
            log.whole_cases().values(),
            key=lambda case: min(each.arrived for each in case),
        )
        if len(cases) < _FEWEST_CASES:
            raise ValueError(
                f"--tune needs a log of at least {_FEWEST_CASES} cases, and this one has "
                f"{len(cases)}"
            )
        arrived = [min(each.arrived for each in case) for case in cases]
        known = _between(arrived, round(len(cases) * (1 - _TEST)))
        first = _between(arrived, round(known * (1 - _VALIDATION)))
        lengths = [
            max(each.end for each in case) - begin
            for case, begin in zip(cases[:first], arrived, strict=False)
        ]
        cycle = float(np.quantile(lengths, 0.95))
        cut = arrived[first]
        training, validation, test = (
            replace(log, activities=tuple(each for case in part for each in case))
            for part in (cases[:first], cases[first:known], cases[known:])
        )
        return cls(
            training,
            validation,
            test,
            warm=tuple(each for each in arrived[:known] if each >= cut - cycle),
            cut=cut,
            cycle=cycle,
        )

    @property
    def known(self) -> EventLog:
        """The training and the validation part."""
        both = self.training.activities + self.validation.activities
        return replace(self.training, activities=both)

    @property
    def arrivals(self) -> EventLog:
        """The training part, in which the first activity of an item is one of its case."""
        log = self.training
        activities = tuple(
            replace(each, case=log.owner(each.case)) for each in log.activities
        )
        return replace(log, activities=activities)

    @property
    def least(self) -> float:
        """The seconds that cases must arrive for in a run with drawn arrivals, so that
        enough of them arrive after the first ones, which are left out."""
        arrived = [
            min(each.arrived for each in case)
            for case in self.test.whole_cases().values()
        ]
        return self.cycle + max(min(max(arrived) - min(arrived), WEEK), HOUR)

    @property
    def sizes(self) -> Tuple[int, int, int]:
        """The cases of each part."""
        parts = (self.training, self.validation, self.test)
        first, second, third = (len(each.whole_cases()) for each in parts)
        return first, second, third

    def replay(self, path: Path) -> Replay:
        """Writes the arrivals of the validation part, and of the cases before it."""
        zone = self.training.zone
        with path.open("w", newline="", encoding="utf-8") as file:
            rows = csv.writer(file)
            rows.writerow(["time"])
            for each in self.warm:
                rows.writerow([moment_at(each, zone).isoformat()])
        return Replay(str(path), self.warm[0], self.warm[-1], len(self.warm))


def _between(arrived: Sequence[float], place: int) -> int:
    """The place of a cut, moved back so that cases that arrived together stay together.
    It stays where it was when all before it arrived at that time."""
    return bisect_left(arrived, arrived[place]) or place


# Models


@dataclass(frozen=True)
class _Trial:
    """A blueprint to run, and how its records are compared with a log."""

    text: str
    pools: Pools
    log: EventLog
    # Only the cases that arrive after this are compared
    since: Optional[float]
    # The same, counted from the first arrival of the run
    after: float = 0.0


@dataclass(frozen=True)
class _Maker:
    """Makes a model from a part of the log."""

    given: Optional[Given]
    source: str
    payloads: bool

    def model(
        self,
        log: EventLog,
        settings: Settings,
        replay: Optional[Replay] = None,
        run: bool = False,
        least: float = 0.0,
    ) -> Model:
        if self.given is None:
            return discover(
                log,
                settings=settings,
                source=self.source,
                run=run,
                payloads=self.payloads,
            )
        return measure(
            log,
            self.given.blueprint,
            self.given.names,
            source=self.source,
            run=run,
            settings=settings,
            replay=replay,
            least=least,
        )

    def sections(
        self,
        model: Model,
        zone: tzinfo,
        replay: Optional[Replay] = None,
        least: float = 0.0,
    ) -> Dict[str, Any]:
        """The blueprint of a model as it is run here."""
        if not isinstance(model, Measured):
            return trial_sections(model, zone, replay, least)
        assert model.trial is not None  # `measure` always gives one
        sections = dict(model.trial.sections)
        # A limit of the cases would end the trial before the log does
        sections["arrivals"] = {
            name: {key: each for key, each in arrival.items() if key != "max_events"}
            if isinstance(arrival, Mapping)
            else arrival
            for name, arrival in (sections.get("arrivals") or {}).items()
        }
        if least and not sections.get("scenario"):
            run = dict(sections.get("run") or {})
            if checked_seconds(run.get("until", 0), "run.until") < least:
                run["until"] = f"{math.ceil(least / HOUR)} hours"
                sections["run"] = run
        return sections

    def renamed(self, model: Model, log: EventLog) -> EventLog:
        """A log with the names that the records of a model have."""
        if isinstance(model, Measured):
            assert model.trial is not None
            return model.trial.renamed(log)
        return log

    def pools(self, model: Model) -> Pools:
        if isinstance(model, Measured):
            assert model.trial is not None
            return model.trial.pools
        return model.pools


def _with_simple_times(sections: Mapping[str, Any], model: Model) -> Dict[str, Any]:
    """The blueprint with exponential times at the measured means."""
    if isinstance(model, Measured):
        means = {name: times.mean for name, times in model.services.items()}
    else:
        names = model.names
        means = {
            names[name]: times.mean
            for name, times in model.services.times.items()
            if name in names
        }
        delays = {} if model.waits is None else model.waits.delays
        means |= {model.delays[name]: times.mean for name, times in delays.items()}
    services = dict(sections.get("services") or {})
    for name, mean in means.items():
        if name in services and mean > 0:
            services[name] = {"dist": "exponential", "mean": short(mean)}
    found = {**sections, "services": services}
    times = model.arrivals.times
    if times is not None and model.arrivals.rates is None and times.mean > 0:
        arrivals = dict(sections["arrivals"])
        name = next(iter(arrivals))
        if len(arrivals) == 1 and "replay" not in arrivals[name]:
            keys = set(times.settings)
            kept = {
                key: each for key, each in arrivals[name].items() if key not in keys
            }
            simple = {"dist": "exponential", "mean": short(times.mean)}
            found["arrivals"] = {name: {**simple, **kept}}
    return found


# Runs


def _distances(trial: _Trial, seed: int) -> Union[Dict[str, float], str]:
    """Runs a blueprint once. Gives a text with the reason when too few cases ended, or
    it could not be run."""
    try:
        simulated = run_of(
            trial.text, trial.log.zone, trial.pools, seed, trial.log.items.kinds
        )
    except Exception as exc:  # a value of the log can stop a run in any way
        why = textwrap.shorten(str(exc), _LONGEST, placeholder=" ...")
        return why.rstrip(".,; ") if not why.endswith("...") else why
    arrived = {
        case: min(each.arrived for each in group)
        for case, group in simulated.whole_cases().items()
    }
    since = trial.since
    if since is None:
        since = min(arrived.values()) + trial.after
    # A replayed time is rounded to a millisecond in the records
    inside = {case for case, moment in arrived.items() if moment >= since - 0.01}
    kept = tuple(
        each for each in simulated.activities if simulated.owner(each.case) in inside
    )
    if not kept:
        return (
            "every case of the run arrived in its first part, which is left out and is "
            f"as long as the longest cases, {trial.after / HOUR:.3g} hours"
        )
    if trial.since is not None and len(inside) < _ENDED * len(trial.log.whole_cases()):
        return f"only {len(inside)} of {len(trial.log.whole_cases())} cases ended"
    log = trial.log
    same = replace(simulated, activities=kept).reduced(
        starts=log.has_starts, enabled=log.has_enabled
    )
    found = compare_logs(log, same, pools=pool_table(trial.pools) or None, fields=False)
    return {
        each.title: each.distance
        for each in found.measures
        if each.distance is not None
    }


@functools.lru_cache(maxsize=2)
def _kept_trial(path: str) -> _Trial:
    """A trial from the file that the command wrote, which a worker reads once."""
    with open(path, "rb") as file:
        trial: _Trial = pickle.load(file)
    return trial


def _distances_of(path: str, seed: int) -> Union[Dict[str, float], str]:
    """Runs the blueprint of a trial in a file once, in a worker."""
    return _distances(_kept_trial(path), seed)


def _follow_parent() -> None:
    """Prepares a worker process. It leaves Ctrl+C to the command, which ends it, and it
    ends when the command was ended in another way."""
    signal.signal(signal.SIGINT, signal.SIG_IGN)
    parent = multiprocessing.parent_process()

    def wait() -> None:
        if parent is not None:
            parent.join()
            os._exit(1)

    threading.Thread(target=wait, daemon=True).start()


class _Runner:
    """Runs blueprints with the same seeds, and keeps what each run gave."""

    def __init__(self, workers: int, runs: int, say: Callable[[str], None]):
        self._pool = (
            ProcessPoolExecutor(
                workers,
                # A forked process holds the pipe by which the others see the parent end
                mp_context=multiprocessing.get_context("spawn"),
                initializer=_follow_parent,
            )
            if workers > 1
            else None
        )
        # Holds each trial, because a log is large to send with every run
        self._folder = tempfile.TemporaryDirectory(prefix="desflow-tune-")
        self._written = 0
        self._seeds = spawn_seeds(SEED, _RUNS)
        self._found: Dict[str, List[Union[Dict[str, float], str]]] = {}
        self._say = say
        self._told = False
        self.used = 0
        self.left = runs

    def __enter__(self) -> "_Runner":
        return self

    def __exit__(self, failure: Any, *_: Any) -> None:
        if self._pool is not None:
            # After Ctrl+C or an error nothing waits for the runs that have begun
            begun = list((getattr(self._pool, "_processes", None) or {}).values())
            self._pool.shutdown(wait=failure is None, cancel_futures=True)
            for process in begun if failure is not None else ():
                process.kill()
                process.join()
        self._folder.cleanup()

    def missing(self, trials: Sequence[_Trial], count: int) -> int:
        """How many runs are needed for this many of each."""
        texts = {trial.text for trial in trials}
        return sum(max(count - len(self._found.get(each, ())), 0) for each in texts)

    def run(
        self, trials: Sequence[_Trial], count: int, free: bool = False
    ) -> List[Optional[List[Dict[str, float]]]]:
        """The distances of the first runs of each blueprint. None for one that could
        not be run. A free run does not count for the limit."""
        work = []
        for trial in {each.text: each for each in trials}.values():
            done = self._found.setdefault(trial.text, [])
            work += [(trial, seed) for seed in self._seeds[len(done) : count]]
        if not free:
            self.left -= len(work)
            self.used += len(work)
        if work and not self._told:
            self._told = True
            begin = time.perf_counter()
            first, work = work[0], work[1:]
            self._found[first[0].text].append(_distances(*first))
            spent = time.perf_counter() - begin
            more = (
                f"{len(work)} more score the models."
                if free
                else f"At most {self.left + len(work)} more choose the settings, and "
                "others score them."
            )
            self._say(f"One run takes {spent:.1f} seconds. {more}")
        trials_of, seeds = [each[0] for each in work], [each[1] for each in work]
        results: Iterable[Union[Dict[str, float], str]]
        if self._pool is None:
            results = map(_distances, trials_of, seeds)
        else:
            once = {each.text: each for each in trials_of}
            paths = {text: self._write(each) for text, each in once.items()}
            files = [paths[each.text] for each in trials_of]
            results = self._pool.map(_distances_of, files, seeds)
        for trial, result in zip(trials_of, results, strict=True):
            self._found[trial.text].append(result)
        for file in Path(self._folder.name).iterdir():
            file.unlink()
        return [self._of(trial, count) for trial in trials]

    def _write(self, trial: _Trial) -> str:
        """Writes a trial to a file of its own, and gives its path."""
        self._written += 1
        path = Path(self._folder.name) / f"{self._written}.pickle"
        with path.open("wb") as file:
            pickle.dump(trial, file, pickle.HIGHEST_PROTOCOL)
        return str(path)

    def _of(self, trial: _Trial, count: int) -> Optional[List[Dict[str, float]]]:
        found = self._found[trial.text][:count]
        kept = [each for each in found if not isinstance(each, str)]
        return kept if len(kept) == len(found) else None

    def why_not(self, trial: _Trial) -> str:
        """Why the first run of a blueprint that failed gave nothing."""
        found = self._found.get(trial.text, ())
        return next((each for each in found if isinstance(each, str)), "")


# The search

# A stage, its settings with the values that are tried, and its measure. Of two values
# that are equally good the first is kept, so the nearest to the default comes first.
_STAGES: Tuple[Tuple[str, Tuple[Tuple[str, Tuple[Any, ...]], ...], str], ...] = (
    ("order", (("noise", (0.1, 0.0, 0.4)), ("overlap", (0.05, 0.25))), "order"),
    (
        "hours",
        (("confidence", (0.05, 0.2, 0.4)), ("participation", (0.2, 0.6))),
        "resource_use",
    ),
    ("workers", (("workers_differ", (True,)),), "cycle_time"),
    (
        "delays",
        (("long_delay", (0.02, 0.15, None)), ("delay_size", (0.8, 1.25))),
        "cycle_time",
    ),
)
_USED_UP = "the runs were used up"


class _Search:
    def __init__(
        self,
        parts: _Parts,
        maker: _Maker,
        runner: _Runner,
        replay: Replay,
        fixed: Collection[str],
        discovers: bool,
    ):
        self._parts = parts
        self._maker = maker
        self._runner = runner
        self._replay = replay
        self._fixed = fixed
        self._discovers = discovers
        self._trials: Dict[Settings, Optional[_Trial]] = {}
        cases = parts.validation.whole_cases().values()
        arrived = [min(each.arrived for each in case) for case in cases]
        self._short = max(arrived) - min(arrived) < WEEK

    def run(self, settings: Settings) -> Tuple[Settings, List[Stage]]:
        """The settings that are chosen, and what each stage did."""
        if not self._discovers:
            self._trial(settings)  # refuses a blueprint that cannot be tuned
        settings, stage = self._period(settings)
        stages = [stage]
        for name, tried, measure_of in _STAGES:
            why = self._skips(name)
            if why:
                stages.append(Stage(name, measure_of, note=why))
                continue
            settings, stage = self._stage(settings, name, tried, measure_of)
            stages.append(stage)
        return settings, stages

    def _skips(self, name: str) -> str:
        if not self._discovers and name != "hours":
            return "the blueprint is given, so it is kept"
        if name not in ("hours", "workers"):
            return ""
        if name == "hours" and self._short:
            return "the part of the log that decides is shorter than a week"
        if all(each.resource is None for each in self._parts.validation.activities):
            return "the log names no resource"
        return "" if self._parts.validation.has_starts else "a start time is missing"

    def _stage(
        self,
        settings: Settings,
        name: str,
        tried: Sequence[Tuple[str, Sequence[Any]]],
        measure_of: str,
    ) -> Tuple[Settings, Stage]:
        stage = Stage(name, measure_of)
        start = self._trial(settings)
        if (
            start is None
            or self._runner.missing([start], _FIRST_RUNS) > self._runner.left
        ):
            why = "the model could not be made" if start is None else _USED_UP
            return settings, replace(stage, note=why)
        (first,) = self._runner.run([start], _FIRST_RUNS)
        if first is None:
            why = f"no run could be compared: {self._runner.why_not(start)}"
            return settings, replace(stage, note=why)
        aim = _Aim(measure_of, first, _noise(start))
        before = aim.mean(first)
        stage = replace(stage, before=before, after=before, noise=aim.noise)
        if before is None:
            return settings, replace(stage, note="the measure could not be compared")
        if aim.noise is not None and before <= aim.noise:
            return settings, replace(stage, note="already within the noise")
        best, lowest, note = settings, before, ""
        for key, values in tried:
            if key in self._fixed:
                continue
            others = [replace(best, **{key: value}) for value in values]
            trials = {
                other: trial
                for other in others
                if (trial := self._trial(other)) is not None
            }
            needed = self._runner.missing(list(trials.values()), _FIRST_RUNS)
            if needed > self._runner.left:
                note = _USED_UP
                break
            found = self._runner.run(list(trials.values()), _FIRST_RUNS)
            for other, distances in zip(trials, found, strict=True):
                mean = None if distances is None else aim.mean(distances)
                if mean is None or mean >= lowest or aim.spoils(distances):
                    continue
                best, lowest = other, mean
        if best == settings:
            return settings, replace(stage, note=note or "no other value is better")
        return self._confirm(settings, best, aim, stage)

    def _confirm(
        self, settings: Settings, best: Settings, aim: "_Aim", stage: Stage
    ) -> Tuple[Settings, Stage]:
        """Compares two settings with more runs. The new ones are kept only when they are
        better beyond chance."""
        trials = [self._trial(settings), self._trial(best)]
        both = [each for each in trials if each is not None]
        assert len(both) == 2  # both were run before
        count = _RUNS
        while self._runner.missing(both, count) > self._runner.left:
            count -= 1
        old, new = self._runner.run(both, count)
        if old is None or new is None:
            failed = both[0] if old is None else both[1]
            why = f"a run could not be compared: {self._runner.why_not(failed)}"
            return settings, replace(stage, note=why)
        before, after = aim.values(old), aim.values(new)
        stage = replace(stage, before=statistics.fmean(before))
        if not _is_better(before, after) or aim.spoils(new):
            note = "another value was better, but not beyond chance"
            return settings, replace(stage, after=stage.before, note=note)
        note = ", ".join(
            f"{key} {value_text(getattr(best, key))}"
            for key in vars(best)
            if getattr(best, key) != getattr(settings, key)
        )
        if count < _RUNS:
            note += f", after {count} runs of each, because {_USED_UP}"
        return best, replace(stage, after=statistics.fmean(after), note=note)

    def _trial(self, settings: Settings) -> Optional[_Trial]:
        if settings not in self._trials:
            self._trials[settings] = self._made(settings)
        return self._trials[settings]

    def _made(self, settings: Settings) -> Optional[_Trial]:
        """The model of the training part, with the arrivals of the validation part."""
        zone = self._parts.training.zone
        try:
            model = self._maker.model(self._parts.training, settings, self._replay)
        except ValueError:
            if not self._discovers:
                raise  # the blueprint cannot be tuned at all
            return None
        sections = self._maker.sections(model, zone, self._replay)
        return _Trial(
            to_yaml(sections),
            self._maker.pools(model),
            self._maker.renamed(model, self._parts.validation),
            self._parts.cut,
        )

    # Arrivals

    def _period(self, settings: Settings) -> Tuple[Settings, Stage]:
        """Compares the arrivals of each day with what each period of the log expects."""
        stage = Stage("arrivals", "cases a day")
        if "arrival_period" in self._fixed:
            return settings, replace(stage, note="the period was given")
        if self._short:
            why = "the part of the log that decides is shorter than a week"
            return settings, replace(stage, note=why)
        clocks = Clocks(self._parts.training.zone)
        cases = self._parts.validation.whole_cases().values()
        arrived = clocks.locals([min(each.arrived for each in case) for case in cases])
        days = (np.sort(arrived) // DAY).astype(int)
        # The first and the last day are not whole
        inside = np.arange(days[0] + 1, days[-1])
        counts = np.array([np.sum(days == day) for day in inside], dtype=float)
        if len(inside) < 3:
            return settings, replace(stage, note="too few whole days decide")

        def errors(period: str) -> List[float]:
            found = measure_arrivals(self._parts.arrivals, period)
            expected = _by_day(found)
            return [
                abs(count - expected[int(day) % 7])
                for day, count in zip(inside, counts, strict=True)
            ]

        before = errors(settings.arrival_period)
        found = {each: errors(each) for each in PERIODS}
        # The first of equal ones uses the most of the log
        best = min(PERIODS, key=lambda each: statistics.fmean(found[each]))
        mean = statistics.fmean(before)
        stage = replace(stage, before=mean, after=mean)
        if not _is_better(before, found[best]):
            return settings, replace(stage, note="no other period is better")
        stage = replace(
            stage, after=statistics.fmean(found[best]), note=f"arrival_period {best}"
        )
        return replace(settings, arrival_period=best), stage


def _noise(trial: _Trial) -> Distances:
    """The distances between the two halves of the cases that a trial is compared with."""
    pools = pool_table(trial.pools) or None
    same = compare_logs(trial.log, trial.log, pools=pools, fields=False)
    return {each.title: each.noise for each in same.measures if each.noise is not None}


def _by_day(arrivals: Arrivals) -> List[float]:
    """The cases that are expected on each day of the week."""
    if arrivals.rates is not None:
        return [sum(arrivals.rates[day * 24 : day * 24 + 24]) for day in range(7)]
    span = arrivals.last - arrivals.first
    return [(arrivals.count - 1) / span * DAY if span else 0.0] * 7


def _is_better(before: Sequence[float], after: Sequence[float]) -> bool:
    """Whether pairs of distances fell beyond chance, and by enough to matter."""
    apart = [new - old for old, new in zip(before, after, strict=True)]
    if len(apart) < 2 or statistics.fmean(after) > (1 - _GAIN) * statistics.fmean(
        before
    ):
        return False
    return interval(apart).high < 0


class _Aim:
    """The distance that a stage makes smaller.

    For the pools it is the mean of their distances, each divided by what it was at the
    start of the stage, because a large pool would decide alone.
    """

    def __init__(self, measure_of: str, start: Sequence[Distances], noise: Distances):
        titles = [
            title
            for title in start[0]
            if title.split(" ")[0] == measure_of
            and all(title in each for each in start)
        ]
        self._share = measure_of == "resource_use"
        self._base = {
            title: statistics.fmean(each[title] for each in start)
            if self._share
            else 1.0
            for title in titles
        }
        self._base = {title: base for title, base in self._base.items() if base > 0}
        known = [
            noise[each] / base for each, base in self._base.items() if each in noise
        ]
        self.noise = statistics.fmean(known) if known else None
        self._order = statistics.fmean(each["order"] for each in start) + noise.get(
            "order", 0.0
        )

    def values(self, runs: Sequence[Distances]) -> List[float]:
        """The distance of each run."""
        return [
            statistics.fmean(
                # A pool that a run does not have is as far as it was
                run.get(title, base) / base
                for title, base in self._base.items()
            )
            for run in runs
        ]

    def mean(self, runs: Sequence[Distances]) -> Optional[float]:
        """The mean distance, or None when nothing could be compared."""
        return statistics.fmean(self.values(runs)) if self._base else None

    def spoils(self, runs: Optional[Sequence[Distances]]) -> bool:
        """Whether the order of activities became worse than its noise allows."""
        return runs is None or (
            statistics.fmean(each["order"] for each in runs) > self._order
        )


# The score


def _scores(
    parts: _Parts,
    maker: _Maker,
    runner: _Runner,
    settings: Tuple[Settings, Settings],
    count: int,
) -> Tuple[Tuple[Score, ...], Tuple[Tuple[str, str], ...]]:
    """The default and the tuned model on the test part, with arrivals that are drawn,
    and why a model has no score."""
    trials = []
    zone = parts.test.zone
    models = [
        maker.model(parts.known, each, least=parts.least)
        for each in dict.fromkeys(settings)
    ]
    for model, simple in (
        (models[0], False),
        (models[-1], False),
        (models[-1], True),
    ):
        sections = maker.sections(model, zone, least=parts.least)
        if simple:
            sections = _with_simple_times(sections, model)
        trials.append(
            _Trial(
                to_yaml(sections),
                maker.pools(model),
                maker.renamed(model, parts.test),
                None,
                parts.cycle,
            )
        )
    found = runner.run(trials, count, free=True)
    test = trials[1].log
    pools = pool_table(trials[1].pools) or None
    same = compare_logs(test, test, pools=pools, fields=False)
    scores = []
    for each in same.measures:
        means = [_mean(each.title, runs) for runs in found]
        if any(mean is not None for mean in means):
            scores.append(Score(each.title, each.unit, each.noise, *means))
    failed = tuple(
        (column, runner.why_not(trial))
        for column, trial, runs in zip(_COLUMNS, trials, found, strict=True)
        if runs is None
    )
    return tuple(scores), failed


def _mean(
    title: str, runs: Optional[Sequence[Distances]]
) -> Optional[Tuple[float, float]]:
    values = [each[title] for each in runs or () if title in each]
    if len(values) < 2:
        return None
    found = interval(values)
    return found.mean, found.half_width
