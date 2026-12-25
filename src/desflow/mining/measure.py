"""Measures the numbers of a blueprint that is given, on an event log."""

from collections import Counter, defaultdict
from copy import deepcopy
from dataclasses import dataclass, field, replace
from pathlib import Path
from typing import Any, Dict, FrozenSet, List, Mapping, Optional, Tuple

import yaml

from desflow.blueprint.loader import read_plain
from desflow.mining.batches import (
    Batch,
    batch_rules,
    group_batches,
    one_for_each,
    with_one_start,
)
from desflow.mining.blueprint import to_yaml
from desflow.mining.compare import Comparison
from desflow.mining.discover import SEED, score, with_starts
from desflow.mining.events import EventLog
from desflow.mining.layout import plain_name
from desflow.mining.miner import discover_order
from desflow.mining.numbers import (
    Arrivals,
    Times,
    concurrent,
    measure_arrivals,
    measure_services,
)
from desflow.mining.pools import Pools, given_pools
from desflow.mining.replay import Routes
from desflow.mining.report import listed
from desflow.mining.settings import Settings
from desflow.mining.timetable import Replay, Timetable
from desflow.mining.waits import Waits, measure_waits, ready_times
from desflow.mining.week import Clocks
from desflow.models.distributions import DISTRIBUTIONS


@dataclass(frozen=True)
class Change:
    """One number of the blueprint, before and after.

    Attributes:
        place: Where it is, such as `services.pack`.
        before: What the blueprint held.
        after: What the log shows.
        count: How many times it was measured.
    """

    place: str
    before: Any
    after: Any
    count: int


@dataclass(frozen=True)
class Trial:
    """A blueprint of the user as it is run to compare it with a log.

    Attributes:
        sections: The blueprint, without what it reads or writes outside.
        shown: The activity that the records name, for each activity of the log.
        pools: The pools, with the activities that the records name.
        parallel: The pairs of these activities that do not wait for each other.
        seed: The seed of its run.
        batches: What starts the batches of each activity that has them.
    """

    sections: Mapping[str, Any]
    shown: Mapping[str, str]
    pools: Pools
    parallel: FrozenSet[FrozenSet[str]]
    seed: int
    batches: Mapping[str, Batch] = field(default_factory=dict)

    def renamed(self, log: EventLog) -> EventLog:
        """The activities of a log that have a task, as the records name them.

        Args:
            log: The log.
        """
        return replace(
            log,
            activities=tuple(
                replace(each, name=self.shown[each.name])
                for each in log.activities
                if each.name in self.shown
            ),
        )


@dataclass(frozen=True)
class Measured:
    """A blueprint with the numbers of a log.

    Attributes:
        blueprint: The sections of the new blueprint.
        text: The new blueprint as YAML.
        changes: Each number that was measured.
        activities: The task of each activity of the log that has one.
        no_task: The activities of the log that no task matches, with their counts.
        not_seen: The tasks that the log never shows.
        misfits: How many cases go from one task to another in a way that the blueprint
            has no route for.
        cases: The number of cases.
        pools: The pools.
        services: The times of each service.
        arrivals: The arrivals.
        waits: The waits of the log.
        comparison: The log against a run, or None when there was none.
        simulated_waits: The waits of that run.
        notes: What the reader must know.
        left_out: What the reader of the log did not use, with the count of each reason.
        trial: The blueprint as it is run to compare it with a log.
    """

    blueprint: Mapping[str, Any]
    text: str
    changes: Tuple[Change, ...]
    activities: Mapping[str, str]
    no_task: Mapping[str, int]
    not_seen: Tuple[str, ...]
    misfits: int
    cases: int
    pools: Pools
    services: Mapping[str, Times]
    arrivals: Arrivals
    waits: Waits
    comparison: Optional[Comparison] = None
    simulated_waits: Optional[Waits] = None
    notes: Tuple[str, ...] = ()
    left_out: Mapping[str, int] = field(default_factory=dict)
    trial: Optional[Trial] = None


def read_blueprint(path: Path) -> Dict[str, Any]:
    """
    Reads a blueprint as plain YAML, so that it can be written again.

    Args:
        path: The file.

    Returns:
        Dict[str, Any]: Its sections.

    Raises:
        ValueError: If it is not a blueprint, or holds a tag such as `!include`, which
            cannot be written again.
    """
    try:
        found = read_plain(path.read_text(encoding="utf-8"))
    except yaml.constructor.ConstructorError as exc:
        raise ValueError(
            f"{path} holds a tag that cannot be written again: {exc.problem}. Write the "
            "content of the file in its place"
        ) from None
    except (yaml.YAMLError, UnicodeDecodeError) as exc:
        raise ValueError(f"{path} is not a YAML file: {exc}") from None
    if not isinstance(found, dict) or not isinstance(found.get("tasks"), dict):
        raise ValueError(f"{path} has no tasks, so there is nothing to measure")
    return found


def measure(
    log: EventLog,
    blueprint: Mapping[str, Any],
    names: Optional[Mapping[str, str]] = None,
    *,
    source: str = "",
    run: bool = True,
    settings: Settings = Settings(),
    replay: Optional[Replay] = None,
    least: float = 0.0,
) -> Measured:
    """
    Measures the numbers of a blueprint on a log. Its tasks and routes stay as they are.

    The services, the capacity of the resources, the arrival and the weights of the
    branches are replaced. The conditions of branches are kept.

    Args:
        log: The log.
        blueprint: The sections of the blueprint.
        names: The task of an activity, where the names do not show it.
        source: The name of the log, for the comment at the top.
        run: Whether to run the new blueprint and compare its records with the log.
        settings: The limits of the hours and the period of the arrivals.
        replay: Arrivals to use in the place of drawn ones, to compare the blueprint with
            a part of a log.
        least: The seconds that cases must arrive for in the trial.

    Returns:
        Measured: The new blueprint, and each number that changed.

    Raises:
        ValueError: If no activity of the log matches a task, or its cases have items
            with activities of their own, or `names` holds a name that is not there, or arrivals are replayed in a blueprint that has a
            scenario, or not one arrival.
    """
    if not log.activities:
        raise ValueError("the log has no activity that ended")
    if log.items.kinds:
        kinds = sorted(set(log.items.kinds.values()))
        raise ValueError(
            f"a case of the log has parts with activities of their own ({', '.join(kinds)}), "
            "and --blueprint measures a log in which only the cases have activities"
        )
    tasks = {
        name: task
        for name, task in blueprint["tasks"].items()
        if isinstance(task, dict)
    }
    task_of = _match(log, tasks, names or {})
    counts = Counter(each.name for each in log.activities)
    kept = replace(
        log,
        activities=tuple(
            replace(each, name=task_of[each.name])
            for each in log.activities
            if each.name in task_of
        ),
    )
    parallel = discover_order(kept)
    pairs = frozenset(concurrent(parallel.tree)) | parallel.parallel
    timed, guessed, notes = with_starts(kept, pairs)
    of = {
        name: tasks[name]["resource"]
        for name in sorted(set(task_of.values()))
        if _has_capacity(blueprint, tasks[name].get("resource"))
    }
    # A batch takes its resource once, for one service
    batched = {name for name in of if tasks[name].get("batch")}
    timed, guessed = with_one_start(kept, timed, guessed, batched)
    grouped = group_batches(timed, batched)
    single, unknown = one_for_each(timed, guessed, grouped)
    pools = given_pools(single, of, settings)
    rules = batch_rules(timed, grouped, pools, ready_times(timed, pairs))
    waits = measure_waits(timed, pools, pairs, guessed=guessed, batches=rules)
    arrivals = measure_arrivals(timed, settings.arrival_period)
    model = _Given(blueprint, tasks)
    # Two tasks can share one service, so the times are measured by service
    services = measure_services(
        replace(
            single,
            activities=tuple(
                replace(each, name=model.service_of(each.name))
                for each in single.activities
            ),
        ),
        replace(
            pools,
            of={model.service_of(name): pool for name, pool in pools.of.items()},
        ),
        unknown,
    ).times
    model.set_services(services)
    shown, alike = _shown_as(tasks, task_of, names or {})
    for group in alike:
        model.notes.append(
            f"The tasks {listed(group)} publish the same activity, so the log does not "
            f"show their times apart. All their times went to the service of "
            f"{shown[group[0]]}, and another service that one of them has was kept."
        )
    misfits = model.set_weights(kept, shown)
    model.set_timetable(arrivals, pools, Clocks(log.zone), replay, least)
    model.name_kept(sorted(set(task_of.values())), pools)
    notes = [*log.notes, *notes, *model.notes]
    header = [
        f"Measured by desflow discover{f' on {source}' if source else ''}: "
        f"{len(kept.cases())} cases.",
        "Times without a unit are in seconds.",
    ]
    if settings.changed():
        header.append(f"Settings: {', '.join(settings.changed())}.")
    seen = set(task_of.values())
    found = Measured(
        model.blueprint,
        to_yaml(model.blueprint, header),
        tuple(model.changes),
        task_of,
        {name: count for name, count in counts.items() if name not in task_of},
        tuple(
            name
            for name, task in tasks.items()
            if shown.get(name) not in seen and task.get("payload") is not None
        ),
        misfits,
        len(kept.cases()),
        pools,
        services,
        arrivals,
        waits,
        notes=tuple(notes),
        left_out=log.left_out,
    )
    found = replace(found, trial=_trial(found, pairs, tasks, model.length, rules))
    return _scored(found, log) if run else found


def _trial(
    found: Measured,
    parallel: FrozenSet[FrozenSet[str]],
    tasks: Mapping[str, Any],
    length: Mapping[str, Any],
    rules: Mapping[str, Batch],
) -> Trial:
    # Nothing is written to a sink or read from outside, and the run is not paced
    alone = {
        name: section
        for name, section in found.blueprint.items()
        if name not in ("egress", "ingress")
    }
    settings = dict(alone.get("simulation") or {})
    alone["simulation"] = {**settings, "factor": 0}
    if "until" not in (alone.get("run") or {}):
        # A run with no end goes on as long as cases arrive
        alone["run"] = {**length, **(alone.get("run") or {})}
    # The records name a task by its payload's `activity`, when it has one
    shown = {name: _shown(name, tasks[name]) for name in set(found.activities.values())}
    seed = settings.get("random_seed")
    return Trial(
        alone,
        {activity: shown[task] for activity, task in found.activities.items()},
        replace(
            found.pools, of={shown[name]: pool for name, pool in found.pools.of.items()}
        ),
        frozenset(frozenset(shown[name] for name in pair) for pair in parallel),
        seed if isinstance(seed, int) else SEED,
        {shown[name]: rule for name, rule in rules.items()},
    )


def _scored(found: Measured, log: EventLog) -> Measured:
    trial = found.trial
    assert trial is not None  # `measure` has just made it
    try:
        comparison, waits, notes = score(
            to_yaml(trial.sections),
            trial.renamed(log),
            trial.pools,
            trial.parallel,
            trial.seed,
            batches=trial.batches,
        )
    except Exception as exc:  # a model of the user can raise anything in its run
        return replace(
            found, notes=(*found.notes, f"The new blueprint was not run: {exc}")
        )
    return replace(
        found,
        comparison=comparison,
        # By task, as the waits of the log are
        simulated_waits=replace(
            waits,
            causes={
                task: waits.causes[trial.shown[activity]]
                for activity, task in found.activities.items()
                if trial.shown[activity] in waits.causes
            },
        ),
        notes=(*found.notes, *notes),
    )


def _shown(name: str, task: Mapping[str, Any]) -> str:
    payload = task.get("payload")
    activity = payload.get("activity") if isinstance(payload, dict) else None
    return activity if isinstance(activity, str) else name


def _match(
    log: EventLog, tasks: Mapping[str, Any], names: Mapping[str, str]
) -> Dict[str, str]:
    """The task of each activity: as `names` says, or the task whose payload or whose own
    name is the activity's, with capitals and spaces made alike."""
    activities = {each.name for each in log.activities}
    for activity, task in names.items():
        if activity not in activities:
            raise ValueError(f"the log has no activity {activity!r}")
        if task not in tasks:
            raise ValueError(f"the blueprint has no task {task!r}")
    by_name = {plain_name(name): name for name in tasks}
    by_payload = {_shown(name, task): name for name, task in tasks.items()}
    found = {}
    for activity in sorted(activities):
        matched = (
            names.get(activity)
            or by_payload.get(activity)
            or by_name.get(plain_name(activity))
        )
        if matched is not None:
            found[activity] = matched
    if not found:
        raise ValueError(
            f"no activity of the log is a task of the blueprint. The log has "
            f"{', '.join(sorted(activities)[:5])}; the blueprint has "
            f"{', '.join(list(tasks)[:5])}"
        )
    return found


def _shown_as(
    tasks: Mapping[str, Any], task_of: Mapping[str, str], names: Mapping[str, str]
) -> Tuple[Dict[str, str], List[List[str]]]:
    """The task by whose name the log shows each task that publishes, and the groups of
    tasks that publish one activity."""
    shown = {}
    for name, task in tasks.items():
        if task.get("payload") is not None:
            activity = _shown(name, task)
            shown[name] = name if activity in names else task_of.get(activity, name)
    groups: Dict[str, List[str]] = defaultdict(list)
    for name, other in shown.items():
        groups[other].append(name)
    return shown, [group for group in groups.values() if len(group) > 1]


def _has_capacity(blueprint: Mapping[str, Any], resource: Any) -> bool:
    if not isinstance(resource, str):
        return False
    settings = (blueprint.get("resources") or {}).get(resource)
    return isinstance(settings, dict) and "current_cap" in settings


class _Given:
    """The blueprint that is given, with its numbers replaced one part at a time."""

    def __init__(self, blueprint: Mapping[str, Any], tasks: Mapping[str, Any]):
        self.blueprint = deepcopy(dict(blueprint))
        self.changes: List[Change] = []
        self.notes: List[str] = []
        self.length: Mapping[str, Any] = {}
        self._tasks = tasks

    def service_of(self, task: str) -> str:
        """The service of a task, or a name of its own when its service is not a name."""
        service = self._tasks[task].get("service")
        if isinstance(service, str):
            return service
        # A service of another task can have this task's name
        taken = task in (self.blueprint.get("services") or {})
        return f"{task} (its own time)" if taken else task

    def set_services(self, found: Mapping[str, Times]) -> None:
        section = self.blueprint.get("services") or {}
        for name, times in found.items():
            if name in section and times.count:
                self._change(
                    section, name, dict(times.settings), "services", times.count
                )
        used = {self.service_of(name) for name in self._tasks}
        kept = [name for name in section if name in used and name not in found]
        if kept:
            self.notes.append(f"No time was measured for {', '.join(kept)}.")

    def name_kept(self, measured: List[str], pools: Pools) -> None:
        """Notes the parts of the measured tasks that keep the numbers they had."""
        own = [name for name in measured if "service_time" in self._tasks[name]]
        if own:
            self.notes.append(f"The service_time of {listed(own)} was kept.")
        other = [
            name
            for name in measured
            if self._tasks[name].get("resource") and name not in pools.of
        ]
        if other:
            self.notes.append(
                f"The resources of {listed(other)} were kept, because the log does not "
                "show the capacity of a list of resources or of a family."
            )

    def set_timetable(
        self,
        arrivals: Arrivals,
        pools: Pools,
        clocks: Clocks,
        replay: Optional[Replay] = None,
        least: float = 0.0,
    ) -> None:
        sections = self.blueprint
        simulation = dict(sections.get("simulation") or {})
        arrival = self._only_arrival(arrivals)
        times = Timetable(
            arrivals,
            pools,
            clocks,
            simulation.get("sim_id", ""),
            arrival or "",
            replay,
            least,
        )
        if replay is not None and (
            arrival is None or sections.get("scenario") or "sim_id" not in simulation
        ):
            raise ValueError(
                "--tune needs a blueprint with a sim_id, one arrival that is drawn, and "
                "no scenario"
            )
        self.length = times.run()
        # Opening hours are steps, and steps of the blueprint's own could undo them
        opens = (
            (times.hourly or replay is not None)
            and arrival is not None
            and not sections.get("scenario")
            and "sim_id" in simulation
        )
        if times.hourly and not opens:
            if sections.get("scenario"):
                why = "the blueprint has a scenario of its own"
            elif arrival is None:
                why = "its arrivals were kept"
            else:
                why = "the blueprint has no sim_id"
            self.notes.append(
                f"The log has opening hours, which were not written, because {why}. Each "
                "pool has its most units at all hours."
            )
        resources = sections.get("resources") or {}
        for name, pool in pools.pools.items():
            most = max(pool.capacity)
            after = {**resources[name], "current_cap": most}
            if opens or "max_cap" in after:
                after["max_cap"] = most
            if opens:
                after["current_cap"] = times.capacity(name)
            self._change(resources, name, after, "resources", len(pool.members))
        if arrival is not None:
            measured = times.arrival()
            if not opens:
                measured = (
                    {} if arrivals.times is None else dict(arrivals.times.settings)
                )
            if measured:
                self._set_arrival(arrival, measured, arrivals.count)
        if opens:
            self._set_keys("simulation", times.simulation(), arrivals.count)
            self._remove_parts_of_run()
            self._set_keys("run", times.run(), arrivals.count)
            steps = sections["scenario"] = times.scenario()
            self.changes.append(Change("scenario", None, steps, arrivals.count))

    def _remove_parts_of_run(self) -> None:
        """A run that is cut into parts cannot have the drain that opening hours need."""
        run = dict(self.blueprint.get("run") or {})
        parts = [key for key in ("segments", "steps") if key in run]
        for key in parts:
            del run[key]
            self.notes.append(
                f"run.{key} was left out, because the run now goes on until its last case "
                "has left (run.drain), and desflow refuses the two together."
            )
        if parts:
            self.blueprint["run"] = run

    def _set_keys(self, name: str, values: Dict[str, Any], count: int) -> None:
        """Sets some keys of a section that is one mapping."""
        before = self.blueprint.get(name) or {}
        old = {key: before[key] for key in values if key in before}
        self.changes.append(Change(name, old or None, values, count))
        self.blueprint[name] = {**before, **values}

    def _only_arrival(self, arrivals: Arrivals) -> Optional[str]:
        section = self.blueprint.get("arrivals") or {}
        if len(section) != 1:
            self.notes.append(
                f"The blueprint has {len(section)} arrivals, and the log does not show "
                "which case belongs to which, so they were kept."
            )
            return None
        name = next(iter(section))
        other = [key for key in ("replay", "count", "keys") if key in section[name]]
        if other:
            self.notes.append(
                f"The arrival {name} has {other[0]}, so it is not one flow of cases, and "
                "it was kept."
            )
            return None
        return str(name)

    def _set_arrival(self, name: str, measured: Dict[str, Any], count: int) -> None:
        section = self.blueprint["arrivals"]
        settings = {"dist", "gap", "mean", "std", "active", "off_mode"}
        for distribution in DISTRIBUTIONS.values():
            settings |= set(distribution.parameters)
        kept = {
            key: value for key, value in section[name].items() if key not in settings
        }
        self._change(section, name, {**measured, **kept}, "arrivals", count)

    def _change(
        self, section: Dict[str, Any], name: str, after: Any, part: str, count: int
    ) -> None:
        self.changes.append(Change(f"{part}.{name}", section[name], after, count))
        section[name] = after

    def set_weights(self, log: EventLog, shown: Mapping[str, str]) -> int:
        """Counts how often each weighted branch was taken, and returns how many cases
        took a way that the blueprint does not have."""
        routes = Routes(self._tasks, self._first_tasks(), shown)
        taken: Dict[str, Counter[str]] = defaultdict(Counter)
        misfits = 0
        for case in log.cases().values():
            choices, fits = routes.replay([each.name for each in case])
            misfits += not fits
            for chooser, chosen in choices:
                taken[chooser][chosen] += 1
        for name, counts in sorted(taken.items()):
            after = self.blueprint["tasks"][name]["next"]
            before = after["weights"]
            weights = {target: counts.get(target, 0) for target in before}
            self.changes.append(
                Change(
                    f"tasks.{name}.next.weights", before, weights, sum(counts.values())
                )
            )
            after["weights"] = weights
        return misfits

    def _first_tasks(self) -> List[str]:
        arrivals = (self.blueprint.get("arrivals") or {}).values()
        return [arrival["spawn"] for arrival in arrivals if arrival.get("spawn")]
