"""Fits one step of an event log, and writes a blueprint of it.

The step is chosen by its name. Its times, how often a case reaches it and who does it are
measured, and the order of the other steps plays no part.
"""

import math
import statistics
from collections import Counter
from dataclasses import dataclass, field, replace
from typing import Any, Dict, List, Mapping, Optional, Tuple

from desflow.analysis.fit import UNITS, FitResult
from desflow.mining.blueprint import as_written, to_yaml
from desflow.mining.compare import Comparison
from desflow.mining.discover import SEED, score
from desflow.mining.events import Activity, EventLog
from desflow.mining.layout import plain_name
from desflow.mining.numbers import (
    Arrivals,
    Times,
    chosen_times,
    enabled_times,
    fit_values,
    measure_arrivals,
    short,
    worked_times,
)
from desflow.mining.pools import Pool, Pools, find_pools
from desflow.mining.timetable import Timetable
from desflow.mining.week import ALWAYS, HOUR, Clocks

_SIM_ID = "Fitted"
_ARRIVAL = "cases"
# With a given gap, the run is long enough for about this many cases
_CASES = 1000


@dataclass(frozen=True)
class FittedStep:
    """A blueprint of one step of a log, and what was measured for it.

    Attributes:
        activity: The name of the step in the log.
        blueprint: The sections of the blueprint.
        text: The blueprint as YAML.
        result: Every family that was fitted to the times.
        service: The distribution of the times that the blueprint has.
        arrivals: How cases reach the step.
        pools: Who does it.
        comparison: The log against a run of the blueprint, or None when it was not run.
        notes: What the reader must know about how the numbers were found.
        left_out: What the reader of the log did not use, with the count of each reason.
    """

    activity: str
    blueprint: Mapping[str, Any]
    text: str
    result: FitResult
    service: Times
    arrivals: Arrivals
    pools: Pools
    comparison: Optional[Comparison] = None
    notes: Tuple[str, ...] = ()
    left_out: Mapping[str, int] = field(default_factory=dict)


def fit_step(
    log: EventLog,
    activity: str,
    *,
    every: Optional[float] = None,
    capacity: Optional[int] = None,
    source: str = "",
    run: bool = True,
    drop_invalid: bool = False,
    **options: Any,
) -> FittedStep:
    """
    Fits one step of a log, and writes a blueprint that runs it.

    Args:
        log: The log, with the start and the end of the step.
        activity: The name of the step.
        every: The mean seconds between two cases, in the place of what the log shows.
        capacity: How many cases the step can serve at once, in the place of what the log
            shows.
        source: The name of the log, for the comment at the top of the blueprint.
        run: Whether to run the blueprint and compare its records with the log.
        drop_invalid: Leave out the times outside `lower` and `upper`.
        **options: What `fit_column` takes, with `lower` and `upper` in `unit`.

    Returns:
        FittedStep: The blueprint and the measurements.

    Raises:
        ValueError: If the log does not have what a blueprint needs. The message says
            what is missing.
        ImportError: If the fit extra is not installed.
    """
    names = sorted({each.name for each in log.activities})
    if activity not in names:
        raise ValueError(
            f"the log has no activity {activity!r}; it has {names_of(log)}"
        )
    own, notes = _visits(log, activity)
    notes = [*log.notes, *notes]
    if all(each.start is None for each in own.activities):
        raise ValueError(
            f"the start of {activity} is missing, so its times are not known. If the log "
            "has it, name its column with --start. If it has only end times, as an "
            "OCEL log does, desflow discover estimates the starts of the whole process"
        )
    unknown = sum(each.start is None for each in own.activities)
    if unknown:
        notes.append(
            f"{unknown} of {len(own.activities)} start times are missing, and those times "
            "were not fitted."
        )
    pools = _pools(own, activity, capacity)
    if not pools.pools:
        notes.append(
            f"The log names nobody for most of {activity}, so the blueprint has no "
            "resource, and no case waits. Give --capacity to limit it."
        )
    elif pools.assumed and capacity is None:
        most = max(next(iter(pools.pools.values())).capacity)
        notes.append(
            f"The log names no resource. The step was done {most} times at once at the "
            "most, and that is its capacity. Give --capacity when you know the number."
        )
    notes += _shared(log, activity)
    worked, crossed = worked_times(own, pools)
    values = [seconds for seconds in worked if seconds is not None]
    if max(values) <= 0:
        raise ValueError(
            f"every {activity} ends when it starts, so it has no time to fit"
        )
    if crossed.get(activity):
        notes.append(
            f"{crossed[activity]} of them went on when the resource had closed. A night or "
            "a weekend in between is not counted as work."
        )
    values, left = _inside(values, activity, drop_invalid, **options)
    if left:
        notes.append(f"{left} times outside the bounds were left out.")
    unit = options.pop("unit", "s")
    given = {name: value for name, value in options.items() if value is not None}
    for name in {"lower", "upper"} & given.keys():
        given[name] *= UNITS[unit]
    result = fit_values(values, **given)
    if result.best is None:
        raise ValueError(
            f"no family is usable for {activity}\n{result.text()}\n"
            "Give other --candidates; empirical fits any times"
        )
    service = chosen_times(result, values)
    arrivals = _arrivals(own, activity, every)
    blueprint = _sections(activity, own, pools, service, arrivals, every)
    header = [
        # A line break in the name would end the comment
        f"Fitted by desflow fit{f' from {source}' if source else ''}: "
        f"{' '.join(activity.split())}, "
        f"{len(own.activities)} times.",
        "Times without a unit are in seconds.",
    ]
    text = to_yaml(as_written(blueprint), header)
    found = FittedStep(
        activity,
        blueprint,
        text,
        result,
        service,
        arrivals,
        pools,
        notes=tuple(notes),
        left_out=log.left_out,
    )
    if not run:
        return found
    try:
        comparison, _, more = score(text, own, pools, frozenset(), fields=False)
    except Exception as exc:  # a wrong time in the log can stop the run
        return replace(found, notes=(*notes, f"The blueprint was not run: {exc}"))
    return replace(found, comparison=comparison, notes=(*notes, *more))


def names_of(log: EventLog) -> str:
    """The activities of a log with their counts, the most frequent first, as one text.

    Args:
        log: The log.
    """
    counts = Counter(each.name for each in log.activities)
    shown = [f"{name} ({count})" for name, count in counts.most_common(20)]
    if len(counts) > len(shown):
        shown.append(f"and {len(counts) - len(shown)} more")
    return ", ".join(shown)


def _visits(log: EventLog, activity: str) -> Tuple[EventLog, List[str]]:
    """The times that the step was done, each as a case of its own, which arrives when the
    activity before it in its case ended."""
    before = enabled_times(log, set())
    done: List[Activity] = []
    unknown = 0
    for each, ready in zip(log.activities, before, strict=True):
        if each.name != activity:
            continue
        enabled = ready if each.enabled is None else each.enabled
        unknown += enabled is None
        done.append(
            replace(
                each,
                case=f"{each.case}#{len(done) + 1}",
                enabled=each.began if enabled is None else enabled,
            )
        )
    notes = []
    if unknown:
        what = "all" if unknown == len(done) else f"{unknown} of {len(done)}"
        notes.append(
            f"The log does not show when {what} of the cases reached {activity}, so each "
            "of these arrives when its work starts, and a wait before it is not measured. "
            "If the log has the time of arrival, name its column with --enabled."
        )
    return EventLog(tuple(done), log.zone), notes


def _pools(own: EventLog, activity: str, capacity: Optional[int]) -> Pools:
    pools = find_pools(own)
    if capacity is None:
        return pools
    if not pools.pools:
        name = f"{plain_name(activity)}_pool"
        pool = Pool(name, (), {name: capacity}, {name: ALWAYS})
        return Pools({name: pool}, {activity: name}, assumed=True)
    (old,) = pools.pools.values()
    # The members keep their hours, with which their times are measured, and the units
    # are those of one that is no member
    pool = replace(
        old,
        units={old.name: capacity},
        hours={**old.hours, old.name: old.open_hours},
    )
    return replace(pools, pools={old.name: pool})


def _shared(log: EventLog, activity: str) -> List[str]:
    """A note when those who do the step do others too."""
    own = {each.resource for each in log.activities if each.name == activity}
    own.discard(None)
    others = {
        each.resource
        for each in log.activities
        if each.name != activity and each.resource in own
    }
    if not others:
        return []
    return [
        f"{len(others)} of the {len(own)} resources of {activity} do other activities too. "
        "Here they have all their time for this one, so the run can have shorter waits "
        "than the log. Discover the whole model when this matters."
    ]


def _inside(
    values: List[float],
    activity: str,
    drop_invalid: bool,
    *,
    unit: str = "s",
    lower: Optional[float] = None,
    upper: Optional[float] = None,
    **_: Any,
) -> Tuple[List[float], int]:
    """The times within the bounds, and how many are not."""
    if unit not in UNITS:
        raise ValueError(f"unit must be one of {', '.join(UNITS)}, got {unit!r}")
    low = -math.inf if lower is None else lower * UNITS[unit]
    high = math.inf if upper is None else upper * UNITS[unit]
    kept = [each for each in values if low <= each <= high]
    left = len(values) - len(kept)
    if left and not drop_invalid:
        raise ValueError(
            f"{left} of {len(values)} times of {activity} are outside the bounds; they go "
            f"from {short(min(values) / UNITS[unit])} to "
            f"{short(max(values) / UNITS[unit])} {unit}. Leave them out with "
            "--drop-invalid"
        )
    if not kept:
        raise ValueError(f"no time of {activity} is within the bounds")
    return kept, left


def _arrivals(own: EventLog, activity: str, every: Optional[float]) -> Arrivals:
    found = measure_arrivals(own)
    if every is not None:
        settings = {"dist": "exponential", "mean": short(every)}
        rates = found.rates
        if rates is not None:
            # The hours of the log stay as busy as they are to each other. The mean is
            # that of the hours in which cases come
            mean = statistics.fmean(rate for rate in rates if rate)
            rates = tuple(short(rate * HOUR / every / mean) for rate in rates)
        return replace(found, times=Times(settings, 0, every, "given"), rates=rates)
    if found.times is None:
        why = (
            f"has one {activity}"
            if found.count == 1
            else f"has every {activity} at the same moment"
        )
        raise ValueError(
            f"the log {why}, so it does not show how often a case reaches it. Give the "
            "mean time between two cases, such as --every 10min"
        )
    return found


def _sections(
    activity: str,
    own: EventLog,
    pools: Pools,
    service: Times,
    arrivals: Arrivals,
    every: Optional[float],
) -> Dict[str, Any]:
    """The blueprint: cases arrive, and one task serves them."""
    task = plain_name(activity)
    times = Timetable(
        arrivals,
        pools,
        Clocks(own.zone),
        _SIM_ID,
        _ARRIVAL,
        least=0.0 if every is None else _CASES * every,
    )
    body: Dict[str, Any] = {"service": task}
    payload = {"activity": activity}
    resources = {}
    for name, pool in pools.pools.items():
        now = times.capacity(name)
        resources[name] = {"current_cap": now, "max_cap": max(now, *pool.capacity)}
        body["resource"] = payload["resource"] = name
    return {
        "simulation": {
            "sim_id": _SIM_ID,
            "factor": 0,
            "random_seed": SEED,
            **times.simulation(),
        },
        "resources": resources,
        "services": {task: dict(service.settings)},
        "arrivals": {_ARRIVAL: {**times.arrival(), "spawn": task}},
        "tasks": {task: {**body, "payload": payload}},
        "scenario": times.scenario(),
        "run": times.run(),
    }
