"""Discovers a blueprint from an event log: its tasks, and the numbers measured on it."""

from collections import Counter, defaultdict
from dataclasses import dataclass, field, replace
from datetime import tzinfo
from typing import Any, Dict, FrozenSet, Iterator, List, Mapping, Optional, Tuple

from desflow.mining.batches import (
    FREE,
    Batch,
    batch_rules,
    batched_activities,
    group_batches,
    one_after_another,
    one_for_each,
    with_one_start,
)
from desflow.mining.blueprint import as_written, simulate, to_yaml
from desflow.mining.compare import Comparison, compare_logs
from desflow.mining.events import EventLog
from desflow.mining.fields import Limits, labelled, shared_columns, typed, with_columns
from desflow.mining.layout import Layout, lay_out
from desflow.mining.miner import Order, discover_order
from desflow.mining.numbers import (
    Arrivals,
    Services,
    concurrent,
    estimate_starts,
    measure_arrivals,
    measure_services,
    short,
)
from desflow.mining.payloads import OWN, Payloads, Places, can_end, check_copied
from desflow.mining.pools import Pools, find_pools, pool_table
from desflow.mining.report import listed
from desflow.mining.rules import Attributes, branch_rules, case_attributes
from desflow.mining.settings import Settings
from desflow.mining.timetable import Replay, Timetable
from desflow.mining.tree import Kind, Node
from desflow.mining.waits import Priority, Waits, measure_waits, ready_times
from desflow.mining.week import Clocks
from desflow.mining.workers import Workers, find_workers

SIM_ID = "Discovered"
SEED = 42
_ARRIVAL = "cases"


@dataclass(frozen=True)
class Discovery:
    """A blueprint that was discovered from a log, and what was measured for it.

    Attributes:
        blueprint: The sections of the blueprint.
        text: The blueprint as YAML.
        order: The order of the activities.
        layout: The tasks.
        pools: The pools.
        services: The service times.
        arrivals: The arrivals.
        attributes: The case attributes.
        payloads: The other columns of the log, or None when they were left out.
        waits: The waits of the log, or None when no start time is known.
        comparison: The log against a run of the blueprint, or None when it was not run.
        simulated_waits: The waits of that run.
        notes: What the reader must know about how the numbers were found.
        left_out: What the reader of the log did not use, with the count of each reason.
        workers: The workers of the pools in which they differ, or None when the
            settings do not ask for them.
        batches: The activities that are done for several cases at once, with the
            rule that starts a batch.
    """

    blueprint: Mapping[str, Any]
    text: str
    order: Order
    layout: Layout
    pools: Pools
    services: Services
    arrivals: Arrivals
    attributes: Attributes
    waits: Optional[Waits]
    comparison: Optional[Comparison] = None
    simulated_waits: Optional[Waits] = None
    notes: Tuple[str, ...] = ()
    left_out: Mapping[str, int] = field(default_factory=dict)
    payloads: Optional[Payloads] = None
    workers: Optional[Workers] = None
    batches: Mapping[str, Batch] = field(default_factory=dict)


def discover(
    log: EventLog,
    *,
    settings: Settings = Settings(),
    source: str = "",
    run: bool = True,
    payloads: bool = True,
) -> Discovery:
    """
    Discovers a blueprint from an event log.

    Args:
        log: The log. One without start times gets estimated ones.
        settings: The limits with which the model is discovered.
        source: The name of the log, for the comment at the top of the blueprint.
        run: Whether to run the blueprint and compare its records with the log.
        payloads: Whether to write the other columns of the log as fields.

    Returns:
        Discovery: The blueprint and the measurements.

    Raises:
        ValueError: If the log has no activity, or a field would hold a value that too
            few cases share.
    """
    if not log.activities:
        raise ValueError("the log has no activity that ended")
    if payloads:
        original = typed(log)
        columns = shared_columns(original)
        rare = {name for each in original.activities for name in each.data} - columns
        log = labelled(with_columns(original, columns) if rare else original)
    order = discover_order(log, noise=settings.noise, overlap=settings.overlap)
    parallel = frozenset(concurrent(order.tree)) | order.parallel
    timed, guessed, notes = with_starts(log, parallel)
    batched = batched_activities(log) - set(order.lost)
    timed, guessed = with_one_start(log, timed, guessed, batched)
    grouped = group_batches(timed, batched)
    # A batch takes its resource once, for one service
    single, unknown = one_for_each(timed, guessed, grouped)
    if log.has_starts or any(each.resource for each in log.activities):
        pools = find_pools(single, settings)
    else:
        pools = Pools({}, {}, assumed=True)
    attributes = case_attributes(log)
    places = Places(log, attributes) if payloads else None
    attributes = attributes if places is None else places.attributes
    ready = ready_times(timed, parallel)
    batches = batch_rules(timed, grouped, pools, ready)
    for name, count in one_after_another(timed, ready, batched).items():
        notes.append(
            f"{count} cases of {name} were saved up and then done one after another. The "
            "blueprint does not have this: it starts each one when its resource is free."
        )
    workers = None
    if settings.workers_differ:
        workers = find_workers(
            single, pools, unknown, named=not payloads, fixed=_free_pools(batches, pools)
        )
    speeds = None if workers is None else workers.speeds
    services = measure_services(single, pools, unknown, speeds)
    waits = measure_waits(
        timed,
        pools,
        parallel,
        guessed=guessed,
        attributes=attributes,
        settings=settings,
        batches=batches,
    )
    # An activity that is not in the tree has no task that a delay could come before
    in_tree = {k: v for k, v in waits.delays.items() if k not in order.lost}
    waits = replace(waits, delays=in_tree)
    arrivals = measure_arrivals(timed, settings.arrival_period)
    changing = None if places is None else places.changing()
    rules = branch_rules(order.tree, log, attributes, changing)
    layout = lay_out(order.tree, _places(log), rules=rules, delayed=waits.delays)
    fields = None
    if places is not None and changing is not None:
        keys = {each.key for each in waits.priorities.values() if each.key is not None}
        while True:
            read = {n for each in rules.values() for rule in each for n in rule.names}
            fields = places.write(read | keys, layout.names)
            endless = [
                id(node)
                for node in _loops(order.tree)
                if id(node) in rules
                and not can_end(
                    rules[id(node)], changing.set_by, node.activities(), fields.tasks
                )
            ]
            if not endless:
                break
            # The ends of these loops are decided by their shares
            rules = {node: each for node, each in rules.items() if node not in endless}
            layout = lay_out(
                order.tree, _places(log), rules=rules, delayed=waits.delays
            )
        tested = {
            str(number): value
            for number, value in enumerate(
                value
                for each in rules.values()
                for rule in each
                for _, _, value in rule.tests
            )
        }
        parts = {
            "the arrival": dict(fields.arrival),
            **fields.tasks,
            "the routes": {"conditions": tested},
        }
        check_copied(parts, original, log, Limits.cases)
        notes += fields.notes
        if rare:
            notes.append(
                "1 column of the log is in too few cases, so it is not written."
                if len(rare) == 1
                else f"{len(rare)} columns of the log are in too few cases, so they "
                "are not written."
            )
    found = Discovery(
        {},
        "",
        order,
        layout,
        pools,
        services,
        arrivals,
        attributes,
        waits,
        payloads=fields,
        workers=workers,
        batches=batches,
    )
    blueprint = _Model(found, Clocks(log.zone)).sections()
    header = [
        f"Discovered by desflow discover{f' from {source}' if source else ''}: "
        f"{order.cases} cases.",
        "Times without a unit are in seconds.",
    ]
    if settings.changed():
        header.append(f"Settings: {', '.join(settings.changed())}.")
    text = to_yaml(as_written(blueprint), header)
    if pools.merged:
        notes.append(
            f"Resources were put in one pool because they share {listed(pools.merged)}."
        )
    if pools.assumed and pools.pools:
        notes.append(
            "The log names no resource, so each activity has a pool of its own, as "
            "large as the most instances that ran at once."
        )
    found = replace(
        found,
        blueprint=blueprint,
        text=text,
        notes=tuple(notes),
        left_out=log.left_out,
    )
    if not run:
        return found
    try:
        comparison, simulated_waits, more = score(
            text, log, pools, parallel, fields=payloads, batches=batches
        )
    except Exception as exc:  # a wrong time in the log can stop the run
        return replace(found, notes=(*found.notes, f"The blueprint was not run: {exc}"))
    return replace(
        found,
        comparison=comparison,
        simulated_waits=simulated_waits,
        notes=(*found.notes, *more),
    )


def _free_pools(batches: Mapping[str, Batch], pools: Pools) -> Dict[str, str]:
    """The pools whose free units are counted by a batch, and why this needs a number."""
    return {
        pools.of[name]: f"{name} starts for all who wait when a unit of it is free"
        for name, batch in batches.items()
        if batch.rule == FREE
    }


def _loops(node: Node) -> Iterator[Node]:
    if node.kind is Kind.LOOP:
        yield node
    for child in node.children:
        yield from _loops(child)


def trial_sections(
    found: Discovery,
    zone: tzinfo,
    replay: Optional[Replay] = None,
    least: float = 0.0,
) -> Dict[str, Any]:
    """
    The sections of a discovered blueprint as it is run to compare it with a log.

    Args:
        found: What was discovered.
        zone: The time zone of the log.
        replay: The arrivals, when they are not drawn.
        least: The seconds that cases must arrive for.

    Returns:
        Dict[str, Any]: The sections, as they are written.
    """
    sections = _Model(found, Clocks(zone), replay, least).sections()
    return as_written(sections)  # type: ignore[no-any-return]


def with_starts(
    log: EventLog, parallel: FrozenSet[FrozenSet[str]]
) -> Tuple[EventLog, FrozenSet[int], List[str]]:
    """
    Estimates the start times that a log does not have.

    Args:
        log: The log.
        parallel: The pairs of activities that do not wait for each other.

    Returns:
        Tuple[EventLog, FrozenSet[int], List[str]]: The log with a start time for each
            activity, the places of those that are not known, and what the reader must
            know about the estimates.
    """
    if log.has_starts:
        return log, frozenset(), []
    timed, guessed = estimate_starts(log, set(parallel))
    missing = sum(1 for each in log.activities if each.start is None)
    notes = [
        f"{missing} of {len(log.activities)} start times are missing. Each is "
        "estimated as the later of two times: when the activity before it ended, "
        "and when its resource ended its last work."
    ]
    if all(each.resource is None for each in log.activities):
        notes.append(
            "The log names no resource, so an estimated service time includes the "
            "time the case waited."
        )
        return timed, guessed, notes
    count = Counter(each.name for each in log.activities)
    firsts = Counter(case[0].name for case in log.cases().values())
    begin = [name for name in sorted(firsts) if 2 * firsts[name] > count[name]]
    if begin:
        notes.append(
            f"The log does not show when a case arrived, so the estimated time of "
            f"{listed(begin)} includes the time in which its resource had no work."
        )
    return timed, guessed, notes


def score(
    text: str,
    log: EventLog,
    pools: Pools,
    parallel: FrozenSet[FrozenSet[str]],
    seed: int = SEED,
    fields: bool = True,
    batches: Optional[Mapping[str, Batch]] = None,
) -> Tuple[Comparison, Waits, List[str]]:
    """
    Runs a blueprint once, and compares its records with the log.

    Args:
        text: The blueprint.
        log: The log, with the activity names of the blueprint.
        pools: The pools, by the name of their resource in the blueprint.
        parallel: The pairs of activities that do not wait for each other.
        seed: The seed of the run.
        fields: Whether to compare the fields of the records too.
        batches: The rule of each activity that is done for several cases at once.

    Returns:
        Tuple[Comparison, Waits, List[str]]: The comparison, the waits of the run, and
            what the reader must know about it.

    Raises:
        ValueError: If no activity ended in the run.
    """
    simulated = run_of(text, log.zone, pools, seed)
    # Only the times that the log has are compared, because the others are estimates
    same = simulated.reduced(starts=log.has_starts, enabled=log.has_enabled)
    comparison = compare_logs(log, same, pools=pool_table(pools) or None, fields=fields)
    waits = measure_waits(simulated, pools, parallel, batches=batches)
    notes = []
    unfinished = simulated.left_out.get("not finished", 0)
    if unfinished:
        notes.append(
            f"{unfinished} activities of the run had not finished when it ended, so the "
            "model may have too little capacity."
        )
    return comparison, waits, notes


def run_of(text: str, zone: tzinfo, pools: Pools, seed: int) -> EventLog:
    """
    Runs a blueprint, and names the pool of each activity of the run.

    Args:
        text: The blueprint.
        zone: The time zone of the log.
        pools: The pools, by the name of their resource in the blueprint.
        seed: The seed of the run.

    Returns:
        EventLog: The activities that ended.

    Raises:
        ValueError: If no activity ended in the run.
    """
    simulated = simulate(text, zone, seed)
    if not simulated.activities:
        raise ValueError("no activity ended in the run")
    # A payload does not always name the resource
    return replace(
        simulated,
        activities=tuple(
            replace(each, resource=each.resource or pools.of.get(each.name))
            for each in simulated.activities
        ),
    )


def _places(log: EventLog) -> Dict[str, float]:
    """The mean place of each activity in its case."""
    places: Dict[str, List[int]] = defaultdict(list)
    for case in log.cases().values():
        for place, each in enumerate(case):
            places[each.name].append(place)
    return {name: sum(found) / len(found) for name, found in places.items()}


class _Model:
    """Puts the measurements into the sections of a blueprint."""

    def __init__(
        self,
        found: Discovery,
        clocks: Clocks,
        replay: Optional[Replay] = None,
        least: float = 0.0,
    ):
        self._found = found
        self._workers = found.workers or Workers()
        self._times = Timetable(
            found.arrivals,
            found.pools,
            clocks,
            SIM_ID,
            _ARRIVAL,
            replay,
            least,
            self._workers,
        )

    def sections(self) -> Dict[str, Any]:
        """The blueprint."""
        return {
            "simulation": {
                "sim_id": SIM_ID,
                "factor": 0,
                "random_seed": SEED,
                **self._times.simulation(),
            },
            "resources": self._resources(),
            "services": self._services(),
            "arrivals": {_ARRIVAL: self._arrival()},
            "tasks": self._tasks(),
            "scenario": self._times.scenario(),
            "run": self._times.run(),
        }

    def _resources(self) -> Dict[str, Any]:
        found: Dict[str, Any] = {}
        for name, pool in self._found.pools.pools.items():
            if name in self._workers.pools:
                found[name] = {"units": self._units(name)}
            else:
                now = self._times.capacity(name)
                found[name] = {"current_cap": now, "max_cap": max(pool.capacity)}
            if name in self._priorities():
                found[name]["queue"] = "priority"
        return found

    def _units(self, pool: str) -> Dict[str, Any]:
        units: Dict[str, Any] = {}
        for worker in self._workers.pools[pool]:
            units[worker.name] = {"speed": worker.speed} if worker.speed != 1 else {}
            if not self._times.on_duty(worker):
                units[worker.name]["on_duty"] = False
        return units

    def _priorities(self) -> Mapping[str, Priority]:
        waits = self._found.waits
        return {} if waits is None else waits.priorities

    def _services(self) -> Dict[str, Any]:
        layout, waits = self._found.layout, self._found.waits
        services = {
            layout.names[name]: dict(times.settings)
            for name, times in self._found.services.times.items()
            if name in layout.names
        }
        if waits is not None:
            for name, times in waits.delays.items():
                services[layout.delays[name]] = dict(times.settings)
        return services

    def _tasks(self) -> Dict[str, Any]:
        layout, pools = self._found.layout, self._found.pools
        activity_of = {task: name for name, task in layout.names.items()}
        services = self._services()
        tasks = {}
        for name, body in layout.tasks.items():
            task: Dict[str, Any] = {}
            activity = activity_of.get(name)
            if name in services:
                task["service"] = name
            pool = pools.of.get(activity) if activity is not None else None
            payload = body["payload"]
            if activity is not None and pool is not None:
                task["resource"] = pool
                if name not in services:
                    task["service_time"] = 0
                payload = {**payload, "resource": pool}
                priority = self._priority_of(pool, activity)
                if priority is not None:
                    task["priority"] = priority
            batch = self._found.batches.get(activity or "")
            if batch is not None:
                task |= self._batch(batch, pool)
            fields = {} if activity is None else self._fields(activity)
            task |= {
                key: fields[key] for key in ("attributes", "vars") if key in fields
            }
            task["payload"] = payload and {**payload, **fields.get("payload", {})}
            if "gen" in (task["payload"] or {}):
                task["payload"] = {"gen": "object", "fields": task["payload"]}
            task |= {key: fields[key] for key in ("set",) if key in fields}
            task |= {key: body[key] for key in ("wait", "next") if key in body}
            tasks[name] = task
        return tasks

    def _batch(self, batch: Batch, pool: Optional[str]) -> Dict[str, Any]:
        found: Dict[str, Any] = {}
        if batch.rule == FREE:
            capacity = self._found.pools.pools[pool or ""].capacity
            units = (
                str(capacity[0])
                if len(set(capacity)) == 1
                else f'registry["{SIM_ID}.resources.{pool}.current_cap"]'
            )
            found["wait"] = {"condition": f"users.{pool} < {units}"}
        settings: Dict[str, Any] = {"size": batch.size}
        if batch.timeout is not None:
            settings["timeout"] = short(batch.timeout)
        return {**found, "batch": {**settings, "started": "service"}}

    def _fields(self, activity: str) -> Mapping[str, Any]:
        """What the task of an activity has for the other columns of the log."""
        if self._found.payloads is not None:
            return self._found.payloads.tasks[activity]
        # An attribute with the name of a field of the payload would replace it
        shares = [name for name in self._found.attributes.shares if name not in OWN]
        return {"attributes": shares} if shares else {}

    def _priority_of(self, pool: str, activity: str) -> Any:
        found = self._priorities().get(pool)
        if found is None:
            return None
        if found.key is None:
            return found.level(activity)
        levels = {
            value: found.level(activity, value)
            for value in self._found.attributes.shares[found.key]
        }
        # The most frequent level needs no condition
        common = Counter(levels.values()).most_common(1)[0][0]
        text = str(common)
        for value, level in levels.items():
            if level != common:
                text = f"{level} if attr.{found.key} == {value!r} else {text}"
        return common if text == str(common) else text

    def _arrival(self) -> Dict[str, Any]:
        arrival = self._times.arrival()
        shares = self._found.attributes.shares
        if self._found.payloads is not None:
            parts = self._found.payloads.arrival
            arrival |= {name: part for name, part in parts.items() if part}
        elif shares:
            arrival["attributes"] = {
                name: {"gen": "weighted", "options": dict(counts)}
                for name, counts in shares.items()
            }
        arrival["spawn"] = self._found.layout.first
        return arrival
