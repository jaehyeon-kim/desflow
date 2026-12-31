"""Discovers a blueprint from an event log: its tasks, and the numbers measured on it."""

from collections import Counter, defaultdict
from dataclasses import dataclass, field, replace
from datetime import tzinfo
from typing import (
    Any,
    Collection,
    Dict,
    FrozenSet,
    Iterator,
    List,
    Mapping,
    Optional,
    Set,
    Tuple,
)

from desflow.mining.batches import (
    FREE,
    Batch,
    batch_rules,
    find_batched,
    group_batches,
    one_after_another,
    one_for_each,
    with_one_start,
)
from desflow.mining.blueprint import as_written, simulate, to_yaml
from desflow.mining.compare import Comparison, compare_logs
from desflow.mining.events import Activity, EventLog
from desflow.mining.fields import Limits, labelled, shared_columns, typed, with_columns
from desflow.mining.layout import Layout, free_name, lay_out, plain_name, plain_names
from desflow.mining.miner import Order, discover_order
from desflow.mining.numbers import (
    Arrivals,
    Services,
    concurrent,
    estimate_starts,
    measure_arrivals,
    measure_services,
    short,
    time_step,
)
from desflow.mining.open_cases import (
    RUNS,
    OpenCases,
    Positions,
    cut,
    parted,
    still_open,
    with_ends,
)
from desflow.mining.parts import (
    ITEM,
    Part,
    begin_task,
    beside,
    count_items,
    group_names,
    item_task,
    of_cases,
    of_items,
    wait_for,
    with_case_attributes,
    with_enabled,
    with_groups,
    with_items,
    with_spans,
    write_count,
)
from desflow.mining.payloads import OWN, Payloads, Places, can_end, check_copied
from desflow.mining.pools import Pools, find_pools, pool_table
from desflow.mining.report import listed
from desflow.mining.rules import Attributes, Rule, branch_rules, case_attributes
from desflow.mining.settings import Settings
from desflow.mining.timetable import Begin, Replay, Timetable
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
        parts: The flows of the items of a case, for a log with several kinds of object.
        opened: The open cases that a run starts with, or None when it starts empty.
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
    parts: Tuple[Part, ...] = ()
    opened: Optional[OpenCases] = None

    @property
    def names(self) -> Dict[str, str]:
        """The task of each activity, for those of the items too."""
        groups = {part.group for part in self.parts}
        layouts = (self.layout, *(part.layout for part in self.parts))
        return {
            name: task
            for each in layouts
            for name, task in each.names.items()
            if name not in groups
        }

    @property
    def delays(self) -> Dict[str, str]:
        """The task of the delay before an activity, for those of the items too."""
        layouts = (self.layout, *(part.layout for part in self.parts))
        return {name: task for each in layouts for name, task in each.delays.items()}


@dataclass
class _Flow:
    """What the cases do, or the items of one kind, while its tasks are written."""

    log: EventLog
    tree: Node
    order: Order
    attributes: Attributes
    places: Optional[Places]
    groups: FrozenSet[str]
    rules: Dict[int, List[Rule]] = field(default_factory=dict)
    fields: Optional[Payloads] = None
    layout: Layout = Layout("", {}, {}, {})

    @classmethod
    def of(
        cls,
        log: EventLog,
        order: Order,
        payloads: bool,
        groups: Collection[str] = (),
    ) -> "_Flow":
        attributes = case_attributes(log)
        places = Places(log, attributes) if payloads else None
        attributes = attributes if places is None else places.attributes
        return cls(log, order.tree, order, attributes, places, frozenset(groups))

    def write(
        self,
        names: Mapping[str, str],
        delays: Collection[str],
        keys: Collection[str],
        taken: Collection[str] = (),
    ) -> None:
        """Finds the rules of the routes, and writes the tasks and the fields.

        Args:
            names: The task of each activity.
            delays: The activities that a delay comes before.
            keys: The attributes that a priority reads.
            taken: The names of the tasks that were written before.
        """
        delayed = [name for name in delays if name in self.tree.activities()]
        changing = None if self.places is None else self.places.changing()
        rules = branch_rules(self.tree, self.log, self.attributes, changing)

        def laid_out() -> Layout:
            return lay_out(
                self.tree,
                _places(self.log),
                rules=rules,
                delayed=delayed,
                names=names,
                taken=taken,
            )

        self.layout = laid_out()
        while self.places is not None and changing is not None:
            read = {n for each in rules.values() for rule in each for n in rule.names}
            tasks = {
                name: task
                for name, task in self.layout.names.items()
                if name not in self.groups
            }
            self.fields = self.places.write(read | set(keys), tasks)
            endless = [
                id(node)
                for node in _loops(self.tree)
                if id(node) in rules
                and not can_end(
                    rules[id(node)],
                    changing.set_by,
                    node.activities(),
                    self.fields.tasks,
                )
            ]
            if not endless:
                break
            # The ends of these loops are decided by their shares
            rules = {node: each for node, each in rules.items() if node not in endless}
            self.layout = laid_out()
        self.rules = rules

    @property
    def values(self) -> Set[str]:
        """The names of what a case or an item holds."""
        if self.places is None:
            return set(self.attributes.shares)
        arrival = {} if self.fields is None else self.fields.arrival
        names = {name for part in arrival.values() for name in part}
        return names | {spot.name for spot in self.places.spots}

    def carried(
        self, ended: Mapping[str, List[Activity]], begun: Mapping[str, List[Activity]]
    ) -> Dict[str, Dict[str, Any]]:
        """The attributes that each open case carries, as its last record has them.

        Args:
            ended: The activities of each case that ended.
            begun: Those that are under way.
        """
        if self.places is None:
            columns = {name: name for name in self.attributes.shares}
            marks: Dict[str, str] = {}
        else:
            assert self.fields is not None  # the flow was written
            columns, marks = self.places.carried(self.fields.arrival["attributes"])
        found: Dict[str, Dict[str, Any]] = {}
        for case in {*ended, *begun}:
            done = sorted(ended.get(case, ()), key=lambda each: each.end)
            held: Dict[str, Any] = {}
            for each in (*done, *begun.get(case, ())):
                held |= {k: v for k, v in each.data.items() if k in columns}
            found[case] = {columns[k]: v for k, v in held.items()}
            if done:
                found[case] |= {
                    mark: held.get(column) is None and column not in held
                    for column, mark in marks.items()
                }
        return found

    def part(
        self, kind: str, group: str, cases: "_Flow", taken: Collection[str]
    ) -> Part:
        """The flow of the items of a kind.

        Args:
            kind: The kind.
            group: The activity that stands for them in the order of the cases.
            cases: The flow of the cases.
            taken: The names of the tasks that were written before.
        """
        plain = plain_name(kind)
        drawn: Mapping[str, Any] = self.attributes.shares
        if self.fields is not None:
            drawn = self.fields.arrival["attributes"]
        tasks = {*taken, *self.layout.tasks}
        return Part(
            kind,
            group,
            self.order,
            self.layout,
            self.attributes,
            self.fields,
            count=free_name(f"{plain}_count", cases.values),
            number=free_name("number", self.values),
            begin=free_name(f"each_{plain}", tasks) if drawn else None,
            counts=count_items(self.log, kind),
        )


def _orders(
    log: EventLog, groups: Mapping[str, str], settings: Settings
) -> Tuple[Order, Dict[str, Order]]:
    """The order of the cases, and that of each kind of item which is in it."""
    noise, overlap = settings.noise, settings.overlap
    cases = of_cases(log)
    near = beside(cases, groups.values(), overlap)
    order = discover_order(cases, noise=noise, overlap=overlap, beside=near)
    return order, {
        kind: discover_order(of_items(log, kind), noise=noise, overlap=overlap)
        for kind, group in groups.items()
        if group not in order.lost
    }


def discover(
    log: EventLog,
    *,
    settings: Settings = Settings(),
    source: str = "",
    run: bool = True,
    payloads: bool = True,
    open_at: Optional[float] = None,
) -> Discovery:
    """
    Discovers a blueprint from an event log.

    Args:
        log: The log. One without start times gets estimated ones.
        settings: The limits with which the model is discovered.
        source: The name of the log, for the comment at the top of the blueprint.
        run: Whether to run the blueprint and compare its records with the log.
        payloads: Whether to write the other columns of the log as fields.
        open_at: Has the blueprint start at this time, in seconds since 1970, with
            the cases that are open then. Nothing later is read from the log.

    Returns:
        Discovery: The blueprint and the measurements.

    Raises:
        ValueError: If the log has no activity or only one case, a field would hold a
            value that too few cases share, or no case had ended at `open_at`.
    """
    if not log.activities:
        raise ValueError("the log has no activity that ended")
    known: Collection[str] = ()
    if open_at is not None:
        known = (opened := cut(log, open_at)).cases
        log = opened.done
    if payloads:
        original = typed(log)
        columns = shared_columns(original)
        rare = {name for each in original.activities for name in each.data} - columns
        log = labelled(with_columns(original, columns) if rare else original)
    begun: Dict[str, List[Activity]] = {}
    ended = log
    if open_at is not None:
        log, begun = parted(log)
        of_open = still_open(log, open_at, known)
        ended = _of(log, {each.case for each in log.activities} - of_open)
        if not ended.activities:
            raise ValueError("no case had ended at that time, so no order can be found")
        if payloads:
            original, _ = parted(original)
    groups = group_names(log)
    joint = with_groups(log, groups)
    order, orders = _orders(joint if open_at is None else ended, groups, settings)
    lost = {name for each in (order, *orders.values()) for name in each.lost}
    lost |= {name for name, kind in log.items.kinds.items() if kind not in orders}
    parallel = frozenset().union(
        *(
            frozenset(concurrent(each.tree)) | each.parallel
            for each in (order, *orders.values())
        )
    )
    notes = [*log.notes]
    if open_at is not None:
        # Only open cases have done these, so no order holds them
        rare_steps = {each.name for each in log.activities} - {
            each.name for each in ended.activities
        }
        if rare_steps:
            log = joint = log.without(rare_steps)
            notes.append(
                f"No case that has ended did {listed(sorted(rare_steps))}, so the "
                "blueprint does not have it."
            )
    joint = with_enabled(joint, groups, parallel)
    timed, guessed, more = with_starts(joint, parallel, groups.values())
    notes += more
    notes += [
        f"The blueprint leaves out {kind}, because no order was found that has it."
        for kind in groups
        if kind not in orders
    ]
    batched, unclear = (names - lost for names in find_batched(log))
    if unclear:
        notes.append(
            f"Many cases of {listed(sorted(unclear))} begin and end together, but "
            + (
                f"the times of the log are rounded to {_step_text(log)}"
                if time_step(log) >= 60
                else "their resource starts others at the same time"
            )
            + ". So the log does not show whether these were batches, and the blueprint "
            "has none."
        )
    if batched and not log.has_starts and time_step(log) >= 60:
        notes.append(
            "The log has no start times, and its end times are rounded to "
            f"{_step_text(log)}. Cases of {listed(sorted(batched))} that were done one "
            "after another in that time look like one batch."
        )
    timed, guessed = with_one_start(joint, timed, guessed, batched)
    timed, guessed = with_spans(timed, guessed, groups)
    grouped = group_batches(timed, batched)
    # A batch takes its resource once, for one service
    single, unknown = one_for_each(timed, guessed, grouped, groups.values())
    if log.has_starts or any(each.resource for each in log.activities):
        pools = find_pools(single, settings)
    else:
        pools = Pools({}, {}, assumed=True)
    flows = {
        kind: _Flow.of(of_items(log, kind), each, payloads)
        for kind, each in orders.items()
    }
    main = _Flow.of(
        of_cases(joint) if open_at is None else ended,
        order,
        payloads,
        groups.values(),
    )
    ready = ready_times(timed, parallel)
    batches = batch_rules(timed, grouped, pools, ready)
    for name, count in one_after_another(timed, ready, batched, pools).items():
        notes.append(
            f"{count} cases of {name} were saved up and then done one after another. The "
            "blueprint does not have this: it starts each one when its resource is free."
        )
    workers = None
    if settings.workers_differ:
        workers = find_workers(
            single,
            pools,
            unknown,
            named=not payloads,
            fixed=_free_pools(batches, pools),
        )
    speeds = None if workers is None else workers.speeds
    services = measure_services(single, pools, unknown, speeds)
    waits = measure_waits(
        timed,
        pools,
        parallel,
        guessed=guessed,
        attributes=with_case_attributes(
            log,
            main.attributes
            if open_at is None
            else replace(main.attributes, cases=case_attributes(log).cases),
            {kind: each.attributes for kind, each in flows.items()},
        ),
        settings=settings,
        batches=batches,
        groups=groups.values(),
    )
    # An activity that is not in the tree has no task that a delay could come before
    in_tree = {k: v for k, v in waits.delays.items() if k not in lost}
    waits = replace(waits, delays=in_tree)
    arrivals = measure_arrivals(of_cases(timed), settings.arrival_period)
    if arrivals.count == 1:
        raise ValueError(
            "the log has one case, so it does not show how often a case arrives. Give a "
            "log with more cases, or name the column that tells them apart with --case"
        )
    # A task has one name in the whole blueprint
    names = plain_names(
        sorted({n for each in (main, *flows.values()) for n in each.tree.activities()})
    )
    keys = {each.key for each in waits.priorities.values() if each.key is not None}
    main.write(names, waits.delays, {key for key in keys if not key.startswith(ITEM)})
    taken = set(main.layout.tasks)
    parts = []
    for kind, flow in flows.items():
        own = {key.removeprefix(ITEM) for key in keys if key.startswith(ITEM)}
        flow.write(names, waits.delays, own, taken)
        part = flow.part(kind, groups[kind], main, taken | names.keys())
        parts.append(part)
        taken |= {*flow.layout.tasks, *([part.begin] if part.begin else [])}
    if payloads:
        tested = {
            str(number): value
            for number, value in enumerate(
                value
                for flow in (main, *flows.values())
                for each in flow.rules.values()
                for rule in each
                for _, _, value in rule.tests
            )
        }
        written: Dict[str, Any] = {"the routes": {"conditions": tested}}
        for kind, flow in (("arrival", main), *flows.items()):
            assert flow.fields is not None  # there are payloads
            written |= {f"the {kind}": dict(flow.fields.arrival), **flow.fields.tasks}
            notes += flow.fields.notes
        check_copied(written, original, log, Limits.cases)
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
        main.layout,
        pools,
        services,
        arrivals,
        main.attributes,
        waits,
        payloads=main.fields,
        workers=workers,
        batches=batches,
        parts=tuple(parts),
    )
    trial = _Model(found, Clocks(log.zone)).sections()
    blueprint = trial
    if open_at is not None:
        positions = Positions(
            main.layout,
            set(services.times),
            set(batches),
            pools,
            workers or Workers(),
            open_at,
            log.zone,
        )
        done = {case: each for case, each in log.cases().items() if case in of_open}
        start = positions.of(done, begun, main.carried(done, begun))
        found = replace(found, opened=start)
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
        # The past is compared with a model that starts empty, as the log did
        comparison, simulated_waits, more = score(
            text if found.opened is None else to_yaml(as_written(trial)),
            ended,
            pools,
            parallel,
            fields=payloads,
            batches=batches,
        )
    except Exception as exc:  # a wrong time in the log can stop the run
        return replace(found, notes=(*found.notes, f"The blueprint was not run: {exc}"))
    if found.opened is not None:
        try:
            seeds = range(SEED, SEED + RUNS)
            runs = (simulate(text, log.zone, seed) for seed in seeds)
            found = replace(found, opened=with_ends(found.opened, runs))
        except Exception as exc:
            more.append(f"The blueprint was not run from its open cases: {exc}")
    return replace(
        found,
        comparison=comparison,
        simulated_waits=simulated_waits,
        notes=(*found.notes, *more),
    )


def _step_text(log: EventLog) -> str:
    texts = {1: "a second", 60: "a minute", 900: "a quarter of an hour"}
    return {**texts, 3600: "an hour", 86400: "a day"}[int(time_step(log))]


def _of(log: EventLog, cases: Collection[str]) -> EventLog:
    kept = tuple(each for each in log.activities if each.case in cases)
    return replace(log, activities=kept)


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
    log: EventLog,
    parallel: FrozenSet[FrozenSet[str]],
    groups: Collection[str] = (),
) -> Tuple[EventLog, FrozenSet[int], List[str]]:
    """
    Estimates the start times that a log does not have.

    Args:
        log: The log.
        parallel: The pairs of activities that do not wait for each other.
        groups: The activities that stand for all items of a case.

    Returns:
        Tuple[EventLog, FrozenSet[int], List[str]]: The log with a start time for each
            activity, the places of those that are not known, and what the reader must
            know about the estimates.
    """
    if log.has_starts:
        first = (case[0] for case in log.cases().values())
        if all(each.enabled is not None or each.name in groups for each in first):
            return log, frozenset(), []
        return (
            log,
            frozenset(),
            [
                "The log does not show when a case arrived, so each case arrives when its "
                "first activity starts. A wait before that activity is not in the "
                "blueprint. If the log has the time of arrival, name its column with "
                "`--enabled`."
            ],
        )
    timed, guessed = estimate_starts(log, set(parallel))
    own = [each for each in log.activities if each.name not in groups]
    missing = sum(1 for each in own if each.start is None)
    notes = [
        f"{missing} of {len(own)} start times are missing. Each is "
        "estimated as the later of two times: when the activity before it ended, "
        "and when its resource ended its last work. If the log has them, name their "
        "column with `--start`."
    ]
    if all(each.resource is None for each in log.activities):
        notes.append(
            "The log names no resource, so an estimated service time includes the "
            "time the case waited. If the log has it, name its column with `--resource`."
        )
        return timed, guessed, notes
    count = Counter(each.name for each in own)
    firsts = Counter(
        case[0].name
        for case in log.cases().values()
        if case[0].name not in groups and case[0].enabled is None
    )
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
    simulated = run_of(text, log.zone, pools, seed, log.items.kinds)
    # Only the times that the log has are compared, because the others are estimates
    same = simulated.reduced(starts=log.has_starts, enabled=log.has_enabled)
    comparison = compare_logs(log, same, pools=pool_table(pools) or None, fields=fields)
    groups = group_names(log)
    waits = measure_waits(
        with_groups(simulated, groups),
        pools,
        parallel,
        batches=batches,
        groups=groups.values(),
    )
    notes = []
    unfinished = simulated.left_out.get("not finished", 0)
    if unfinished:
        notes.append(
            f"{unfinished} activities of the run had not finished when it ended, so the "
            "model may have too little capacity."
        )
    return comparison, waits, notes


def run_of(
    text: str,
    zone: tzinfo,
    pools: Pools,
    seed: int,
    kinds: Optional[Mapping[str, str]] = None,
) -> EventLog:
    """
    Runs a blueprint, and names the pool of each activity of the run.

    Args:
        text: The blueprint.
        zone: The time zone of the log.
        pools: The pools, by the name of their resource in the blueprint.
        seed: The seed of the run.
        kinds: The kind of item that does each activity which no case does itself.

    Returns:
        EventLog: The activities that ended.

    Raises:
        ValueError: If no activity ended in the run.
    """
    simulated = with_items(simulate(text, zone, seed), kinds or {})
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
        self._names = found.names
        self._times = Timetable(
            found.arrivals,
            found.pools,
            clocks,
            SIM_ID,
            _ARRIVAL,
            replay,
            least,
            self._workers,
            None
            if found.opened is None
            else Begin(found.opened.at, found.opened.serving, found.opened.on),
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
            "start_state": self._start_state(),
            "tasks": self._tasks(),
            "scenario": self._times.scenario(),
            "run": self._times.run(),
        }

    def _start_state(self) -> Dict[str, Any]:
        opened = self._found.opened
        if opened is None or not opened.entities:
            return {}
        return {"entities": [dict(each) for each in opened.entities]}

    def _resources(self) -> Dict[str, Any]:
        found: Dict[str, Any] = {}
        for name, pool in self._found.pools.pools.items():
            if name in self._workers.pools:
                found[name] = {"units": self._units(name)}
            else:
                now = self._times.capacity(name)
                most = max(now, *pool.capacity)
                found[name] = {"current_cap": now, "max_cap": most}
            if name in self._priorities():
                found[name]["queue"] = "priority"
        return found

    def _units(self, pool: str) -> Dict[str, Any]:
        units: Dict[str, Any] = {}
        for worker in self._workers.pools[pool]:
            units[worker.name] = {"speed": worker.speed} if worker.speed != 1 else {}
            if not self._times.on_duty(pool, worker):
                units[worker.name]["on_duty"] = False
            if worker.skills:
                units[worker.name]["skills"] = [
                    # An activity without a task keeps the name of the log
                    self._names.get(each, each)
                    for each in worker.skills
                ]
        return units

    def _priorities(self) -> Mapping[str, Priority]:
        waits = self._found.waits
        return {} if waits is None else waits.priorities

    def _services(self) -> Dict[str, Any]:
        names, delays, waits = self._names, self._found.delays, self._found.waits
        services = {
            names[name]: dict(times.settings)
            for name, times in self._found.services.times.items()
            if name in names
        }
        if waits is not None:
            for name, times in waits.delays.items():
                services[delays[name]] = dict(times.settings)
        return services

    def _tasks(self) -> Dict[str, Any]:
        services = self._services()
        groups = {part.group: part for part in self._found.parts}
        activity_of = {task: name for name, task in self._found.layout.names.items()}
        tasks = {}
        for name, body in self._found.layout.tasks.items():
            activity = activity_of.get(name)
            if activity in groups:
                wait = {"wait": wait_for(groups[activity]), "payload": None}
                tasks[name] = {
                    **wait,
                    **({"next": body["next"]} if "next" in body else {}),
                }
            else:
                task = self._task(name, body, activity, services, None)
                tasks[name] = _whole_payload(task)
        if self._found.opened is not None:
            tasks |= {k: dict(each) for k, each in self._found.opened.tasks.items()}
        for part in self._found.parts:
            if part.begin is not None:
                tasks[part.begin] = begin_task(part)
            activity_of = {task: name for name, task in part.layout.names.items()}
            for name, body in part.layout.tasks.items():
                task = self._task(name, body, activity_of.get(name), services, part)
                tasks[name] = _whole_payload(item_task(task, part))
        return tasks

    def _task(
        self,
        name: str,
        body: Mapping[str, Any],
        activity: Optional[str],
        services: Mapping[str, Any],
        part: Optional[Part],
    ) -> Dict[str, Any]:
        """A task, with the values of an item written as those of a case."""
        pools = self._found.pools
        task: Dict[str, Any] = {}
        if name in services:
            task["service"] = name
        pool = pools.of.get(activity) if activity is not None else None
        payload = body["payload"]
        if activity is not None and pool is not None:
            task["resource"] = pool
            if self._workers.needs_skill(pool, activity):
                task["skill"] = repr(name)
            if name not in services:
                task["service_time"] = 0
            payload = {**payload, "resource": pool}
            priority = self._priority_of(pool, activity, part)
            if priority is not None:
                task["priority"] = priority
        batch = self._found.batches.get(activity or "")
        if batch is not None:
            task |= self._batch(batch, pool)
        fields = {} if activity is None else self._fields(activity, part)
        task |= {key: fields[key] for key in ("attributes", "vars") if key in fields}
        task["payload"] = payload and {**payload, **fields.get("payload", {})}
        task |= {key: fields[key] for key in ("set",) if key in fields}
        task |= {key: body[key] for key in ("wait", "next") if key in body}
        return task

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

    def _fields(self, activity: str, part: Optional[Part]) -> Mapping[str, Any]:
        """What the task of an activity has for the other columns of the log."""
        flow = self._found if part is None else part
        if flow.payloads is not None:
            return flow.payloads.tasks[activity]
        # An attribute with the name of a field of the payload would replace it
        shares = [name for name in flow.attributes.shares if name not in OWN]
        return {"attributes": shares} if shares else {}

    def _priority_of(self, pool: str, activity: str, part: Optional[Part]) -> Any:
        found = self._priorities().get(pool)
        if found is None:
            return None
        key, shares = found.key, self._found.attributes.shares
        reader = f"attr.{key}"
        if key is not None and key.startswith(ITEM):
            # Only an item has it, so a case has one level
            reader, key = key, key.removeprefix(ITEM)
            shares = {} if part is None else part.attributes.shares
        if key is None or key not in shares:
            return found.level(activity)
        levels = {value: found.level(activity, value) for value in shares[key]}
        # The most frequent level needs no condition
        common = Counter(levels.values()).most_common(1)[0][0]
        text = str(common)
        for value, level in levels.items():
            if level != common:
                text = f"{level} if {reader} == {value!r} else {text}"
        return common if text == str(common) else text

    def _arrival(self) -> Dict[str, Any]:
        arrival = self._times.arrival()
        shares = self._found.attributes.shares
        if self._found.payloads is not None:
            fields = self._found.payloads.arrival
            arrival |= {name: part for name, part in fields.items() if part}
        elif shares:
            arrival["attributes"] = {
                name: {"gen": "weighted", "options": dict(counts)}
                for name, counts in shares.items()
            }
        counts = {part.count: write_count(part.counts) for part in self._found.parts}
        if counts:
            arrival["attributes"] = {**arrival.get("attributes", {}), **counts}
        arrival["spawn"] = self._found.layout.first
        return arrival


def _whole_payload(task: Dict[str, Any]) -> Dict[str, Any]:
    """A task whose payload is not read as a generator when a field is called `gen`."""
    if "gen" in (task["payload"] or {}):
        task["payload"] = {"gen": "object", "fields": task["payload"]}
    return task
