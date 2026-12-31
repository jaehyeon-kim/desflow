"""The checks of a model that is split into runs in step, made before any run starts.

Each run has a copy of the whole model. A part that the runs would have to share, such as
a queue or a variable that a task changes, gives wrong records without an error, so a
part without a rule in the split is refused here. Each check gives the place in a
blueprint and the message, and its caller raises the error in its own form.
"""

from typing import (
    TYPE_CHECKING,
    Any,
    Dict,
    Iterable,
    Iterator,
    List,
    Mapping,
    NamedTuple,
    Optional,
    Set,
    Tuple,
)

from desflow.builder.model_checks import generator_reads, on_actions, written_paths
from desflow.builder.task_checks import builder_value, generator_expressions
from desflow.connectors.decisions.python import PythonDecisions
from desflow.core.decisions import DecisionLog
from desflow.core.expressions import ANY_NAME, Expression
from desflow.models.split import SPLIT_LISTS, Split
from desflow.utils import suggestion
from desflow.values.check import generators_in, task_value_places
from desflow.values.models import Aggregate, Gen, Lookup, Param, Row

if TYPE_CHECKING:
    from desflow.builder.arrivals import ArrivalPlan, Arrivals
    from desflow.builder.runs import Parts
    from desflow.builder.task import TaskSpec
    from desflow.core.registry import SimulationRegistry

# The section of a blueprint for each kind of registry path whose name is another word
_SECTIONS = {"arrival": "arrivals", "service": "services", "breakdowns": "resources"}

# What each part that runs cannot share is, for the messages
_NOT_SHARED = {
    "resources": "a queue",
    "stores": "a store",
    "containers": "a container",
    "signals": "a signal",
    "arrivals": "an arrival",
    "services": "a service",
}


# The actions on the running instances of a task, with the word for each
_REACHING = {"interrupt": "interrupts", "resume": "resumes"}


# What an expression reads that is as it is now in one run, with the kinds of part whose
# names it takes
_LIVE = {
    "level": ("containers", "stores"),
    "users": ("resources",),
    "queue": ("resources",),
    "held": ("resources",),
    "waiting": ("resources",),
    "putters": ("stores", "containers"),
    "getters": ("stores", "containers"),
    "putting": ("stores", "containers"),
    "getting": ("stores", "containers"),
    "count": ("stores",),
    "items": ("stores",),
    "signal": ("signals",),
    "running": ("tasks",),
}


class SplitProblem(NamedTuple):
    """What is wrong with a split.

    Attributes:
        where: The place in a blueprint, as its keys.
        message: The message.
    """

    where: Tuple[Any, ...]
    message: str


class SplitRefused(ValueError):
    """A model that cannot be split as it says, found before any run starts."""


def part_of_path(sim_id: str, path: str) -> str:
    """The part of a model that a registry path belongs to, such as `resources.packers`
    for `Shop.resources.packers.current_cap`.

    Args:
        sim_id: The model's `sim_id`.
        path: The path.
    """
    section, _, rest = path.removeprefix(f"{sim_id}.").partition(".")
    if section != "variables":
        rest = rest.partition(".")[0]
    return f"{_SECTIONS.get(section, section)}.{rest}"


def paths_read(value: Any) -> List[str]:
    """The registry paths that a value reads when it is evaluated.

    Args:
        value: The value, as a model gives it.
    """
    paths = [each.path for _path, each in generators_in(value, (Param,))]
    for expression in _all_expressions(value):
        paths += sorted(expression.references["registry"])
    return paths


def arrival_names(arrivals: "Arrivals") -> List[str]:
    """The names of a model's arrivals, those that start a task first.

    Args:
        arrivals: The arrivals.
    """
    # A replay without a distribution and a task is there for `wait_for_arrival` alone
    return list(dict.fromkeys([*arrivals.spawns, *arrivals.configs, *arrivals.replays]))


def settings_problem(
    split: Split,
    *,
    until: Any,
    stop: Any = None,
    segments: Any = None,
    steps: bool = False,
    factor: float = 0.0,
    go_live_at: Any = None,
) -> Optional[SplitProblem]:
    """What the settings of a run hold that a split does not take, or None.

    Args:
        split: The split.
        until: The end of the run.
        stop: The stop condition of the run.
        segments: The segments of the run.
        steps: Whether the run publishes a reading after each event.
        factor: The pace of the run.
        go_live_at: When the run goes on in real time.
    """
    for key, given in (("stop", stop), ("segments", segments), ("steps", steps)):
        if given:
            return SplitProblem(
                ("run", key),
                f"run.split does not take run.{key}: one run would end while the "
                f"others go on"
                if key == "stop"
                else f"run.split does not take run.{key}: the runs already stop at the "
                f"end of each window",
            )
    if split.window is None:
        return SplitProblem(
            ("run", "split"),
            "run.split needs window: how much simulated time passes before a run sees "
            "the changes of the others, such as 1 hour",
        )
    if until is None or until == float("inf"):
        return SplitProblem(
            ("run", "split"),
            "run.split needs run.until, so that all runs end at the same time",
        )
    if factor > 0 or go_live_at is not None:
        return SplitProblem(
            ("simulation", "factor" if factor > 0 else "go_live_at"),
            "run.split runs as fast as it can, so it needs factor: 0 and no go_live_at",
        )
    return None


def model_problem(
    split: Split, parts: "Parts", sim_id: str, registry: "SimulationRegistry"
) -> Optional[SplitProblem]:
    """What a model holds that has no rule in its split, or that no rule can share, or
    None.

    Args:
        split: The split.
        parts: The parts of the model.
        sim_id: The model's `sim_id`.
        registry: A registry with the paths that a run registers.
    """
    checks = _ModelSplit(split, parts, sim_id, registry)
    return next(checks.problems(), None)


class _ModelSplit:
    """One model and its split, while they are checked."""

    def __init__(
        self,
        split: Split,
        parts: "Parts",
        sim_id: str,
        registry: "SimulationRegistry",
    ):
        self.split = split
        self.parts = parts
        self.sim_id = sim_id
        self.registry = registry
        prefix = f"{sim_id}.variables."
        self.known: Dict[str, List[str]] = {
            "tasks": list(parts.tasks.specs),
            "variables": [
                path.removeprefix(prefix)
                for path in registry.paths()
                if path.startswith(prefix)
            ],
            "arrivals": arrival_names(parts.arrivals),
            "resources": list(parts.holders.resources_config),
            "stores": list(parts.holders.stores_config),
            "containers": list(parts.holders.containers_config),
            "signals": list(parts.signals.entries),
            "services": list(parts.services),
        }

    def problems(self) -> Iterator[SplitProblem]:
        """Every problem, those of the lists first, because the others depend on them."""
        yield from self._lists()
        yield from self._outside()
        yield from self._holders()
        yield from self._changes()
        yield from self._arrivals()
        for name, spec in self.parts.tasks.specs.items():
            yield from self._task(name, spec)

    def _names(self) -> List[str]:
        """The name of each part, as the lists of a split write it."""
        names = [
            f"{kind}.{name}" for kind, names in self.known.items() for name in names
        ]
        # Such as the rate of a fault, which `on:` can change
        names += [part_of_path(self.sim_id, path) for path in self.registry.paths()]
        return list(dict.fromkeys(names))

    def _lists(self) -> Iterator[SplitProblem]:
        """Names that are not there, cannot be shared, or are in two lists."""
        names = self._names()
        for key in SPLIT_LISTS:
            for index, name in enumerate(getattr(self.split, key)):
                message = self._entry(key, name, names)
                if message is not None:
                    yield SplitProblem(("run", "split", key, index), message)

    def _entry(self, key: str, name: str, names: List[str]) -> Optional[str]:
        """What is wrong with one name of a list, or None."""
        what = f"run.split.{key}"
        if key == "own":
            if name.endswith("*"):
                found = any(each.startswith(name[:-1]) for each in names)
            else:
                found = name in names
            if found:
                return None
            return f"{what}: no part '{name}'" + suggestion(name, names)
        if name not in names:
            kinds = ("tasks.", "variables.") if key == "share" else ("variables.",)
            near = [each for each in names if each.startswith(kinds)]
            sought = "task or variable" if key == "share" else "variable"
            short = name.partition(".")[2] if name.startswith(kinds) else name
            return f"{what}: no {sought} '{short}'" + suggestion(name, near)
        if self.split.owns(name):
            return f"run.split: {name} is in {key} and in own"
        kind = name.partition(".")[0]
        if kind not in ("tasks", "variables"):
            is_a = _NOT_SHARED.get(kind, "a setting of the model")
            return (
                f"{what}: {name} is {is_a}. Runs in step cannot share one, "
                f"only name it in own"
            )
        if key == "add" and (kind == "tasks" or not self._is_number(name)):
            return f"{what}: {name} is not a number, so its changes cannot be added up"
        for incident, config in self.parts.incidents.items():
            if f"{self.sim_id}.{name}" in config.targets:
                return (
                    f"{what}: incident '{incident}' sets {name} and puts it back, which "
                    f"the changes of other runs would undo. Name it in own"
                )
        return None

    def _is_number(self, name: str) -> bool:
        """Whether a variable holds a number, or a mapping of numbers."""
        value = self.registry.get(f"{self.sim_id}.{name}").value
        numbers = list(value.values()) if isinstance(value, Mapping) else [value]
        return all(
            isinstance(each, (int, float)) and not isinstance(each, bool)
            for each in numbers
        )

    def _outside(self) -> Iterator[SplitProblem]:
        """What the wall clock or another program decides, and what a second run of the
        model would undo."""
        parts = self.parts
        if parts.sinks.ingress or parts.arrivals.streams:
            where = ("ingress",)
            yield SplitProblem(
                where,
                "run.split cannot be repeated with ingress, which arrives by the wall "
                "clock",
            )
        for name, source in parts.sinks.decisions.items():
            if not isinstance(source, (PythonDecisions, DecisionLog)):
                yield SplitProblem(
                    ("decisions", name),
                    f"run.split cannot be repeated with decision '{name}', whose answers "
                    f"arrive by the wall clock. A Python function can decide",
                )
        if parts.start_state:
            yield SplitProblem(
                ("start_state",),
                "run.split does not take start_state: each run would start with all of "
                "its entities",
            )
        for index, sink in enumerate(parts.sinks.egress):
            again = _made_again(sink.provider)
            if again is not None:
                yield SplitProblem(
                    ("egress", index),
                    f"run.split: each run would drop {again} and the records of the "
                    f"others. Create it in run.before",
                )

    def _holders(self) -> Iterator[SplitProblem]:
        """Queues and signals, which one run cannot see in another."""
        for kind in ("resources", "stores", "containers", "signals"):
            for name in self.known[kind]:
                part = f"{kind}.{name}"
                if not self.split.owns(part):
                    yield SplitProblem(
                        (kind, name),
                        f"run.split: all runs use {part}. Name it in own to give each "
                        f"run its own, or run the model as one",
                    )

    def _changes(self) -> Iterator[SplitProblem]:
        """What a task or a signal changes, and is in no list."""
        for name, on in self.parts.signals.on.items():
            yield from self._reaches(f"signals.{name}", _reached_by(on))
        rules = {*self.split.share, *self.split.add}
        owners = {
            f"tasks.{name}": [*spec.on, *(spec.listen.on if spec.listen else [])]
            for name, spec in self.parts.tasks.specs.items()
        }
        owners.update(
            {f"signals.{name}": on for name, on in self.parts.signals.on.items()}
        )
        for owner, actions in owners.items():
            for action in actions:
                for key in ("activate", "deactivate"):
                    names = action.get(key) or []
                    for name in [names] if isinstance(names, str) else names:
                        yield from self._switch(owner, name)
                path = action.get("path")
                if not isinstance(path, str):
                    continue
                part = part_of_path(self.sim_id, path)
                if part not in rules and not self.split.owns(part):
                    lists = "share, add or own"
                    if not part.startswith("variables."):
                        lists = "own"
                    yield SplitProblem(
                        (*owner.split(".", 1), "on"),
                        f"run.split: {owner} changes {part}, which other runs read. "
                        f"Name it in {lists}",
                    )

    def _arrivals(self) -> Iterator[SplitProblem]:
        """Limits of a divided arrival that each run would draw for itself."""
        for name, plan in self.parts.arrivals.plans.items():
            if self.split.owns(f"arrivals.{name}"):
                continue
            for key in ("count", "max_events"):
                if next(generators_in(getattr(plan, key), (Gen,)), None) is not None:
                    yield SplitProblem(
                        ("arrivals", name, key),
                        f"run.split: each run would draw another {key} for "
                        f"arrivals.{name}. Write a number or an expression, or name "
                        f"arrivals.{name} in own, which starts all of it in each run",
                    )
            if plan.gap is not None and not plan.has_entities:
                yield from self._same_pace(name, plan.gap, "the gap of")
        for step in self.parts.scenario_steps:
            part = part_of_path(self.sim_id, step.get("path") or "")
            kind, _, name = part.partition(".")
            if kind == "arrivals" and not self.split.owns(part):
                yield from self._same_pace(
                    name, step.get("value"), "a scenario step of"
                )
        for incident in self.parts.incidents.values():
            for path in incident.targets if incident.factor is None else ():
                part = part_of_path(self.sim_id, path)
                kind, _, name = part.partition(".")
                if kind == "arrivals" and not self.split.owns(part):
                    yield from self._same_pace(name, incident.value, "an incident of")
        differing = self._differing()
        for title, incident in self.parts.incidents.items():
            timing = f"incidents.{title}"
            if not self.split.owns(timing) and timing not in differing:
                continue
            for path in incident.targets:
                part = part_of_path(self.sim_id, path)
                if part.startswith("arrivals.") and not self.split.owns(part):
                    yield SplitProblem(
                        ("incidents", title),
                        f"run.split: {timing} changes the pace of {part}, and comes at other times "
                        f"in each run. Name {part} in own too, or give {timing} times that every run knows",
                    )
        for name, (attributes, _key) in self.parts.arrivals.entities.items():
            its_plan = self.parts.arrivals.plans.get(name)
            places = [attributes, *(_drawn(its_plan) if its_plan is not None else ())]
            if not self.split.owns(f"arrivals.{name}"):
                yield from self._values("arrivals", name, places)

    def _same_pace(self, name: str, value: Any, what: str) -> Iterator[SplitProblem]:
        """What the pace of a divided arrival reads that differs between the runs up to
        the end of a window. Each run has to know when the entities of the others come."""
        part = next(self._differing_in(value, self._differing()), None)
        if part is None:
            return
        why = "which differs between the runs until the end of a window"
        way = "Give a value that every run knows"
        if self.split.owns(part):
            why = "which each run has for itself"
            if part.startswith("variables."):
                way = "Take it out of own when only the scenario changes it"
        yield SplitProblem(
            ("arrivals", name),
            f"run.split: {what} arrivals.{name} reads {part}, {why}. {way}, or run the "
            f"model as one",
        )

    def _written(self) -> Set[str]:
        """The parts that a task or a signal changes."""
        actions = on_actions(self.parts.tasks, self.parts.signals)
        paths = [each["path"] for each in actions if isinstance(each.get("path"), str)]
        return {part_of_path(self.sim_id, path) for path in paths}

    def _differing(self) -> Set[str]:
        """The parts in no list `own` that differ between the runs: those that the runs
        share, and the variables that the scenario computes from what differs."""
        found = {*self.split.share, *self.split.add}
        steps = [
            (part_of_path(self.sim_id, step["path"]), step.get("value"))
            for step in self.parts.scenario_steps
            if step.get("path")
        ]
        steps += [
            (part_of_path(self.sim_id, path), incident.value)
            for incident in self.parts.incidents.values()
            if incident.factor is None
            for path in incident.targets
        ]
        count = -1
        while count != len(found):  # one can be computed from another
            count = len(found)
            for part, value in steps:
                if next(self._differing_in(value, found), None) is not None:
                    found.add(part)
        return found

    def _differing_in(self, value: Any, differing: Set[str]) -> Iterator[str]:
        """The parts that a value reads and that differ between the runs."""
        for _path, each in generators_in(value, (Lookup, Aggregate)):
            yield f"tasks.{each.task}"
        for path in paths_read(value):
            part = part_of_path(self.sim_id, path)
            if part in differing or (
                self.split.owns(part)
                and (not part.startswith("arrivals.") or part in self._written())
            ):
                yield part
        for expression in _all_expressions(value):
            for read, kinds in _LIVE.items():
                for name in sorted(expression.references[read]):
                    yield next(
                        (
                            f"{kind}.{name}"
                            for kind in kinds
                            if name in self.known[kind]
                        ),
                        f"{kinds[0]}.{name}",
                    )

    def _task(self, name: str, spec: "TaskSpec") -> Iterator[SplitProblem]:
        """What one task reads or reaches that is in another run."""
        part = f"tasks.{name}"
        template = self.parts.tasks.payload_template(name)
        payload = None if template is None else template.payload
        places = [
            payload,
            *((template.vars, template.vars_once) if template is not None else ()),
            *(v for *_, v in task_value_places(lambda key: builder_value(spec, key))),
        ]
        rows = name in self.parts.tasks.row_targets or spec.history is not None
        if rows and part not in self.split.share and not self.split.owns(part):
            yield SplitProblem(
                ("tasks", name),
                f"run.split: each run would read its own rows of {part} only. Name it "
                f"in share or own",
            )
        if not self.split.owns(part):
            yield from self._values("tasks", name, places)
            if spec.batch is not None:
                yield SplitProblem(
                    ("tasks", name, "batch"),
                    f"run.split: a batch of {part} holds the entities of one run only. "
                    f"Name {part} in own, or run the model as one",
                )
            # A template of the builder API is noted only when the task runs
            goes_back = name in self.parts.tasks.previous_users or (
                template is not None and template.uses_previous
            )
            if goes_back and name in self._one_stream():
                yield SplitProblem(
                    ("tasks", name),
                    f"run.split: previous in {part} reads the last record of its own "
                    f"run only. Name {part} in own, or give its arrival count or keys",
                )
        for switched in [*spec.activate, *spec.deactivate]:
            yield from self._switch(part, switched)
        values = [] if template is None else [template.vars, template.vars_once]
        yield from self._reaches(part, self._reached(spec, [payload, *values]))

    def _reaches(
        self, owner: str, reached: Iterable[Tuple[str, str]]
    ) -> Iterator[SplitProblem]:
        """The tasks not in own whose instances over all entities a task or a signal
        reaches."""
        for target, how in reached:
            if not self.split.owns(f"tasks.{target}"):
                yield SplitProblem(
                    tuple(owner.split(".", 1)),
                    f"run.split: {owner} {how} tasks.{target}, and sees those of its own "
                    f"run only. Name tasks.{target} in own, or run the model as one",
                )

    def _switch(self, owner: str, arrival: str) -> Iterator[SplitProblem]:
        """An arrival that a task or a signal turns on or off in its own run only."""
        if not self.split.owns(f"arrivals.{arrival}"):
            yield SplitProblem(
                tuple(owner.split(".", 1)),
                f"run.split: {owner} switches arrivals.{arrival} in its own run only. "
                f"Name arrivals.{arrival} in own, which starts all of it in each run, or "
                f"run the model as one",
            )

    def _reached(
        self, spec: "TaskSpec", values: List[Any]
    ) -> Iterator[Tuple[str, str]]:
        """The tasks whose running instances a task reaches or counts, over all
        entities, with the word for it. `values` are those of its payload."""
        own = {key: getattr(spec, key) for key in (*_REACHING, "spawn")}
        actions = [*spec.on, *(spec.listen.on if spec.listen else [])]
        yield from _reached_by([own, *actions])
        for wait in (spec.wait, spec.subscribe):
            for node in wait.all_nodes if wait is not None else ():
                if node.kind == "running" and node.target.get("whole_flow"):
                    yield node.target["task"], "waits for the flows of"
        read = [each.expression for each in spec.expressions]
        read += [expression for _key, expression in generator_reads(spec)]
        read += _expressions_in(values)
        for expression in read:
            for target in sorted(expression.references["running"]):
                yield target, "counts the instances of"

    def _values(
        self, kind: str, name: str, places: List[Any]
    ) -> Iterator[SplitProblem]:
        """Generators that hold over one run only."""
        part = f"{kind}.{name}"
        for place in places:
            for _path, generator in generators_in(place, (Gen,)):
                if generator.unique:
                    yield SplitProblem(
                        (kind, name),
                        f"run.split: unique in {part} holds within one run only. Use a "
                        f"sequence, or name {part} in own",
                    )
                if isinstance(generator, Row) and generator.on_end == "stop":
                    yield SplitProblem(
                        (kind, name),
                        f"run.split: a row with on_end: stop in {part} would end one run "
                        f"while the others go on. Use on_end: loop, or name {part} in "
                        f"own",
                    )

    def _one_stream(self) -> Set[str]:
        """The tasks that the entities of a divided arrival reach, when the arrival is
        one stream for `previous`, and those that a task starts with `spawn`."""
        specs, plans = self.parts.tasks.specs, self.parts.arrivals.plans
        waiting: List[str] = []
        for arrival, task in self.parts.arrivals.spawns.items():
            plan = plans.get(arrival)
            single = plan is None or not plan.has_entities
            if single and not self.split.owns(f"arrivals.{arrival}"):
                waiting.append(task)
        actions = on_actions(self.parts.tasks, self.parts.signals)
        waiting += [each["spawn"]["task"] for each in actions if "spawn" in each]
        waiting += [
            spec.spawn["task"] for spec in specs.values() if spec.spawn is not None
        ]
        reached: Set[str] = set()
        while waiting:
            task = waiting.pop()
            if task in reached or task not in specs:
                continue
            reached.add(task)
            if specs[task].router.tasks is None:
                waiting += specs  # a function can return any of them
            waiting += _next_tasks(specs[task])
        return reached


def _reached_by(actions: Iterable[Mapping[str, Any]]) -> Iterator[Tuple[str, str]]:
    """The tasks whose running instances actions reach or count, over all entities, with
    the word for it."""
    for action in actions:
        for key, how in _REACHING.items():
            target = (action.get(key) or {}).get("task")
            if target is not None:
                yield target, how
        for expression in [*_written(action), *_expressions_in(dict(action))]:
            for target in sorted(expression.references["running"]):
                yield target, "counts the instances of"


def _next_tasks(spec: "TaskSpec") -> List[str]:
    """The tasks that a task goes on to, or runs and waits for."""
    found = [
        *(spec.router.tasks or ()),
        spec.on_fail,
        spec.on_renege,
        spec.on_balk,
        spec.on_interrupt_next,
        spec.on_interrupt_run,
        *(spec.wait.targets("task") if spec.wait is not None else ()),
        *(spec.subscribe.targets("task") if spec.subscribe is not None else ()),
    ]
    if spec.open is not None:
        found += [n.target for n in spec.open.nodes.values() if n.kind == "task"]
    return [task for task in found if task is not None]


def _drawn(plan: "ArrivalPlan") -> List[Any]:
    """The places of an arrival's plan that each entity draws."""
    return [plan.vars, plan.key, plan.key_attributes]


def _expressions_in(value: Any) -> List[Expression]:
    """The expressions in the generators of a value. Text that does not parse is left to
    the check of the value."""
    found = []
    for _path, generator in generators_in(value, (Gen,)):
        for text in generator_expressions(generator):
            try:
                found.append(Expression(text, names=ANY_NAME))
            except ValueError:
                continue
    return found


def _written(value: Any) -> Iterator[Expression]:
    """The expressions in an action that are not in a generator, such as the `count` of a
    `spawn`."""
    if isinstance(value, Expression):
        yield value
    elif isinstance(value, Mapping):
        for each in value.values():
            yield from _written(each)
    elif isinstance(value, (list, tuple)):
        for each in value:
            yield from _written(each)


def _all_expressions(value: Any) -> List[Expression]:
    """The expressions in a value, which can be one itself."""
    found = [value] if isinstance(value, Expression) else []
    return [*found, *_expressions_in(value)]


def _made_again(provider: Any) -> Optional[str]:
    """The topic or the table that a sink drops when a run starts, or None."""
    if getattr(provider, "table_policy", None) == "drop_and_create":
        tables = getattr(provider, "tables", None) or {}
        name = getattr(provider, "table_name", None) or next(iter(tables), None)
        return f"table {name}" if isinstance(name, str) else "its tables"
    policy = getattr(provider, "topic_policy", None)
    if policy is None:
        return None
    topics = getattr(provider, "topics", None) or {}
    for topic, settings in topics.items():
        if {**policy, **settings}["mode"] == "drop_and_create":
            return f"topic {topic}"
    if policy["mode"] == "drop_and_create" and not provider.topic_router:
        return f"topic {provider.event_topic}"
    return None


def stepped_arrivals(split: Split, parts: "Parts", sim_id: str) -> Set[str]:
    """The divided arrivals that a run has to follow one by one, because a scenario or an
    incident changes their pace or switches them, or their gap is computed.

    A run may otherwise draw the gaps of the other runs in advance. A change between two
    arrivals would then reach the runs at different arrivals.

    Args:
        split: The split.
        parts: The parts of the model.
        sim_id: The model's `sim_id`.
    """
    changed = {
        part_of_path(sim_id, path)
        for path in [
            *written_paths(
                parts.scenario_steps, parts.incidents, parts.tasks, parts.signals
            ),
            *(path for one in parts.incidents.values() for path in one.targets),
        ]
    }
    switched: Set[str] = set()
    for step in parts.scenario_steps:
        for key in ("activate", "deactivate"):
            names = step.get(key) or []
            switched.update([names] if isinstance(names, str) else names)
    found = set()
    for arrival in arrival_names(parts.arrivals):
        plan = parts.arrivals.plans.get(arrival)
        if split.owns(f"arrivals.{arrival}") or (
            plan is not None and plan.has_entities
        ):
            continue
        gap = None if plan is None else plan.gap
        computed = gap is not None and not isinstance(gap, (int, float))
        if computed or arrival in switched or f"arrivals.{arrival}" in changed:
            found.add(arrival)
    return found
