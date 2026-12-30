"""The entities that are in the model already when a run starts.

`parse_entities` reads them from mappings, `check_entities` compares them with the
model, and `start_entities` starts them. SimPy starts processes in the order in which
they are made, so the work in service is made first and takes its units, and then the
entities that wait join their queues, the longest wait first.
"""

from collections import Counter
from dataclasses import dataclass, field
from typing import (
    TYPE_CHECKING,
    Any,
    Dict,
    Iterator,
    List,
    Mapping,
    Optional,
    Sequence,
    Tuple,
    Union,
)

from desflow.core.families import Reference
from desflow.models.flow import Entity
from desflow.utils import checked_seconds

if TYPE_CHECKING:
    from desflow.builder.context import SimulationContext
    from desflow.builder.runs import Parts
    from desflow.builder.task import TaskRun, TaskSpec
    from desflow.core.registry import SimulationRegistry

DONE = "done"
_PLACE = ("task", "waiting", "in_service", "unit", "args", "branches")
_ENTITY = ("key", "arrival", "attributes")


@dataclass
class OpenTask:
    """The place of a flow in the model when the run starts.

    Attributes:
        task: The task it is at.
        waiting: How long it has waited there, in seconds, or None.
        in_service: How long its service has gone on, in seconds, or None.
        unit: The named unit that serves it, or None for any.
        args: The names the flow reads as `arg.<name>`.
        branches: The place of each child flow that the task waits for, None for one
            that is done, by the name of its branch. A branch made with `each` has a
            list.
    """

    task: str
    waiting: Optional[float] = None
    in_service: Optional[float] = None
    unit: Optional[str] = None
    args: Dict[str, Any] = field(default_factory=dict)
    branches: Optional[
        Dict[str, Union[None, "OpenTask", List[Optional["OpenTask"]]]]
    ] = None

    @property
    def begun(self) -> bool:
        """Whether the flow has done more than reach the task."""
        return (
            self.waiting is not None
            or self.in_service is not None
            or self.branches is not None
        )

    def leaves(self) -> Iterator[Tuple[str, "OpenTask"]]:
        """The child flows that have not ended, by the names that the wait gives
        them."""
        for name, child in (self.branches or {}).items():
            if isinstance(child, list):
                for index, each in enumerate(child):
                    if each is not None:
                        yield f"{name}[{index}]", each
            elif child is not None:
                yield name, child

    def walk(self) -> Iterator["OpenTask"]:
        """This place and those of all child flows below it."""
        yield self
        for _, child in self.leaves():
            yield from child.walk()


@dataclass
class OpenEntity:
    """An entity that is in the model when the run starts.

    Attributes:
        key: Its key.
        place: Where it is.
        arrival: The arrival it came from, or None for the only one.
        attributes: What it carries. The run draws an attribute of its arrival that is
            not here.
    """

    key: str
    place: OpenTask
    arrival: Optional[str] = None
    attributes: Dict[str, Any] = field(default_factory=dict)


def parse_entities(entities: Any) -> List[OpenEntity]:
    """
    Reads the entities of a start state.

    Args:
        entities: A mapping for each entity: its `key` and its `task`, and what else
            is known of it.

    Raises:
        ValueError: If an entity is malformed, or two have one key.
    """
    if isinstance(entities, (str, bytes, Mapping)) or not isinstance(
        entities, Sequence
    ):
        raise ValueError(f"start_state takes a list of entities, got {entities!r}")
    found = []
    seen = set()
    for place, spec in enumerate(entities):
        where = f"entity {place + 1} of the start state"
        if not isinstance(spec, Mapping):
            raise ValueError(f"{where} is a mapping, got {spec!r}")
        key = spec.get("key")
        if isinstance(key, bool) or not isinstance(key, (str, int)) or key == "":
            raise ValueError(f"{where} needs a key, a text or a whole number")
        key = str(key)
        where = f"entity '{key}' of the start state"
        if key in seen:
            raise ValueError(f"{where} is given twice")
        seen.add(key)
        attributes = spec.get("attributes")
        if attributes is None:
            attributes = {}
        if not isinstance(attributes, Mapping):
            raise ValueError(f"{where}: attributes is a mapping, got {attributes!r}")
        found.append(
            OpenEntity(
                key,
                _parse_task({k: v for k, v in spec.items() if k not in _ENTITY}, where),
                spec.get("arrival"),
                dict(attributes),
            )
        )
    return found


def _parse_task(spec: Any, where: str) -> OpenTask:
    if not isinstance(spec, Mapping) or not isinstance(spec.get("task"), str):
        raise ValueError(f"{where} needs a task, got {spec!r}")
    where = f"{where}, task '{spec['task']}'"
    unknown = [key for key in spec if key not in _PLACE]
    if unknown:
        raise ValueError(f"{where} has no setting {unknown[0]!r}")
    given = {key: value for key, value in spec.items() if value is not None}
    states = [key for key in ("waiting", "in_service", "branches") if key in given]
    if len(states) > 1:
        raise ValueError(
            f"{where} takes one of waiting, in_service and branches, got "
            f"{' and '.join(states)}"
        )
    if "unit" in given and "in_service" not in given:
        raise ValueError(f"{where}: unit names who serves it, so it needs in_service")
    if not isinstance(given.get("unit", ""), str):
        raise ValueError(f"{where}: unit is the name of a unit, got {given['unit']!r}")
    times = {
        key: float(checked_seconds(given[key], f"{where}: {key}"))
        for key in ("waiting", "in_service")
        if key in given
    }
    args = given.get("args", {})
    if not isinstance(args, Mapping):
        raise ValueError(f"{where}: args is a mapping, got {args!r}")
    branches = given.get("branches")
    if branches is not None:
        if not isinstance(branches, Mapping) or not branches:
            raise ValueError(
                f"{where}: branches gives the place of each branch, got {branches!r}"
            )
        branches = {
            name: _parse_branch(branch, f"{where}, branch '{name}'")
            for name, branch in branches.items()
        }
    return OpenTask(
        spec["task"],
        unit=given.get("unit"),
        args=dict(args),
        branches=branches,
        **times,
    )


def _parse_branch(branch: Any, where: str) -> Any:
    if isinstance(branch, (list, tuple)):
        return [
            _parse_place(each, f"{where}, element {index}")
            for index, each in enumerate(branch)
        ]
    return _parse_place(branch, where)


def _parse_place(place: Any, where: str) -> Any:
    return None if place == DONE else _parse_task(place, where)


# The model


def check_entities(
    entities: Sequence[OpenEntity],
    parts: "Parts",
    registry: "SimulationRegistry",
    sim_id: str,
) -> None:
    """
    Compares a start state with the model.

    Args:
        entities: The entities.
        parts: The parts of the model.
        registry: The values of the model's parameters at the start.
        sim_id: The simulation's id.

    Raises:
        ValueError: If an entity is at a task or a unit that the model does not have, or
            in a state that its task cannot be in, or more are in service than there are
            units.
    """
    arrivals = [name for name in parts.arrivals.spawns if name]
    serving: Counter[str] = Counter()
    waiting: Counter[str] = Counter()
    units: Dict[Tuple[str, str], str] = {}
    for entity in entities:
        where = f"entity '{entity.key}' of the start state"
        if entity.arrival is None and len(arrivals) > 1:
            raise ValueError(
                f"{where} needs an arrival, one of {', '.join(sorted(arrivals))}"
            )
        if entity.arrival is not None and entity.arrival not in arrivals:
            raise ValueError(f"{where}: no arrival is called {entity.arrival!r}")
        for place in entity.place.walk():
            at = f"{where}, task '{place.task}'"
            spec = parts.tasks.specs.get(place.task)
            if spec is None:
                raise ValueError(f"{where}: the model has no task '{place.task}'")
            if place.begun:
                _check_place(place, spec, at)
            if (
                place.in_service is not None
                and spec.decide is not None
                and spec.decide.into not in entity.attributes
            ):
                raise ValueError(
                    f"{at} was decided before its service began, so the entity "
                    f"needs the attribute '{spec.decide.into}', the answer"
                )
            if (
                place.waiting is not None
                and spec.batch is None
                and len(spec.resources) == 1
                and not isinstance(spec.resources[0], Reference)
            ):
                waiting[spec.resources[0]] += 1
            if place.in_service is None or not spec.resources:
                continue
            resource = spec.resources[0]
            if isinstance(resource, Reference):
                raise ValueError(
                    f"{at}: a member of a family that is chosen in the run cannot be "
                    "in service when the run starts"
                )
            serving[resource] += 1
            if place.unit is None:
                continue
            config = registry.get_config(f"{sim_id}.resources.{resource}")
            if place.unit not in (getattr(config, "units", None) or {}):
                raise ValueError(f"{at}: '{resource}' has no unit '{place.unit}'")
            if (resource, place.unit) in units:
                raise ValueError(
                    f"{at}: unit '{place.unit}' of '{resource}' serves entity "
                    f"'{units[resource, place.unit]}' already"
                )
            units[resource, place.unit] = entity.key
            if not config.units[place.unit].on_duty:
                raise ValueError(
                    f"{at}: unit '{place.unit}' is off duty when the run starts"
                )
    for resource in {**serving, **waiting}:
        count = serving[resource]
        config = registry.get_config(f"{sim_id}.resources.{resource}")
        named = getattr(config, "units", None)
        capacity = (
            sum(unit.on_duty for unit in named.values())
            if named
            else config.current_cap
        )
        if count > capacity:
            raise ValueError(
                f"the start state has {count} entities in service at '{resource}', "
                f"which has {capacity} units"
            )
        room = getattr(config, "queue_limit", None)
        if room is not None and waiting[resource] > room + capacity - count:
            raise ValueError(
                f"the start state has {waiting[resource]} entities that wait at "
                f"'{resource}', whose queue_limit is {room:g}"
            )


def _check_place(place: OpenTask, spec: "TaskSpec", where: str) -> None:
    """Refuses a state that the task cannot be in."""
    for name in ("open", "listen", "cancel", "seize", "subscribe"):
        if getattr(spec, name) is not None:
            raise ValueError(
                f"{where} has {name}, and an entity can only begin such a task"
            )
    if spec.release is not None:
        raise ValueError(
            f"{where} has release, and an entity of the start state holds nothing from "
            "an earlier task"
        )
    if place.waiting is not None and not (spec.resources or spec.batch is not None):
        raise ValueError(f"{where} has no resource to wait for")
    if (
        place.waiting is not None
        and spec.wait is not None
        and any(node.kind == "timeout" for node in spec.wait.all_nodes)
    ):
        raise ValueError(
            f"{where} waits for a timeout before its resource, and waiting does not say "
            "how much of it is left. Leave waiting out to begin the timeout again"
        )
    if place.in_service is not None:
        if not spec.has_service:
            raise ValueError(f"{where} has no service")
        for name in ("wait", "batch", "get"):
            if getattr(spec, name) is not None:
                raise ValueError(
                    f"{where} has {name}, so it cannot be in service when the run "
                    "starts"
                )
        if len(spec.resources) > 1:
            raise ValueError(
                f"{where} has several resources, so it cannot be in service when the "
                "run starts"
            )
    if place.branches is not None:
        _check_branches(place, spec, where)


def _check_branches(place: OpenTask, spec: "TaskSpec", where: str) -> None:
    assert place.branches is not None  # the caller has looked
    waits: Dict[str, bool] = {}
    if spec.wait is not None:
        for name, node in spec.wait.branches.items():
            template = getattr(node, "template", None)
            if node.kind == "task" or getattr(template, "kind", "") == "task":
                waits[name] = template is not None
    if not waits:
        raise ValueError(f"{where} waits for no child flow, so it takes no branches")
    if set(waits) != set(place.branches):
        raise ValueError(
            f"{where} needs the place of each of its branches: "
            f"{', '.join(sorted(waits))}"
        )
    for name, several in waits.items():
        if several != isinstance(place.branches[name], list):
            raise ValueError(
                f"{where}: branch '{name}' takes "
                + ("a list, one place for each element" if several else "one place")
            )
        node = spec.wait.branches[name]  # type: ignore[union-attr]
        shares = (node.template if several else node).share_args  # type: ignore[union-attr]
        given: Any = place.branches[name]
        children = given if several else [given]
        if shares and any(each is not None and each.args for each in children):
            raise ValueError(
                f"{where}: branch '{name}' has share_args, so its args are those of the "
                "entity"
            )


# The run


def start_entities(
    entities: Sequence[OpenEntity], context: "SimulationContext", parts: "Parts"
) -> None:
    """
    Starts the entities, before the arrivals.

    Args:
        entities: The entities.
        context: The context of the run.
        parts: The parts of the run.
    """
    env = context.env
    runs: List[Tuple[OpenTask, "TaskRun"]] = []
    links: List[Tuple["TaskRun", str, "TaskRun"]] = []

    def make(
        place: OpenTask,
        entity: Entity,
        child: bool,
        args: Optional[Dict[str, Any]],
    ) -> "TaskRun":
        run = parts.tasks.new_run(
            context,
            parts,
            place.task,
            entity,
            None,
            child=child,
            kwargs={},
            arg_values=args,
        )
        if place.begun:
            run.open_place = place
        if place.branches is not None:
            _start_branches(place, run, entity)
        runs.append((place, run))
        return run

    def _start_branches(place: OpenTask, run: "TaskRun", entity: Entity) -> None:
        assert place.branches is not None and run.spec.wait is not None
        for name, child in place.branches.items():
            node = run.spec.wait.branches[name]
            several = isinstance(child, list)
            waited = node.template if several else node
            assert waited is not None  # the check has compared the two
            shares = waited.share_args
            for index, each in enumerate(child if isinstance(child, list) else [child]):
                branch = f"{name}[{index}]" if several else name
                if each is None:
                    run.keep_child(branch, env.event().succeed())
                    continue
                if shares and run.arg_values is None:
                    run.arg_values = {}
                # The same dictionary, not a copy: what one flow writes the others read
                values = run.arg_values if shares else dict(each.args) or None
                links.append((run, branch, make(each, entity, True, values)))

    for entity in entities:
        make(
            entity.place,
            parts.run.arrivals.open_entity(
                entity.key, entity.arrival, entity.attributes
            ),
            False,
            dict(entity.place.args) or None,
        )

    def order(item: Tuple[OpenTask, "TaskRun"]) -> Tuple[int, float]:
        place = item[0]
        if place.in_service is not None:
            # One that names no unit takes a unit that is left
            return 0, 0.0 if place.unit is not None else 1.0
        if place.waiting is not None:
            return 1, -place.waiting
        # A task that waits for child flows asks for its resource after they end
        return 2, 0.0

    for _, run in sorted(runs, key=order):
        parts.tasks.start_run(context, parts, run)
    for run, branch, made in links:
        run.keep_child(branch, made.flow.process)
