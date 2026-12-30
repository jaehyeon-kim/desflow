"""The parts of a run between scenario steps, each with the graph that holds in it.

A model whose only changes during a run are scenario steps with constant values has
known rates and capacities between them. `periods` applies the steps to a scratch
registry, as the checks at load do, and gives the graph of each part of the run. A
model that changes in another way, such as by an `on:` entry, has no periods.
"""

import math
from dataclasses import dataclass, replace
from typing import (
    TYPE_CHECKING,
    Any,
    Dict,
    FrozenSet,
    List,
    Mapping,
    NamedTuple,
    Optional,
    Set,
)

from desflow.builder.context import clock_of, parts_of, scratch_registry
from desflow.builder.daily import TIME_KEYS, due_steps, has_daily
from desflow.core.registry import ParamRejected, SimulationRegistry
from desflow.explain import features
from desflow.explain.arrivals import exponential, moments
from desflow.explain.graph import units
from desflow.explain.models import PROCESS_ID_PREFIX, Graph, Node
from desflow.utils import checked_seconds
from desflow.values.models import has_generator

if TYPE_CHECKING:
    from desflow.builder.context import SimulationContext


# The share of an interval that a gap may move at its start, and the arrival still has
# a known rate in the interval. `--verify` calls 1 percent a difference, and gaps
# that do not vary have no chance in them that hides less
_MOST_MOVED = 0.01
_MOST_MOVED_FIXED = 0.005


class _Moved(NamedTuple):
    """How a step moves an arrival's next start from where its new rate puts it.

    Attributes:
        at: The time of the step.
        by: The mean distance, in seconds.
        gap: The longer mean gap, after which the distance has mostly gone.
    """

    at: float
    by: float
    gap: float


@dataclass(frozen=True)
class Period:
    """One part of a run, in which no rate, service or capacity changes.

    Attributes:
        start: The clock's reading at its start, in seconds.
        end: The clock's reading at its end; None when the run has no end.
        graph: The graph, with the distributions and capacities that hold.
        off: The arrivals that are turned off.
        opening: The arrivals that also start entities at the start of the run
            (`initial`), which their rate does not count.
        late: The arrivals whose gap from before a step is long beside this part,
            so their rate does not hold in it.
        delayed: The arrivals that wait for their `first_at` at the start.
    """

    start: float
    end: Optional[float]
    graph: Graph
    off: FrozenSet[str]
    opening: FrozenSet[str]
    late: FrozenSet[str] = frozenset()
    delayed: FrozenSet[str] = frozenset()


def periods(
    context: "SimulationContext", graph: Graph, until: Any = None
) -> List[Period]:
    """The parts of a run between scenario steps.

    Args:
        context: The context, before or after a run.
        graph: The graph `build_graph` made of it.
        until: The end of the run, in seconds or as a duration; the blueprint's
            `run.until` when None.

    Returns:
        List[Period]: The parts in time order; none when no step changes the model,
            or when something the steps do not show can change it: a generated
            value, a step that interrupts a task or sets another path, a task or an
            `on:` entry that changes an arrival or a service, live ingress or an
            `add_process` function.

    Raises:
        ValueError: If `until` is not a time.
    """
    parts = parts_of(context)
    steps = [
        step for step in parts.scenario_steps if set(step) - TIME_KEYS - {"record"}
    ]
    if not steps or features.other_changes(context):
        return []
    if any(node.id.startswith(PROCESS_ID_PREFIX) for node in graph.nodes):
        return []
    registry = scratch_registry(context)
    paths = _paths(context, graph, registry)
    followed = {path for found in paths.values() for path in found.values()}
    followed |= {
        f"{context.sim_id}.resources.{node.label}.max_cap"
        for node in graph.nodes
        if node.kind == "resource"
    } & set(registry.paths())
    if not all(_followed(step, followed) for step in steps):
        return []
    start = float(context.initial_time)
    end = until if until is not None else parts.defaults.until
    if end is not None:
        end = float(checked_seconds(end, "until", ends=True))
    plans = parts.arrivals.plans
    off = {name for name, plan in plans.items() if not plan.active}
    opening = frozenset(name for name, plan in plans.items() if plan.initial)
    delayed = frozenset(name for name, plan in plans.items() if plan.first_at)
    names = [node.label for node in graph.nodes if node.kind == "arrival"]
    due: Dict[float, List[Mapping[str, Any]]] = {start: []}
    if has_daily(steps) and (end is None or context.logical_start_time is None):
        return []
    for at, _index, step in due_steps(steps, *clock_of(context)):
        if end is not None and at >= end:
            break
        due.setdefault(at, []).append(step)
    found: List[Period] = []
    moved: Dict[str, List[_Moved]] = {}
    history: List[Dict[str, List[_Moved]]] = []
    for at, now_due in due.items():
        switched: Set[str] = set()
        for step in now_due:
            on_before = set(plans) - off
            if not _apply(step, registry, off):
                return []
            switched |= on_before ^ (set(plans) - off)
        now = _graph_now(graph, paths, registry)
        # Off and on again at one time draws the gap again in `restart`. For an
        # exponential arrival that matters only when it held a gap of an earlier rate
        redrawn = any(
            plans[name].off_mode == "restart"
            and (name in moved or not exponential(node))
            for name in switched
            if (node := _arrival(now, name)) is not None
        )
        same = found and found[-1].graph == now and found[-1].off == off
        if same and not redrawn:
            continue
        if found:
            before = found[-1]
            for name in names:
                restarts = name in plans and plans[name].off_mode == "restart"
                # A restarted arrival that is off holds no gap a change could move
                fresh = restarts and (name in switched or name in off)
                one = _moved(at, before, now, name, off, fresh)
                if fresh:
                    moved.pop(name, None)
                if one is not None:
                    moved.setdefault(name, []).append(one)
            found[-1] = replace(before, end=at)
        found.append(Period(at, end, now, frozenset(off), opening, delayed=delayed))
        history.append({name: list(ones) for name, ones in moved.items()})
    return [_with_late(period, ones) for period, ones in zip(found, history)]


def _moved(
    at: float, before: Period, graph: Graph, name: str, off: Set[str], fresh: bool
) -> Optional[_Moved]:
    """How the steps at one time move an arrival's next start; None for not at all.

    The run keeps a gap it has drawn when the arrival's rate changes, and with
    `off_mode: drop` also while the arrival is off. A gap drawn again (`fresh`) moves
    an exponential arrival by nothing, because its past does not change its next gap.

    Args:
        at: The time of the steps.
        before: The period that ends there.
        graph: The graph after the steps.
        name: The arrival.
        off: The arrivals that are off after the steps.
        fresh: Whether the arrival draws its gap again, or has none.
    """
    old, new = _arrival(before.graph, name), _arrival(graph, name)
    if old is None or new is None:
        return None
    gaps = [moments(n.distribution or {}, f"arrival {name}")[0] for n in (old, new)]
    turned_on = name in before.off and name not in off
    if exponential(new):
        by = 0.0 if fresh else abs(gaps[0] - gaps[1])
    elif fresh or turned_on:
        by = 0.0 if name in off else gaps[1]
    else:
        by = max(gaps) if gaps[0] != gaps[1] else 0.0
    return _Moved(at, by, max(gaps)) if by > 0 else None


def _arrival(graph: Graph, name: str) -> Optional[Node]:
    """An arrival's node, when it draws its gaps from a distribution."""
    for node in graph.nodes:
        if node.kind == "arrival" and node.label == name and node.distribution:
            return node
    return None


def _with_late(period: Period, moved: Mapping[str, List[_Moved]]) -> Period:
    """The period with the arrivals whose rate the moved starts change."""
    if period.end is None:
        return period
    late = set()
    for name, ones in moved.items():
        node = _arrival(period.graph, name)
        varies = node is not None and exponential(node)
        most = _MOST_MOVED if varies else _MOST_MOVED_FIXED
        by = max(m.by * math.exp((m.at - period.start) / m.gap) for m in ones)
        if by > most * (period.end - period.start):
            late.add(name)
    return replace(period, late=frozenset(late))


def _paths(
    context: "SimulationContext", graph: Graph, registry: SimulationRegistry
) -> Dict[str, Dict[str, str]]:
    """The registry path of each value of a node that a step can change, by node id
    and then by parameter: a distribution's, or a resource's `current_cap`."""
    known = set(registry.paths())
    specs = parts_of(context).tasks.specs
    found: Dict[str, Dict[str, str]] = {}
    for node in graph.nodes:
        if node.kind == "resource":
            place, names = f"resources.{node.label}", ["current_cap"]
        elif node.kind == "arrival":
            place, names = f"arrival.{node.label}", list(node.distribution or {})
        elif node.kind == "task":
            place = f"service.{specs[node.label].service_id}"
            names = list(node.distribution or {})
        else:
            continue
        paths = {name: f"{context.sim_id}.{place}.{name}" for name in names}
        found[node.id] = {name: path for name, path in paths.items() if path in known}
    return found


def _followed(step: Mapping[str, Any], followed: Set[str]) -> bool:
    """Whether the graph shows all that a step changes."""
    if step.get("interrupt") is not None:
        return False
    if step.get("path") is None:
        return True
    return step["path"] in followed and not has_generator(step["value"])


def _apply(
    step: Mapping[str, Any], registry: SimulationRegistry, off: Set[str]
) -> bool:
    """Applies a step to the registry and to the arrivals that are off, and returns
    False when the registry refuses its value."""
    if step.get("path") is not None:
        try:
            registry.change(step["path"], step["value"], key=step.get("key"))
        except ParamRejected:
            return False
    off -= _named(step.get("activate"))
    off |= _named(step.get("deactivate"))
    return True


def _named(names: Any) -> Set[str]:
    """The arrivals an `activate` or `deactivate` names: none, one or a list."""
    if names is None:
        return set()
    return {names} if isinstance(names, str) else set(names)


def _graph_now(
    graph: Graph, paths: Dict[str, Dict[str, str]], registry: SimulationRegistry
) -> Graph:
    """The graph with the values the registry holds now, and without the features
    that the periods account for: the steps, and an arrival that starts off."""

    def now(node: Node) -> Node:
        values = {
            name: registry.get(path).value
            for name, path in paths.get(node.id, {}).items()
        }
        changes: Dict[str, Any] = {}
        if node.kind == "resource" and values:
            changes["capacity"] = units(values["current_cap"])
        elif values:
            changes["distribution"] = {**(node.distribution or {}), **values}
        if features.INACTIVE_ARRIVAL in node.features:
            changes["features"] = [
                name for name in node.features if name != features.INACTIVE_ARRIVAL
            ]
        return node.model_copy(update=changes)

    return graph.model_copy(
        update={"nodes": [now(node) for node in graph.nodes], "features": []}
    )
