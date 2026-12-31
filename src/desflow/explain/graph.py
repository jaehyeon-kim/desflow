"""The graph of a model, read from the builder's state before the run starts.

`build_graph` reads only what the builder methods and `@app.task` declared, so YAML
and builder models give the same graph, and nothing is built or run. Linkage the
code does not declare, such as a hand-written `arrival_loop`, is an opaque node.

It reads the model through `parts_of(context)` (`tests/unit/test_explain.py` covers
each read): `arrivals` (its `configs`, `replays`, `streams`, `plans` and `spawns`), `startup`,
`processes`, `run_scenario`, `tasks` (its `specs`), `signals` (its `on`), `services`
and `holders` (its `resources_config`, `stores_config` and `containers_config`).
`features.py` and `edges.py` read the rest.
"""

import dataclasses
import math
from typing import TYPE_CHECKING, Any, Dict, List, Optional

from desflow.builder.context import parts_of
from desflow.explain import features
from desflow.explain.edges import EXIT, child_flows, node_id, signal_edges, task_edges
from desflow.explain.models import PROCESS_ID_PREFIX, Edge, Graph, Node
from desflow.models.split import split_text

if TYPE_CHECKING:
    from desflow.builder.context import SimulationContext


def build_graph(context: "SimulationContext") -> Graph:
    """Builds the graph of a context from what it declares, without starting it.

    Args:
        context: A builder or YAML context, before or after a run.

    Returns:
        Graph: Its arrivals, tasks, resources, stores, containers, opaque code and
            the exit, with the edges between them.
    """
    parts = parts_of(context)
    nodes: List[Node] = []
    edges: List[Edge] = []
    for name, config in parts.arrivals.configs.items():
        if name in parts.arrivals.replays:
            continue  # a replay with on_end: switch, which is one node below
        nodes.append(
            Node(
                id=node_id("arrival", name),
                kind="arrival",
                label=name,
                distribution=_parameters(config),
                features=features.arrival_features(context, name),
            )
        )
    for name in dict.fromkeys((*parts.arrivals.replays, *parts.arrivals.streams)):
        nodes.append(
            Node(
                id=node_id("arrival", name),
                kind="arrival",
                label=name,
                features=features.arrival_features(context, name),
            )
        )
    for name, plan in parts.arrivals.plans.items():
        # An arrival with `initial` alone draws no gaps, and still starts its task
        if plan.gap is not None or plan.sourceless:
            nodes.append(
                Node(
                    id=node_id("arrival", name),
                    kind="arrival",
                    label=name,
                    features=features.arrival_features(context, name),
                )
            )
    for arrival, task in parts.arrivals.spawns.items():
        edges.append(
            Edge(
                source=node_id("arrival", arrival),
                target=node_id("task", task),
                kind="spawn",
            )
        )
    _add_opaque(context, nodes, edges)
    ends = False
    for name, spec in parts.tasks.specs.items():
        service = parts.services.get(spec.service_id or "")
        nodes.append(
            Node(
                id=node_id("task", name),
                kind="task",
                label=name,
                distribution=_parameters(service),
                features=features.task_features(context, spec),
                priority=features.priority(spec),
                joins=[node_id("task", name) for name in child_flows(spec.wait)],
                service=spec.service_id,
            )
        )
        ends = task_edges(spec, nodes, edges) or ends
    edges += signal_edges(parts.tasks.specs, parts.signals.on)
    for name, capacity in parts.holders.resources_config.items():
        current: Any
        most: Any
        if named := getattr(capacity, "units", None):
            current, most = sum(unit.on_duty for unit in named.values()), len(named)
        else:
            current = 1 if capacity.current_cap is None else capacity.current_cap
            most = current if capacity.max_cap is None else capacity.max_cap
        nodes.append(
            Node(
                id=node_id("resource", name),
                kind="resource",
                label=name,
                capacity=units(current),
                max_capacity=units(most),
                features=features.resource_features(context, name),
                queue=features.queue_order(context, name),
            )
        )
    for kind, configs in (
        ("store", parts.holders.stores_config),
        ("container", parts.holders.containers_config),
    ):
        for name in configs:
            nodes.append(Node(id=node_id(kind, name), kind=kind, label=name))
    if ends:
        nodes.append(Node(id=EXIT, kind="exit", label="exit"))
    return Graph(
        sim_id=context.sim_id,
        nodes=nodes,
        edges=edges,
        features=features.model_features(context),
        delivery_faults=features.delivery_faults(context),
        split=split_text(parts_of(context).defaults.split),
    )


def _parameters(config: Any) -> Optional[Dict[str, Any]]:
    """A distribution config as the parameters it was given."""
    if config is None:
        return None
    return {
        key: value
        for key, value in dataclasses.asdict(config).items()
        if value is not None and key not in ("stream", "factor")
    }


def units(value: Any) -> Optional[int]:
    """A capacity as a whole number of units, or None for no limit.

    Args:
        value: The capacity, as the model or the registry holds it.

    Returns:
        Optional[int]: The units, or None.
    """
    return None if math.isinf(value) else int(value)


def _add_opaque(
    context: "SimulationContext", nodes: List[Node], edges: List[Edge]
) -> None:
    """Adds a node for each hand-written arrival loop and each `add_process`."""
    parts = parts_of(context)
    loops: Dict[str, int] = {}
    for _, arrival in parts.startup:
        if arrival is not None:
            loops[arrival] = loops.get(arrival, 0) + 1
    for arrival, count in loops.items():
        # An arrival with spawn has one loop of its own, which the spawn edge shows
        for number in range(count - (arrival in parts.arrivals.spawns)):
            node = node_id(
                "opaque", f"{arrival}.arrival_loop" + (f".{number}" if number else "")
            )
            nodes.append(
                Node(
                    id=node,
                    kind="opaque",
                    label=f"arrival_loop of {arrival}",
                    opaque=True,
                )
            )
            edges.append(
                Edge(source=node_id("arrival", arrival), target=node, kind="spawn")
            )
    for number, function in enumerate(parts.processes):
        if function == parts.run_scenario:
            continue  # the scenario's own process, a model feature
        name = getattr(function, "__name__", type(function).__name__)
        nodes.append(
            Node(
                id=f"{PROCESS_ID_PREFIX}{number}.{name}",
                kind="opaque",
                label=f"process {name}",
                opaque=True,
            )
        )
