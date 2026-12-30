"""Which tasks the queueing formulas cover: one pass over the graph's flow.

The formulas hold in a plain Jackson network: every task holds at most one resource,
each queue serves in arrival order (`fifo` or `lifo`, which give the same mean
wait), and nothing blocks, removes, delays or reorders work by priority. Anything else marks the node where it happens and every task after
it in the flow. A marked task's rate is unknown, so each resource it uses has no
supported utilisation, status or wait, and cannot be named the bottleneck. These
mark:

- a task feature (`features.py`), such as `put`, `patience` or `fail`: the task and
  every task after it;
- a resource feature, such as `queue_limit` or breakdowns: the tasks that use it and
  every task after them;
- a priority queue whose tasks have different priorities: every task after its
  tasks (the resource keeps its utilisation, without a wait);
- an unstable resource: every task after its tasks (the resource keeps its status);
- a scenario step, an `on:` entry that sets an arrival or a service, live ingress
  or an `add_process` function: every arrival and every task.

A task that waits for its child flows comes after every task of those flows, so a
mark in one reaches it (`affected`).

The priority queue and the unstable resource leave out the resource's own tasks,
which a rework loop also reaches.

A `next` function or a hand-written arrival loop already makes every rate unknown
(`rates.py`).
"""

from collections import Counter
from typing import Dict, Iterable, List

from desflow.explain.loads import mixed_priorities, users
from desflow.explain.models import PROCESS_ID_PREFIX, VERIFY_HINT, Edge, Graph


def static_marks(graph: Graph, order: bool = True) -> Dict[str, str]:
    """The tasks the model's own declarations take out of the formulas' reach.

    Args:
        graph: The graph.
        order: Whether a queue that serves by priority marks the tasks after it.

    Returns:
        Dict[str, str]: The first reason found, by task node id; with a feature
            of the whole model, every arrival too, by its node id.
    """
    nodes = {node.id: node for node in graph.nodes}
    tasks = [node for node in graph.nodes if node.kind == "task"]
    whole = list(graph.features) + [
        n.label for n in graph.nodes if n.id.startswith(PROCESS_ID_PREFIX)
    ]
    if whole:
        reason = f"the formulas leave out {', '.join(whole)}, which can change any work"
        arrivals = [n for n in graph.nodes if n.kind == "arrival"]
        return {node.id: reason + VERIFY_HINT for node in tasks + arrivals}
    marks: Dict[str, str] = {}
    for task in tasks:
        if task.features:
            what = ", ".join(task.features)
            mark(
                graph, marks, [task.id], f"it has {what}, which the formulas leave out"
            )
            mark(
                graph,
                marks,
                affected(graph, [task.id]),
                f"its work comes through {task.label}, whose {what} the formulas "
                "leave out",
            )
    by_resource = users(graph)
    for resource in [n for n in graph.nodes if n.kind == "resource"]:
        using = by_resource[resource.id]
        if resource.features:
            what = ", ".join(resource.features)
            text = f"it uses {resource.label}, whose {what} the formulas leave out"
            mark(graph, marks, using, text)
            mark(
                graph,
                marks,
                affected(graph, using),
                text.replace("it uses", "its work comes through", 1),
            )
        if order and mixed_priorities(resource, [nodes[t] for t in using]):
            mark(
                graph,
                marks,
                downstream(graph, using),
                f"its work comes through the priority queue at {resource.label}",
            )
    return marks


def mark(
    graph: Graph, marks: Dict[str, str], tasks: Iterable[str], reason: str
) -> None:
    """Gives each task its first reason; a later reason does not replace it.

    Args:
        graph: The graph.
        marks: The reasons so far, by task node id; changed in place.
        tasks: The task node ids to mark.
        reason: Why, without the "run --verify" ending.
    """
    for task in tasks:
        marks.setdefault(task, reason + VERIFY_HINT)


def after(graph: Graph, starts: List[str]) -> List[str]:
    """The tasks reached from `starts` along spawn and next edges, `starts` left out
    unless a route leads back to them.

    Args:
        graph: The graph.
        starts: Task node ids.

    Returns:
        List[str]: Task node ids.
    """
    ways = _ways(graph)
    # A dictionary keeps the order in which the tasks were reached
    reached: Dict[str, None] = {}
    frontier = list(starts)
    while frontier:
        for edge in ways.get(frontier.pop(), ()):
            if edge.target.startswith("task:") and edge.target not in reached:
                reached[edge.target] = None
                frontier.append(edge.target)
    return list(reached)


def _ways(graph: Graph) -> Dict[str, List[Edge]]:
    """The spawn and next edges, by the node each leaves."""
    ways: Dict[str, List[Edge]] = {}
    for edge in graph.edges:
        if edge.kind in ("spawn", "next"):
            ways.setdefault(edge.source, []).append(edge)
    return ways


def affected(graph: Graph, starts: List[str]) -> List[str]:
    """The tasks whose work comes through `starts`: those after them, and each task
    that waits for a child flow with one of them, with what follows it. The other
    child flows of that task start before its wait, so they are left out.

    Args:
        graph: The graph.
        starts: Task node ids.

    Returns:
        List[str]: Task node ids.
    """
    spawns = Counter((e.source, e.target) for e in graph.edges if e.kind == "spawn")
    # A task it also starts by `spawn:` comes after the wait, so it stays in
    children = {
        node.id: {
            task
            for task, times in Counter(node.joins).items()
            if spawns[node.id, task] == times
        }
        for node in graph.nodes
        if node.joins
    }
    if not children:
        return after(graph, starts)
    waiting: Dict[str, List[str]] = {}
    for parent, first in ((n.id, set(n.joins)) for n in graph.nodes if n.joins):
        for task in {*first, *after(graph, sorted(first))}:
            waiting.setdefault(task, []).append(parent)
    ways = _ways(graph)
    reached: Dict[str, None] = {}
    # A task, and whether its own child flows come after `starts` too
    seen = {(task, True) for task in starts}
    frontier = list(seen)
    while frontier:
        source, whole = frontier.pop()
        found = [(parent, False) for parent in waiting.get(source, [])]
        for edge in ways.get(source, ()):
            child = edge.kind == "spawn" and edge.target in children.get(source, ())
            if edge.target.startswith("task:") and (whole or not child):
                found.append((edge.target, True))
        for step in found:
            reached.setdefault(step[0])
            if step not in seen:
                seen.add(step)
                frontier.append(step)
    return list(reached)


def downstream(graph: Graph, using: List[str]) -> List[str]:
    """The tasks after a resource's tasks, leaving out those tasks themselves.

    Args:
        graph: The graph.
        using: The task node ids that use the resource.

    Returns:
        List[str]: Task node ids.
    """
    return [task for task in affected(graph, using) if task not in using]
