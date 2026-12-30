"""Ways that split and join again: how `desflow explain` draws them, and which tasks it
finds after others."""

import random
from collections import Counter
from itertools import pairwise
from types import SimpleNamespace

import pytest

from desflow import SimulationContext
from desflow.explain.models import Edge
from desflow.explain.render import render_terminal
from desflow.explain.support import affected, after


def test_ways_that_join_again_are_drawn_once(tmp_path):
    """Each step has two ways to the next one, so 25 steps have 33 million ways."""
    steps = 25
    tasks = [
        f"  step{n}: {{payload: {{e: x}}, next: {{weights: {{a{n}: 1, b{n}: 1}}}}}}\n"
        f"  a{n}: {{payload: {{e: x}}, next: step{n + 1}}}\n"
        f"  b{n}: {{payload: {{e: x}}, next: step{n + 1}}}\n"
        for n in range(steps)
    ]
    file = tmp_path / "model.yaml"
    file.write_text(
        "simulation: {sim_id: S, factor: 0}\n"
        "arrivals: {jobs: {dist: constant, value: 1, spawn: step0}}\n"
        "tasks:\n" + "".join(tasks) + f"  step{steps}: {{payload: {{e: x}}}}\n"
    )
    text = render_terminal(SimulationContext.from_yaml(file).analyze())
    for n in range(steps):
        for name in (f"step{n}", f"a{n}", f"b{n}"):
            assert text.count(f"-> {name} (task") == 1
    # The second way to a step says that what follows it is drawn already
    for n in range(1, steps):
        assert text.count(f"-> step{n} (again)") == 1


def test_a_loop_is_drawn_once(tmp_path):
    file = tmp_path / "model.yaml"
    file.write_text(
        "simulation: {sim_id: S, factor: 0}\n"
        "arrivals: {jobs: {dist: constant, value: 1, spawn: make}}\n"
        "tasks:\n"
        "  make: {payload: {e: x}, next: test}\n"
        "  test: {payload: {e: x}, next: {weights: {make: 1, pack: 9}}}\n"
        "  pack: {payload: {e: x}}\n"
    )
    text = render_terminal(SimulationContext.from_yaml(file).analyze())
    assert text.count("-> make (task") == 1 and text.count("-> make (again)") == 1


# The tasks after others


class Edges(list):
    """Edges that count how often all of them are gone over."""

    passes = 0

    def __iter__(self):
        self.passes += 1
        return super().__iter__()


def graph_of(joins, edges):
    nodes = [SimpleNamespace(id=name, joins=list(each)) for name, each in joins.items()]
    return SimpleNamespace(nodes=nodes, edges=Edges(edges))


def random_graph(seed):
    draw = random.Random(seed)
    names = [f"task:{n}" for n in range(8)]
    joins = {name: draw.sample(names, draw.choice([0, 0, 1, 2])) for name in names}
    edges = [
        Edge(
            source=draw.choice(names),
            target=draw.choice([*names, "exit"]),
            kind=draw.choice(["spawn", "next", "next"]),
        )
        for _ in range(9)
    ]
    # A joined child has a spawn edge from the task that waits for it
    for name, children in joins.items():
        edges += [Edge(source=name, target=child, kind="spawn") for child in children]
    edges.append(Edge(source=names[0], target="resource:r", kind="uses"))
    draw.shuffle(edges)
    return graph_of(joins, edges), draw.sample(names, 2)


def plain_after(graph, starts):
    """Repeats a pass over all edges until it finds nothing new."""
    found, size = set(), -1
    while size != len(found):
        size = len(found)
        for edge in graph.edges:
            follows = edge.kind != "uses" and edge.target.startswith("task:")
            if follows and (edge.source in found or edge.source in starts):
                found.add(edge.target)
    return found


def plain_affected(graph, starts):
    """The same, where a task that waits for a child flow comes after that flow."""
    spawns = Counter((e.source, e.target) for e in graph.edges if e.kind == "spawn")
    own = {
        (node.id, child)
        for node in graph.nodes
        for child in node.joins
        if spawns[node.id, child] == 1
    }
    flows = {n.id: {*n.joins, *plain_after(graph, n.joins)} for n in graph.nodes}
    # A task, and whether the child flows it waits for come after `starts` too
    states, size = {(task, True) for task in starts}, -1
    found = set()
    while size != len(states):
        size = len(states)
        for source, whole in list(states):
            for node in graph.nodes:
                if node.joins and source in flows[node.id]:
                    states.add((node.id, False))
                    found.add(node.id)
            for edge in graph.edges:
                if edge.source != source or not edge.target.startswith("task:"):
                    continue
                child = edge.kind == "spawn" and (source, edge.target) in own
                if whole or not child:
                    states.add((edge.target, True))
                    found.add(edge.target)
    return found


@pytest.mark.parametrize("seed", range(60))
def test_the_tasks_after_others_are_those_of_a_plain_search(seed):
    graph, starts = random_graph(seed)
    reached = after(graph, starts)
    assert len(reached) == len(set(reached))
    assert set(reached) == plain_after(graph, starts)
    assert set(affected(graph, starts)) == plain_affected(graph, starts)


@pytest.mark.parametrize("search", [after, affected])
def test_a_long_chain_is_followed_without_going_over_the_edges_for_each_task(search):
    names = [f"task:{n}" for n in range(500)]
    edges = [Edge(source=one, target=two, kind="next") for one, two in pairwise(names)]
    graph = graph_of({name: [] for name in names}, edges)
    assert search(graph, names[:1]) == names[1:]
    assert graph.edges.passes <= 5
