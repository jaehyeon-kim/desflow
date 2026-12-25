"""The Inductive Miner: finds the order of activities by cutting a log into parts.

Written from W. M. P. van der Aalst, "Foundations of Process Discovery", in the Process
Mining Handbook (2022, CC BY 4.0), and S. J. J. Leemans, "Robust Process Mining with
Guarantees" (2017), for rare edges and for logs that no cut divides.
"""

from collections import Counter, defaultdict
from dataclasses import dataclass, replace
from itertools import combinations, pairwise, permutations, product
from typing import (
    AbstractSet,
    Callable,
    Dict,
    FrozenSet,
    Iterable,
    List,
    Optional,
    Set,
    Tuple,
)

from desflow.mining.events import EventLog
from desflow.mining.settings import Settings
from desflow.mining.tree import Kind, Node


Trace = Tuple[str, ...]
Edge = Tuple[str, str]
Pairs = AbstractSet[FrozenSet[str]]
Groups = List[Set[str]]
# How often each trace occurs, by the variant of the log it is a part of
Part = Dict[Trace, "Counter[int]"]


@dataclass(frozen=True)
class Order:
    """The order of activities that was found in a log.

    Attributes:
        tree: The process tree.
        cases: The number of cases of the log.
        misfits: How many of them do not fit a block of the tree. They are not counted
            at that block. A few of them can still take another way through the tree.
        parallel: The pairs of activities that overlap in time.
        lost: The activities that are not in the tree, because every case that has them
            is a misfit.
    """

    tree: Node
    cases: int
    misfits: int
    parallel: FrozenSet[FrozenSet[str]] = frozenset()
    lost: Tuple[str, ...] = ()


def discover_order(
    log: EventLog,
    *,
    noise: float = Settings.noise,
    overlap: float = Settings.overlap,
    beside: Pairs = frozenset(),
) -> Order:
    """
    Finds the order of the activities of a log, as a process tree.

    Args:
        log: The log.
        noise: An activity that follows another less often than this share of the most
            frequent one is left out where no order is found with it. 0 leaves none out.
        overlap: Two activities are parallel when their times overlap in more than this
            share of the cases of the rarer one. Without start times, only their order
            shows it.
        beside: Pairs that are parallel for another reason.

    Returns:
        Order: The tree, with how often the log passes through each block.
    """
    parallel = overlapping(log, overlap) | beside
    variants = Counter(
        tuple(each.name for each in case) for case in log.cases().values()
    )
    miner = _Miner(parallel, noise)
    tree = miner.mine(
        {
            trace: Counter({number: count})
            for number, (trace, count) in enumerate(variants.items())
        }
    )
    counts = list(variants.values())
    return Order(
        tree,
        sum(counts),
        sum(counts[number] for number in miner.misfits),
        frozenset(parallel),
        tuple(sorted({each.name for each in log.activities} - tree.activities())),
    )


def overlapping(log: EventLog, share: float = Settings.overlap) -> Pairs:
    """The pairs of activities whose times overlap within a case.

    Args:
        log: The log.
        share: The cases in which the two overlap, as a share of the cases of the rarer
            activity, above which a pair is returned.

    Returns:
        Pairs: The pairs, each a set of two names. An activity without a start time
            overlaps nothing.
    """
    timed = [each for each in log.activities if each.start is not None]
    counts: Counter[str] = Counter()
    found: Counter[FrozenSet[str]] = Counter()
    for case in replace(log, activities=tuple(timed)).cases().values():
        counts.update({each.name for each in case})
        # A pair that is repeated in a case is one case
        pairs = set()
        for place, first in enumerate(case):
            for second in case[place + 1 :]:
                if second.began >= first.end:
                    break  # the activities are in the order they began
                if second.name != first.name and second.end > first.began:
                    pairs.add(frozenset((first.name, second.name)))
        found.update(pairs)
    return {
        pair
        for pair, count in found.items()
        if count > share * min(counts[name] for name in pair)
    }


@dataclass(frozen=True)
class _Graph:
    """Which activity directly follows which, and which begin and end a trace."""

    names: Set[str]
    edges: Set[Edge]
    starts: Set[str]
    ends: Set[str]


def _count(part: Part) -> int:
    return sum(sum(origins.values()) for origins in part.values())


def _put(part: Part, trace: Trace, origins: "Counter[int]") -> None:
    if trace in part:
        part[trace].update(origins)
    else:
        part[trace] = Counter(origins)


class _Miner:
    def __init__(self, parallel: Pairs, noise: float):
        self._parallel = parallel
        self._noise = noise
        # The variants of which some part was left out
        self.misfits: Set[int] = set()

    def mine(self, part: Part) -> Node:
        count = _count(part)
        empty = sum(part.get((), Counter()).values())
        if empty == count:
            return Node(Kind.SILENT, count=count)
        if empty:
            some = {trace: origins for trace, origins in part.items() if trace}
            return _block(
                Kind.CHOICE, [self.mine(some), Node(Kind.SILENT, count=empty)], count
            )
        names = {name for trace in part for name in trace}
        if len(names) == 1:
            return self._one_activity(part, names.pop(), count)
        follows = _follows(part)
        for noise in (0.0, self._noise) if self._noise > 0 else (0.0,):
            graph = self._graph(names, follows, noise)
            for cut in (
                self._choice,
                self._sequence,
                self._parallels,
                self._loop,
                self._parallels_joined,
            ):
                found = cut(part, graph, count)
                if found is not None:
                    return found
        return (
            self._once_in_each(part, names, count)
            or self._silent_repeat(part, count)
            or Node(Kind.ANY_ORDER, count=count, follows=dict(follows))
        )

    def _one_activity(self, part: Part, name: str, count: int) -> Node:
        times = sum(
            len(trace) * sum(origins.values()) for trace, origins in part.items()
        )
        activity = Node(Kind.ACTIVITY, name, count=times)
        if times == count:
            return activity
        silent = Node(Kind.SILENT, count=times - count)
        return Node(Kind.LOOP, children=(activity, silent), count=count)

    def _graph(self, names: Set[str], follows: "Counter[Edge]", noise: float) -> _Graph:
        """The graph without the edges that are rarer than `noise` of the most frequent
        edge from the same activity. The start and the end of a trace are edges too."""
        most: Dict[str, int] = defaultdict(int)
        for (first, _), times in follows.items():
            most[first] = max(most[first], times)
        kept = {
            edge for edge, times in follows.items() if times >= noise * most[edge[0]]
        }
        # The frequent ends, compared with one another as the starts are
        last = max(times for (_, second), times in follows.items() if not second)
        ends = {
            first
            for (first, second), times in follows.items()
            if not second and times >= noise * last
        }
        both = {
            edge
            for pair in self._parallel
            if pair <= names
            for edge in permutations(pair, 2)
        }
        return _Graph(
            names,
            {(a, b) for a, b in kept if a and b} | both,
            {b for a, b in kept if not a},
            ends,
        )

    # Cuts

    def _choice(self, part: Part, graph: _Graph, count: int) -> Optional[Node]:
        """Activities that never occur in one case are alternatives."""
        groups = _linked(graph.names, graph.edges)
        if len(groups) < 2:
            return None
        parts: List[Part] = [{} for _ in groups]
        for trace, origins in part.items():
            fits = [
                place for place, each in enumerate(groups) if each.issuperset(trace)
            ]
            if fits:
                _put(parts[fits[0]], trace, origins)
            else:
                self.misfits.update(origins)
        return self._combine(Kind.CHOICE, parts, count)

    def _sequence(self, part: Part, graph: _Graph, count: int) -> Optional[Node]:
        """Groups of which each reaches the next ones, and none reaches back."""
        reach = _reach(graph)
        groups = [{name} for name in sorted(graph.names)]

        def in_order(first: Set[str], second: Set[str]) -> bool:
            pairs = list(product(first, second))
            forward = [b in reach[a] for a, b in pairs]
            back = [a in reach[b] for a, b in pairs]
            return (all(forward) and not any(back)) or (all(back) and not any(forward))

        _merge(groups, lambda first, second: not in_order(first, second))
        if len(groups) < 2:
            return None
        # The first group reaches every other one, and the last reaches none
        groups.sort(key=lambda each: -len(reach[min(each)] - each))
        groups = self._skipped_together(part, groups)
        place = {name: at for at, each in enumerate(groups) for name in each}
        parts: List[Part] = [{} for _ in groups]
        for trace, origins in part.items():
            places = [place[name] for name in trace]
            if places != sorted(places):
                self.misfits.update(origins)
                continue
            for at, each in enumerate(groups):
                _put(parts[at], tuple(n for n in trace if n in each), origins)
        return self._combine(Kind.SEQUENCE, parts, count)

    def _skipped_together(self, part: Part, groups: Groups) -> Groups:
        """The groups, with neighbours that the same traces leave out joined into one, so
        that they become one optional block and not a choice each."""
        joined: Groups = []
        last: Set[Trace] = set()
        for group in groups:
            skips = {trace for trace in part if group.isdisjoint(trace)}
            both, one = (
                _count({trace: part[trace] for trace in traces})
                for traces in (skips & last, skips ^ last)
            )
            if both and one <= self._noise * both:
                joined[-1] |= group
            else:
                joined.append(set(group))
            last = skips
        # A single group would be the same part again
        return joined if len(joined) > 1 else groups

    def _parallels(
        self, part: Part, graph: _Graph, count: int, join: bool = False
    ) -> Optional[Node]:
        """Groups whose activities all follow one another in both orders.

        A block ends when all its branches have, so each branch can begin it and end it,
        unless the times show that they overlap. With `join`, a group that cannot is
        taken into another one.
        """
        groups = _linked(
            graph.names,
            (
                (a, b)
                for a, b in combinations(sorted(graph.names), 2)
                if not {(a, b), (b, a)} <= graph.edges
            ),
        )
        if len(groups) < 2:
            return None
        if not self._all_overlap(groups):
            whole = [
                each for each in groups if each & graph.starts and each & graph.ends
            ]
            if len(whole) < 2 or (len(whole) < len(groups) and not join):
                return None
            for each in groups:
                if each not in whole:
                    whole[0] |= each
            groups = whole
        parts: List[Part] = [{} for _ in groups]
        for trace, origins in part.items():
            for at, each in enumerate(groups):
                _put(parts[at], tuple(n for n in trace if n in each), origins)
        return self._combine(Kind.PARALLEL, parts, count)

    def _parallels_joined(
        self, part: Part, graph: _Graph, count: int
    ) -> Optional[Node]:
        # After the loops, because what is done between two passes of a parallel body
        # cannot begin or end it either
        return self._parallels(part, graph, count, join=True)

    def _all_overlap(self, groups: Groups) -> bool:
        return all(
            frozenset(pair) in self._parallel
            for first, second in combinations(groups, 2)
            for pair in product(first, second)
        )

    def _loop(self, part: Part, graph: _Graph, count: int) -> Optional[Node]:
        """A body, and what is done before the body is repeated."""
        body = graph.starts | graph.ends
        inner = (edge for edge in graph.edges if not body.intersection(edge))
        redo: Set[str] = set()
        for each in _linked(graph.names - body, inner):
            if _repeats(each, graph):
                redo |= each
        if not redo:
            return None
        # A repeat does the whole body again, so what every trace has once is beside the
        # loop and not in it
        beside = self._once_in_each(part, graph.names, count)
        if beside is not None:
            return beside
        parts: Tuple[Part, Part] = ({}, {})
        for trace, origins in part.items():
            if trace[0] in redo or trace[-1] in redo:
                self.misfits.update(origins)
                continue
            for again, run in _runs(trace, redo):
                _put(parts[again], run, origins)
        return self._repeated(parts)

    def _repeated(self, parts: Tuple[Part, Part]) -> Node:
        """A loop over the runs of its body and the runs in between."""
        times = _count(parts[0]) - _count(parts[1])
        body, redo = (self.mine(each) for each in parts)
        return Node(Kind.LOOP, children=(body, redo), count=times)

    def _combine(self, kind: Kind, parts: Iterable[Part], count: int) -> Node:
        return _block(kind, [self.mine(each) for each in parts if each], count)

    # What is left when no cut applies

    def _once_in_each(self, part: Part, names: Set[str], count: int) -> Optional[Node]:
        """An activity that every trace has exactly once is parallel to the rest."""
        for name in sorted(names):
            if all(trace.count(name) == 1 for trace in part):
                rest: Part = {}
                for trace, origins in part.items():
                    _put(rest, tuple(n for n in trace if n != name), origins)
                alone = Node(Kind.ACTIVITY, name, count=count)
                return _block(Kind.PARALLEL, [alone, self.mine(rest)], count)
        return None

    def _silent_repeat(self, part: Part, count: int) -> Optional[Node]:
        """A body that is repeated with nothing in between: a trace is divided where an
        activity that ends traces is followed by one that begins them."""
        starts = {trace[0] for trace in part}
        ends = {trace[-1] for trace in part}
        runs: Part = {}
        for trace, origins in part.items():
            cuts = [
                at
                for at, (a, b) in enumerate(pairwise(trace), start=1)
                if a in ends and b in starts
            ]
            for first, last in pairwise([0, *cuts, len(trace)]):
                _put(runs, trace[first:last], origins)
        times = _count(runs)
        # Without a division, the same part would be mined again and again, and runs of
        # one activity each show no order
        if times == count or all(len(run) == 1 for run in runs):
            return None
        silent = Node(Kind.SILENT, count=times - count)
        return Node(Kind.LOOP, children=(self.mine(runs), silent), count=count)


def _follows(part: Part) -> "Counter[Edge]":
    found: Counter[Edge] = Counter()
    for trace, origins in part.items():
        times = sum(origins.values())
        for edge in pairwise(("", *trace, "")):
            found[edge] += times
    return found


def _block(kind: Kind, children: Iterable[Node], count: int) -> Node:
    """A block without the children that add nothing: one of the same kind inside it, a
    silent step where the others happen anyway, and a block with one child."""
    kept: List[Node] = []
    for child in children:
        if child.kind is kind:
            kept += child.children
        elif child.kind is not Kind.SILENT or kind is Kind.CHOICE:
            kept.append(child)
    if len(kept) == 1:
        return kept[0]
    if not kept:
        return Node(Kind.SILENT, count=count)
    return Node(kind, children=tuple(kept), count=count)


def _merge(groups: Groups, together: Callable[[Set[str], Set[str]], bool]) -> None:
    """Joins groups that belong together until no two do."""
    at = 0
    while at < len(groups):
        for other in range(at + 1, len(groups)):
            if together(groups[at], groups[other]):
                groups[at] |= groups.pop(other)
                # The larger group can now belong with one that was passed
                at = -1
                break
        at += 1


def _linked(names: Iterable[str], links: Iterable[Edge]) -> Groups:
    """The names in groups that the links connect, in either direction."""
    group = {name: {name} for name in sorted(names)}
    for first, second in links:
        if group[first] is not group[second]:
            joined = group[first] | group[second]
            group.update(dict.fromkeys(joined, joined))
    return list({id(each): each for each in group.values()}.values())


def _reach(graph: _Graph) -> Dict[str, Set[str]]:
    after: Dict[str, Set[str]] = {name: set() for name in graph.names}
    for first, second in graph.edges:
        after[first].add(second)
    found = {}
    for name in graph.names:
        seen: Set[str] = set()
        waiting = [name]
        while waiting:
            new = after[waiting.pop()] - seen
            seen |= new
            waiting += new
        found[name] = seen
    return found


def _repeats(part: Set[str], graph: _Graph) -> bool:
    """Whether a part leads from every end of the body back to every start of it, and is
    connected to the body in no other way."""
    entering = {(a, b) for a, b in graph.edges if b in part and a not in part}
    leaving = {(a, b) for a, b in graph.edges if a in part and b not in part}
    entered, left = {b for _, b in entering}, {a for a, _ in leaving}
    return (
        bool(entering and leaving)
        and entering == set(product(graph.ends, entered))
        and leaving == set(product(left, graph.starts))
    )


def _runs(trace: Trace, redo: Set[str]) -> List[Tuple[bool, Trace]]:
    """The trace in runs, each with whether it is of the part that is done in between."""
    found: List[Tuple[bool, List[str]]] = []
    for name in trace:
        again = name in redo
        if not found or found[-1][0] != again:
            found.append((again, []))
        found[-1][1].append(name)
    return [(again, tuple(names)) for again, names in found]
