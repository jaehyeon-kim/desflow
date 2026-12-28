"""Case attributes, and the rules by which they decide a branch."""

import keyword
import random
from bisect import bisect_right
from collections import Counter
from dataclasses import dataclass, field
from typing import (
    Any,
    Collection,
    Dict,
    FrozenSet,
    Iterator,
    List,
    Mapping,
    Optional,
    Sequence,
    Set,
    Tuple,
    Union,
)

import numpy as np

from desflow.mining.events import Activity, EventLog
from desflow.mining.tree import Kind, Node

_VALUES = 20
_CASES = 5
_DEPTH = 3
_FOLDS = 5
# Rules must name the branch of this much more of the cases than the largest share does
_BETTER = 0.05
# Two times this close, in seconds, are one
_SAME = 1e-3

Value = Union[str, int, float, bool]
# One test of a rule: the attribute, how it is compared, and with what
Test = Tuple[str, str, Any]


@dataclass(frozen=True)
class Attributes:
    """The columns of a log that have one value for each case.

    Attributes:
        shares: How many cases have each value, for each attribute a model can draw.
        others: The attributes with too many values or too few cases for a value.
        cases: The attributes of each case.
        unreadable: The attributes with a name that no expression can read.
        owners: The case that each item belongs to, for the attributes of items.
    """

    shares: Mapping[str, Mapping[Value, int]]
    others: Tuple[str, ...]
    cases: Mapping[str, Mapping[str, Value]]
    unreadable: Tuple[str, ...] = ()
    owners: Mapping[str, str] = field(default_factory=dict)


@dataclass(frozen=True)
class Rule:
    """A condition, and how often each branch was taken where it holds.

    Attributes:
        condition: The condition, as a blueprint writes it. Empty for the default.
        counts: The count of each branch, by its place in the choice. The end of a loop
            is a choice between leaving, 0, and another round, 1.
        names: The attributes that the condition reads.
        tests: The tests that hold for these cases, also for the default.
    """

    condition: str
    counts: Mapping[int, int]
    names: FrozenSet[str] = frozenset()
    tests: Tuple[Test, ...] = ()


@dataclass(frozen=True)
class Changing:
    """The values that a choice can read, and when each case had them.

    Attributes:
        values: The values of each case by name, each with the time from which it held,
            in the order of time.
        numbers: The names whose values are compared with a limit.
        set_by: The activities that change a value, by its name.
        nullable: The names that are null in some case, after they are set.
        first: The names that every case has from its start.
        owners: The case that each item belongs to, for the values of items.
    """

    values: Mapping[str, Mapping[str, Sequence[Tuple[float, Any]]]]
    numbers: FrozenSet[str] = frozenset()
    set_by: Mapping[str, FrozenSet[str]] = field(default_factory=dict)
    nullable: FrozenSet[str] = frozenset()
    first: FrozenSet[str] = frozenset()
    owners: Mapping[str, str] = field(default_factory=dict)

    @property
    def names(self) -> List[str]:
        """The names, in the order of the alphabet."""
        return sorted({name for case in self.values.values() for name in case})

    def at(self, case: str, moment: float) -> Dict[str, Any]:
        """The values of a case at a time, without those that it did not have yet.

        Args:
            case: The case.
            moment: The time.
        """
        found = {}
        for name, entries in self.values.get(case, {}).items():
            place = bisect_right(entries, moment + _SAME, key=lambda entry: entry[0])
            if place:
                found[name] = entries[place - 1][1]
        return found


def case_attributes(log: EventLog) -> Attributes:
    """
    Finds the attributes of the cases of a log.

    Args:
        log: The log.

    Returns:
        Attributes: Each column with one value for each case. One whose value is the
            same in every case is left out.
    """
    cases: Dict[str, Dict[str, Value]] = {}
    changing = set()
    names: Dict[str, None] = {}
    for each in log.activities:
        found = cases.setdefault(each.case, {})
        for name, value in each.data.items():
            if value is None or value == "":
                continue
            names[name] = None
            if not isinstance(value, (str, int, float, bool)):
                changing.add(name)
            elif found.setdefault(name, value) != value:
                changing.add(name)
    shares: Dict[str, Dict[Value, int]] = {}
    others, unreadable = [], []
    for name in names:
        counts = Counter(case[name] for case in cases.values() if name in case)
        # The items of one case are not independent, so they count once
        of = {(log.owner(k), case[name]) for k, case in cases.items() if name in case}
        fewest = min(Counter(value for _, value in of).values(), default=0)
        if name in changing or len(counts) < 2:
            continue
        if not name.isidentifier() or keyword.iskeyword(name):
            unreadable.append(name)
            continue
        # A case without a value has none to draw
        whole = sum(counts.values()) == len(cases)
        if whole and len(counts) <= _VALUES and fewest >= _CASES:
            shares[name] = dict(sorted(counts.items(), key=lambda pair: str(pair[0])))
        else:
            others.append(name)
    return Attributes(shares, tuple(others), cases, tuple(unreadable), log.items.cases)


def branch_rules(
    tree: Node,
    log: EventLog,
    attributes: Attributes,
    changing: Optional[Changing] = None,
) -> Dict[int, List[Rule]]:
    """
    Finds the choices that the attributes of a case decide.

    Args:
        tree: The process tree.
        log: The log it was found in.
        attributes: The attributes of its cases.
        changing: The values that change during a case, with the attributes among them.
            With them, each choice is learned from the values at that point, a loop can
            be left by a condition, and a number is compared with a limit.

    Returns:
        Dict[int, List[Rule]]: The rules of each choice, by the `id` of its node. The
            last rule is the default. A choice that no rule decides is not in it.
    """
    if changing is not None:
        choices = _Choices(changing)
        visits = [
            _Visit(case, tuple(group), min(each.arrived for each in group))
            for case, group in log.cases().items()
        ]
        choices.visit(tree, visits, frozenset(), frozenset())
        return choices.found
    if not attributes.shares:
        return {}
    done = {case: {each.name for each in group} for case, group in log.cases().items()}
    found: Dict[int, List[Rule]] = {}
    _visit(tree, done, attributes, found)
    return found


def _visit(
    node: Node,
    reached: Mapping[str, Any],
    attributes: Attributes,
    found: Dict[int, List[Rule]],
) -> None:
    if node.kind is Kind.LOOP:
        body, redo = node.children
        _visit(body, reached, attributes, found)
        # A case that was not done again never reached the choices of the redo part
        again = redo.activities()
        inside = {case: names for case, names in reached.items() if names & set(again)}
        _visit(redo, inside, attributes, found)
        return
    if node.kind is not Kind.CHOICE:
        for child in node.children:
            _visit(child, reached, attributes, found)
        return
    taken: Dict[str, int] = {}
    silent = [n for n, child in enumerate(node.children) if not child.activities()]
    for case, names in reached.items():
        places = [
            place
            for place, child in enumerate(node.children)
            if names & set(child.activities())
        ]
        if not places:
            places = silent
        # A case that took two branches, in a loop, does not show what decides
        if len(places) == 1:
            taken[case] = places[0]
    if len(taken) >= 2 * _CASES:
        rows = [
            _Row(attributes.owners.get(case, case), attributes.cases[case], at)
            for case, at in taken.items()
        ]
        rules = _learn(rows, sorted(attributes.shares))
        if rules is not None:
            found[id(node)] = rules
    for place, child in enumerate(node.children):
        inside = {case: reached[case] for case, at in taken.items() if at == place}
        _visit(child, inside, attributes, found)


@dataclass(frozen=True)
class _Visit:
    """One time that a case came to a block: its activities from then on, or inside the
    block, and the time it came."""

    case: str
    activities: Tuple[Activity, ...]
    since: float


class _Choices:
    """Learns each choice of a tree from the values that the case had when it came to it."""

    def __init__(self, known: Changing):
        self._known = known
        self.found: Dict[int, List[Rule]] = {}

    def visit(
        self,
        node: Node,
        visits: Sequence[_Visit],
        before: FrozenSet[str],
        sure: FrozenSet[str],
    ) -> None:
        """Learns the choices inside a block.

        Args:
            node: The block.
            visits: Every time that a case came to it.
            before: The activities that are done before it, in the same visit.
            sure: The activities that every case has done before it.
        """
        if node.kind is Kind.CHOICE:
            self._choice(node, visits, before, sure)
        elif node.kind is Kind.LOOP:
            self._loop(node, visits, before, sure)
        else:
            for child in node.children:
                self.visit(child, visits, before, sure)
                if node.kind is Kind.SEQUENCE:
                    before = before | child.activities()
                    sure = sure | _always(child)

    def _choice(
        self,
        node: Node,
        visits: Sequence[_Visit],
        before: FrozenSet[str],
        sure: FrozenSet[str],
    ) -> None:
        names = [child.activities() for child in node.children]
        silent = [place for place, each in enumerate(names) if not each]
        taken: List[Tuple[_Visit, int]] = []
        for visit in visits:
            done = {each.name for each in visit.activities}
            places = [p for p, each in enumerate(names) if done & each] or silent
            # A visit that took two branches does not follow the tree
            if len(places) == 1:
                taken.append((visit, places[0]))
        self._decide(
            node,
            [(visit.case, _came(visit, before), place) for visit, place in taken],
            self._known.names,
            sure,
        )
        for place, child in enumerate(node.children):
            inside = [visit for visit, at in taken if at == place]
            self.visit(child, inside, before, sure)

    def _loop(
        self,
        node: Node,
        visits: Sequence[_Visit],
        before: FrozenSet[str],
        sure: FrozenSet[str],
    ) -> None:
        body, redo = node.children
        bodies, redone, ends = [], [], []
        for visit in visits:
            rounds = _rounds(node, visit, _came(visit, before))
            for number, (work, again) in enumerate(rounds, start=1):
                bodies.append(work)
                left = max((e.end for e in work.activities), default=work.since)
                ends.append((visit.case, left, int(number < len(rounds))))
                if again is not None:
                    redone.append(again)
        inside = node.activities()
        self._decide(
            node,
            ends,
            # A value that nothing in the loop changes could keep a case in it for ever
            [n for n, by in sorted(self._known.set_by.items()) if by & inside],
            sure | _always(body),
        )
        self.visit(body, bodies, frozenset(), sure)
        self.visit(redo, redone, frozenset(), sure | _always(body))

    def _decide(
        self,
        node: Node,
        came: Sequence[Tuple[str, float, int]],
        names: List[str],
        sure: FrozenSet[str],
    ) -> None:
        owners = self._known.owners
        rows = [
            _Row(owners.get(case, case), self._known.at(case, moment), place)
            for case, moment, place in came
        ]
        names = [n for n in names if any(row.values.get(n) is not None for row in rows)]
        # One case can come here many times, and shows only itself
        if len({row.case for row in rows}) >= 2 * _CASES and names:
            known = self._known
            # A case of the model can come here by a share, with a value that no case of
            # the log had here
            missing = {
                name
                for name in names
                if name in known.nullable
                or (
                    name not in known.first
                    and not known.set_by.get(name, frozenset()) & sure
                )
            }
            rules = _learn(rows, names, known.numbers, missing)
            if rules is not None:
                self.found[id(node)] = rules


def _always(node: Node) -> FrozenSet[str]:
    """The activities that every case which passes a block has done."""
    if node.kind is Kind.ACTIVITY:
        return frozenset(node.activities())
    if node.kind is Kind.LOOP:
        return _always(node.children[0])
    if node.kind is Kind.CHOICE:
        first, *others = map(_always, node.children)
        return first.intersection(*others)
    if node.kind is Kind.ANY_ORDER:
        return frozenset()
    return frozenset(name for child in node.children for name in _always(child))


def _came(visit: _Visit, before: FrozenSet[str]) -> float:
    """When a case came to a block: the end of the last activity that is done before."""
    ends = [each.end for each in visit.activities if each.name in before]
    return max(ends, default=visit.since)


def _rounds(
    node: Node, visit: _Visit, since: float
) -> List[Tuple[_Visit, Optional[_Visit]]]:
    """Each round of a loop: its body, and what was done before the next one."""
    body, redo = (child.activities() for child in node.children)
    once = not _has_loop(node.children[0])
    parts: List[Tuple[List[Activity], List[Activity]]] = [([], [])]
    for each in visit.activities:
        work, again = parts[-1]
        if each.name in redo:
            again.append(each)
        elif each.name in body:
            repeated = once and any(each.name == other.name for other in work)
            if again or repeated:
                parts.append(([each], []))
            else:
                work.append(each)
    found = []
    for number, (work, again) in enumerate(parts):
        done = _Visit(visit.case, tuple(work), since)
        left = max((each.end for each in work), default=since)
        following = number + 1 < len(parts)
        found.append(
            (done, _Visit(visit.case, tuple(again), left) if following else None)
        )
        since = max((each.end for each in again), default=left)
    return found


def _has_loop(node: Node) -> bool:
    return node.kind in (Kind.LOOP, Kind.ANY_ORDER) or any(
        _has_loop(child) for child in node.children
    )


@dataclass(frozen=True)
class _Row:
    case: str
    values: Mapping[str, Any]
    branch: int


_OTHER = {"==": "!=", "<=": ">", "is None": "is not None"}


def holds(found: Any, test: Test) -> bool:
    """
    Whether a value passes a test.

    Args:
        found: The value, or None for a missing one.
        test: The test.

    Returns:
        bool: Whether it does. A missing value is not below a limit.
    """
    _, sign, value = test
    if sign in ("==", "!="):
        return (found == value) is (sign == "==")
    if sign in ("is None", "is not None"):
        return (found is None) is (sign == "is None")
    return (found is not None and found <= value) is (sign == "<=")


def _holds(row: _Row, test: Test) -> bool:
    return holds(row.values.get(test[0]), test)


def _learn(
    rows: List[_Row],
    names: List[str],
    numbers: Collection[str] = (),
    missing: Collection[str] = (),
) -> Optional[List[Rule]]:
    counts = Counter(row.branch for row in rows)
    if len(counts) < 2:
        return None
    random.Random(1).shuffle(rows)
    # All rows of a case are in one part, because they are not independent
    folds: Dict[str, int] = {}
    for row in rows:
        folds.setdefault(row.case, len(folds) % _FOLDS)
    right = 0
    for fold in range(_FOLDS):
        others = [row for row in rows if folds[row.case] != fold]
        leaves = _grow(others, names, numbers, ())
        for row in rows:
            if folds[row.case] == fold:
                right += _most(_leaf_of(row, leaves)) == row.branch
    if right / len(rows) < max(counts.values()) / len(rows) + _BETTER:
        return None
    leaves = _grow(rows, names, numbers, ())
    missing = {
        *missing,
        *(n for n in names if any(row.values.get(n) is None for row in rows)),
    }
    # The leaf with the most cases is the default, so its condition is not written
    leaves.sort(key=lambda leaf: sum(leaf[1].values()))
    return [
        Rule(
            "" if last else " and ".join(_text(test, missing) for test in tests),
            dict(sorted(count.items())),
            frozenset() if last else frozenset(name for name, _, _ in tests),
            tests,
        )
        for last, (tests, count) in zip(
            [False] * (len(leaves) - 1) + [True], leaves, strict=True
        )
    ]


_Leaf = Tuple[Tuple[Test, ...], "Counter[int]"]


def _grow(
    rows: Sequence[_Row],
    names: List[str],
    numbers: Collection[str],
    tests: Tuple[Test, ...],
) -> List[_Leaf]:
    counts = Counter(row.branch for row in rows)
    best: Optional[Test] = None
    lowest = _impurity(counts) - 1e-9
    if len(tests) < _DEPTH and len(counts) > 1:
        for name in names:
            for test, impurity in _splits(rows, name, name in numbers, counts):
                # A split must take away a part of the mixture that chance would not
                if impurity < lowest and impurity < 0.95 * _impurity(counts):
                    best, lowest = test, impurity
    if best is None:
        return [(tests, counts)]
    name, sign, value = best
    inside = [row for row in rows if _holds(row, best)]
    outside = [row for row in rows if not _holds(row, best)]
    return [
        *_grow(inside, names, numbers, (*tests, best)),
        *_grow(outside, names, numbers, (*tests, (name, _OTHER[sign], value))),
    ]


def _splits(
    rows: Sequence[_Row], name: str, number: bool, counts: "Counter[int]"
) -> Iterator[Tuple[Test, float]]:
    """The tests of one attribute, each with the impurity of the two parts it makes."""
    values = [row.values.get(name) for row in rows]
    known = {value for value in values if value is not None}
    tests: List[Test] = []
    if len(known) > 0 and None in values:
        tests.append((name, "is None", None))
    elif number:
        yield from _limits(name, values, rows)
        return
    if not number:
        tests += [(name, "==", value) for value in sorted(known, key=str)]
    for test in tests:
        inside: "Counter[int]" = Counter()
        # A value of few cases is not written, however often they came here
        cases: Tuple[Set[str], Set[str]] = set(), set()
        for row in rows:
            passes = _holds(row, test)
            cases[passes].add(row.case)
            inside[row.branch] += passes
        if min(len(cases[0]), len(cases[1])) >= _CASES:
            inside = +inside
            yield test, _impurity(inside) + _impurity(counts - inside)


def _limits(
    name: str, values: Sequence[Any], rows: Sequence[_Row]
) -> Iterator[Tuple[Test, float]]:
    """The best limit on a number, tried between every two neighbours."""
    data = np.asarray(values, dtype=float)
    order = np.argsort(data, kind="stable")
    data = data[order]
    branches = np.asarray([row.branch for row in rows])[order]
    cases = [rows[place].case for place in order]
    kinds, codes = np.unique(branches, return_inverse=True)
    ones = np.zeros((len(data), len(kinds)))
    ones[np.arange(len(data)), codes] = 1
    below = np.cumsum(ones, axis=0)[:-1]
    above = ones.sum(axis=0) - below
    size = np.arange(1, len(data))
    impurity = (
        len(data)
        - (below**2).sum(axis=1) / size
        - (above**2).sum(axis=1) / (len(data) - size)
    )
    under, over = _so_far(cases)[:-1], _so_far(cases[::-1])[::-1][1:]
    allowed = (data[1:] > data[:-1]) & (under >= _CASES) & (over >= _CASES)
    if not allowed.any():
        return
    impurity[~allowed] = np.inf
    at = int(np.argmin(impurity))
    limit = limit_between(data[at], data[at + 1])
    if limit >= data[at + 1]:
        # No number is between them. The limit itself belongs to the numbers below it
        limit = data[at].item()
    yield (name, "<=", limit), impurity[at]


def _so_far(cases: Sequence[str]) -> np.ndarray:
    """How many different cases there are up to each place."""
    seen: Set[str] = set()
    found = []
    for case in cases:
        seen.add(case)
        found.append(len(seen))
    return np.asarray(found)


def _impurity(counts: Mapping[int, int]) -> float:
    """The Gini impurity of the counts, times their sum."""
    total = sum(counts.values())
    return total - sum(count**2 for count in counts.values()) / total if total else 0.0


def _leaf_of(row: _Row, leaves: List[_Leaf]) -> "Counter[int]":
    for tests, counts in leaves:
        if all(_holds(row, test) for test in tests):
            return counts
    raise AssertionError("every case is in one leaf")


def _most(counts: Mapping[int, int]) -> int:
    return min(counts, key=lambda branch: (-counts[branch], branch))


def _text(test: Test, missing: Collection[str]) -> str:
    name, sign, value = test
    if value is None:
        return f"attr.{name} {sign}"
    text = f"attr.{name} {sign} {value!r}"
    if name not in missing or sign in ("==", "!="):
        return text
    if sign == "<=":
        return f"attr.{name} is not None and {text}"
    return f"(attr.{name} is None or {text})"


def limit_between(low: float, high: float) -> float:
    """
    A number with few digits that parts two others.

    Args:
        low: The lower one.
        high: The higher one.

    Returns:
        float: A number between them, a whole one when it can be, or `high` when no
            number is.
    """
    low, high = float(low), float(high)
    middle = low + (high - low) / 2
    for digits in range(1, 18):
        found = float(f"{middle:.{digits}g}")
        if low < found < high:
            return int(found) if found.is_integer() else found
    return high
