"""Case attributes, and the rules by which they decide a branch."""

import keyword
import random
from collections import Counter
from dataclasses import dataclass
from typing import Any, Dict, List, Mapping, Optional, Sequence, Tuple, Union

from desflow.mining.events import EventLog
from desflow.mining.tree import Kind, Node

_VALUES = 20
_CASES = 5
_DEPTH = 3
_FOLDS = 5
# Rules must name the branch of this much more of the cases than the largest share does
_BETTER = 0.05

Value = Union[str, int, float, bool]


@dataclass(frozen=True)
class Attributes:
    """The columns of a log that have one value for each case.

    Attributes:
        shares: How many cases have each value, for each attribute a model can draw.
        others: The attributes with too many values or too few cases for a value.
        cases: The attributes of each case.
        unreadable: The attributes with a name that no expression can read.
    """

    shares: Mapping[str, Mapping[Value, int]]
    others: Tuple[str, ...]
    cases: Mapping[str, Mapping[str, Value]]
    unreadable: Tuple[str, ...] = ()


@dataclass(frozen=True)
class Rule:
    """A condition, and how often each branch was taken where it holds.

    Attributes:
        condition: The condition, as a blueprint writes it. Empty for the default.
        counts: The count of each branch, by its place in the choice.
    """

    condition: str
    counts: Mapping[int, int]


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
        if name in changing or len(counts) < 2:
            continue
        if not name.isidentifier() or keyword.iskeyword(name):
            unreadable.append(name)
            continue
        # A case without a value has none to draw
        whole = sum(counts.values()) == len(cases)
        if whole and len(counts) <= _VALUES and min(counts.values()) >= _CASES:
            shares[name] = dict(sorted(counts.items(), key=lambda pair: str(pair[0])))
        else:
            others.append(name)
    return Attributes(shares, tuple(others), cases, tuple(unreadable))


def branch_rules(
    tree: Node, log: EventLog, attributes: Attributes
) -> Dict[int, List[Rule]]:
    """
    Finds the choices that case attributes decide.

    Args:
        tree: The process tree.
        log: The log it was found in.
        attributes: The attributes of its cases.

    Returns:
        Dict[int, List[Rule]]: The rules of each choice, by the `id` of its node. The
            last rule is the default. A choice that no rule decides is not in it.
    """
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
        rules = _learn(taken, attributes)
        if rules is not None:
            found[id(node)] = rules
    for place, child in enumerate(node.children):
        inside = {case: reached[case] for case, at in taken.items() if at == place}
        _visit(child, inside, attributes, found)


@dataclass(frozen=True)
class _Row:
    values: Mapping[str, Value]
    branch: int


# One test of a rule: the attribute, the value, and whether it must be equal
_Test = Tuple[str, Value, bool]


def _learn(taken: Mapping[str, int], attributes: Attributes) -> Optional[List[Rule]]:
    names = sorted(attributes.shares)
    rows = [_Row(attributes.cases[case], branch) for case, branch in taken.items()]
    counts = Counter(row.branch for row in rows)
    if len(counts) < 2:
        return None
    random.Random(1).shuffle(rows)
    right = 0
    for fold in range(_FOLDS):
        leaves = _grow([r for n, r in enumerate(rows) if n % _FOLDS != fold], names, ())
        for row in rows[fold::_FOLDS]:
            right += _most(_leaf_of(row, leaves)) == row.branch
    if right / len(rows) < max(counts.values()) / len(rows) + _BETTER:
        return None
    leaves = _grow(rows, names, ())
    # The leaf with the most cases is the default, so its condition is not written
    leaves.sort(key=lambda leaf: sum(leaf[1].values()))
    return [
        Rule(
            "" if last else " and ".join(_text(test) for test in tests),
            dict(sorted(count.items())),
        )
        for last, (tests, count) in zip(
            [False] * (len(leaves) - 1) + [True], leaves, strict=True
        )
    ]


_Leaf = Tuple[Tuple[_Test, ...], "Counter[int]"]


def _grow(
    rows: Sequence[_Row], names: List[str], tests: Tuple[_Test, ...]
) -> List[_Leaf]:
    counts = Counter(row.branch for row in rows)
    best, lowest = None, _impurity(counts) - 1e-9
    if len(tests) < _DEPTH and len(counts) > 1:
        for name in names:
            for value in sorted({row.values[name] for row in rows}, key=str):
                inside = Counter(r.branch for r in rows if r.values[name] == value)
                outside = counts - inside
                size = sum(inside.values())
                if min(size, len(rows) - size) < _CASES:
                    continue
                impurity = _impurity(inside) + _impurity(outside)
                # A split must take away a part of the mixture that chance would not
                if impurity < lowest and impurity < 0.95 * _impurity(counts):
                    best, lowest = (name, value), impurity
    if best is None:
        return [(tests, counts)]
    name, value = best
    equal = [row for row in rows if row.values[name] == value]
    other = [row for row in rows if row.values[name] != value]
    return [
        *_grow(equal, names, (*tests, (name, value, True))),
        *_grow(other, names, (*tests, (name, value, False))),
    ]


def _impurity(counts: Mapping[int, int]) -> float:
    """The Gini impurity of the counts, times their sum."""
    total = sum(counts.values())
    return total - sum(count**2 for count in counts.values()) / total if total else 0.0


def _leaf_of(row: _Row, leaves: List[_Leaf]) -> "Counter[int]":
    for tests, counts in leaves:
        if all((row.values[name] == value) is equal for name, value, equal in tests):
            return counts
    raise AssertionError("every case is in one leaf")


def _most(counts: Mapping[int, int]) -> int:
    return min(counts, key=lambda branch: (-counts[branch], branch))


def _text(test: _Test) -> str:
    name, value, equal = test
    return f"attr.{name} {'==' if equal else '!='} {value!r}"
