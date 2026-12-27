"""Finds the errors of an expression that can be known before a run.

`trial` walks an expression as `Expression.evaluate` does, with what is known of each
name in place of its value: the value itself for a constant, or a few sample values of
its type. An operator or a call is tried with every combination of the samples, and it
is an error only when none of them works. So `name + 1` is an error when `name` is text,
and `1 / x` is not one when `x` is a number that may be zero. A name of which nothing is
known makes everything computed from it unknown.
"""

import ast
import itertools
from typing import Any, Callable, Dict, List, Mapping, NamedTuple, Optional, Tuple

from desflow.core.expressions import (
    _ARITHMETIC,
    _COMPARISONS,
    _FUNCTIONS,
    _NUMBERS,
    _WORK,
    CONSTANTS,
    Expression,
)


class Possible(NamedTuple):
    """What is known of a value before the run.

    Attributes:
        samples: Values of each type it may have, or None when nothing is known.
        exact: Whether the one sample is the value itself, as for a constant.
    """

    samples: Optional[Tuple[Any, ...]]
    exact: bool = False


UNKNOWN = Possible(None)
# The numbers are far apart, so a pair of them is found in any order a function needs
NUMBER = Possible((1, 0.5, 10**9, -(10**9)))
BOOLEAN = Possible((True, False))
TEXT = Possible(("a", "1", ""))
LIST = Possible(([], [1], ["a"], [{}]))
MAPPING = Possible(({}, {"a": 1}))
NONE = Possible((None,))

# The most samples an operator is tried with; above it the result is unknown
_MOST_TRIES = 2_000
# The functions that give a part of what they read. The samples do not hold what the
# real value holds, so what these give is known only for constants
_PARTS = ("get_key", "max", "min", "sum")
# What each call that reads the run gives
_READS: Dict[str, Possible] = {
    "has": BOOLEAN,
    "count": NUMBER,
    "running": NUMBER,
    "peek": NUMBER,
    "items": LIST,
    "held": LIST,
    "waiting": LIST,
    "putting": LIST,
    "getting": LIST,
    "members": LIST,
}


def exactly(value: Any) -> Possible:
    """What is known of a constant.

    Args:
        value: The constant.
    """
    return Possible((value,), True)


def type_of(value: Any) -> Possible:
    """The samples of the type of a value.

    Args:
        value: The value.
    """
    if value is None:
        return NONE
    if isinstance(value, bool):
        return BOOLEAN
    if isinstance(value, (int, float)):
        return NUMBER
    if isinstance(value, str):
        return TEXT
    if isinstance(value, (list, tuple)):
        return LIST
    return MAPPING if isinstance(value, dict) else UNKNOWN


def widened(value: Possible) -> Possible:
    """The type of a constant in place of the constant, for a place that may not be
    read with this value, such as the branch of a condition.

    Args:
        value: What is known of the value.
    """
    if value.exact and value.samples is not None:
        return type_of(value.samples[0])
    return value


def any_of(values: List[Possible]) -> Possible:
    """What is known of a value that is one of several.

    Args:
        values: What is known of each.
    """
    if len(values) == 1:
        return values[0]
    samples: List[Any] = []
    for value in map(widened, values):
        if value.samples is None:
            return UNKNOWN
        samples += [s for s in value.samples if not _holds(samples, s)]
    return Possible(tuple(samples))


def _holds(samples: List[Any], value: Any) -> bool:
    """Whether the samples hold the value with the same type; `True == 1`."""
    return any(type(s) is type(value) and s == value for s in samples)


class _Fails(Exception):
    """The expression fails whenever the part being tried is evaluated."""


def trial(
    expression: Expression, names: Mapping[str, Possible]
) -> Tuple[Possible, Optional[str]]:
    """Tries an expression with what is known of its names.

    Args:
        expression: The parsed expression.
        names: What is known of each bare name; one that is missing is unknown.

    Returns:
        Tuple[Possible, Optional[str]]: What is known of its value, and why it fails,
            or None when no certain error was found.
    """
    try:
        return _value(expression._tree, names, frozenset()), None
    except _Fails as exc:
        return UNKNOWN, str(exc)


def operations(expression: Expression) -> int:
    """How many operations an expression holds: each operator, comparison, call,
    `if ... else`, comprehension and mapping counts as one.

    Args:
        expression: The parsed expression.
    """
    count = 0
    for node in ast.walk(expression._tree):
        if isinstance(node, (ast.BinOp, ast.IfExp, ast.Call, ast.ListComp, ast.Dict)):
            count += 1
        elif isinstance(node, ast.UnaryOp):
            count += isinstance(node.op, ast.Not)
        elif isinstance(node, ast.BoolOp):
            count += len(node.values) - 1
        elif isinstance(node, ast.Compare):
            count += len(node.ops)
    return count


def _apply(function: Callable[..., Any], *arguments: Possible) -> Possible:
    """What a function gives for the arguments. It raises `_Fails` when it fails with
    every combination of the samples."""
    known = [a.samples for a in arguments if a.samples is not None]
    if len(known) < len(arguments):
        return UNKNOWN
    exact = all(argument.exact for argument in arguments)
    tries = 1
    for samples in known:
        tries *= len(samples)
    if tries > _MOST_TRIES:
        return UNKNOWN
    results: List[Any] = []
    failure: Optional[Exception] = None
    for values in itertools.product(*known):
        _WORK.made = 0
        try:
            results.append(function(*values))
        except (KeyError, IndexError) as exc:
            if not exact:
                return UNKNOWN  # a sample does not hold what the real value holds
            failure = failure or exc
        except (ArithmeticError, TypeError, ValueError, MemoryError) as exc:
            failure = failure or exc
    if not results:
        key = isinstance(failure, KeyError)
        raise _Fails(f"no key {failure}" if key else str(failure))
    return exactly(results[0]) if exact else any_of([type_of(r) for r in results])


def _within(value: Any, low: Any, high: Any) -> Any:
    """`clamp` without its check that `low` is not above `high`."""
    return min(max(value, low), high)


def _value(node: ast.AST, names: Mapping[str, Possible], loops: frozenset) -> Possible:
    """What is known of the value of a node."""
    if isinstance(node, ast.Constant):
        return exactly(node.value)
    if isinstance(node, ast.Name):
        if node.id in loops:
            return UNKNOWN
        if node.id == "t":
            return NUMBER
        if node.id not in names and node.id in CONSTANTS:
            return exactly(CONSTANTS[node.id])
        return names.get(node.id, UNKNOWN)
    if isinstance(node, ast.Attribute):
        source = node.value
        reads = isinstance(source, ast.Name) and source.id not in loops
        return NUMBER if reads and source.id in _NUMBERS else UNKNOWN  # type: ignore[attr-defined]
    if isinstance(node, ast.Call):
        name = node.func.id  # type: ignore[attr-defined]
        if name in _READS:
            return _READS[name]
        values = [_value(argument, names, loops) for argument in node.args]
        function = _FUNCTIONS[name][0]
        if name == "clamp" and not (values[1].exact and values[2].exact):
            function = _within  # the samples do not show which bound is lower
        found = _apply(function, *values)
        return UNKNOWN if name in _PARTS and not found.exact else found
    if isinstance(node, ast.Subscript):
        if isinstance(node.slice, ast.Slice) or not isinstance(node.value, ast.Name):
            return UNKNOWN
        base = _value(node.value, names, loops)
        index = _value(node.slice, names, loops)
        found = _apply(lambda held, key: held[key], base, index)
        return found if found.exact else UNKNOWN
    if isinstance(node, ast.BinOp):
        left = _value(node.left, names, loops)
        return _apply(
            _ARITHMETIC[type(node.op)], left, _value(node.right, names, loops)
        )
    if isinstance(node, ast.UnaryOp):
        operand = _value(node.operand, names, loops)
        if isinstance(node.op, ast.Not):
            return _apply(lambda value: not value, operand)
        minus = isinstance(node.op, ast.USub)
        return _apply(lambda value: -value if minus else +value, operand)
    if isinstance(node, ast.BoolOp):
        return _bool(node, names, loops)
    if isinstance(node, ast.Compare):
        return _compare(node, names, loops)
    if isinstance(node, ast.List):
        items = [_value(element, names, loops) for element in node.elts]
        if all(item.exact for item in items):
            return exactly([item.samples[0] for item in items])  # type: ignore[index]
        return LIST
    if isinstance(node, ast.Dict):
        for part in (*node.keys, *node.values):
            if part is not None:
                _value(part, names, loops)
        return MAPPING
    if isinstance(node, ast.ListComp):
        clause = node.generators[0]
        looped = _value(clause.iter, names, loops)
        _apply(iter, looped)
        if looped.exact and not looped.samples[0]:  # type: ignore[index]
            return LIST  # nothing after `for` is evaluated
        inner = loops | {clause.target.id}  # type: ignore[attr-defined]
        maybe = _maybe(names)
        for part in clause.ifs:
            test = _value(part, maybe, inner)
            if test.exact and not test.samples[0]:  # type: ignore[index]
                return LIST
        _value(node.elt, maybe, inner)
        return LIST
    assert isinstance(node, ast.IfExp)
    test = _value(node.test, names, loops)
    if test.exact:
        taken = node.body if test.samples[0] else node.orelse  # type: ignore[index]
        return _value(taken, names, loops)
    maybe = _maybe(names)
    return any_of([_value(part, maybe, loops) for part in (node.body, node.orelse)])


def _maybe(names: Mapping[str, Possible]) -> Mapping[str, Possible]:
    """The names for a part that may not be evaluated: a condition on a constant, such
    as `d > 0`, may be what keeps the part from failing with it."""
    return {name: widened(value) for name, value in names.items()}


def _bool(
    node: ast.BoolOp, names: Mapping[str, Possible], loops: frozenset
) -> Possible:
    """`and` and `or`, which stop at the first operand that decides."""
    stops = isinstance(node.op, ast.Or)
    found: List[Possible] = []
    for operand in node.values:
        value = _value(operand, names, loops)
        if value.exact and bool(value.samples[0]) is stops:  # type: ignore[index]
            return any_of([*found, value])
        if not value.exact:
            found.append(value)
            names = _maybe(names)
        elif operand is node.values[-1]:
            found.append(value)
    return any_of(found)


def _compare(
    node: ast.Compare, names: Mapping[str, Possible], loops: frozenset
) -> Possible:
    """A comparison, whose later parts are read only while the earlier ones hold."""
    left = _value(node.left, names, loops)
    result = exactly(True)
    for op, comparator in zip(node.ops, node.comparators):
        right = _value(comparator, names, loops)
        held = _apply(_COMPARISONS[type(op)], left, right)
        if held.exact and not held.samples[0]:  # type: ignore[index]
            return held
        if not held.exact:
            result = BOOLEAN
            names = _maybe(names)
        left = right
    return result
