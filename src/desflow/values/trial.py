"""What the value of a generator can be before the run, for `desflow check`.

`trial_value` walks a value as `ValueRuntime.evaluate` does, draws nothing, and reports
each `expr` and `when` that fails whatever is drawn. What a generator gives is known by
its kind: a `uniform` gives a number and a `uuid` gives text, so an expression that
reads a var knows its type.
"""

from typing import Any, Dict, List, Mapping, Tuple

from desflow.core.expressions import ANY_NAME, Expression
from desflow.core.trial import (
    BOOLEAN,
    LIST,
    MAPPING,
    NONE,
    NUMBER,
    TEXT,
    UNKNOWN,
    Possible,
    any_of,
    exactly,
    trial,
    widened,
)
from desflow.values.check import Problem, children
from desflow.values.models import (
    Add,
    Boolean,
    Divide,
    Entity,
    Expr,
    Format,
    FormatTime,
    Gen,
    Integer,
    Literal_,
    Lower,
    Max,
    Min,
    Multiply,
    Normal,
    Now,
    Object,
    OneOf,
    Pick,
    Previous,
    Repeat,
    Sample,
    Sequence,
    Subtract,
    Switch,
    Uniform,
    Upper,
    Uuid,
    Var,
    Wave,
    Weighted,
    When,
    rounded,
)

Names = Mapping[str, Possible]

# What the kinds give whose type does not follow from their arguments. A kind that is
# in no table here, such as `attr` or `call`, can give anything
_GIVES: Tuple[Tuple[Possible, Tuple[type, ...]], ...] = (
    (
        NUMBER,
        (Uniform, Integer, Normal, Sample, Multiply, Divide, Min, Max, Wave),
    ),
    (BOOLEAN, (Boolean,)),
    (TEXT, (Uuid, Now, Format, Lower, Upper, Entity)),
    (LIST, (Pick, Repeat)),
    (MAPPING, (Object,)),
)


def trial_text(
    text: str, path: Tuple[Any, ...], names: Names, found: List[Problem]
) -> Possible:
    """Tries an expression written as text.

    Args:
        text: The expression. One that does not parse is left to the checks that
            report it.
        path: Where it is written.
        names: What is known of the vars it may read.
        found: The list a problem is added to.

    Returns:
        Possible: What is known of its value.
    """
    try:
        expression = Expression(text, names=ANY_NAME)
    except ValueError:
        return UNKNOWN
    value, problem = trial(expression, names)
    if problem is not None:
        found.append((path, f"cannot evaluate '{text}': {problem}"))
    return value


def trial_value(
    node: Any, path: Tuple[Any, ...], names: Names, found: List[Problem]
) -> Possible:
    """Tries the expressions of a value.

    Args:
        node: The value: a generator, a mapping, a list or a constant.
        path: Where it is written.
        names: What is known of the vars it may read.
        found: The list each problem is added to.

    Returns:
        Possible: What is known of the value.
    """
    if not isinstance(node, Gen):
        if isinstance(node, (dict, list)) and _is_plain(node):
            return exactly(node)
        for item, item_path, _ in children(node, path):
            trial_value(item, item_path, names, found)
        if isinstance(node, dict):
            return MAPPING
        if isinstance(node, (list, tuple)):
            return LIST
        return exactly(node) if _is_plain(node) else UNKNOWN
    if node.omit_when is not None:
        trial_text(node.omit_when, path + ("omit_when",), names, found)
    left_out = node.omit_when is not None or bool(node.omit_rate or node.null_rate)
    value = _given(node, path, widen(names) if left_out else names, found)
    return any_of([value, NONE]) if node.null_rate else value


def _is_plain(value: Any) -> bool:
    """Whether a value holds only what YAML can write. An object of a `!python` reference
    is not tried, because its methods are the user's code."""
    if isinstance(value, dict):
        return all(_is_plain(part) for item in value.items() for part in item)
    if isinstance(value, (list, tuple)):
        return all(map(_is_plain, value))
    return value is None or type(value) in (bool, int, float, str)


def widen(names: Names) -> Dict[str, Possible]:
    """The names for a place that is not always read.

    Args:
        names: What is known of each name.
    """
    return {name: widened(value) for name, value in names.items()}


def _given(
    node: Gen, path: Tuple[Any, ...], names: Names, found: List[Problem]
) -> Possible:
    """What a generator gives, without its modifiers."""
    if isinstance(node, Literal_):
        return exactly(node.value) if _is_plain(node.value) else UNKNOWN
    if isinstance(node, Var):
        return UNKNOWN if node.path is not None else names.get(node.name, UNKNOWN)
    if isinstance(node, Expr):
        own = {
            name: trial_value(value, path + ("names", name), names, found)
            for name, value in node.names.items()
        }
        value = trial_text(node.expr, path + ("expr",), {**names, **own}, found)
        if value.exact and value.samples is not None:
            try:
                return exactly(rounded(value.samples[0], node.decimals))
            except (ArithmeticError, TypeError, ValueError) as exc:
                found.append((path, f"cannot round '{node.expr}': {exc}"))
                return UNKNOWN
        return value
    if isinstance(node, When):
        test = trial_text(node.condition, path + ("condition",), names, found)
        if test.exact and test.samples is not None:
            key, taken = (
                ("then", node.then) if test.samples[0] else ("else", node.else_)
            )
            return trial_value(taken, path + (key,), names, found)
        maybe = widen(names)
        return any_of(
            [
                trial_value(node.then, path + ("then",), maybe, found),
                trial_value(node.else_, path + ("else",), maybe, found),
            ]
        )
    if isinstance(node, (OneOf, Weighted, Switch)):
        return _picked(node, path, widen(names), found)
    if isinstance(node, (Add, Subtract)):
        given = [
            trial_value(value, path + ("args", index), names, found)
            for index, value in enumerate(node.args)
        ]
        first = given[0].samples
        numeric = first is not None and not any(isinstance(s, str) for s in first)
        return NUMBER if numeric else UNKNOWN
    maybe = widen(names)
    for item, item_path, _ in children(node, path):
        # What may not be read at all: with `times: 0`, for example
        sometimes = (
            (isinstance(node, Repeat) and item_path[-1] == "value")
            or (isinstance(node, Pick) and item_path[-1] == "choices")
            or isinstance(node, Previous)
        )
        trial_value(item, item_path, maybe if sometimes else names, found)
    if isinstance(node, Sequence):
        return NUMBER if node.format is None else TEXT
    if isinstance(node, FormatTime):
        return NUMBER if node.format in ("epoch_s", "epoch_ms") else TEXT
    for value, kinds in _GIVES:
        if isinstance(node, kinds):
            return value
    return UNKNOWN


def _picked(
    node: Gen, path: Tuple[Any, ...], names: Names, found: List[Problem]
) -> Possible:
    """What a kind that evaluates one of its values gives."""
    if isinstance(node, OneOf):
        return any_of(
            [
                trial_value(value, path + ("choices", index), names, found)
                for index, value in enumerate(node.choices)
            ]
        )
    if isinstance(node, Weighted):
        if node.options is not None:
            for key, weight in node.options.items():
                trial_value(weight, path + ("options", key), names, found)
            return any_of([exactly(key) for key in node.options])
        values = []
        for index, choice in enumerate(node.choices or []):
            at = path + ("choices", index)
            trial_value(choice.weight, at + ("weight",), names, found)
            values.append(trial_value(choice.value, at + ("value",), names, found))
        return any_of(values)
    assert isinstance(node, Switch)
    trial_value(node.on, path + ("on",), names, found)
    cases: List[Tuple[Tuple[Any, ...], Any]]
    if isinstance(node.cases, dict):
        cases = [((key,), value) for key, value in node.cases.items()]
    else:
        cases = [((i, "value"), case.value) for i, case in enumerate(node.cases)]
    values = [
        trial_value(value, path + ("cases",) + where, names, found)
        for where, value in cases
    ]
    values.append(trial_value(node.default, path + ("default",), names, found))
    return any_of(values)
