"""The two checks of a blueprint's expressions that only `desflow check` makes.

`expression_problems` finds the expressions that fail whenever they are read, such as
text added to a number, which a run finds only when it reaches them. `long_expressions`
finds those a reader cannot follow at a glance.
"""

from typing import Any, Dict, Iterator, List, Tuple

from desflow.blueprint.build import (
    _ARRIVAL_RUN_PLACES,
    _arrival_expressions,
    _expressions,
    _generator_texts,
    _name_expressions,
    _parsed,
    _reading_expressions,
    _rule_expressions,
    _task_value,
    _value_sites,
)
from desflow.blueprint.models import Blueprint, WhenExpr
from desflow.core.expressions import ANY_NAME, Expression
from desflow.core.trial import Possible, operations, trial
from desflow.values.check import Problem, task_value_places
from desflow.values.trial import trial_value, widen

Location = Tuple[Any, ...]

# The most operations an expression may have before `desflow check` warns. Every
# expression of docs/snippets and examples has fewer
MOST_OPERATIONS = 5
# The task keys that give vars, in the order a run reads them
_VARS = ("vars_once", "vars", "finish_vars")
# The arrival keys that may read the arrival's vars, after `vars` itself
_ARRIVAL_PLACES = ("key", "attributes", "keys")


def expression_problems(blueprint: Blueprint) -> List[Problem]:
    """The expressions that fail whenever they are read, each with its reason. An
    expression is tried with what is known of each var it reads; one that depends on
    a draw or on the state of the run is not reported.

    Args:
        blueprint: The validated file.

    Returns:
        List[Problem]: The place and the message of each.
    """
    found: List[Problem] = []
    for name, task in blueprint.tasks.items():
        where: Location = ("tasks", name)
        names: Dict[str, Possible] = {}
        for group in _VARS:
            for var, value in (getattr(task, group) or {}).items():
                names[var] = trial_value(value, where + (group, var), names, found)
        # Only the vars and the payload are read by every instance that finishes
        maybe = widen(names)
        for key, inside, _after, value in task_value_places(
            lambda key: _task_value(task, key)
        ):
            if key not in _VARS and value is not None:
                read = names if key == "payload" else maybe
                trial_value(value, where + inside, read, found)
        for expression, at in (
            *_expressions(name, task),
            *_name_expressions(name, task),
        ):
            _try(expression, at, maybe, found)
    for name, arrival in blueprint.arrivals.items():
        where = ("arrivals", name)
        names = {}
        for var, value in arrival.vars.items():
            names[var] = trial_value(value, where + ("vars", var), names, found)
        for key in _ARRIVAL_PLACES:
            trial_value(getattr(arrival, key), where + (key,), names, found)
        for key in _ARRIVAL_RUN_PLACES:
            trial_value(getattr(arrival, key), where + (key,), {}, found)
    for location, value in _value_sites(blueprint):
        trial_value(value, location, {}, found)
    for expressions in (_arrival_expressions, _rule_expressions, _reading_expressions):
        for expression, at in expressions(blueprint):
            _try(expression, at, {}, found)
    for index, egress in enumerate(blueprint.egress):
        if isinstance(egress.when, WhenExpr):
            condition = Expression(egress.when.expr, records=True)
            _try(condition, ("egress", index, "when", "expr"), {}, found)
    # A place that two of the walks above read is reported once
    return list({where: (where, text) for where, text in reversed(found)}.values())[
        ::-1
    ]


def _try(
    expression: Expression,
    where: Location,
    names: Dict[str, Possible],
    found: List[Problem],
) -> None:
    """Adds the problem of an expression that is not in a generator."""
    problem = trial(expression, names)[1]
    if problem is not None:
        found.append((where, f"cannot evaluate '{expression.text}': {problem}"))


def long_expressions(blueprint: Blueprint) -> Iterator[Problem]:
    """The expressions with more than `MOST_OPERATIONS` operations, in the places that
    can read a var, so that a part of each can become one.

    Args:
        blueprint: The validated file.

    Yields:
        Problem: The place and the message of each.
    """
    for expression, where in _var_readers(blueprint):
        count = operations(expression)
        if count > MOST_OPERATIONS:
            yield (
                where,
                f"this expression has {count} operations; name part of it as a var",
            )


def _var_readers(blueprint: Blueprint) -> Iterator[Tuple[Expression, Location]]:
    """Every expression that may read a var of its task or its arrival."""
    for name, task in blueprint.tasks.items():
        for _key, inside, _after, value in task_value_places(
            lambda key: _task_value(task, key)
        ):
            yield from _parsed(_generator_texts(value, ("tasks", name) + inside))
        for expression, where in _expressions(name, task):
            if expression._names is ANY_NAME:
                yield expression, where
    for name, arrival in blueprint.arrivals.items():
        for key in ("vars", *_ARRIVAL_PLACES):
            at = ("arrivals", name, key)
            yield from _parsed(_generator_texts(getattr(arrival, key), at))
