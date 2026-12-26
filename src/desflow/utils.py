import ast
import difflib
import math
import numbers
import re
from decimal import Decimal
from pathlib import Path
from typing import Any, Iterable, Optional, Union

from desflow.connectors._checks import checked_whole, is_finite  # noqa: F401

MULTIPLIERS = {
    "s": 1,
    "sec": 1,
    "secs": 1,
    "second": 1,
    "seconds": 1,
    "m": 60,
    "min": 60,
    "mins": 60,
    "minute": 60,
    "minutes": 60,
    "h": 3600,
    "hr": 3600,
    "hrs": 3600,
    "hour": 3600,
    "hours": 3600,
    "d": 86400,
    "day": 86400,
    "days": 86400,
    "w": 604800,
    "wk": 604800,
    "week": 604800,
    "weeks": 604800,
    "mo": 2592000,
    "month": 2592000,
    "months": 2592000,
    "y": 31536000,
    "yr": 31536000,
    "year": 31536000,
    "years": 31536000,
}

_PATTERN = re.compile(
    r"^\s*(\d+(?:\.\d+)?)\s*([a-z]+)\s*$",
    re.IGNORECASE,
)


def time_to_seconds(time_str: str) -> float:
    """Converts a human-readable duration into seconds.

    Examples:
        "1 week"     -> 604800.0
        "2.5 hours"  -> 9000.0
        "30 mins"    -> 1800.0

    Args:
        time_str: A number and a unit, such as `10 min`, `2.5 hours` or `90 s`.

    Returns:
        float: The seconds.

    Raises:
        ValueError: If the text is not a number and a known unit.
    """
    match = _PATTERN.fullmatch(time_str)
    if not match:
        raise ValueError(f"Invalid time format: {time_str!r}")

    value = float(match.group(1))
    unit = match.group(2).lower()

    try:
        return value * MULTIPLIERS[unit]
    except KeyError:
        raise ValueError(f"Unknown time unit: {unit!r}") from None


def _seconds(value: Union[float, Decimal, str]) -> float:
    """Accepts a number of seconds or a duration such as `"10 min"`.

    A real number other than a bool (an `int`, a `float`, a NumPy number, a
    `Fraction`) is returned as given, so an integer stays an integer, as in SimPy. A
    `Decimal` is returned as a float. A duration in text is a float, and one that starts
    with `-` is negative, as the generators read it."""
    if isinstance(value, str):
        try:
            return float(value)
        except ValueError:
            text = value.strip()
            if text.startswith("-"):
                return -time_to_seconds(text[1:].strip())
            return time_to_seconds(value)
    if isinstance(value, numbers.Real) and not isinstance(value, bool):
        return value
    if isinstance(value, Decimal):
        return float(value)
    raise ValueError("expected seconds or a duration such as '10 min'")


def checked_seconds(
    value: Any, what: str, *, ends: bool = False, below_zero: bool = False
) -> Union[float, int]:
    """The seconds of a time value, refused when they cannot be a time.

    One check for every place that takes seconds: a bool, a value that is not a real
    number or a duration, NaN, a value below 0 (unless `below_zero`) and infinity
    (when `ends`) are each refused with a message that starts with `what`.

    Args:
        value: A number of seconds, a duration such as `"10 min"`, or a plain number
            in text.
        what: The place, such as `"task 't' service_time"`.
        ends: Whether the value must be finite. Left False, infinity is kept, as
            no limit or never.
        below_zero: Whether a value below 0 is allowed.

    Returns:
        The seconds, an integer staying an integer.

    Raises:
        ValueError: With `what` in the message.
    """
    if isinstance(value, bool) or not isinstance(value, (numbers.Real, Decimal, str)):
        raise ValueError(f"{what} is seconds or a duration, got {value!r}")
    try:
        seconds = _seconds(value)
    except ValueError:
        raise ValueError(f"{what} is seconds or a duration, got {value!r}") from None
    try:
        float(seconds)
    except OverflowError:
        raise ValueError(
            f"{what} is a whole number too large for a float, so it is not a number "
            f"of seconds"
        ) from None
    if math.isnan(seconds):
        raise ValueError(f"{what} gave nan, which is not a number of seconds")
    if seconds < 0 and not below_zero:
        raise ValueError(f"{what} gave {float(seconds):g}, which is below 0")
    if ends and math.isinf(seconds):
        raise ValueError(
            f"{what} gave {'inf' if seconds > 0 else '-inf'}, and it must end"
        )
    return seconds


def has_nan_priority(value: Any) -> bool:
    """Whether a priority is NaN, or a list or tuple that holds NaN at any depth.

    Args:
        value: The priority.

    Returns:
        True if it is a number that is NaN, a `Decimal` NaN included, or a list or
        tuple that holds one.
    """
    if isinstance(value, (list, tuple)):
        return any(has_nan_priority(part) for part in value)
    if isinstance(value, Decimal):
        return value.is_nan()
    return (
        isinstance(value, numbers.Real)
        and not isinstance(value, bool)
        and value != value
    )


def checked_priority(value: Any, what: str) -> Any:
    """A literal priority, refused when it is NaN or a list or tuple that holds NaN
    at any depth.

    NaN compares false with every priority, so one request with it breaks the order
    of the requests around it. Infinity orders correctly and is accepted, as it is
    in an expression. A value that is not a number (an
    expression, a function) is returned as given and checked when it is read.

    Args:
        value: The priority as written.
        what: The place, such as `"task 't' priority"`.

    Returns:
        The value as given.

    Raises:
        ValueError: With `what` in the message, if the value is or holds NaN.
    """
    if has_nan_priority(value):
        raise ValueError(f"{what} must be a number that is not NaN, got {value!r}")
    return value


def priority_kind(value: Any) -> str:
    """What kind of priority a value is, for the check that one queue ranks one kind.

    A number and a list, or a list and a tuple, cannot be compared in Python, so a
    queue that ranks both stops with a `TypeError` at the first request that waits
    behind the other kind.

    Args:
        value: A priority.

    Returns:
        `"number"` for a real number or a `Decimal`, `"list"`, `"tuple"`, or `"other"`
        for any other type, such as text, whose comparison Python decides.
    """
    if isinstance(value, (numbers.Real, Decimal)):
        return "number"
    if isinstance(value, list):
        return "list"
    if isinstance(value, tuple):
        return "tuple"
    return "other"


def written_priority_kind(value: Any) -> Optional[str]:
    """The kind of a priority as a model writes it, or None when it depends on a
    value read at run time.

    A number, list or tuple is its own kind. A text or an `Expression` is an
    expression, whose kind is known when it is a number, a list or a tuple written
    out, such as `"[0, 1]"`; any other expression, such as `payload.rank`, and a
    function give None.

    Args:
        value: A priority as written: a number, a list, a tuple, an expression or an
            `Expression`.

    Returns:
        The kind that `priority_kind` gives, or None if it is not known before the run.
    """
    text = value if isinstance(value, str) else getattr(value, "text", None)
    if not isinstance(text, str):
        kind = priority_kind(value)
        return None if callable(value) or kind == "other" else kind
    try:
        node = ast.parse(text.strip(), mode="eval").body
    except SyntaxError:
        return None
    if isinstance(node, ast.UnaryOp) and isinstance(node.op, (ast.USub, ast.UAdd)):
        node = node.operand
    if isinstance(node, ast.Constant) and isinstance(node.value, (int, float)):
        return None if isinstance(node.value, bool) else "number"
    if isinstance(node, ast.List):
        return "list"
    if isinstance(node, ast.Tuple):
        return "tuple"
    return None


def mixed_priorities(
    what: str, first: Any, first_kind: str, second: Any, second_kind: str
) -> str:
    """The message for a queue that is given two priorities that cannot be compared.

    Args:
        what: The queue, such as `"resource 'desk'"`.
        first: The priority it ranked first.
        first_kind: The kind of `first`, from `priority_kind` or `written_priority_kind`.
        second: The priority that cannot be ranked with it.
        second_kind: The kind of `second`.

    Returns:
        The message, which names the queue and both priorities.
    """
    return (
        f"{what} cannot rank the priority {first!r} (a {first_kind}) with "
        f"{second!r} (a {second_kind}), because Python cannot compare them; give "
        f"every priority of one queue the same form, all numbers or all lists"
    )


def resource_held_twice(
    seized: Iterable[str],
    waited: Iterable[str],
    opened: Iterable[str],
    listed: Iterable[str],
    task: str = "a task",
) -> Optional[str]:
    """The warning for a task that takes one resource in two ways, or None.

    A task takes a resource by a `seize`, a `request` in its `wait`, a `request` in
    its `open`, or its `resource` list. Each way takes a unit, so naming one resource
    in two ways queues the second behind the first, and the task waits for ever when
    the resource has fewer units than the task asks for. A `seize` and an `open`
    request of one resource are not reported: the opened request is made first, so a
    task can queue its seize behind its own opened request on purpose.

    Args:
        seized: The resource of the task's `seize`, as a list.
        waited: The resources its `wait` requests.
        opened: The resources its `open` requests.
        listed: The resources of its `resource` list.
        task: How the message names the task.

    Returns:
        The message, which names the task, the resource and both ways, or None.
    """
    ways = {
        "seized": list(seized),
        "requested in the wait": list(waited),
        "requested in open": list(opened),
        "listed in resource": list(listed),
    }
    labels = list(ways)
    for i, first in enumerate(labels):
        for second in labels[i + 1 :]:
            if (first, second) == ("seized", "requested in open"):
                continue
            for resource in ways[first]:
                if resource in ways[second]:
                    return (
                        f"{task} takes a unit of resource '{resource}' twice, because "
                        f"it is both {first} and {second}; the run can wait for ever "
                        f"when '{resource}' has fewer units than the task asks for"
                    )
    return None


def checked_factor(value: Any) -> Union[float, int]:
    """A run's `factor`: a real number of 0 or more, or a plain number in text.

    It is a number of wall-clock seconds for each simulated second, not a time, so
    a duration such as `"2 min"` is refused. A bool, NaN, a value below 0 and
    infinity are refused too.

    Args:
        value: The factor as given.

    Returns:
        The number as given, or the number a text holds; a `Decimal` is returned as a
        float, as `_seconds` returns one.

    Raises:
        ValueError: Naming `factor`.
    """
    number = value
    if isinstance(value, str):
        try:
            number = float(value)
        except ValueError:
            raise ValueError(f"factor is a number, got {value!r}") from None
    if isinstance(number, bool) or not isinstance(number, (numbers.Real, Decimal)):
        raise ValueError(f"factor is a number, got {value!r}")
    if isinstance(number, Decimal):
        number = float(number)
    try:
        float(number)
    except OverflowError:
        raise ValueError(
            "factor gave a whole number too large for a float, and it must be a "
            "finite number of 0 or more"
        ) from None
    if not 0 <= number < math.inf:
        raise ValueError(
            f"factor gave {value!r}, and it must be a finite number of 0 or more"
        )
    return number


def checked_count(value: Any, what: str) -> int:
    """A whole number of 1 or more, refused for a bool, a fraction or a smaller value.

    Args:
        value: The size or count.
        what: The setting, such as `"batching batch_size"`, for the message.

    Raises:
        ValueError: With `what` in the message.
    """
    return checked_whole(value, what, 1, whole_floats=True)


def checked_interval(value: Any, what: str) -> Union[float, int]:
    """Seconds above 0, refused for NaN, a bool and 0 or less; infinity is never.

    Args:
        value: The interval as given.
        what: The place, as the message names it.
    """
    seconds = checked_seconds(value, what)
    if seconds <= 0:
        raise ValueError(f"{what} gave {float(seconds):g}, and it must be above 0")
    return seconds


def is_builder_file(path: Union[str, Path]) -> bool:
    """Returns True when `path` names a builder Python file: its suffix is `.py` in
    any letter case, as a case-insensitive file system also finds `shop.PY`.

    Args:
        path: A file path.

    Returns:
        bool: Whether the file is read as a builder file, not as a YAML blueprint.
    """
    return Path(path).suffix.lower() == ".py"


def suggestion(name: str, choices: Iterable[str]) -> str:
    """The closest of `choices` to a misspelt `name`, as an error message's end.

    Args:
        name: The name that matched nothing.
        choices: The names that would have matched.

    Returns:
        str: `"; did you mean 'x'?"` for the closest choice, or `""` when none is
            close.
    """
    close = difflib.get_close_matches(str(name), [str(c) for c in choices], n=1)
    return f"; did you mean '{close[0]}'?" if close else ""


def mean_note(path: str, paths: Iterable[str]) -> str:
    """What to write in place of the `mean` of an exponential, as an error message's end.

    An exponential written with `mean` is registered with its `rate`, so the path of
    its mean does not exist.

    Args:
        path: The path that matched nothing.
        paths: The registry paths of the model.

    Returns:
        str: A sentence that names the `.rate` path, or `""` when `path` is not the
            mean of an exponential.
    """
    parent, _, name = str(path).rpartition(".")
    rate = f"{parent}.rate"
    if name != "mean" or rate not in paths:
        return ""
    return f"; use '{rate}', which is 1 divided by the mean in seconds"
