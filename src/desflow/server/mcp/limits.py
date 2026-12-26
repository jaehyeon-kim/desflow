"""What the `pattern` block of a simulation lets an agent do with its parameters."""

import time
from typing import Any, Dict, Optional, Tuple

from desflow.server import schemas
from desflow.server.domain import is_number
from desflow.server.errors import Invalid
from desflow.utils import suggestion


def limits_of(pattern: Optional[schemas.Pattern], path: str) -> schemas.Limits:
    """The limits of a parameter that the block lists.

    Args:
        pattern: The block of the version, or None.
        path: The parameter's path.

    Raises:
        Invalid: If the version has no block, or the block does not list the path.
    """
    adjustable = pattern.adjustable if pattern else {}
    if path in adjustable:
        return adjustable[path]
    if not adjustable:
        raise Invalid(
            "nothing in this simulation can be changed: it has no pattern.adjustable, "
            "which lists the parameters that a tool may change"
        )
    raise Invalid(
        f"{path!r} cannot be changed"
        + (
            suggestion(path, adjustable)
            or f"; the parameters that can are {', '.join(adjustable)}"
        )
    )


def check_range(path: str, value: Any, limits: schemas.Limits) -> None:
    """Refuses a value outside `min` and `max`. Null, which is no limit, is above every
    `max` and never below a `min`.

    Args:
        path: The parameter's path.
        value: The value.
        limits: Its limits.

    Raises:
        Invalid: If the value is outside them.
    """
    low, high = limits.min, limits.max
    if low is None and high is None:
        return
    if value is not None and not is_number(value):
        raise Invalid(f"{path} takes a number, got {value!r}")
    above = high is not None and (value is None or value > high)
    below = low is not None and value is not None and value < low
    if above or below:
        allowed = (
            f"from {low:g} to {high:g}"
            if low is not None and high is not None
            else (f"at least {low:g}" if high is None else f"at most {high:g}")
        )
        shown = "no limit" if value is None else f"{value:g}"
        raise Invalid(f"{path} can be {allowed}, not {shown}")


def check_step(path: str, held: Any, value: Any, limits: schemas.Limits) -> None:
    """Refuses a change that moves a number by more than `max_step`.

    Args:
        path: The parameter's path.
        held: The value it has.
        value: The value it would get.
        limits: Its limits.

    Raises:
        Invalid: If the step is too large.
    """
    if limits.max_step is None or value == held:
        return
    if not is_number(held) or not is_number(value):
        raise Invalid(
            f"{path} moves by at most {limits.max_step:g} at a time, and a change from "
            "or to no limit is more"
        )
    # A sum of steps such as 0.1 is not exact
    if abs(value - held) > limits.max_step * (1 + 1e-9):
        towards = held + (limits.max_step if value > held else -limits.max_step)
        raise Invalid(
            f"{path} is {held:g} and moves by at most {limits.max_step:g} at a time, so "
            f"it can go to {towards:g} now"
        )


class Pace:
    """When the tools last changed each parameter, for the shortest time between two
    changes. A restarted server begins again."""

    def __init__(self) -> None:
        self._again_at: Dict[Tuple[str, str], float] = {}

    def check(self, run_id: str, path: str) -> None:
        """Refuses a change that comes too soon after the one before.

        Args:
            run_id: The run.
            path: The parameter's path.

        Raises:
            Invalid: If the time has not passed.
        """
        left = self._again_at.get((run_id, path), 0.0) - time.monotonic()
        if left > 0:
            raise Invalid(
                f"{path} has just been changed; it can be changed again in {left:.1f} s"
            )

    def changed(self, run_id: str, path: str, pace: float) -> None:
        """Notes a change.

        Args:
            run_id: The run.
            path: The parameter's path.
            pace: The seconds until the next one.
        """
        now = time.monotonic()
        self._again_at = {key: at for key, at in self._again_at.items() if at > now}
        self._again_at[run_id, path] = now + pace
