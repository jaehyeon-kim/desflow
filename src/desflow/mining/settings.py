"""The settings of a discovery that a log can decide."""

from dataclasses import dataclass, fields
from typing import Optional, Tuple

# The part of the log from which the arrivals are measured
PERIODS = ("all", "change", "half", "quarter")


@dataclass(frozen=True)
class Settings:
    """The limits with which a model is discovered. `desflow discover --tune` tries other
    values than these.

    Attributes:
        noise: A step that follows another less often than this share of the most
            frequent one is left out, where no order is found with it.
        overlap: Two activities are parallel when their times overlap in more than this
            share of the cases of the rarer one.
        confidence: An hour is open when a resource works in it on this share of its
            working days.
        participation: A resource that does less than this share of its activities has the
            hours of its pool.
        long_delay: An unexplained wait becomes a delay when its mean is at least this
            share of the mean cycle time. None writes no delay.
        delay_size: What the length of each delay is multiplied by.
        arrival_period: The part of the log from which the arrivals are measured: `all`,
            from the last `change` of their rate, or the last `half` or `quarter`.
        workers_differ: Whether each worker of a pool has a speed, hours and skills of
            its own.
    """

    noise: float = 0.2
    overlap: float = 0.1
    confidence: float = 0.1
    participation: float = 0.4
    long_delay: Optional[float] = 0.05
    delay_size: float = 1.0
    arrival_period: str = "all"
    workers_differ: bool = False

    def changed(self) -> Tuple[str, ...]:
        """The settings that differ from the defaults, such as `noise 0.1`."""
        return tuple(
            f"{each.name} {value_text(getattr(self, each.name))}"
            for each in fields(self)
            if getattr(self, each.name) != each.default
        )


def value_text(value: object) -> str:
    """A value of a setting as text.

    Args:
        value: The value.
    """
    if isinstance(value, bool):
        return "yes" if value else "no"
    return "none" if value is None else str(value)
