"""The delivery faults of a sink: which share of its records arrive late, twice,
damaged or not at all."""

from typing import Any, Callable, Dict, Iterator, List, Literal, Optional, Tuple, Union

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

from desflow.utils import checked_interval, checked_seconds

# The faults in the order a record's one draw is compared with their rates
FAULTS = ("drop", "repeat", "delay", "null_field", "shift_time", "change_value")

# A number of seconds, a generator of `desflow.values`, or a function that takes a
# `numpy.random.Generator` and returns one
Seconds = Any


def _is_drawn(value: Any) -> bool:
    """Whether the seconds are drawn for each record."""
    if isinstance(value, dict):
        raise ValueError("write a generator with generator({...}), not as a mapping")
    return callable(value) or hasattr(value, "gen")


class _Settings(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)


class Drop(_Settings):
    """Records that never arrive.

    Attributes:
        rate: The share of the records, from 0 to 1.
    """

    rate: float = Field(ge=0, le=1)


class Repeat(_Settings):
    """Records that arrive more than once, one after another.

    Attributes:
        rate: The share of the records, from 0 to 1.
        times: How many extra copies of each arrive.
    """

    rate: float = Field(ge=0, le=1)
    times: int = Field(default=1, ge=1)


class Delay(_Settings):
    """Records that arrive late, with the time they were made unchanged.

    Attributes:
        rate: The share of the records, from 0 to 1.
        seconds: The simulation seconds each is held: a number above 0, a duration
            such as `5 min`, or a generator.
    """

    rate: float = Field(ge=0, le=1)
    seconds: Seconds

    @field_validator("seconds", mode="before")
    @classmethod
    def _above_zero(cls, value: Any) -> Any:
        if _is_drawn(value):
            return value
        return checked_interval(checked_seconds(value, "seconds", ends=True), "seconds")


class NullField(_Settings):
    """Records that arrive with fields of their value set to null.

    Attributes:
        rate: The share of the records, from 0 to 1.
        fields: The names of the fields.
    """

    rate: float = Field(ge=0, le=1)
    fields: List[str] = Field(min_length=1)


class ShiftTime(_Settings):
    """Records whose `timestamp` is wrong, with `sim_ts` unchanged.

    Attributes:
        rate: The share of the records, from 0 to 1.
        seconds: How far the time moves, earlier when negative: a number, a duration
            such as `-1 h`, or a generator.
    """

    rate: float = Field(ge=0, le=1)
    seconds: Seconds

    @field_validator("seconds", mode="before")
    @classmethod
    def _any_time(cls, value: Any) -> Any:
        if _is_drawn(value):
            return value
        return checked_seconds(value, "seconds", ends=True, below_zero=True)


class ChangeValue(_Settings):
    """Records that are followed by a second one with the same key and other values.

    Attributes:
        rate: The share of the records, from 0 to 1.
        fields: The fields that differ, each with its value or a generator.
    """

    rate: float = Field(ge=0, le=1)
    fields: Dict[str, Any] = Field(min_length=1)


class Faults(_Settings):
    """The delivery faults of one sink. Each record gets one outcome at most, so the
    rates add up to 1 or less.

    Attributes:
        drop: Records that never arrive.
        repeat: Records that arrive more than once.
        delay: Records that arrive late.
        null_field: Records with fields set to null.
        shift_time: Records with a wrong `timestamp`.
        change_value: Records followed by a changed copy.
        where: Which records can be faulted: an expression, or a function that takes
            the record. None is every record of `streams`.
        streams: The kinds of record that can be faulted.
        report_interval: The simulation seconds between two publications of the
            counters.
    """

    drop: Optional[Drop] = None
    repeat: Optional[Repeat] = None
    delay: Optional[Delay] = None
    null_field: Optional[NullField] = None
    shift_time: Optional[ShiftTime] = None
    change_value: Optional[ChangeValue] = None
    where: Union[str, Callable[..., Any], None] = None
    streams: List[Literal["event", "telemetry"]] = Field(
        default=["event"], min_length=1
    )
    report_interval: float = 60.0

    @field_validator("report_interval", mode="before")
    @classmethod
    def _interval(cls, value: Any) -> Any:
        return checked_interval(value, "report_interval")

    @model_validator(mode="after")
    def _one_outcome(self) -> "Faults":
        given = list(self.given())
        if not given:
            raise ValueError("give at least one fault")
        total = sum(fault.rate for _, fault in given)
        if total > 1 + 1e-9:
            *others, last = [name for name, _ in given]
            names = f"{', '.join(others)} and {last}"
            raise ValueError(
                f"the rates of {names} add up to {total:g}. Each record gets one "
                f"outcome, so they must add up to 1 or less"
            )
        return self

    def given(self) -> Iterator[Tuple[str, Any]]:
        """Each fault that is set, with its name, in the order of `FAULTS`."""
        for name in FAULTS:
            fault = getattr(self, name)
            if fault is not None:
                yield name, fault
