"""The event log that every reader makes and every measure takes."""

from collections import Counter
from dataclasses import dataclass, field, replace
from datetime import timezone, tzinfo
from typing import Any, Collection, Dict, List, Mapping, Optional, Tuple


@dataclass(frozen=True)
class Activity:
    """One activity done once for one case. Times are seconds since 1970 in UTC.

    Attributes:
        case: The case it belongs to, such as an order's number.
        name: The activity's name.
        end: When it ended.
        start: When it started, or None when the log does not say.
        enabled: When it could have started, or None when the log does not say.
        resource: Who or what did it, or None when the log does not say.
        pauses: The times between its start and end in which it was interrupted.
        data: The other columns of its row.
    """

    case: str
    name: str
    end: float
    start: Optional[float] = None
    enabled: Optional[float] = None
    resource: Optional[str] = None
    pauses: Tuple[Tuple[float, float], ...] = ()
    data: Mapping[str, Any] = field(default_factory=dict)

    @property
    def began(self) -> float:
        """Its start, or its end when the log has no start."""
        return self.end if self.start is None else self.start

    @property
    def arrived(self) -> float:
        """When it could have started, or else when it began."""
        return self.began if self.enabled is None else self.enabled


@dataclass(frozen=True)
class Unended:
    """An activity that had not ended when the log was written. Times are seconds since
    1970 in UTC, and at least one of the two is known.

    Attributes:
        case: The case it belongs to.
        name: The activity's name.
        start: When it started, or None when it still waited or the log does not say.
        enabled: When it could have started, or None when the log does not say.
        resource: Who or what does it, or None when the log does not say.
        data: The other columns of its row.
    """

    case: str
    name: str
    start: Optional[float] = None
    enabled: Optional[float] = None
    resource: Optional[str] = None
    data: Mapping[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class Items:
    """The parts of cases that have activities of their own, such as the lines of an
    order. In the log, each part is a case of its own.

    Attributes:
        kinds: The kind of part that does each activity which no case does itself.
        cases: The case that each part belongs to.
    """

    kinds: Mapping[str, str] = field(default_factory=dict)
    cases: Mapping[str, str] = field(default_factory=dict)


@dataclass(frozen=True)
class EventLog:
    """The activities of a log, in the order they began.

    Attributes:
        activities: The activities. Those that began at the same time keep the order
            of the file.
        zone: The time zone in which the hours of the day are counted.
        left_out: What the reader did not use, with the count of each reason.
        texts: Whether the file holds only text, so a number in `data` is text too.
        nulls: Whether a null in `data` differs from a column that is not there.
        items: The parts of its cases, for a log with several kinds of object.
        unended: The activities that had begun or could have, and had not ended.
        notes: What the reader of a report must know about how the log was read.
    """

    activities: Tuple[Activity, ...]
    zone: tzinfo = timezone.utc
    left_out: Mapping[str, int] = field(default_factory=Counter)
    texts: bool = False
    nulls: bool = True
    items: Items = Items()
    unended: Tuple[Unended, ...] = ()
    notes: Tuple[str, ...] = ()

    def __post_init__(self) -> None:
        ordered = tuple(sorted(self.activities, key=lambda each: each.began))
        object.__setattr__(self, "activities", ordered)

    @property
    def has_starts(self) -> bool:
        """Whether every activity has a start time."""
        return all(each.start is not None for each in self.activities)

    @property
    def has_enabled(self) -> bool:
        """Whether every activity has the time at which it could have started."""
        return all(each.enabled is not None for each in self.activities)

    def cases(self) -> Dict[str, List[Activity]]:
        """The activities of each case, with the case that began first at the front. An
        item is a case of its own."""
        found: Dict[str, List[Activity]] = {}
        for each in self.activities:
            found.setdefault(each.case, []).append(each)
        return found

    def whole_cases(self) -> Dict[str, List[Activity]]:
        """The activities of each case with those of its items."""
        found: Dict[str, List[Activity]] = {}
        for each in self.activities:
            found.setdefault(self.owner(each.case), []).append(each)
        return found

    def owner(self, case: str) -> str:
        """The case that an item belongs to, or the case itself.

        Args:
            case: The case or the item.
        """
        return self.items.cases.get(case, case)

    def without(self, names: Collection[str]) -> "EventLog":
        """The log without some activities.

        Args:
            names: The names of the activities to leave out.
        """
        kept = tuple(each for each in self.activities if each.name not in names)
        return replace(self, activities=kept)

    def reduced(self, *, starts: bool, enabled: bool) -> "EventLog":
        """The log with only the times that are asked for, so that it can be compared
        with a log that has no others.

        Args:
            starts: Whether to keep the start times.
            enabled: Whether to keep the times at which activities could have started.

        Returns:
            EventLog: The log, in the order that the times it kept give.
        """
        return replace(
            self,
            activities=tuple(
                replace(
                    each,
                    start=each.start if starts else None,
                    enabled=each.enabled if enabled else None,
                )
                for each in self.activities
            ),
        )
