"""Reads the records of a desflow run as an event log.

A task publishes up to three records for each entity it serves: `queued`, `started` and
its finished event. One run of a task, with its entity's key, its name and its instance,
is one activity.
"""

from collections import Counter, defaultdict
from dataclasses import dataclass, replace
from datetime import tzinfo
from typing import Any, Callable, Dict, Iterable, List, Optional, Set, Tuple

from desflow.mining.events import Activity, EventLog, Unended

# The columns that only the records of a desflow run have together
_MARKS = ("key", "task", "instance", "sim_ts")
_ENVELOPE = {*_MARKS, "stream_type", "timestamp", "value"}
_UNFINISHED = "not finished"
_NOT_SERVED = ("balked", "reneged", "failed")
_PAUSED = ("interrupted", "preempted")
_STATUSES = {"queued", "started", "resumed", *_NOT_SERVED, *_PAUSED}
# What a record of a task's status can hold beside the status
_STATUS_FIELDS = {
    "path_id",
    "sim_id",
    "service",
    "status",
    "reason",
    "resource",
    "cause",
    "preempted_by",
    "usage_since",
}


@dataclass(frozen=True)
class _Record:
    """A record, with the payload apart from the fields that every record has.

    Attributes:
        marks: The fields of the record.
        payload: The payload, which can have fields of the same names.
        unpacked: Whether the payload was in columns of its own, where a null can stand
            for a field that the record does not have.
    """

    marks: Dict[str, Any]
    payload: Dict[str, Any]
    unpacked: bool

    @property
    def known(self) -> Set[str]:
        """The fields of the payload that have a value."""
        return {name for name, value in self.payload.items() if value is not None}


_Rows = List[_Record]


def is_record_log(rows: Iterable[Dict[str, Any]]) -> bool:
    """Whether the rows are the records of a desflow run.

    Args:
        rows: The rows of a file.
    """
    return any(all(mark in row for mark in _MARKS) for row in rows)


def read_records(
    rows: Iterable[Dict[str, Any]], seconds: Callable[[Any], float], zone: tzinfo
) -> EventLog:
    """
    Turns the records of a desflow run into an event log.

    The activity's name is the `activity` of the task's payload, or else the task's
    name, and its resource is the payload's `resource`. A task whose payload is null
    publishes no finished event, so a task that only routes is not an activity.

    Args:
        rows: The records, each with its payload under `value` or unpacked into columns.
        seconds: Turns a record's timestamp into seconds since 1970.
        zone: The time zone of the log.

    Returns:
        EventLog: The activities that ended.

    Raises:
        ValueError: If one run of a task ended twice.
    """
    runs: Dict[Tuple[Any, Any, Any], _Rows] = {}
    left_out = Counter[str]()
    for each in rows:
        # A CSV file has an empty cell where the other formats have null
        row = {name: None if value == "" else value for name, value in each.items()}
        if row.get("key") is None or row.get("task") is None:
            continue  # telemetry, a label, or an event of no task
        identity = (row["key"], row["task"], row.get("instance"))
        runs.setdefault(identity, []).append(_parts(row))
    found, unended = [], []
    waiting = Counter[str]()
    # The activities that each task publishes
    ended: Dict[str, Set[str]] = defaultdict(set)
    for (key, task, _), group in runs.items():
        activity = _activity(str(key), str(task), group, seconds)
        if activity == _UNFINISHED:
            waiting[str(task)] += 1
            unended.append(_unended(str(key), str(task), group, seconds))
        elif isinstance(activity, str):
            left_out[activity] += 1
        else:
            found.append(activity)
            ended[str(task)].add(activity.name)
    # A task that never ends has a null payload, so it is not an activity
    if unfinished := sum(count for task, count in waiting.items() if task in ended):
        left_out[_UNFINISHED] = unfinished
    return EventLog(
        tuple(found),
        zone,
        left_out,
        unended=tuple(
            replace(each, name=next(iter(ended[each.name])))
            for each in unended
            if each is not None and len(ended.get(each.name, ())) == 1
        ),
    )


def _unended(
    key: str, task: str, group: _Rows, seconds: Callable[[Any], float]
) -> Optional[Unended]:
    """One run of a task that did not end, or None when no record says that it waited or
    started. Its name is that of the task."""
    first: Dict[str, float] = {}
    for row in sorted(group, key=lambda each: float(each.marks["sim_ts"])):
        status = row.payload.get("status")
        if status is not None and _is_status(status):
            first.setdefault(status, seconds(row.marks["timestamp"]))
    start, enabled = first.get("started"), first.get("queued")
    if start is None and enabled is None:
        return None
    return Unended(key, task, start, enabled)


def _parts(row: Dict[str, Any]) -> _Record:
    value = row.get("value")
    if isinstance(value, dict):
        return _Record(row, value, unpacked=False)
    payload = {name: each for name, each in row.items() if name not in _ENVELOPE}
    return _Record(row, payload, unpacked=True)


def _is_status(value: Any) -> bool:
    # A payload's own `status` can be a list or a mapping
    return isinstance(value, str) and value in _STATUSES


def _status(row: _Record, timed: bool) -> Optional[str]:
    """The task's status that the record reports, or None for a finished event, whose
    payload can hold a `status` of its own.

    Args:
        row: The record.
        timed: Whether the task has a service, whose status records name its path.
    """
    status = row.payload.get("status")
    if not _is_status(status):
        return None
    if timed:
        return status if row.payload.get("path_id") is not None else None
    if status == "failed" and row.payload.get("reason") is None:
        return None  # a payload of the model's own
    return status if row.known <= _STATUS_FIELDS else None


def _activity(
    key: str, task: str, group: _Rows, seconds: Callable[[Any], float]
) -> "Activity | str":
    """The activity of one run of a task, or why it is none."""
    timed = any(
        row.payload.get("path_id") is not None and _is_status(row.payload.get("status"))
        for row in group
    )
    first: Dict[Optional[str], float] = {}
    pauses, paused, finished = [], None, None
    for row in sorted(group, key=lambda each: float(each.marks["sim_ts"])):
        status, moment = _status(row, timed), seconds(row.marks["timestamp"])
        first.setdefault(status, moment)
        if status is None:
            if finished is not None:
                raise ValueError(
                    f"task {task!r} ended twice for {key!r}, instance "
                    f"{row.marks.get('instance')}. The log holds more than one run, or a "
                    "process published the task without an instance"
                )
            finished = row
        elif status == "started":
            paused = None  # it was interrupted while it waited
        elif status in _PAUSED and paused is None:
            paused = moment
        elif status == "resumed" and paused is not None:
            pauses.append((paused, moment))
            paused = None
    if finished is None:
        for status in _NOT_SERVED:
            if status in first:
                return status
        return _UNFINISHED
    end = first[None]
    start = first.get("started", end)
    # A table has the columns of a status in every row. Any other null is the payload's
    payload = {
        name: value
        for name, value in finished.payload.items()
        if value is not None or not (finished.unpacked and name in _STATUS_FIELDS)
    }
    name, resource = payload.pop("activity", None), payload.pop("resource", None)
    return Activity(
        case=key,
        name=task if name is None else str(name),
        end=end,
        start=start,
        enabled=first.get("queued", start),
        resource=None if resource is None else str(resource),
        pauses=tuple(pauses),
        data=payload,
    )
