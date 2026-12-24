"""Reads the records of a desflow run as an event log.

A task publishes up to three records for each entity it serves: `queued`, `started` and
its finished event. One run of a task, with its entity's key, its name and its instance,
is one activity.
"""

from collections import Counter
from datetime import tzinfo
from typing import Any, Callable, Dict, Iterable, List, Optional, Tuple

from desflow.mining.events import Activity, EventLog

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

_Rows = List[Dict[str, Any]]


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
        runs.setdefault(identity, []).append(_flat(row))
    found = []
    waiting = Counter[str]()
    ended = set()
    for (key, task, _), group in runs.items():
        activity = _activity(str(key), str(task), group, seconds)
        if activity == _UNFINISHED:
            waiting[str(task)] += 1
        elif isinstance(activity, str):
            left_out[activity] += 1
        else:
            found.append(activity)
            ended.add(str(task))
    # A task that never ends has a null payload, so it is not an activity
    if unfinished := sum(count for task, count in waiting.items() if task in ended):
        left_out[_UNFINISHED] = unfinished
    return EventLog(tuple(found), zone, left_out)


def _flat(row: Dict[str, Any]) -> Dict[str, Any]:
    value = row.get("value")
    if not isinstance(value, dict):
        return row
    return {**value, **{name: row.get(name) for name in (*_MARKS, "timestamp")}}


def _payload(row: Dict[str, Any]) -> Dict[str, Any]:
    return {
        name: value
        for name, value in row.items()
        if name not in _ENVELOPE and value is not None
    }


def _is_status(value: Any) -> bool:
    # A payload's own `status` can be a list or a mapping
    return isinstance(value, str) and value in _STATUSES


def _status(row: Dict[str, Any], timed: bool) -> Optional[str]:
    """The task's status that the record reports, or None for a finished event, whose
    payload can hold a `status` of its own.

    Args:
        row: The record.
        timed: Whether the task has a service, whose status records name its path.
    """
    status = row.get("status")
    if not _is_status(status):
        return None
    if timed:
        return status if row.get("path_id") is not None else None
    if status == "failed" and row.get("reason") is None:
        return None  # a payload of the model's own
    return status if _payload(row).keys() <= _STATUS_FIELDS else None


def _activity(
    key: str, task: str, group: _Rows, seconds: Callable[[Any], float]
) -> "Activity | str":
    """The activity of one run of a task, or why it is none."""
    timed = any(
        row.get("path_id") is not None and _is_status(row.get("status"))
        for row in group
    )
    first: Dict[Optional[str], float] = {}
    pauses, paused, finished = [], None, None
    for row in sorted(group, key=lambda each: float(each["sim_ts"])):
        status, moment = _status(row, timed), seconds(row["timestamp"])
        first.setdefault(status, moment)
        if status is None:
            if finished is not None:
                raise ValueError(
                    f"task {task!r} ended twice for {key!r}, instance "
                    f"{row.get('instance')}. The log holds more than one run, or a "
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
    payload = _payload(finished)
    name, resource = payload.pop("activity", task), payload.pop("resource", None)
    return Activity(
        case=key,
        name=str(name),
        end=end,
        start=start,
        enabled=first.get("queued", start),
        resource=None if resource is None else str(resource),
        pauses=tuple(pauses),
        data=payload,
    )
