"""Reads an XES file, the XML format for event logs (IEEE 1849)."""

import gzip
import zlib
from collections import Counter, defaultdict, deque
from datetime import tzinfo
from pathlib import Path
from typing import Any, BinaryIO, Callable, Deque, Dict, List, Tuple, cast
from xml.etree import ElementTree

from desflow.mining.events import Activity, EventLog, Unended

_NAME = "concept:name"
_TIME = "time:timestamp"
_RESOURCE = "org:resource"
_STEP = "lifecycle:transition"
_USED = {_NAME, _TIME, _RESOURCE, _STEP}

_Event = Dict[str, str]


def read_traces(path: Path, seconds: Callable[[Any], float], zone: tzinfo) -> EventLog:
    """
    Reads the traces of an XES file.

    An event with the transition `start` is paired with the next `complete` of the same
    activity in its trace. An event without a transition is a `complete`. Events with
    another transition, such as `schedule`, are left out and counted.

    Args:
        path: An `.xes` or `.xes.gz` file.
        seconds: Turns a time into seconds since 1970.
        zone: The time zone of the log.

    Returns:
        EventLog: The log, with a trace's own attributes on each of its activities.

    Raises:
        ValueError: If the file is not XML, or a trace or an event has no name or no
            time that can be read. The message names the trace and the event.
    """
    found: List[Activity] = []
    left_out = Counter[str]()
    unended: List[Unended] = []
    opened = gzip.open(path) if path.suffix.lower() == ".gz" else path.open("rb")
    with cast(BinaryIO, opened) as handle:
        try:
            number = 0
            for _, element in ElementTree.iterparse(handle):
                if _tag(element) != "trace":
                    continue
                number += 1
                found += _trace(
                    path, number, element, seconds, left_out, unended
                )
                element.clear()  # so a large file does not stay in memory
        except (ElementTree.ParseError, OSError, EOFError, zlib.error) as exc:
            raise ValueError(f"{path} cannot be read as XES: {exc}") from None
    return EventLog(tuple(found), zone, left_out, unended=tuple(unended))


def _tag(element: ElementTree.Element) -> str:
    return element.tag.rpartition("}")[2]


def _attributes(element: ElementTree.Element) -> _Event:
    """The attributes that have a value."""
    return {
        child.attrib["key"]: child.attrib["value"].strip()
        for child in element
        if "key" in child.attrib and child.attrib.get("value", "").strip()
    }


def _trace(
    path: Path,
    number: int,
    element: ElementTree.Element,
    seconds: Callable[[Any], float],
    left_out: "Counter[str]",
    unended: List[Unended],
) -> List[Activity]:
    trace = _attributes(element)
    case = trace.pop(_NAME, None)
    if case is None:
        raise ValueError(f"{path}, trace {number} has no {_NAME}")
    started: Dict[str, Deque[Tuple[float, _Event]]] = defaultdict(deque)
    found = []
    events = [child for child in element if _tag(child) == "event"]
    for place, child in enumerate(events, start=1):
        event = _attributes(child)
        try:
            for name in (_NAME, _TIME):
                if name not in event:
                    raise ValueError(f"no {name}")
            moment = seconds(event[_TIME])
        except ValueError as exc:
            raise ValueError(f"{path}, trace {case}, event {place}: {exc}") from None
        step, activity = event.get(_STEP, "complete").lower(), event[_NAME]
        if step == "start":
            started[activity].append((moment, event))
            continue
        if step != "complete":
            left_out[f"with the transition {step}"] += 1
            continue
        start, first = (
            started[activity].popleft()
            if started[activity]
            else (None, dict[str, str]())
        )
        if start is not None and start > moment:
            raise ValueError(
                f"{path}, trace {case}, event {place}: {activity} ends before it starts"
            )
        found.append(
            Activity(
                case=case,
                name=activity,
                end=moment,
                start=start,
                resource=event.get(_RESOURCE, first.get(_RESOURCE)),
                data={
                    **trace,
                    **{key: v for key, v in event.items() if key not in _USED},
                },
            )
        )
    begun = [
        Unended(
            case=case,
            name=activity,
            start=moment,
            resource=event.get(_RESOURCE),
            data={**trace, **{k: v for k, v in event.items() if k not in _USED}},
        )
        for activity, group in started.items()
        for moment, event in group
    ]
    if begun:
        left_out["without an end time"] += len(begun)
        unended += begun
    return found
