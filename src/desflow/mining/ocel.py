"""Reads an OCEL 2.0 file, in which an event can belong to several kinds of object.

Written from the specification by A. Berti, I. Koren, J. N. Adams and others, "OCEL
(Object-Centric Event Log) 2.0" (2024). One kind of object is chosen as the case. The
others are parts of a case, are shared by cases, or have no link to one.
"""

import json
import math
import shlex
import sqlite3
from collections import Counter, defaultdict
from contextlib import closing
from dataclasses import dataclass, field
from datetime import tzinfo
from pathlib import Path
from typing import (
    Any,
    Callable,
    Collection,
    Dict,
    Iterator,
    List,
    Mapping,
    Optional,
    Set,
    Tuple,
)
from xml.etree import ElementTree

from desflow.mining.events import Activity, EventLog, Items

ENDINGS = (".jsonocel", ".json", ".xmlocel", ".xml", ".sqlite", ".sqlite3")
# A kind is a part of a case when at most this share of its objects is in several cases
_SHARED = 0.05
# The cases go through the shared objects of a kind, as orders do through a van, when at
# least this share of the linked cases gets an event of such an object
_THROUGH = 0.9

Seconds = Callable[[Any], float]


@dataclass(frozen=True)
class _Event:
    name: str
    type: str
    time: Any
    data: Mapping[str, Any]
    objects: Tuple[str, ...]


@dataclass
class _Object:
    type: str
    # Each value with the time from which it holds
    values: List[Tuple[str, Any, Any]] = field(default_factory=list)
    objects: List[str] = field(default_factory=list)


@dataclass(frozen=True)
class _File:
    events: List[_Event]
    objects: Dict[str, _Object]


def is_object_log(path: Path) -> bool:
    """Whether the ending of a file is one of OCEL 2.0.

    Args:
        path: The file.
    """
    return path.name.lower().endswith(ENDINGS)


def read_objects(
    path: Path,
    case: Optional[str],
    resource: Optional[str],
    clock: Callable[[], Seconds],
    zone: tzinfo,
) -> EventLog:
    """
    Reads an OCEL 2.0 file, with the objects of one kind as the cases.

    Args:
        path: The file: JSON, XML or SQLite.
        case: The kind of object that is a case.
        resource: The attribute of the events that names who did it, or the kind of
            object that did it. None takes the attribute `resource`, when there is one.
        clock: Makes what turns a time into seconds since 1970. The events and the
            values of the objects each get one, because a file can write their times in
            two ways.
        zone: The time zone of the log.

    Returns:
        EventLog: The activities of the cases, and those of their parts, each part as a
            case of its own.

    Raises:
        ValueError: If the file cannot be read, or has no object of the kind `case`.
    """
    file = _read(path)
    kinds = Counter(each.type for each in file.objects.values())
    if case is None or case not in kinds:
        wrong = (
            "has several kinds of object; choose the one that is a case with --object"
            if case is None
            else f"has no object of the kind {case!r}"
        )
        raise ValueError(f"{path} {wrong}. It has {_counted(kinds)}")
    known = {name for each in file.events for name in each.data}
    if resource is not None and resource not in kinds and resource not in known:
        raise ValueError(
            f"{path} has no attribute of an event and no kind of object called "
            f"{resource!r}"
        )
    return _Flat(path, file, case, resource, clock(), clock(), zone).log()


def _counted(kinds: Mapping[str, int]) -> str:
    return ", ".join(f"{name} ({count})" for name, count in sorted(kinds.items()))


class _Flat:
    """Puts each event into the cases and the parts that it belongs to."""

    def __init__(
        self,
        path: Path,
        file: _File,
        case: str,
        resource: Optional[str],
        seconds: Seconds,
        since: Seconds,
        zone: tzinfo,
    ):
        self._path = path
        self._file = file
        self._case = case
        self._doer = resource if resource in self._kinds() else None
        self._column = "resource" if resource is None else resource
        self._zone = zone
        self._left_out: Counter[str] = Counter()
        self._times = [self._time(each, seconds) for each in file.events]
        self._order = sorted(range(len(file.events)), key=lambda at: self._times[at])
        self._cases_of = self._links()
        self._parts, self._single = self._find_parts()
        self._rank = self._ranks()
        self._values = {
            name: self._held(name, each, since) for name, each in file.objects.items()
        }

    def _kinds(self) -> Set[str]:
        return {each.type for each in self._file.objects.values()}

    def _type(self, name: str) -> str:
        return self._file.objects[name].type

    def _time(self, event: _Event, seconds: Seconds) -> float:
        try:
            return seconds(event.time)
        except ValueError as exc:
            raise ValueError(f"{self._path}, event {event.name}: {exc}") from None

    def _held(
        self, name: str, found: _Object, since: Seconds
    ) -> List[Tuple[float, str, Any]]:
        """The values of an object with the times from which they hold, in that order."""
        try:
            values = [(since(time), key, value) for key, time, value in found.values]
        except ValueError as exc:
            raise ValueError(f"{self._path}, object {name}: {exc}") from None
        return sorted(values, key=lambda each: each[0])

    def _links(self) -> Dict[str, List[str]]:
        """The cases of each other object, by the events and the objects that name both.
        The case of the earliest event is the first."""
        found: Dict[str, Dict[str, None]] = defaultdict(dict)
        for at in self._order:
            names = self._file.events[at].objects
            cases = [name for name in names if self._type(name) == self._case]
            for name in names:
                if self._type(name) != self._case:
                    found[name].update(dict.fromkeys(cases))
        for name, each in self._file.objects.items():
            for other in each.objects:
                for case, part in ((name, other), (other, name)):
                    if self._type(case) == self._case != self._type(part):
                        found[part][case] = None
        return {name: list(cases) for name, cases in found.items() if cases}

    def _find_parts(self) -> Tuple[Set[str], Set[str]]:
        """The kinds whose objects belong to one case: those of which a case can have
        several, and the others."""
        several: Counter[str] = Counter()
        linked: Counter[str] = Counter()
        sizes: Dict[str, Counter[str]] = defaultdict(Counter)
        for name, cases in self._cases_of.items():
            kind = self._type(name)
            linked[kind] += 1
            several[kind] += len(cases) > 1
            sizes[kind][cases[0]] += 1
        own = {
            kind
            for kind, count in linked.items()
            if kind != self._doer and several[kind] <= _SHARED * count
        }
        parts = {kind for kind in own if max(sizes[kind].values()) > 1}
        return parts, own - parts

    def _ranks(self) -> Dict[Tuple[str, str], Tuple[int, int, str]]:
        """Which kind of part has an event that names parts of two kinds, by the type of
        the event and the kind: the one with more types of event, or else the one of
        which such an event names fewer. The lowest wins."""
        named: Counter[Tuple[str, str]] = Counter()
        for event in self._file.events:
            for name in set(event.objects):
                if self._type(name) in self._parts and name in self._cases_of:
                    named[event.type, self._type(name)] += 1
        types = Counter(kind for _, kind in named)
        return {
            (event, kind): (-types[kind], count, kind)
            for (event, kind), count in named.items()
        }

    def log(self) -> EventLog:
        """The log of the cases and their parts."""
        first: Dict[str, float] = {}
        last: Dict[str, float] = {}
        owned: Dict[int, Tuple[str, List[str]]] = {}
        copied: Dict[int, List[str]] = {}
        shared: Dict[str, List[int]] = defaultdict(list)
        for at in self._order:
            kind, owners = self._owners(self._file.events[at])
            if not owners:
                named = self._file.events[at].objects
                of = " and ".join(sorted({self._type(name) for name in named}))
                which = f"of {of}, " if of else ""
                self._left_out[
                    f"{which}without a link to an object of {self._case}"
                ] += 1
            elif kind == "shared":
                for name in owners:
                    shared[name].append(at)
            else:
                owned[at] = "part" if kind == "part" else "case", owners
                if kind == "single":
                    copied[at] = owners
                for name in owners:
                    case = self._cases_of[name][0] if kind == "part" else name
                    first.setdefault(case, self._times[at])
                    last[case] = self._times[at]
        given = self._share(shared, first, last)
        owned |= {at: ("case", cases) for at, cases in given.items()}
        placed = [(at, *owned[at]) for at in self._order if at in owned]
        kinds = self._names(placed)
        activities, cases = [], {}
        began: Dict[str, float] = {}
        for at, kind, owners in placed:
            event = self._file.events[at]
            for name in owners:
                began.setdefault(name, self._times[at])
                part = self._type(name) if kind == "part" else ""
                if part:
                    cases[name] = self._cases_of[name][0]
                activities.append(
                    Activity(
                        case=name,
                        name=kinds[event.type, part],
                        end=self._times[at],
                        resource=self._resource(event),
                        data={
                            **self._valid(name, began[name]),
                            **{
                                key: value
                                for key, value in event.data.items()
                                if key != self._column
                            },
                        },
                    )
                )
        return EventLog(
            tuple(activities),
            self._zone,
            self._left_out,
            items=Items(
                {name: part for (_, part), name in kinds.items() if part}, cases
            ),
            notes=self._copies({**copied, **given}) + self._idle_doers(activities),
        )

    def _idle_doers(self, activities: Collection[Activity]) -> Tuple[str, ...]:
        """A note on the kinds of object that take several cases at once, again and
        again, as a van does, when the log names nobody who does the work."""
        if any(each.resource is not None for each in activities):
            return ()
        several: Counter[Tuple[str, str]] = Counter()
        named: Counter[Tuple[str, str]] = Counter()
        for event in self._file.events:
            cases = [name for name in event.objects if self._type(name) == self._case]
            for name in set(event.objects) if cases else ():
                named[event.type, name] += 1
                several[event.type, name] += len(cases) > 1
        kinds = {
            self._type(name)
            for (event, name), count in several.items()
            if count >= 2 and 2 * count >= named[event, name]
        } - {self._case, *self._parts}
        return tuple(
            f"Each {kind} takes several cases at once, and the model has no limit on how "
            f"many are at work. When a {kind} does the work, name the kind with "
            f"--resource {shlex.quote(kind)}."
            for kind in sorted(kinds)
        )

    @staticmethod
    def _copies(given: Mapping[int, List[str]]) -> Tuple[str, ...]:
        several = [len(cases) for cases in given.values() if len(cases) > 1]
        if not several:
            return ()
        return (
            f"{len(several)} events name no case, and an object that several cases "
            "share. Each is an activity of every case that was with the object then, "
            f"which makes {sum(several)} activities.",
        )

    def _share(
        self,
        shared: Mapping[str, List[int]],
        first: Mapping[str, float],
        last: Mapping[str, float],
    ) -> Dict[int, List[str]]:
        """
        Finds the cases that each event of a shared object belongs to.

        A case is with an object from the event that names both, or from its own first
        event when none does. It leaves when a later case joins after an event of the
        object that came after the last one that names both. So the orders of a van's
        last trip do not get the events of the next one.

        The cases do not go through every kind of object: a customer calls about an
        order now and then. Such an event belongs to the cases that have not ended.
        """
        joined: Dict[str, Dict[str, float]] = defaultdict(dict)
        named: Dict[str, Dict[str, float]] = defaultdict(dict)
        for at in self._order:
            names = self._file.events[at].objects
            cases = [name for name in names if self._type(name) == self._case]
            for name in names if cases else ():
                for case in cases:
                    joined[name].setdefault(case, self._times[at])
                    named[name][case] = self._times[at]
        with_it = {
            name: {case: joined[name].get(case, first[case]) for case in cases}
            for name, all_cases in self._cases_of.items()
            if self._type(name) != self._doer
            and self._type(name) not in self._parts | self._single
            and (cases := [case for case in all_cases if case in first])
        }
        through = self._through(shared, with_it, last)
        present: Dict[int, List[str]] = defaultdict(list)
        late: Set[int] = set()
        for name, since in with_it.items():
            passes = self._type(name) in through
            until = {**last, **named[name]} if passes else last
            waiting = sorted(
                ((moment, case) for case, moment in since.items()), reverse=True
            )
            there: List[str] = []
            before = -math.inf
            for at in shared.get(name, ()):
                now = self._times[at]
                if waiting and waiting[-1][0] <= now:
                    there = [case for case in there if until[case] > before]
                    while waiting and waiting[-1][0] <= now:
                        there.append(waiting.pop()[1])
                present[at] += [case for case in there if passes or now <= last[case]]
                if there and not present[at]:
                    late.add(at)
                before = now
        found = {
            at: list(dict.fromkeys(cases)) for at, cases in present.items() if cases
        }
        for at in present.keys() - found.keys():
            when = "after the cases" if at in late else "before a case"
            self._left_out[f"{when} with a link to their objects"] += 1
        return found

    def _through(
        self,
        shared: Mapping[str, List[int]],
        with_it: Mapping[str, Mapping[str, float]],
        last: Mapping[str, float],
    ) -> Set[str]:
        """The kinds of object that the cases go through, as orders do through a van."""
        linked: Counter[str] = Counter()
        reached: Counter[str] = Counter()
        for name, since in with_it.items():
            kind, events = self._type(name), shared.get(name)
            end = self._times[events[-1]] if events else -math.inf
            for case, moment in since.items():
                got = moment <= end
                # A case that has done nothing since it joined can still wait for the trip
                if got or last[case] > moment:
                    linked[kind] += 1
                    reached[kind] += got
        return {kind for kind in linked if reached[kind] >= _THROUGH * linked[kind]}

    def _owners(self, event: _Event) -> Tuple[str, List[str]]:
        """What an event is of: its cases, or else the parts of one, or else the cases
        of an object that is seldom shared, or else its shared objects."""
        names = list(dict.fromkeys(event.objects))
        cases = [name for name in names if self._type(name) == self._case]
        if cases:
            return "case", cases
        linked = [
            name
            for name in names
            if self._type(name) != self._doer and name in self._cases_of
        ]
        kinds = {self._type(name) for name in linked}
        if parts := kinds & self._parts:
            # An event is counted once, so one kind has it
            kind = min(parts, key=lambda each: self._rank[event.type, each])
            return "part", [name for name in linked if self._type(name) == kind]
        if kinds & self._single:
            single = [name for name in linked if self._type(name) in self._single]
            return "single", list(
                dict.fromkeys(case for name in single for case in self._cases_of[name])
            )
        return "shared", linked

    def _names(
        self, placed: Collection[Tuple[int, str, List[str]]]
    ) -> Dict[Tuple[str, str], str]:
        """The name of each activity, by the type of its events and the kind of part. A
        type of event that both a case and a part have is an activity of each."""
        kinds: Dict[str, Set[str]] = defaultdict(set)
        for at, kind, owners in placed:
            event = self._file.events[at]
            kinds[event.type] |= {
                self._type(name) if kind == "part" else "" for name in owners
            }
        return {
            (event, part): event
            if part == min(parts)
            else _free(f"{event} ({part})", kinds)
            for event, parts in kinds.items()
            for part in parts
        }

    def _resource(self, event: _Event) -> Optional[str]:
        if self._doer is not None:
            doers = [name for name in event.objects if self._type(name) == self._doer]
            return doers[0] if doers else None
        value = event.data.get(self._column)
        return None if value is None or not str(value).strip() else str(value).strip()

    def _valid(self, name: str, moment: float) -> Dict[str, Any]:
        """The values that an object had at a time."""
        return {
            key: value for since, key, value in self._values[name] if since <= moment
        }


def _free(name: str, taken: Collection[str]) -> str:
    while name in taken:
        name += "_"
    return name


# The three formats


def _read(path: Path) -> _File:
    ending = path.suffix.lower()
    try:
        if ending in (".json", ".jsonocel"):
            found = _read_json(path)
        elif ending in (".xml", ".xmlocel"):
            found = _read_xml(path)
        else:
            found = _read_sqlite(path)
    except (KeyError, TypeError, AttributeError) as exc:
        raise ValueError(f"{path} is not an OCEL 2.0 log: {exc!r}") from None
    except (json.JSONDecodeError, UnicodeDecodeError) as exc:
        raise ValueError(f"{path} cannot be read as JSON: {exc}") from None
    except ElementTree.ParseError as exc:
        raise ValueError(f"{path} cannot be read as XML: {exc}") from None
    except sqlite3.Error as exc:
        raise ValueError(f"{path} cannot be read as an OCEL 2.0 log: {exc}") from None
    if not found.events or not found.objects:
        raise ValueError(f"{path} has no {'objects' if found.events else 'events'}")
    for event in found.events:
        for name in event.objects:
            if name not in found.objects:
                raise ValueError(
                    f"{path}, event {event.name} names the object {name!r}, which the "
                    "file does not have"
                )
    for name, each in found.objects.items():
        each.objects = [other for other in each.objects if other in found.objects]
        if not each.type:
            raise ValueError(f"{path}, object {name} has no type")
    return found


def _read_json(path: Path) -> _File:
    content = json.loads(path.read_text(encoding="utf-8-sig"))
    if not isinstance(content, dict) or not {"events", "objects"} <= content.keys():
        old = isinstance(content, dict) and "ocel:events" in content
        raise ValueError(
            f"{path} is {'an OCEL 1.0' if old else 'not an OCEL 2.0'} log. An OCEL 2.0 "
            "log has the keys events and objects"
        )
    types = {
        (part, kind["name"]): _types(kind.get("attributes") or ())
        for part in ("eventTypes", "objectTypes")
        for kind in content.get(part) or ()
    }
    events = [
        _Event(
            str(each["id"]),
            str(each["type"]),
            each["time"],
            _typed(
                ((one["name"], one["value"]) for one in each.get("attributes") or ()),
                types.get(("eventTypes", each["type"]), {}),
            ),
            tuple(str(one["objectId"]) for one in each.get("relationships") or ()),
        )
        for each in content["events"]
    ]
    objects = {}
    for each in content["objects"]:
        of = types.get(("objectTypes", each["type"]), {})
        objects[str(each["id"])] = _Object(
            str(each["type"]),
            [
                (one["name"], one["time"], _value(one["value"], of.get(one["name"])))
                for one in each.get("attributes") or ()
            ],
            [str(one["objectId"]) for one in each.get("relationships") or ()],
        )
    return _File(events, objects)


def _types(attributes: Any) -> Dict[str, str]:
    return {each["name"]: str(each.get("type", "")).lower() for each in attributes}


def _typed(
    values: Iterator[Tuple[str, Any]], types: Mapping[str, str]
) -> Dict[str, Any]:
    return {name: _value(value, types.get(name)) for name, value in values}


def _value(value: Any, kind: Optional[str]) -> Any:
    """A value in the type that the file says it has. A text that does not have that type
    stays a text."""
    if not isinstance(value, str) or kind is None:
        return value
    try:
        if kind in ("integer", "int"):
            return int(value)
        if kind in ("float", "real", "double"):
            return float(value)
    except ValueError:
        return value
    if kind in ("boolean", "bool") and value.strip().lower() in ("true", "false"):
        return value.strip().lower() == "true"
    return value


def _read_xml(path: Path) -> _File:
    root = ElementTree.parse(path).getroot()
    if root.tag.rpartition("}")[2] != "log" or root.find("{*}events") is None:
        raise ValueError(
            f"{path} is not an OCEL 2.0 log. One has a log element with the elements "
            "events and objects"
        )
    types = {
        (part, kind.attrib["name"]): _types(
            [each.attrib for each in kind.iterfind("{*}attributes/{*}attribute")]
        )
        for part in ("event-type", "object-type")
        for kind in root.iterfind(f"{{*}}{part}s/{{*}}{part}")
    }
    events = [
        _Event(
            each.attrib["id"],
            each.attrib["type"],
            each.attrib["time"],
            _typed(
                (
                    (one.attrib["name"], one.text or "")
                    for one in each.iterfind("{*}attributes/{*}attribute")
                ),
                types.get(("event-type", each.attrib["type"]), {}),
            ),
            _related(each),
        )
        for each in root.iterfind("{*}events/{*}event")
    ]
    objects = {}
    for each in root.iterfind("{*}objects/{*}object"):
        of = types.get(("object-type", each.attrib["type"]), {})
        objects[each.attrib["id"]] = _Object(
            each.attrib["type"],
            [
                (
                    one.attrib["name"],
                    one.attrib["time"],
                    _value(one.text or "", of.get(one.attrib["name"])),
                )
                for one in each.iterfind("{*}attributes/{*}attribute")
            ],
            list(_related(each)),
        )
    return _File(events, objects)


def _related(element: ElementTree.Element) -> Tuple[str, ...]:
    """The objects that an event or an object names. The text of the specification calls
    the element `relobj`, and its example `relationship`."""
    return tuple(
        each.attrib["object-id"]
        for each in element.iterfind("{*}objects/*")
        if "object-id" in each.attrib
    )


def _read_sqlite(path: Path) -> _File:
    # Read only, because SQLite would otherwise make a file that does not exist
    address = f"{path.resolve().as_uri()}?mode=ro"
    with closing(sqlite3.connect(address, uri=True)) as database:
        related: Dict[str, List[str]] = defaultdict(list)
        for event, name in database.execute(
            "SELECT ocel_event_id, ocel_object_id FROM event_object"
        ):
            related[str(event)].append(str(name))
        events = [
            _Event(
                str(row["ocel_id"]),
                kind,
                row["ocel_time"],
                _own(row),
                tuple(related[str(row["ocel_id"])]),
            )
            for kind, row in _tables(database, "event")
        ]
        objects = {
            str(name): _Object(str(kind))
            for name, kind in database.execute("SELECT ocel_id, ocel_type FROM object")
        }
        for _, row in _tables(database, "object"):
            changed = row.get("ocel_changed_field")
            own = _own(row)
            objects[str(row["ocel_id"])].values += [
                (name, row["ocel_time"], value)
                for name, value in own.items()
                if not changed or name == changed
            ]
        for source, target in database.execute(
            "SELECT ocel_source_id, ocel_target_id FROM object_object"
        ):
            objects[str(source)].objects.append(str(target))
    return _File(events, objects)


def _tables(
    database: sqlite3.Connection, part: str
) -> Iterator[Tuple[str, Dict[str, Any]]]:
    """Each row of the tables of the types of events or objects, with its type."""
    kinds = database.execute(f"SELECT ocel_type, ocel_type_map FROM {part}_map_type")
    for kind, name in kinds.fetchall():
        table = f"{part}_{name}".replace('"', '""')
        rows = database.execute(f'SELECT * FROM "{table}"')
        columns = [each[0] for each in rows.description]
        for row in rows:
            yield str(kind), dict(zip(columns, row, strict=True))


def _own(row: Mapping[str, Any]) -> Dict[str, Any]:
    """The attributes of a row that have a value."""
    return {
        name: value
        for name, value in row.items()
        if not name.startswith("ocel_") and value is not None
    }
