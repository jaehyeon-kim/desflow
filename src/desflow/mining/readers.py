"""Reads an event log from a CSV, Parquet, JSON Lines, XES or OCEL file, or from a source
of `sources.py`."""

import csv
import json
import math
from collections import Counter
from dataclasses import dataclass, replace
from datetime import datetime, timezone, tzinfo
from itertools import zip_longest
from pathlib import Path
from typing import Any, Dict, Iterator, List, Optional, Tuple, Union

from desflow.mining.events import Activity, EventLog, Unended
from desflow.mining.ocel import ENDINGS as OBJECT_ENDINGS
from desflow.mining.ocel import is_object_log, read_objects
from desflow.mining.records import is_record_log, read_records
from desflow.mining.sources import Opened, Row, opened, plain_value
from desflow.mining.xes import read_traces


@dataclass(frozen=True)
class Columns:
    """The names of the columns of a log. One that is None has the default name, and
    may then be missing, apart from the case, the activity and the end.

    Attributes:
        case: The case, `case_id` by default.
        activity: The activity's name, `activity` by default.
        start: When it started, `start_time` by default.
        end: When it ended, `end_time` by default.
        enabled: When it could have started, `enabled_time` by default.
        resource: Who or what did it, `resource` by default.
    """

    case: Optional[str] = None
    activity: Optional[str] = None
    start: Optional[str] = None
    end: Optional[str] = None
    enabled: Optional[str] = None
    resource: Optional[str] = None


_DEFAULTS = {
    "case": "case_id",
    "activity": "activity",
    "start": "start_time",
    "end": "end_time",
    "enabled": "enabled_time",
    "resource": "resource",
}
_REQUIRED = ("case", "activity", "end")


class Clock:
    """Turns the times of one file into seconds since 1970, and refuses a file in
    which some times have a zone and others have none.

    Args:
        zone: The zone of the times that have none.
    """

    def __init__(self, zone: tzinfo):
        self._zone = zone
        self._with_zone: Optional[bool] = None

    def seconds(self, value: Any, after: Optional[float] = None) -> float:
        """The time as seconds since 1970.

        Args:
            value: A datetime, or an ISO 8601 text.
            after: A time that it cannot be before. In the hour that comes twice, when
                the clocks go back, it decides which of the two is meant.

        Returns:
            float: The seconds.

        Raises:
            ValueError: If it is not a time, or it has a zone and an earlier one had
                none, or the other way round.
        """
        if isinstance(value, datetime):
            moment = value
        else:
            try:
                moment = datetime.fromisoformat(str(value).strip())
            except ValueError:
                raise ValueError(
                    f"{value!r} is not an ISO 8601 time, such as 2026-03-02T09:00:00"
                ) from None
        if not 1900 <= moment.year <= 2200:
            raise ValueError(
                f"{value!s} is not the time of an activity; leave the cell empty when "
                "the time is not known"
            )
        with_zone = moment.tzinfo is not None
        if self._with_zone is None:
            self._with_zone = with_zone
        elif self._with_zone != with_zone:
            raise ValueError(
                f"{value!s} {'has' if with_zone else 'has no'} time zone, and the "
                f"times before it {'have none' if with_zone else 'have one'}"
            )
        if with_zone:
            return moment.timestamp()
        found = moment.replace(tzinfo=self._zone).timestamp()
        if after is not None and found < after:
            later = moment.replace(tzinfo=self._zone, fold=1).timestamp()
            return later if later >= after else found
        return found


def read_log(
    path: Union[str, Path],
    columns: Optional[Columns] = None,
    zone: tzinfo = timezone.utc,
    case_object: Optional[str] = None,
) -> EventLog:
    """
    Reads an event log.

    The records of a desflow run are recognised by their columns, and need no column
    names. In any other file, each row is one activity.

    Args:
        path: A `.csv`, `.parquet`, `.jsonl`, `.xes` or `.xes.gz` file, or a folder of
            Parquet or JSON Lines files, as a desflow run writes them. An OCEL 2.0
            file ends with `.jsonocel`, `.json`, `.xmlocel`, `.xml`, `.sqlite` or
            `.sqlite3`. Each can be in cloud storage, as `s3://`, `gs://` or
            `abfs://`. A `.yaml` file describes the rows of PostgreSQL, Iceberg or
            Kafka.
        columns: The names of the columns, when they are not the default ones. An XES
            file and the records of a desflow run have fixed names. In an OCEL file,
            only `resource` counts, and it can name a kind of object.
        zone: The time zone of the times that have none, in which the hours of the day
            are counted too.
        case_object: The kind of object that is a case, for an OCEL file.

    Returns:
        EventLog: The log.

    Raises:
        ValueError: If the file has another ending, a column is missing, a row cannot
            be read, or the log has no activity. The message names the first such row.
        ImportError: If the extra that reads the file or the source is not installed.
    """
    with opened(path) as source:
        return _read_log(source, columns or Columns(), zone, case_object)


def _read_log(
    source: Opened, columns: Columns, zone: tzinfo, case_object: Optional[str]
) -> EventLog:
    path, clock = source.path, Clock(zone)
    # What the caller names wins over what the source names
    columns = replace(
        columns,
        **{
            name: column
            for name, column in source.columns.items()
            if getattr(columns, name) is None
        },
    )
    is_file = source.rows is None and not path.is_dir()
    if case_object is not None and not (is_file and is_object_log(path)):
        raise ValueError(
            f"{path} has one kind of case, so no kind of object can be chosen for it"
        )
    if path.name.lower().endswith((".xes", ".xes.gz")):
        log = read_traces(path, clock.seconds, zone)
    elif is_file and is_object_log(path):
        log = read_objects(
            path, case_object, columns.resource, lambda: Clock(zone).seconds, zone
        )
    else:
        rows = list(_rows(path)) if source.rows is None else source.rows
        if is_record_log(row for _, row in rows):
            log = read_records((row for _, row in rows), clock.seconds, zone)
        else:
            log = _read_rows(path, rows, columns, clock, zone)
    if not log.activities:
        reasons = ", ".join(f"{count} {why}" for why, count in log.left_out.items())
        raise ValueError(
            f"{path} has no activity that ended" + (f" ({reasons})" if reasons else "")
        )
    # A row of JSON can leave a column out. A row of any other file has every column
    texts = path.name.lower().endswith((".csv", ".xes", ".xes.gz", *OBJECT_ENDINGS))
    nulls = _is_json(path) if source.rows is None else source.nulls
    return replace(log, texts=texts, nulls=nulls)


def _is_json(path: Path) -> bool:
    if path.is_dir():
        return not any(each.suffix.lower() == ".parquet" for each in path.iterdir())
    return path.suffix.lower() == ".jsonl"


def _rows(path: Path) -> Iterator[Row]:
    if not path.is_dir():
        yield from file_rows(path)
        return
    files = sorted(
        each for each in path.iterdir() if each.suffix.lower() in (".parquet", ".jsonl")
    )
    if not files:
        raise ValueError(f"the folder {path} has no .parquet or .jsonl file")
    chunks = [
        [(f"{each.name}, {place}", row) for place, row in file_rows(each)]
        for each in files
    ]
    # A sink names its files at random, and what happened at one moment is kept in the
    # order of the rows
    for chunk in sorted(chunks, key=_span):
        yield from chunk


def _span(rows: List[Row]) -> Tuple[float, float]:
    """The first and the last simulation time of a file, 0 when it has none."""
    times = [
        row["sim_ts"] for _, row in rows if isinstance(row.get("sim_ts"), (int, float))
    ]
    return (min(times), max(times)) if times else (0.0, 0.0)


def file_rows(path: Path) -> Iterator[Row]:
    """The rows of one file.

    Args:
        path: A `.csv`, `.parquet` or `.jsonl` file.

    Yields:
        Row: The place of a row, and its columns.

    Raises:
        ValueError: If the file cannot be read.
        ImportError: If it is Parquet and the parquet extra is not installed.
    """
    try:
        yield from _rows_of(path)
    except UnicodeDecodeError as exc:
        raise ValueError(f"{path} is not text in UTF-8: {exc}") from None


def _rows_of(path: Path) -> Iterator[Row]:
    ending = path.suffix.lower()
    if ending == ".csv":
        # utf-8-sig drops the byte order mark that Excel's "CSV UTF-8" writes
        with path.open(newline="", encoding="utf-8-sig") as handle:
            lines = csv.reader(handle)
            header: Optional[List[str]] = None
            try:
                for cells in lines:
                    if header is None:
                        header = [name.strip() for name in cells]
                    elif len(cells) > len(header):
                        raise ValueError(
                            f"{path}, line {lines.line_num} has more cells than the "
                            "header"
                        )
                    elif cells:
                        row = dict(zip_longest(header, cells))
                        yield f"line {lines.line_num}", row
            except csv.Error as exc:
                raise ValueError(f"{path}, line {lines.line_num}: {exc}") from None
    elif ending == ".jsonl":
        with path.open(encoding="utf-8-sig") as handle:
            for number, line in enumerate(handle, start=1):
                if not line.strip():
                    continue
                try:
                    row = json.loads(line)
                except ValueError as exc:
                    raise ValueError(f"{path}, line {number}: {exc}") from None
                if not isinstance(row, dict):
                    raise ValueError(f"{path}, line {number} is not a JSON object")
                yield f"line {number}", row
    elif ending == ".parquet":
        try:
            import pyarrow.parquet as parquet
        except ImportError:
            raise ImportError(
                "reading a Parquet log needs the parquet extra: "
                "pip install 'desflow[parquet]'"
            ) from None
        for number, row in enumerate(parquet.read_table(path).to_pylist(), start=1):
            yield (
                f"row {number}",
                {name: plain_value(value) for name, value in row.items()},
            )
    else:
        raise ValueError(
            f"{path.name} is not a .csv, .parquet, .jsonl, .xes or .xes.gz file, an OCEL "
            "2.0 file (.jsonocel, .json, .xmlocel, .xml, .sqlite or .sqlite3), or a .yaml "
            "file that describes a source"
        )


def _empty(value: Any) -> bool:
    if isinstance(value, float):
        return math.isnan(value)
    return value is None or (isinstance(value, str) and not value.strip())


def _names(path: Path, rows: List[Row], columns: Columns) -> Dict[str, str]:
    """The column of each field that the file has."""
    # A JSON Lines row can leave a column out, so every row is looked at
    present = {name: None for _, row in rows for name in row}
    names, missing = {}, []
    for field, default in _DEFAULTS.items():
        given = getattr(columns, field)
        name = given or default
        if name in present:
            names[field] = name
        elif given or field in _REQUIRED:
            missing.append(name)
    if missing:
        if "value" in present or "timestamp" in present:
            hint = (
                ". Records that a desflow sink wrote with envelope: false have no key "
                "and no task, so they are not an event log"
            )
        else:
            hint = ""
        raise ValueError(
            f"{path} has no column {', '.join(missing)}; it has "
            f"{', '.join(present)}{hint}"
        )
    return names


def _read_rows(
    path: Path, rows: List[Row], columns: Columns, clock: Clock, zone: tzinfo
) -> EventLog:
    if not rows:
        raise ValueError(f"{path} has no rows")
    names = _names(path, rows, columns)
    used = set(names.values())
    found, unended, left_out, wrong = [], [], Counter[str](), []
    for place, row in rows:
        if _empty(row.get(names["end"])):
            left_out["without an end time"] += 1
            begun = _unended(row, names, used, clock)
            if begun is not None:
                unended.append(begun)
            continue
        try:
            found.append(_activity(row, names, used, clock))
        except ValueError as exc:
            wrong.append(f"{place}: {exc}")
    if wrong:
        raise ValueError(
            f"{path} has {len(wrong)} row(s) that cannot be read. The first is {wrong[0]}"
        )
    return EventLog(tuple(found), zone, left_out, unended=tuple(unended))


def _unended(
    row: Dict[str, Any], names: Dict[str, str], used: set, clock: Clock
) -> Optional[Unended]:
    """A row without an end time as an activity that goes on or waits, or None when the
    row says neither."""

    def cell(field: str) -> Any:
        value = row.get(names[field]) if field in names else None
        return None if _empty(value) else value

    case, name = cell("case"), cell("activity")
    enabled, start, resource = cell("enabled"), cell("start"), cell("resource")
    if case is None or name is None or (enabled is None and start is None):
        return None
    try:
        ready = None if enabled is None else clock.seconds(enabled)
        begun = None if start is None else clock.seconds(start, ready)
    except ValueError:
        return None  # it was never read, so it does not end the command
    return Unended(
        case=str(case).strip(),
        name=str(name).strip(),
        start=begun,
        enabled=ready,
        resource=None if resource is None else str(resource).strip(),
        data={key: value for key, value in row.items() if key not in used},
    )


def _activity(
    row: Dict[str, Any], names: Dict[str, str], used: set, clock: Clock
) -> Activity:
    def text(field: str) -> Optional[str]:
        value = row.get(names[field]) if field in names else None
        return None if _empty(value) else str(value).strip()

    def moment(field: str, after: Optional[float] = None) -> Optional[float]:
        value = row.get(names[field]) if field in names else None
        return None if _empty(value) else clock.seconds(value, after)

    case, name = text("case"), text("activity")
    if case is None or name is None:
        raise ValueError(f"no {names['case' if case is None else 'activity']}")
    enabled = moment("enabled")
    start = moment("start", enabled)
    end = clock.seconds(row[names["end"]], enabled if start is None else start)
    if start is not None and start > end:
        raise ValueError(f"it starts at {row[names['start']]}, after its end")
    if enabled is not None and enabled > (end if start is None else start):
        raise ValueError(f"it is enabled at {row[names['enabled']]}, after its start")
    return Activity(
        case=case,
        name=name,
        end=end,
        start=start,
        enabled=enabled,
        resource=text("resource"),
        data={key: value for key, value in row.items() if key not in used},
    )
