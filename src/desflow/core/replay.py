"""Replay: arrivals taken from recorded rows, at their recorded times. The rows come
from a file, local or on object storage, from a PostgreSQL query, or from a list.

`read_trace` reads and checks the rows once, before the run: each becomes one
arrival at its time, carrying the row's fields as the entity's attributes.
`replay_rows` gives them in turn, with a share of them left out or all of them
repeated. The builder's `add_arrival_replay` and a YAML arrival's `replay` use both;
low-level code loops over the rows itself.
"""

import asyncio
import contextlib
import csv
import io
import math
import re
import logging
from contextvars import ContextVar
from dataclasses import dataclass, replace
from datetime import datetime, timezone
from pathlib import Path
from typing import (
    TYPE_CHECKING,
    Any,
    Dict,
    Iterable,
    Iterator,
    List,
    Mapping,
    Optional,
    Sequence,
    Tuple,
    Union,
)

if TYPE_CHECKING:
    import numpy as np

logger = logging.getLogger(__name__)

# Seconds in one unit of a numeric time column
UNITS: Dict[str, float] = {"ms": 0.001, "s": 1.0, "min": 60.0, "h": 3600.0}
TIMESTAMP = "timestamp"
# What an arrival does after its last row
ON_END = ("stop", "loop", "switch")


def check_fields(fields: Any) -> None:
    """
    Refuses `fields` given as one string other than `all`, as a blueprint's
    `replay.fields` is refused, because a string would be read one letter at a time.

    Args:
        fields: The columns each arrival carries, or `all`.

    Raises:
        ValueError: If `fields` is a string other than `all`.
    """
    if isinstance(fields, str) and fields != "all":
        raise ValueError(
            f"fields: Input should be 'all'; Input should be a valid list, "
            f"got {fields!r}"
        )


def check_source(source: Any, filesystem: Any, query: Any, dsn: Any) -> None:
    """
    Refuses the arguments that do not name one source of rows.

    Args:
        source: A file or the rows themselves, or None.
        filesystem: Where the file is, or None for the local disk.
        query: A PostgreSQL query, or None.
        dsn: The connection string of the query's database, or None.

    Raises:
        ValueError: If there is no source or more than one, `query` and `dsn` are not
            given together, or `filesystem` is given with no file or names a type that
            does not exist.
    """
    if (source is None) == (query is None):
        raise ValueError(
            "a replay reads a path or a query, "
            + ("and neither is given" if source is None else "not both")
        )
    if (query is None) != (dsn is None):
        raise ValueError(
            "query and dsn go together: dsn is the connection string of the "
            "PostgreSQL database that the query reads"
        )
    if filesystem is not None:
        if not isinstance(source, (str, Path)):
            raise ValueError(
                "filesystem says where a file is, so it needs the path of a file"
            )
        from desflow.connectors.egress.storage import _check_filesystem

        _check_filesystem(filesystem)


def check_replay_end(fraction: Any, on_end: Any) -> None:
    """
    Refuses a malformed `fraction` or `on_end`.

    Args:
        fraction: The probability with which each row is kept.
        on_end: What the arrival does after its last row.

    Raises:
        ValueError: If `fraction` is not a number above 0 and at most 1, or `on_end`
            is not `stop`, `loop` or `switch`.
    """
    if (
        isinstance(fraction, bool)
        or not isinstance(fraction, (int, float))
        or not 0 < fraction <= 1
    ):
        raise ValueError(f"fraction is above 0 and at most 1, got {fraction!r}")
    if on_end not in ON_END:
        raise ValueError(f"on_end must be stop, loop or switch, got {on_end!r}")


@dataclass
class Row:
    """
    One arrival of a trace, as `read_trace` gives it (the `row` generator is
    `desflow.values.Row`).

    Attributes:
        time (float): Its simulation time.
        number (int): Its row number in the source, counting the first row as 1.
        fields (Dict[str, Any]): The fields it carries, which become the entity's
            attributes.
    """

    time: float
    number: int
    fields: Dict[str, Any]


def read_trace(
    source: Union[str, Path, Iterable[Mapping[str, Any]], None] = None,
    time: str = "time",
    unit: str = "s",
    fields: Union[str, Sequence[str]] = "all",
    on_invalid: str = "error",
    start: Optional[datetime] = None,
    initial_time: float = 0.0,
    *,
    filesystem: Any = None,
    query: Optional[str] = None,
    dsn: Optional[str] = None,
) -> List[Row]:
    """
    Reads and checks the rows of a trace, in their order.

    Args:
        source: A CSV file, a Parquet file (which needs the `parquet` extra), or an
            iterable of mappings, such as a list of dicts. None with `query`.
        time: The column that holds each row's time.
        unit: `ms`, `s`, `min` or `h` for a number of that unit from the start of
            the run, or `timestamp` for a date and time, read against `start` so
            that a row arrives at the time its records are stamped with.
        fields: The columns each arrival carries as attributes, or `all`.
        on_invalid: `error` refuses a row whose time is missing or not a time;
            `skip` leaves it out, with a warning naming it.
        start: The date and time of simulation time 0, as for every record's
            `timestamp`, needed with `unit="timestamp"`, such as
            `env.start_datetime`. When it has a time zone, a timestamp without an
            offset is read in that zone.
        initial_time: The simulation clock's start.
        filesystem: Where the file is when it is not on the local disk: a PyArrow
            `FileSystem`, or a mapping with a `type` (`s3`, `gcs` or `azure`), as the
            storage sinks take it. It needs the `parquet` extra.
        query: A PostgreSQL query that gives the rows, in place of `source`. It needs
            the `postgres` extra and an `ORDER BY` on the time column.
        dsn: The connection string of the query's database.

    Returns:
        List[Row]: The rows, each with its simulation time.

    Raises:
        ValueError: If the unit or `on_invalid` is unknown; `fields` is a string
            other than `all`; a CSV header names a column twice, or a CSV row has more
            or fewer values than the header; a row is out of time order, naming the
            first one; a row's time is before the start; a field is missing; a
            row's time is invalid and `on_invalid` is `error`; there is not exactly
            one source; or the query or the file on object storage cannot be read.
        ImportError: If a Parquet file or a file on object storage is read without
            pyarrow, or a query without asyncpg.
    """
    if unit not in UNITS and unit != TIMESTAMP:
        raise ValueError(
            f"unit must be one of {', '.join([*UNITS, TIMESTAMP])}, got '{unit}'"
        )
    if on_invalid not in ("error", "skip"):
        raise ValueError(f"on_invalid must be error or skip, got '{on_invalid}'")
    if unit == TIMESTAMP and start is None:
        raise ValueError("a timestamp column needs the run's logical_start_time")
    check_fields(fields)
    check_source(source, filesystem, query, dsn)
    # A database says which values are text, so `00123` of a text column stays text
    read = plain_value if query is None else lambda value: value
    rows: List[Row] = []
    last: Optional[float] = None
    for number, record in enumerate(
        read_records(source, filesystem, query, dsn), start=1
    ):
        when = simulation_time(record.get(time), unit, start, initial_time)
        if when is None:
            shown = _shown(record.get(time))
            message = f"row {number} has no valid {time}: {shown}"
            if on_invalid == "error":
                raise ValueError(message)
            logger.warning(f"Skipped row {number}, which has no valid {time}: {shown}")
            continue
        if when < initial_time:
            raise ValueError(
                f"row {number} is at {when:g} s, before the start of the run at "
                f"{initial_time:g} s; remove the row, or start the run earlier"
            )
        if last is not None and when < last:
            raise ValueError(
                f"row {number} is at {when:g} s, before the row above it at {last:g} s; "
                f"the rows must be in time order"
            )
        last = when
        if fields == "all":
            kept = {key: read(value) for key, value in record.items()}
        else:
            missing = [name for name in fields if name not in record]
            if missing:
                raise ValueError(
                    f"row {number} has no field {', '.join(missing)}; add it to the "
                    f"row, or leave it out of fields"
                )
            kept = {name: read(record[name]) for name in fields}
        rows.append(Row(when, number, kept))
    return rows


def replay_rows(
    rows: Sequence[Row],
    *,
    fraction: float = 1.0,
    generator: Optional["np.random.Generator"] = None,
    loop: bool = False,
) -> Iterator[Row]:
    """
    Gives the rows of a trace in turn, with a share of them left out, or all of them
    repeated without an end.

    Args:
        rows: The rows, as `read_trace` returns them.
        fraction: The probability with which each row is kept, above 0 and at most 1.
        generator: The random numbers that decide it, needed with a `fraction` below
            1, such as `sampler.generator("orders.fraction")`.
        loop: Whether the rows start again after the last one. Each pass is later than
            the one before it by the time from the first row to the last plus the mean
            gap between two rows, and `fraction` is drawn again.

    Yields:
        Row: The next row.

    Raises:
        ValueError: If `fraction` is out of range or has no `generator`, or `loop` is
            given with fewer than two rows or with rows that all have one time.
    """
    check_replay_end(fraction, "stop")
    if fraction < 1 and generator is None:
        raise ValueError("a fraction below 1 needs a generator to draw from")
    period = 0.0
    if loop:
        span = rows[-1].time - rows[0].time if rows else 0.0
        if span <= 0:
            raise ValueError(
                "a loop needs two rows or more at different times, because the time "
                "between them sets when the rows start again"
            )
        period = span + span / (len(rows) - 1)
    return _passes(rows, fraction, generator, period)


def _passes(
    rows: Sequence[Row],
    fraction: float,
    generator: Optional["np.random.Generator"],
    period: float,
) -> Iterator[Row]:
    """The rows of each pass; one pass when `period` is 0."""
    number = 0
    while True:
        for row in rows:
            if generator is not None and fraction < 1:
                if generator.random() >= fraction:
                    continue
            # A product, so the time of a late pass carries one rounding and not many
            yield replace(row, time=row.time + number * period) if number else row
        if not period:
            return
        number += 1


# The rows already read from a query or from object storage while `reads_once` is
# active: each source with its rows
_Read = List[Tuple[Any, List[Mapping[str, Any]]]]
_already_read: ContextVar[Optional[_Read]] = ContextVar("already_read", default=None)


@contextlib.contextmanager
def reads_once() -> Iterator[_Read]:
    """While it is active, a query and a file on object storage are read once, so every
    replication replays the same rows. Inside another one it changes nothing.

    Yields:
        List[Tuple[Any, List[Mapping[str, Any]]]]: The sources read so far, each with
            its rows.
    """
    outer = _already_read.get()
    if outer is not None:
        yield outer
        return
    read: _Read = []
    token = _already_read.set(read)
    try:
        yield read
    finally:
        _already_read.reset(token)


def share_reads(read: _Read) -> None:
    """Gives a worker process the rows its parent has read.

    Args:
        read: What `reads_once` gave the parent.
    """
    _already_read.set(read)


def read_records(
    source: Any,
    filesystem: Any = None,
    query: Optional[str] = None,
    dsn: Optional[str] = None,
) -> Iterable[Mapping[str, Any]]:
    """The rows of a source, as mappings.

    Args:
        source: A CSV or Parquet file, or an iterable of mappings.
        filesystem: As for `read_trace`.
        query: As for `read_trace`.
        dsn: As for `read_trace`.
    """
    if query is None and filesystem is None:
        return _local_records(source)
    place = (query, dsn) if query is not None else (str(source), filesystem)
    read = _already_read.get()
    for known, records in read or ():
        if known == place:
            return records
    if query is not None:
        assert dsn is not None  # check_source needs both
        found = _query_records(query, dsn)
    else:
        found = _stored_records(str(source), filesystem)
    if read is not None:
        read.append((place, found))
    return found


def _query_records(query: str, dsn: str) -> List[Mapping[str, Any]]:
    """The rows of a replay's query."""
    return read_query_rows(query, dsn, "a replay with a query", parse_json=False)


def read_query_rows(
    query: str, dsn: str, reader: str = "a log in PostgreSQL", parse_json: bool = True
) -> List[Mapping[str, Any]]:
    """The rows of a PostgreSQL query.

    Args:
        query: The query.
        dsn: The connection string of its database.
        reader: What reads it, for the message that names a missing extra.
        parse_json: Whether a `json` or `jsonb` value is parsed. It is text when not.

    Raises:
        ValueError: If the database cannot be reached or refuses the query. The
            message does not repeat the connection string, which may hold a password.
        ImportError: If asyncpg is not installed.
    """
    from desflow.connectors.egress.base import require_packages

    require_packages(reader, "postgres", "asyncpg")
    import asyncpg

    from desflow.connectors._postgres import read_query
    from desflow.connectors._threads import run_apart

    try:
        return run_apart(lambda: read_query(dsn, query, parse_json))
    except (asyncpg.PostgresError, OSError, asyncio.TimeoutError) as error:
        reason = str(error) or type(error).__name__
        raise ValueError(f"the query could not be read: {reason}") from None
    except Exception as error:
        if "the query names column" in str(error):
            raise
        raise ValueError(
            f"the query could not be read, because of a {type(error).__name__}; "
            f"check that dsn is a PostgreSQL connection string, such as "
            f"postgresql://user@host:5432/database"
        ) from None


def _stored_records(path: str, filesystem: Any) -> List[Mapping[str, Any]]:
    """The rows of a CSV or Parquet file on a PyArrow filesystem.

    Raises:
        ValueError: If the file cannot be read.
    """
    from desflow.connectors.egress.base import require_packages
    from desflow.connectors.egress.storage import _build_filesystem

    require_packages("a replay with a filesystem", "parquet", "pyarrow")
    from pyarrow import fs

    store = _build_filesystem(filesystem, fs)
    try:
        if Path(path).suffix.lower() == ".parquet":
            import pyarrow.parquet as pq

            return pq.read_table(path, filesystem=store).to_pylist()
        with store.open_input_stream(path) as stream:
            text = stream.read().decode("utf-8-sig")
    except OSError as error:
        raise ValueError(f"the file could not be read: {error}") from None
    return _csv_records(io.StringIO(text, newline=""))


def _local_records(source: Any) -> Iterable[Mapping[str, Any]]:
    """The rows of a file on the local disk, or of an iterable of mappings."""
    if isinstance(source, (str, Path)):
        path = Path(source)
        if path.suffix.lower() == ".parquet":
            import pyarrow.parquet as pq

            return pq.read_table(path).to_pylist()
        # utf-8-sig drops the byte order mark that Excel's "CSV UTF-8" writes, and
        # reads a file without one as utf-8 does
        with path.open(newline="", encoding="utf-8-sig") as file:
            return _csv_records(file)
    return list(source)


def _csv_records(file: Iterable[str]) -> List[Mapping[str, Any]]:
    """The rows of a CSV file as mappings from the header, with blank lines skipped.

    Raises:
        ValueError: If the header names a column twice, or a row has more or fewer
            values than the header.
    """
    reader = csv.reader(file)
    header = next(reader, [])
    repeated = sorted({name for name in header if header.count(name) > 1})
    if repeated:
        raise ValueError(
            f"the header names column {', '.join(repeated)} more than once; "
            f"rename one of them"
        )
    records: List[Mapping[str, Any]] = []
    for number, values in enumerate((row for row in reader if row), start=1):
        if len(values) != len(header):
            raise ValueError(
                f"row {number} has {len(values)} values, but the header has "
                f"{len(header)} columns; make each row as long as the header"
            )
        records.append(dict(zip(header, values)))
    return records


# A CSV number: a sign, digits, a point and an exponent, and nothing else, so `1_0`,
# `nan`, `Infinity` and `0x1` stay text
_NUMBER = re.compile(r"[+-]?(?:\d+\.?\d*|\.\d+)(?:[eE][+-]?\d+)?")


def _shown(value: Any) -> str:
    """A value as the message shows it. Python refuses the text of an integer of
    thousands of digits, and a message must not raise."""
    try:
        return repr(value)
    except ValueError:
        return "a number too large to show"


def simulation_time(
    value: Any, unit: str, start: Optional[datetime], initial_time: float
) -> Optional[float]:
    """A row's or a message's simulation time, or None when the value is not a time
    (NaN and infinity are not times).

    Args:
        value: The value of the time field.
        unit: As for `read_trace`.
        start: The date and time of simulation time 0.
        initial_time: The simulation clock's start.
    """
    when = _time_of(value, unit, start, initial_time)
    if when is not None and not math.isfinite(when):
        return None
    return when


def _time_of(
    value: Any, unit: str, start: Optional[datetime], initial_time: float
) -> Optional[float]:
    if value is None or value == "":
        return None
    if unit == TIMESTAMP:
        if isinstance(value, str):
            try:
                value = datetime.fromisoformat(value)
            except ValueError:
                return None
        if not isinstance(value, datetime):
            return None
        assert start is not None
        if start.tzinfo is not None:
            # A time without an offset is read in the run's zone, and the clock
            # runs in UTC, so a daylight-saving change counts as real time
            if value.tzinfo is None:
                value = value.replace(tzinfo=start.tzinfo)
            try:
                value = value.astimezone(timezone.utc)
            except OverflowError:  # within a day of the first or the last year
                return None
            start = start.astimezone(timezone.utc)
        elif value.tzinfo is not None:
            raise ValueError(
                "a timestamp has a time zone but logical_start_time has none; give "
                "logical_start_time a time zone, or a timezone setting"
            )
        # As records do: logical_start_time is simulation time 0, whatever the
        # initial time, so a row's timestamp is the timestamp its arrival gets
        return (value - start).total_seconds()
    if isinstance(value, str) and not _NUMBER.fullmatch(value.strip()):
        return None  # such as `1_0`, `nan` or `0x1`: not a CSV number
    if isinstance(value, bool):
        return None  # as every other place that takes seconds refuses it
    try:
        return initial_time + float(value) * UNITS[unit]
    except (TypeError, ValueError, OverflowError):
        return None


def plain_value(value: Any) -> Any:
    """A CSV field as a number when it reads as one; other values as they are.

    Args:
        value: The field's value.
    """
    if not isinstance(value, str) or not _NUMBER.fullmatch(value.strip()):
        return value
    for kind in (int, float):
        try:
            return kind(value)
        except ValueError:
            pass
    return value
