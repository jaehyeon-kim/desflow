"""Writes a blueprint from sample records or from a schema, with no event log."""

import json
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Dict, List, Mapping, Optional, Tuple, Union

from desflow.mining.blueprint import as_written, to_yaml
from desflow.mining.events import Activity, EventLog
from desflow.mining.fields import ABSENT, Field, Limits, Records, describe, typed
from desflow.mining.fields import Path as FieldPath
from desflow.mining.generators import RECORD_TIME, Row, Written, write_fields
from desflow.mining.layout import plain_name
from desflow.mining.payloads import check_copied
from desflow.mining.readers import file_rows
from desflow.mining.report import listed
from desflow.mining.schemas import (
    Kinds,
    is_avro_schema,
    is_json_schema,
    read_avro_schema,
    read_json_schema,
)
from desflow.mining.sources import Opened, opened

_RECORDS = (".csv", ".parquet", ".jsonl")
# A text of the file is copied when this many records have it
_SHARED = 2
_MOST_KINDS = 20
_FEW = 100


@dataclass(frozen=True)
class Sampled:
    """A blueprint that makes records like those of a file.

    Attributes:
        text: The blueprint as YAML.
        rows: Each field, and how it was found.
        notes: What was assumed.
    """

    text: str
    rows: Tuple[Row, ...]
    notes: Tuple[str, ...]


def write_payload(path: Union[str, Path], by: Optional[str] = None) -> Sampled:
    """
    Writes a blueprint whose tasks make records like those of a file.

    Args:
        path: Records in a `.json`, `.jsonl`, `.csv` or `.parquet` file, a JSON Schema
            in a `.json` file, or an Avro schema in an `.avsc` or `.json` file. Each can
            be in cloud storage. A `.yaml` file describes records of PostgreSQL, Iceberg
            or Kafka.
        by: The field that tells the kinds of record apart. Each kind gets a task.

    Returns:
        Sampled: The blueprint, and how each field was found.

    Raises:
        ValueError: If the file has another ending, cannot be read, or has no record.
        ImportError: If the extra that reads the file or the source is not installed.
    """
    with opened(path) as source:
        return _write_payload(source, by)


def _write_payload(source: Opened, by: Optional[str]) -> Sampled:
    path = source.path
    name = plain_name(path.name.partition(".")[0])
    if source.rows is not None:
        found = [row for _, row in source.rows]
        return _from_records(path, found, name, by, nulls=source.nulls)
    ending = path.suffix.lower()
    if ending not in (*_RECORDS, ".json", ".avsc"):
        raise ValueError(
            f"{path.name} is not a file that is read here: use records in .json, "
            ".jsonl, .csv or .parquet, a JSON Schema in .json, or an Avro schema in "
            ".avsc"
        )
    if ending in _RECORDS:
        rows = [row for _, row in file_rows(path)]
        return _from_records(path, rows, name, by, nulls=ending == ".jsonl")
    content = _json(path)
    schema = ending == ".avsc" or is_avro_schema(content) or is_json_schema(content)
    if not schema:
        rows = content if isinstance(content, list) else [content]
        return _from_records(path, rows, name, by, nulls=True)
    if by is not None:
        raise ValueError("--by names a field of records, and this file is a schema")
    if ending == ".avsc" and not is_avro_schema(content):
        raise ValueError(f"{path.name} does not hold the Avro schema of a record")
    try:
        if is_avro_schema(content):
            kinds = read_avro_schema(content)
        else:
            kinds = read_json_schema(content, name)
    except (AttributeError, KeyError, TypeError, OverflowError, ArithmeticError):
        raise ValueError(
            f"{path.name} is not a schema that can be read: one of its words has a value "
            "of the wrong type, such as a text in the place of a number"
        ) from None
    return _blueprint(path, kinds, dict.fromkeys(kinds.payloads, 1))


def _json(path: Path) -> Any:
    try:
        return json.loads(path.read_text(encoding="utf-8-sig"))
    except ValueError as exc:
        raise ValueError(f"{path} is not JSON: {exc}") from None


def _from_records(
    path: Path, rows: List[Any], name: str, by: Optional[str], *, nulls: bool
) -> Sampled:
    if not rows:
        raise ValueError(f"{path} has no records")
    if not all(isinstance(row, Mapping) for row in rows):
        raise ValueError(f"{path} must hold records, each a JSON object")
    # Each record is a case of its own
    log = typed(
        EventLog(
            tuple(
                Activity(str(number), name, float(number), data=row)
                for number, row in enumerate(rows)
            ),
            texts=path.suffix.lower() == ".csv",
            nulls=nulls,
        )
    )
    kinds: Dict[str, List[Mapping[str, Any]]] = {}
    for each in log.activities:
        kinds.setdefault(_kind_of(each.data, name, by), []).append(each.data)
    for kind, group in kinds.items():
        if by is not None and len({type(row[by]) for row in group}) > 1:
            raise ValueError(
                f"{by}, which --by names, has {kind} as a text and as another type"
            )
    if len(kinds) > _MOST_KINDS:
        raise ValueError(
            f"--by {by} gives {len(kinds)} kinds of record, and at most {_MOST_KINDS} "
            "get a task"
        )
    found = Kinds()
    for kind, group in kinds.items():
        written = _payload(group, kind, by)
        # The names of the kinds are asked for
        copied = {key: value for key, value in written.values.items() if key != by}
        check_copied(
            {kind: {"vars": written.vars, "payload": copied}}, log, log, _SHARED, keys=1
        )
        found.payloads[kind] = written
        found.rows += written.rows
        times = [each.name for each in written.rows if each.written == RECORD_TIME]
        if len(times) > 1:
            found.notes.append(
                f"{listed(times)} of {kind} are all the time of the record, so the time "
                "between them is not kept."
            )
        if len(group) < _FEW:
            found.notes.append(
                f"{kind} has {len(group)} records. With fewer than {_FEW}, no field "
                "is found to follow another."
            )
    return _blueprint(path, found, {kind: len(group) for kind, group in kinds.items()})


def _kind_of(row: Mapping[str, Any], name: str, by: Optional[str]) -> str:
    if by is None:
        return name
    value = row.get(by)
    if not isinstance(value, (str, int)):
        raise ValueError(f"a record has no text in {by}, which --by names")
    return str(value)


def _payload(rows: List[Mapping[str, Any]], kind: str, by: Optional[str]) -> Written:
    records = Records(
        [str(number) for number in range(len(rows))],
        limits=Limits(cases=_SHARED, keys=1),
    )
    fields: List[Field] = [
        describe((name,), [row.get(name, ABSENT) for row in rows], records)
        for name in dict.fromkeys(name for row in rows for name in row)
    ]
    decided: Dict[FieldPath, Tuple[Any, str]] = {}
    if by is not None:
        decided[(by,)] = (rows[0][by], "the kind of record")
    return write_fields(fields, decided=decided, place=kind)


def _blueprint(path: Path, kinds: Kinds, counts: Mapping[str, int]) -> Sampled:
    tasks: Dict[str, Any] = {}
    weights: Dict[str, int] = {}
    for kind, made in kinds.payloads.items():
        task = _free(plain_name(kind), tasks)
        written = made if isinstance(made, Written) else Written(values=made)
        payload = written.values
        # A field of the records can be called `gen`. A schema gives a finished payload
        if isinstance(made, Written) and "gen" in payload:
            payload = {"gen": "object", "fields": payload}
        tasks[task] = {
            **({"vars": written.vars} if written.vars else {}),
            "payload": payload,
        }
        weights[task] = counts[kind]
    first = next(iter(tasks))
    if len(tasks) > 1:
        first = _free("choose", tasks)
        tasks = {first: {"payload": None, "next": {"weights": weights}}, **tasks}
    text = to_yaml(
        as_written(
            {
                "simulation": {"sim_id": "Payload", "factor": 0, "random_seed": 42},
                "arrivals": {
                    "records": {"dist": "exponential", "mean": 1, "spawn": first}
                },
                "tasks": tasks,
                "run": {"until": "1 hour"},
            }
        ),
        [
            f"Written by desflow payload from {path.name}.",
            "A record comes about once a second. Change the arrival to what you need.",
        ],
    )
    return Sampled(text, tuple(kinds.rows), tuple(kinds.notes))


def _free(name: str, taken: Mapping[str, Any]) -> str:
    found, number = name, 1
    while found in taken:
        number += 1
        found = f"{name}_{number}"
    return found
