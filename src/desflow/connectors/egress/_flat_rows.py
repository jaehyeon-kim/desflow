"""The rows of a batch for a file or an Iceberg table, built a column or a batch at a time.

`group_rows` and `rows_table` of `base.py` decide everything again for each record. The
records of a batch have only a few sets of keys, so `flat_groups` decides once for each set.
It takes the batches it can write exactly as those functions do, and leaves the others,
such as those of a sink with a router, to them.
"""

from itertools import chain
from operator import itemgetter
from typing import Any, Dict, List, Optional

from desflow.connectors.egress.base import drop_reserved_keys, is_reserved


class FlatRows:
    """The rows of one destination: each event's record with its `value` merged in."""

    def __init__(
        self,
        records: List[dict],
        values: List[dict],
        dropped: set,
        envelope: bool,
        shapes: Optional[Dict[tuple, None]] = None,
        outer: Optional[Dict[tuple, None]] = None,
    ):
        """
        Holds the records of one destination. No record is changed.

        Args:
            records: The published records, each a dict.
            values: The `value` of each record, a dict with no key named `value`.
            dropped: The reserved keys to leave out of the rows. No record has one
                outside its `value`.
            envelope: False makes a row of the `value` alone.
            shapes: The distinct sets of keys of the values, in the order they first
                appear, when they are known.
            outer: The same of the records.
        """
        self._size = len(records)
        self._records = records
        self._values = values
        self._dropped = dropped
        self._envelope = envelope
        self._shapes = shapes
        self._outer = outer
        self._columns: Optional[Dict[str, list]] = None
        self._table: Any = None

    def __len__(self) -> int:
        return self._size

    def rows(self) -> List[dict]:
        """Returns a new dict for each row, with the keys in the order of
        `flatten_record`. After `keep_columns` a row holds every column."""
        if self._columns is not None and not self._records:
            names = tuple(self._columns)
            if not names:
                return [{} for _ in range(self._size)]
            return [dict(zip(names, row)) for row in zip(*self._columns.values())]
        if self._envelope:
            rows = [{**r, **v} for r, v in zip(self._records, self._values)]
            for row in rows:
                del row["value"]
        else:
            rows = [v.copy() for v in self._values]
        for key in self._dropped:
            for row in rows:
                row.pop(key, None)
        return rows

    def keep_columns(self) -> None:
        """Builds the columns and lets go of the records, so that rows which wait to be
        written take less memory."""
        self.columns()
        self._records, self._values = [], []

    @classmethod
    def joined(cls, parts: List["FlatRows"]) -> "FlatRows":
        """Returns the rows of several batches of one destination, in their order.

        Args:
            parts: The rows of each batch.
        """
        whole = cls([], [], set(), False)
        whole._size = sum(len(part) for part in parts)
        columns: Dict[str, list] = {}
        before = 0
        for part in parts:
            given = part.columns()
            for name in given:
                if name not in columns:
                    columns[name] = [None] * before
            for name, values in columns.items():
                values.extend(given.get(name) or [None] * len(part))
            before += len(part)
        whole._columns = columns
        return whole

    def columns(self) -> Dict[str, list]:
        """Returns the values of each column, in the order the columns first appear. A
        row without a column holds None."""
        if self._columns is None:
            shapes = self._shapes or dict.fromkeys(map(tuple, self._values))
            outer: Dict[tuple, None] = {}
            if self._envelope:
                outer = self._outer or dict.fromkeys(map(tuple, self._records))
            if len(outer) > 1:
                pairs = zip(map(tuple, self._records), map(tuple, self._values))
                order = [(*first, *second) for first, second in dict.fromkeys(pairs)]
            else:
                order = [*outer, *shapes]
            names = dict.fromkeys(key for shape in order for key in shape)
            self._columns = {
                name: self._column(name, list(outer), list(shapes))
                for name in names
                if name not in self._dropped and not (outer and name == "value")
            }
        return self._columns

    def _column(self, name: str, outer: List[tuple], shapes: List[tuple]) -> list:
        """Returns one column. A field of the `value` replaces a field of the record.

        Args:
            name: The column.
            outer: The distinct sets of keys of the records, or none without the envelope.
            shapes: The distinct sets of keys of the values.
        """
        inside = [name in shape for shape in shapes]
        if all(inside):
            return list(map(itemgetter(name), self._values))
        outside = [name in shape for shape in outer]
        if not any(outside):
            return [value.get(name) for value in self._values]
        if any(inside):
            return [
                value[name] if name in value else record.get(name)
                for record, value in zip(self._records, self._values)
            ]
        if all(outside):
            return list(map(itemgetter(name), self._records))
        return [record.get(name) for record in self._records]

    def table(self, pa: Any) -> Any:
        """Returns the `pyarrow.Table` that `rows_table` builds from the same rows.

        Args:
            pa: The `pyarrow` module.
        """
        if self._table is None:
            columns = self.columns()
            if "usage_since" in columns and "status" in columns:
                # `as_doubles` reads this field of a preempted row as a double
                kinds = columns.get("stream_type") or [None] * self._size
                since = [
                    float(item)
                    if status == "preempted"
                    and kind != "telemetry"
                    and isinstance(item, int)
                    and not isinstance(item, bool)
                    else item
                    for item, status, kind in zip(
                        columns["usage_since"], columns["status"], kinds
                    )
                ]
                columns = {**columns, "usage_since": since}
            self._table = pa.Table.from_pydict(columns)
        return self._table


def flat_groups(
    batch: list, sink: Any, default_target: Any, route_key: str
) -> Optional[Dict[str, FlatRows]]:
    """
    Groups a batch by destination, as `drop_reserved_keys` and `group_rows` do for a sink
    with no router.

    Args:
        batch: The published records.
        sink: The sink, whose `envelope` is read, and which remembers the reserved keys
            it has warned about.
        default_target: The destination of a record that names none, or None.
        route_key: The reserved key of a `value` that names the destination.

    Returns:
        Optional[Dict[str, FlatRows]]: The rows of each destination, in the order the
            destinations first appear. None means that the batch holds something for
            `group_rows` to decide, such as a record that is not a dict, a value that is
            not a mapping, or an event with no destination.
    """
    try:
        return _flat_groups(batch, sink, default_target, route_key)
    except (KeyError, TypeError):
        # A record without a `value` or a `stream_type`, or a route that is no text
        return None


def _flat_groups(
    batch: list, sink: Any, default_target: Any, route_key: str
) -> Optional[Dict[str, FlatRows]]:
    """Does the work of `flat_groups`, and raises for a record that lacks a field."""
    if set(map(type, batch)) != {dict}:
        return None
    kinds = set(map(itemgetter("stream_type"), batch))
    if "telemetry" in kinds:
        # A reading that is a mapping can hold a reserved key to warn about
        if any(
            r["stream_type"] == "telemetry" and isinstance(r["value"], dict)
            for r in batch
        ):
            return None
        batch = [r for r in batch if r["stream_type"] != "telemetry"]
        if not batch:
            return {}
    if "label" in kinds and not sink.envelope:
        return None  # a label record keeps its envelope

    values = list(map(itemgetter("value"), batch))
    if set(map(type, values)) != {dict}:
        return None
    shapes = dict.fromkeys(map(tuple, values))
    keys = dict.fromkeys(chain.from_iterable(shapes))
    if "value" in keys or any(type(key) is not str for key in keys):
        return None
    dropped = {key for key in keys if is_reserved(key)}
    outer = None
    if dropped:
        outer = dict.fromkeys(map(tuple, batch))
        if any(not dropped.isdisjoint(shape) for shape in outer):
            return None
        warned = sink.__dict__.get("_reserved_warned", ())
        if any(key != route_key and key not in warned for key in dropped):
            # One record of each set of keys is enough for the warnings
            firsts: Dict[tuple, dict] = {}
            for record in batch:
                firsts.setdefault(tuple(record["value"]), record)
            drop_reserved_keys(list(firsts.values()), sink, keep=(route_key,))

    whole = FlatRows(batch, values, dropped, sink.envelope, shapes, outer)
    if route_key not in dropped:
        return {str(default_target): whole} if default_target else None

    routes = [value.get(route_key) for value in values]
    targets: Dict[Any, str] = {}
    for route in dict.fromkeys(routes):
        target = route or default_target
        if not target or not (route is None or type(route) is str):
            return None
        targets[route] = str(target)
    if len(targets) == 1:
        return dict.fromkeys(targets.values(), whole)
    split: Dict[str, List[dict]] = {}
    for record, route in zip(batch, routes):
        split.setdefault(targets[route], []).append(record)
    return {
        target: FlatRows(
            records, list(map(itemgetter("value"), records)), dropped, sink.envelope
        )
        for target, records in split.items()
    }
