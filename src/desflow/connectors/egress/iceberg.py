import asyncio
import importlib
import logging
import queue
import threading
import uuid
from collections import Counter
from collections.abc import Mapping
from functools import partial
from typing import Any, Callable, Dict, List, Optional, Tuple, Union

from desflow.connectors._threads import run_in_daemon_thread
from desflow.connectors.egress._ahead import WriteAhead
from desflow.connectors.egress._flat_rows import FlatRows, flat_groups
from desflow.connectors.egress.storage import is_temporary_store_error
from desflow.connectors.egress.base import (
    BaseEgress,
    drop_reserved_keys,
    fitting,
    group_rows,
    keep_keyed,
    load_arrow,
    require_packages,
    warn_skipped,
    write_error,
    parse_iso_columns,
    parse_iso_time,
    rows_table,
)

logger = logging.getLogger(__name__)


_Groups = Dict[str, Union[FlatRows, List[dict]]]

TABLE_POLICIES = ("create", "drop_and_create", "manual")

# A lock for each catalog address. A SQL catalog creates its own tables when it is built,
# and two sinks that build a new one at once would both create them
_CATALOG_LOCKS: Dict[str, threading.Lock] = {}
# How many seconds a sink waits for another one that builds the same catalog
_CATALOG_WAIT = 30.0

# PyIceberg's catalog types whose module, under `pyiceberg.catalog`, has another
# name; every other type's module is named after the type
_CATALOG_MODULES = {"in-memory": "memory", "bigquery": "bigquery_metastore"}

# Iceberg's primitive type names, as accepted in a `schemas` mapping, and the
# PyArrow type each one is created with.
_TYPE_NAMES = {
    "string": ("string", ()),
    "int": ("int32", ()),
    "long": ("int64", ()),
    "float": ("float32", ()),
    "double": ("float64", ()),
    "boolean": ("bool_", ()),
    "timestamp": ("timestamp", ("us",)),
    "timestamptz": ("timestamp", ("us", "UTC")),
    "date": ("date32", ()),
    "binary": ("binary", ()),
}


def _arrow_schema(identifier: str, schema: Any) -> Any:
    """
    Returns a PyArrow schema for a `schemas` entry.

    Args:
        identifier (str): The table the entry is for, named in errors.
        schema (Any): A PyArrow schema, which is returned as it is, or a mapping of
            column name to an Iceberg type name such as `string` or `timestamp`.

    Returns:
        Any: The PyArrow schema.

    Raises:
        ValueError: If a type name is not one of the supported names.
    """
    if not isinstance(schema, Mapping):
        return schema
    import pyarrow as pa

    fields = []
    for column, type_name in schema.items():
        spec = _TYPE_NAMES.get(str(type_name).lower())
        if spec is None:
            raise ValueError(
                f"Column '{column}' of {identifier} has the type '{type_name}'; "
                f"the supported types are {', '.join(_TYPE_NAMES)}"
            )
        factory, args = spec
        fields.append((column, getattr(pa, factory)(*args)))
    return pa.schema(fields)


def _catalog_property(value: Any) -> Any:
    """Renders a YAML scalar as the string PyIceberg reads catalog properties as."""
    if isinstance(value, bool):
        return "true" if value else "false"
    if value is None or isinstance(value, (str, Mapping)):
        return value
    return str(value)


def _time_columns(schema: Any, pa: Any) -> Dict[str, str]:
    """
    Names the timestamp and date columns of an Arrow schema.

    Args:
        schema (Any): The table's PyArrow schema.
        pa (Any): Injected reference to the `pyarrow` module.

    Returns:
        Dict[str, str]: Column name to `timestamp`, `timestamptz` or `date`.
    """
    columns: Dict[str, str] = {}
    for field in schema:
        if pa.types.is_timestamp(field.type):
            columns[field.name] = "timestamptz" if field.type.tz else "timestamp"
        elif pa.types.is_date(field.type):
            columns[field.name] = "date"
    return columns


def _truncates(value: Any, kind: Any, pa: Any) -> bool:
    """
    Tells whether converting `value` to the Arrow type `kind` would drop a fraction.

    `pa.Table.from_pylist` with a schema turns 15.5 into 15 for an integer column
    and raises nothing. It looks inside a struct and a list for the same case.

    Args:
        value (Any): A Python value of a row.
        kind (Any): The `pyarrow.DataType` of its column.
        pa (Any): Injected reference to the `pyarrow` module.

    Returns:
        bool: True when `value` is a float with a fraction, or not finite, for an
            integer type.
    """
    if isinstance(value, float) and pa.types.is_integer(kind):
        return not value.is_integer()
    if isinstance(value, dict) and pa.types.is_struct(kind):
        return any(
            _truncates(item, kind.field(name).type, pa)
            for name, item in value.items()
            if kind.get_field_index(name) >= 0
        )
    if isinstance(value, list) and (
        pa.types.is_list(kind) or pa.types.is_large_list(kind)
    ):
        return any(_truncates(item, kind.value_type, pa) for item in value)
    return False


def _inferred_fields(records: Union[FlatRows, List[dict]], known: Any, pa: Any) -> list:
    """
    Returns the columns of `records`, as inferred, that a table can be created with.

    A column that is null in every row is left out, because Iceberg has no null
    type. A column that `known` has is left out.

    Args:
        records (Union[FlatRows, List[dict]]): The rows of one table.
        known (Any): The names of the columns the table already has, or an empty list.
        pa (Any): Injected reference to the `pyarrow` module.

    Returns:
        list: The `pyarrow.Field` of each column to add.
    """
    if isinstance(records, FlatRows):
        table = records.table(pa)
    else:
        table = rows_table(records, pa)
    return [
        field
        for field in table.schema
        if field.name not in known and not pa.types.is_null(field.type)
    ]


def _rows_to_table(records: list, schema: Any, pa: Any) -> Any:
    """
    Builds the Arrow table of a table's rows in the table's schema.

    Args:
        records (list): The rows of one table.
        schema (Any): The table's PyArrow schema.
        pa (Any): Injected reference to the `pyarrow` module.

    Returns:
        Any: The `pyarrow.Table`.

    Raises:
        ValueError: A float with a fraction would go into an integer column. The
            caller logs it as a batch that could not be written, so no value is
            truncated.
    """
    for field in schema:
        if not _can_truncate(field.type, pa):
            continue
        for number, record in enumerate(records, start=1):
            if _truncates(record.get(field.name), field.type, pa):
                raise ValueError(
                    f"row {number} holds {record[field.name]!r} for the "
                    f"{field.type} column '{field.name}', which would lose "
                    f"its fraction. Iceberg cannot change the type of a column that "
                    f"exists. Name the column double in schemas before the table is "
                    f"created (for a list or struct column, in a PyArrow schema), or "
                    f"create the table again: run once with table_policy: "
                    f"drop_and_create, then set it back to create"
                )
    return pa.Table.from_pylist(records, schema=schema)


def _can_truncate(kind: Any, pa: Any) -> bool:
    """Tells whether `_truncates` can be True for a value of the Arrow type `kind`."""
    types = pa.types
    return (
        types.is_integer(kind)
        or types.is_struct(kind)
        or types.is_list(kind)
        or types.is_large_list(kind)
    )


def _flat_to_table(flat: FlatRows, schema: Any, inferred: bool, pa: Any) -> Any:
    """
    Builds the Arrow table of `_rows_to_table` a column at a time.

    Args:
        flat (FlatRows): The rows of one table.
        schema (Any): The table's PyArrow schema.
        inferred (bool): Whether the types of the columns were inferred for this batch,
            so that a column which has its type already is not converted again.
        pa (Any): Injected reference to the `pyarrow` module.

    Returns:
        Any: The `pyarrow.Table`, or None when a value does not fit its column, for
            `_rows_to_table` to raise the error that names it.
    """
    try:
        return _columns_to_table(flat, schema, inferred, pa)
    except (pa.ArrowException, ValueError, TypeError, OverflowError):
        return None


def _columns_to_table(flat: FlatRows, schema: Any, inferred: bool, pa: Any) -> Any:
    """Does the work of `_flat_to_table`, and raises for a value that does not fit."""
    columns = flat.columns()
    built = flat.table(pa) if inferred else None
    times = _time_columns(schema, pa)
    arrays = []
    for field in schema:
        values, kind = columns.get(field.name), field.type
        if values is None:
            arrays.append(pa.nulls(len(flat), type=kind))
            continue
        if built is not None:
            array = built.column(field.name)
            if array.type == kind:
                arrays.append(array)
                continue
            if pa.types.is_string(array.type) and pa.types.is_large_string(kind):
                arrays.append(array.cast(kind))
                continue
        if field.name in times:
            values = [parse_iso_time(value, times[field.name]) for value in values]
        elif _can_truncate(kind, pa):
            # A whole number, a text and a null lose nothing
            types = set(map(type, values))
            if any(issubclass(each, (float, dict, list)) for each in types) and any(
                _truncates(value, kind, pa) for value in values
            ):
                return None
        arrays.append(pa.array(values, type=kind))
    return pa.Table.from_arrays(arrays, schema=schema)


def _is_bad_response(error: Exception) -> bool:
    """Whether an error from `load_catalog` is a catalog's answer that cannot be
    read, which a later try may get right, and not a setting that PyIceberg refuses.

    Args:
        error: The error `load_catalog` raised.

    Returns:
        bool: True for text that is not JSON, JSON that does not fit the
            configuration a REST catalog sends, or, from a PyIceberg that unpacks
            the answer with `**`, a list or `null` where the answer must be an
            object.
    """
    from pydantic import ValidationError

    # `requests` and `simplejson` have a decoding error of their own, named the same
    return (
        isinstance(error, ValidationError)
        or any(kind.__name__ == "JSONDecodeError" for kind in type(error).__mro__)
        or (
            # "argument after ** must be a mapping" to Python 3.14, "Value after **
            # must be a mapping" from Python 3.15
            isinstance(error, TypeError) and "after ** must be a mapping" in str(error)
        )
    )


def _is_temporary(error: Exception) -> bool:
    """Whether a wait can fix a write: the catalog or the store was away or busy, or
    another writer changed the table at the same time.

    Args:
        error: The error of the write.
    """
    import requests  # type: ignore[import-untyped]
    from pyiceberg import exceptions

    return (
        isinstance(
            error,
            (
                requests.ConnectionError,
                requests.Timeout,
                exceptions.ServiceUnavailableError,
                exceptions.ServerError,
                exceptions.TooManyRequestsError,
                exceptions.CommitFailedException,
                exceptions.CommitStateUnknownException,
            ),
        )
        # SQLAlchemy's, from a catalog in a database
        or any(kind.__name__ == "OperationalError" for kind in type(error).__mro__)
        or is_temporary_store_error(error)
    )


# The snapshot property that names the batch of an append
_MARK = "desflow.batch"


def _is_committed(table: Any, mark: str) -> bool:
    """Whether a snapshot of the table holds the batch that `mark` names, the newest
    first."""
    for snapshot in reversed(table.snapshots()):
        summary = snapshot.summary
        if summary is not None and summary.additional_properties.get(_MARK) == mark:
            return True
    return False


class IcebergStorageEgress(BaseEgress):
    """
    Writes the events of a run to Apache Iceberg tables.

    `ParquetStorageEgress` writes files and leaves registration to the caller. This
    connector appends straight into an Iceberg table instead, so one run can feed a
    stream sink and a queryable table in the same pass. Each flush of a provider's
    buffer becomes one Iceberg commit, and flushes that wait for an earlier commit are
    joined into one of up to 100,000 records. That is why the buffer size matters:
    every commit writes a manifest, a manifest list and a new `metadata.json`, and
    query planning degrades as the snapshot count grows. Give this provider a large
    `batch_size` on `add_egress` so the run produces a handful of snapshots rather
    than hundreds.

    Without a `table_router`, events are written to `default_table` as flat rows:
    each event's `value` mapping becomes columns, and telemetry is left out. With a
    router, records are written as the router leaves them.

    By default every record is appended. Name a table's key columns in
    `upsert_keys` to write it with PyIceberg's `upsert` instead: a record whose key
    exists updates that row, and a new key is inserted, so rerunning a seeded
    simulation over the same window does not duplicate rows. An upsert reads the
    matching rows before writing, so it is slower than an append, and it never
    deletes rows. It replaces the whole row, so every record must carry every column: a
    missing column is written as null. Within one flush, the last record for a key wins. An upsert
    flush is still one commit, but it can add up to three snapshots: an overwrite
    and two appends.

    An event whose `value` holds `__table__`, a `namespace.table` identifier, is written
    to that table, and the key is removed from the row. This replaces a
    `table_router` for the common case. A `table_router` wins over `__table__`, and a
    record with no `__table__` goes to `default_table`. An entry with `upsert_keys` is
    keyed. It skips a record that has no destination, and a record with a null or
    missing key column of its table, and it logs one warning at the end of each flush
    with the counts skipped. Before 1.0.0 such a record stopped the batch with an
    error.

    The catalog is supplied by the caller, either as a built `Catalog` or as a
    mapping of PyIceberg catalog properties that is passed to `load_catalog`. The
    supported catalogs, which the `iceberg` extra installs, each with the test that
    writes through it, are:

    - Iceberg REST, in the integration tests against the odctl `catalog` profile;
    - SQL on SQLite, in the unit tests;
    - SQL on PostgreSQL, in the integration tests against the odctl `postgres`
      profile;
    - Glue, in the integration tests against Floci, an AWS emulator.

    A table without a schema in `schemas` is created with the columns of every row of
    its first batch, and a column a later batch adds is added to the table, as the
    Parquet writer widens its schema, except on a table with `upsert_keys`. Inference reads a whole number as a long, so a
    later fraction in that column is refused, and an ISO timestamp as a string. The
    fields that `as_doubles` reads as doubles, such as a telemetry `value`, are the
    exception. A table whose column takes fractions, or whose consumer expects a real
    timestamp, needs an explicit schema. A table with `upsert_keys` cannot gain a
    column, because PyIceberg's `upsert` compares the batch with the matching rows of
    the old data files, which lack it. When the table is not named in `schemas`, a
    batch that brings a column the table lacks is refused. A table named in `schemas`
    writes only the columns listed there and leaves any other field out, so name every
    column of an upsert table in `schemas`. An
    ISO string bound for a timestamp or date column of the table is converted to a
    `datetime` or `date` before the write, because PyArrow rejects the string itself.

    Attributes:
        catalog (Any): An instantiated pyiceberg `Catalog`, or None until it is built
            from `catalog_properties`.
        catalog_properties (Optional[Dict[str, Any]]): The PyIceberg catalog
            properties given instead of a `Catalog`, or None.
        default_table (Optional[str]): Fallback `namespace.table` when no router is given.
        table_router (Optional[Callable]): Logic returning `namespace.table`, or None to
            drop the record.
        schemas (Dict[str, Any]): PyArrow schema per table identifier. Seeded with any
            explicit schemas, then filled in from the tables that get created.
        locations (Dict[str, str]): Explicit storage location per table identifier.
        upsert_keys (Dict[str, list]): Key columns per table identifier, for the
            tables written with `upsert` rather than `append`.

    Examples:
        Splitting events and telemetry into two tables on a REST catalog:

        ```python
        import pyarrow as pa
        from pyiceberg.catalog.rest import RestCatalog

        catalog = RestCatalog(
            "odctl", uri="http://127.0.0.1:8181", warehouse="s3://warehouse/"
        )

        def table_router(data: dict) -> str | None:
            if data.get("path_id") == "system.simulation.lag_seconds":
                return None  # drop
            if data.get("stream_type") == "telemetry":
                return "simulation.telemetry"
            return "simulation.events"

        egress = IcebergStorageEgress(
            catalog=catalog,
            table_router=table_router,
            schemas={
                "simulation.events": pa.schema(
                    [
                        ("stream_type", pa.string()),
                        ("sim_ts", pa.float64()),
                        ("timestamp", pa.timestamp("us")),
                        ("key", pa.string()),
                    ]
                )
            },
        )

        app.add_egress(egress, batch_size=200_000)
        ```
    """

    def __init__(
        self,
        catalog: Any,
        default_table: Optional[str] = None,
        table_router: Optional[Callable[[dict], Optional[str]]] = None,
        schemas: Optional[Dict[str, Any]] = None,
        locations: Optional[Dict[str, str]] = None,
        upsert_keys: Optional[Dict[str, Union[str, list]]] = None,
        table_policy: str = "create",
    ):
        """
        Initializes the IcebergStorageEgress with a catalog and routing settings.

        Args:
            catalog: An instantiated pyiceberg `Catalog`, already configured with its
                URI, warehouse and credentials. A mapping of PyIceberg catalog
                properties (`uri`, `warehouse`, `s3.endpoint` and so on) is also
                accepted: the catalog is then built with PyIceberg's `load_catalog`
                on the first write, with an optional `name` key as the catalog name.
            default_table: The target `namespace.table` used when no router is given.
                Only events are written there, with their `value` mapping unpacked
                into columns.
            table_router: A function taking a dict payload and returning a
                `namespace.table` identifier, or None to drop the record.
            schemas: Optional PyArrow schema per table identifier. A table named here
                is created with that schema and every batch is cast to it, instead of
                the schema being inferred from the first batch. A schema can also be
                a mapping of column name to an Iceberg type name: string, int, long,
                float, double, boolean, timestamp, timestamptz, date or binary.
            locations: Optional storage location per table identifier. Pin this when a
                consumer reads the table by path, because a catalog with
                `unique-table-location` set otherwise appends a random suffix.
            upsert_keys: Optional key columns per table identifier, a list or one column name. A table named
                here is written with `upsert` on those columns; any other table is
                appended to. An entry with `upsert_keys` is keyed: it skips a record
                that has no destination (no `__table__`, no router and no
                `default_table`), and a record with a null or missing key column of its
                table, and warns once at the end of each flush with the counts.
            table_policy: What the sink does about a table at its first write.
                `create`, the default, creates the namespace and the table when they
                do not exist. `drop_and_create` drops the table if it exists and
                creates it again, once per run. `manual` creates nothing and fails
                the write if the table does not exist.

        Raises:
            ValueError: If `table_policy` is not one of its three words, or if none
                of `default_table`, `table_router`, `schemas`, `locations` and
                `upsert_keys` is given, since the connector would then have nowhere
                to write.
            ImportError: If pyiceberg or pyarrow is not installed (the `iceberg`
                extra), or if `upsert_keys` is given and the installed pyiceberg is
                older than 0.9.0, which added `Table.upsert`.
        """
        require_packages("IcebergStorageEgress", "iceberg", "pyiceberg", "pyarrow")
        if table_policy not in TABLE_POLICIES:
            raise ValueError(
                f"table_policy '{table_policy}' is not one of {', '.join(TABLE_POLICIES)}"
            )
        # An entry that names its tables routes by `__table__` alone
        names_tables = bool(schemas or locations or upsert_keys)
        if default_table is None and table_router is None and not names_tables:
            raise ValueError(
                "IcebergStorageEgress needs default_table or table_router, or "
                "tables named in schemas, locations or upsert_keys to route "
                "__table__ to; without one it has no table to write to"
            )
        self.table_policy = table_policy
        # A mapping of properties is loaded on the first write rather than here,
        # because a REST catalog contacts its server as soon as it is built.
        self.catalog_properties: Optional[Dict[str, Any]] = None
        self.catalog = catalog
        if isinstance(catalog, Mapping):
            self.catalog_properties = dict(catalog)
            self.catalog = None
        self.default_table = default_table
        self.table_router = table_router
        self.schemas: Dict[str, Any] = {
            identifier: _arrow_schema(identifier, schema)
            for identifier, schema in (schemas or {}).items()
        }
        # A table whose schema the caller gave keeps it; an inferred one gains the
        # columns later batches add
        self._pinned = set(self.schemas)
        self._declared_schemas = dict(self.schemas)
        self.locations: Dict[str, str] = dict(locations or {})
        self.upsert_keys: Dict[str, list] = {
            identifier: [keys] if isinstance(keys, str) else list(keys)
            for identifier, keys in (upsert_keys or {}).items()
        }
        if self.upsert_keys:
            from pyiceberg.table import Table

            # Table.upsert arrived in pyiceberg 0.9.0; the package floor is lower
            # because appending works on older releases.
            if not hasattr(Table, "upsert"):
                raise ImportError(
                    "upsert_keys needs pyiceberg 0.9.0 or later: "
                    'pip install "pyiceberg>=0.9.0"'
                )
        # Loaded tables, kept so a batch costs one append rather than a catalog
        # round trip as well. pyiceberg retries the commit if the handle is stale,
        # so another writer changing the table does not lose this one's records.
        # `run` empties it at the start of each run.
        self._tables: Dict[str, Any] = {}

    def _start_run(self) -> None:
        """Forgets what the last run learned: the loaded tables, the schemas read back
        from them, and a catalog built from `catalog_properties`. The table policy then
        applies to the first write of every run, as `drop_and_create` says."""
        self._tables = {}
        self.schemas = dict(self._declared_schemas)
        if self.catalog_properties is not None:
            self.catalog = None

    def _load_libraries(self) -> None:
        """Imports `pyarrow` and what it loads on its first table, and
        `pyiceberg.io.pyarrow`, which the first write imports. When the catalog is
        built from `catalog_properties`, it also imports `pyiceberg.catalog` and the
        module of the catalog's type, such as `pyiceberg.catalog.sql`."""
        load_arrow("pyiceberg.io.pyarrow")
        if self.catalog is None:
            try:
                from pyiceberg.catalog import CatalogType, infer_catalog_type

                name, properties = self._catalog_arguments()
                name = name or "default"
                given = properties.get("type")
                if given:
                    catalog_type = str(given).lower()
                else:
                    inferred = infer_catalog_type(name, properties)
                    catalog_type = inferred.value if inferred else ""
                if catalog_type in {kind.value for kind in CatalogType}:
                    module = _CATALOG_MODULES.get(catalog_type, catalog_type)
                    importlib.import_module(f"pyiceberg.catalog.{module}")
            except (ImportError, ValueError):
                # `run` builds the catalog and reports what is missing or wrong
                return

    async def run(self, egress_queue: queue.Queue) -> None:
        """
        The main execution loop that consumes the egress queue and commits to Iceberg.

        This loop continuously polls the internal `egress_queue` for data batches.
        When a batch is received, it offloads the synchronous PyArrow conversion and
        the Iceberg commit to a background thread, so the asyncio loop is not blocked
        while the catalog is written.

        Args:
            egress_queue: A thread-safe queue containing batches of dictionaries
                generated by the environment's EgressMixIn.

        Raises:
            ImportError: If the 'pyarrow' package is not installed.
            ValueError: If PyIceberg refuses a catalog setting, such as an unknown
                catalog `type`. No wait fixes it, so the task ends at once.

        Note:
            The loop ends with an `asyncio.CancelledError`. Teardown waits for the
            commit under way before it cancels the loop, unless the commit takes
            longer than the stall limit.
        """
        try:
            import pyarrow as pa
        except ImportError:
            raise ImportError(
                "pyarrow is required to build the batches. pip install desflow[iceberg]"
            )

        self._start_run()
        ahead = WriteAhead(
            self,
            egress_queue,
            self._prepare_batch,
            lambda prepared: self._write_prepared(prepared, pa),
            "Iceberg Writer",
            "Committed",
            logger,
            in_thread=run_in_daemon_thread,
            joins=self._joins,
            join=self._join,
        )

        try:
            # A setting that PyIceberg refuses, such as an unknown catalog type, is
            # raised here at once. A catalog that cannot be reached yet is built
            # again at the first write. Both calls run in a daemon thread: PyIceberg's
            # REST client sets no time limit, and a catalog that never answers must not
            # keep the process from ending.
            await run_in_daemon_thread(self._check_catalog)
            await ahead.run()
        except asyncio.CancelledError:
            # This triggers during env.teardown()
            logger.info(
                f"IcebergStorageEgress shut down requested. "
                f"Successfully committed {ahead.written} total snapshots."
            )

    def _check_catalog(self) -> None:
        """
        Builds the catalog at the start of the run, so a refused setting ends the task.

        A `ValueError`, a `TypeError` or an `ImportError` from `load_catalog` comes
        from a setting, such as an unknown `type` or a missing extra, which no wait
        fixes. Any other error, such as a catalog that does not answer yet, or an
        answer that is not JSON or not the configuration a REST catalog sends, is
        logged, and the first write builds the catalog again.

        Raises:
            ValueError: If PyIceberg refuses a catalog setting.
            TypeError: If PyIceberg refuses a catalog keyword.
            ImportError: If the catalog's package is not installed.
        """
        try:
            self._load_catalog()
        except (ValueError, TypeError, ImportError) as error:
            if not _is_bad_response(error):
                raise
            logger.error(f"Iceberg Writer: could not build the catalog yet: {error}")
        except Exception as error:
            logger.error(f"Iceberg Writer: could not build the catalog yet: {error}")

    def _write_batch(self, batch: list, pa: Any) -> int:
        """
        Groups a batch by target table and writes each group in one commit.

        One write per table per batch keeps the commit count at or below the flush
        count. Splitting a batch into several writes would multiply the
        metadata a reader has to walk through. A table in `upsert_keys` is upserted,
        after keeping only the last record per key, because PyIceberg rejects a
        batch with duplicate keys.

        Args:
            batch (list): A list of dictionaries or Pydantic models to be written.
            pa (Any): Injected reference to the `pyarrow` module.

        Returns:
            int: The commits made, one per table written.

        A record at fault is skipped alone, with a warning: one routed to a table
        with no namespace, or one with a null or missing upsert key. The other tables
        and records are written.
        """
        return self._write_prepared(self._prepare_batch(batch), pa)

    def _joins(self, prepared: Tuple[_Groups, Counter]) -> bool:
        """Whether a batch may share a commit with the batches beside it: its tables are
        loaded, and it brings no new column. The type of a new column comes from the
        first batch that has it, so that batch is written alone."""
        groups, _ = prepared
        for identifier, records in groups.items():
            if identifier not in self._tables or identifier not in self.schemas:
                return False
            if identifier in self._pinned:
                continue
            known = set(self.schemas[identifier].names)
            if isinstance(records, FlatRows):
                for name, values in records.columns().items():
                    if name not in known and any(v is not None for v in values):
                        return False
            elif any(
                name not in known and value is not None
                for row in records
                for name, value in row.items()
            ):
                return False
        return True

    @staticmethod
    def _join(batches: List[Tuple[_Groups, Counter]]) -> Tuple[_Groups, Counter]:
        """Makes one prepared batch of several, with the rows of each table in order."""
        parts: Dict[str, list] = {}
        skipped: Counter = Counter()
        for groups, left_out in batches:
            skipped.update(left_out)
            for identifier, records in groups.items():
                parts.setdefault(identifier, []).append(records)
        joined: _Groups = {}
        for identifier, given in parts.items():
            if all(isinstance(records, FlatRows) for records in given):
                joined[identifier] = FlatRows.joined(given)
                continue
            rows: List[dict] = []
            for records in given:
                rows += records.rows() if isinstance(records, FlatRows) else records
            joined[identifier] = rows
        return joined, skipped

    def _write_prepared(self, prepared: Tuple[_Groups, Counter], pa: Any) -> int:
        """
        Writes each table's rows in one commit.

        Args:
            prepared (Tuple[_Groups, Counter]): What `_prepare_batch` returned.
            pa (Any): Injected reference to the `pyarrow` module.

        Returns:
            int: The commits made, one per table written.
        """
        groups, skipped = prepared
        written = 0
        try:
            for identifier, records in groups.items():
                if "." not in identifier:
                    # Only the records of this table are at fault
                    skipped["no_namespace"] += len(records)
                    logger.warning(
                        f"'{identifier}' names no namespace; Iceberg identifiers are "
                        "'namespace.table'"
                    )
                    continue
                keys = self.upsert_keys.get(identifier)
                if keys and not isinstance(records, FlatRows):
                    records = keep_keyed(records, keys, skipped)
                    if not records:
                        continue
                try:
                    self._write_rows(identifier, records, keys, pa)
                except Exception as exc:
                    # One batch the table refuses does not stop the sink
                    rows = records.rows() if isinstance(records, FlatRows) else records
                    error = write_error(exc, rows, self.schemas.get(identifier))
                    good: List[dict] = []
                    if isinstance(exc, (pa.ArrowException, ValueError, TypeError)):
                        good = fitting(
                            rows, partial(self._check_rows, identifier, pa=pa)
                        )
                    if len(good) == len(rows):
                        good = []  # the fault is not in the value of a row
                    if good:
                        try:
                            self._write_rows(identifier, good, keys, pa)
                        except Exception as later:
                            error = str(later)
                            good = []
                    logger.error(
                        f"Iceberg Writer: could not write {len(rows) - len(good)} rows "
                        f"to {identifier}: {error}"
                    )
                    self.lost_records += len(rows) - len(good)
                    if not good:
                        continue
                written += 1
        finally:
            warn_skipped(self, skipped, "__table__")
        return written

    def _write_rows(
        self,
        identifier: str,
        records: Union[FlatRows, List[dict]],
        keys: Optional[list],
        pa: Any,
    ) -> None:
        """Writes one table's rows, and tries again while the catalog is away."""
        self._write_until_done(
            self._table_writer(identifier, records, keys, pa),
            _is_temporary,
            f"Iceberg Writer: could not write {len(records)} rows to {identifier}",
        )

    def _check_rows(self, identifier: str, rows: List[dict], pa: Any) -> None:
        """Raises when a value of the rows does not fit the table, writing nothing."""
        known = self.schemas.get(identifier)
        fields = list(known) if known is not None else []
        if identifier not in self._pinned:
            fields += _inferred_fields(rows, [field.name for field in fields], pa)
        schema = pa.schema(fields)
        _rows_to_table(parse_iso_columns(rows, _time_columns(schema, pa)), schema, pa)

    def _prepare_batch(self, batch: list) -> Tuple[_Groups, Counter]:
        """
        Groups a batch into the rows of each table, as columns where it can.

        Args:
            batch (list): The published records.

        Returns:
            Tuple[_Groups, Counter]: The rows per table identifier, and the records
                skipped, by reason. The rows are `FlatRows` unless the batch needs
                `group_rows`, as every batch of a router does, or the table is upserted.
        """
        skipped: Counter = Counter()
        if self.table_router is None:
            flat = flat_groups(batch, self, self.default_table, "__table__")
            if flat is not None:
                groups: _Groups = {}
                for identifier, rows in flat.items():
                    if self.upsert_keys.get(identifier):
                        groups[identifier] = rows.rows()
                        continue
                    rows.keep_columns()
                    groups[identifier] = rows
                return groups, skipped
        # A table routes by __table__, and writes no other reserved key
        batch = drop_reserved_keys(batch, self, keep=("__table__",))
        grouped = group_rows(
            batch,
            self.table_router,
            self.default_table,
            self.envelope,
            route_key="__table__",
            require_route=self.default_table is None and self.table_router is None,
            skipped=skipped,
        )
        return dict(grouped), skipped

    def _table_writer(
        self,
        identifier: str,
        records: Union[FlatRows, List[dict]],
        keys: Optional[list],
        pa: Any,
    ) -> Callable[[], None]:
        """A function that writes one table's rows, and reads the table again before
        each later try, because another writer may have changed it. A try whose answer
        did not come may have been committed, so its mark is looked for first."""
        tried = False
        mark = uuid.uuid4().hex

        def write() -> None:
            nonlocal tried
            table = self._tables.get(identifier)
            if tried and table is not None:
                table.refresh()
                if not keys and _is_committed(table, mark):
                    return
            tried = True
            self._write_table(identifier, records, keys, pa, mark)

        return write

    def _write_table(
        self,
        identifier: str,
        records: Union[FlatRows, List[dict]],
        keys: Optional[list],
        pa: Any,
        mark: str,
    ) -> None:
        """Writes one table's rows in one commit, adding any new column first. The
        snapshot of an append holds `mark`."""
        properties = {_MARK: mark}
        table = self._resolve_table(identifier, records, pa)
        if identifier not in self._pinned:
            known = self.schemas[identifier].names
            new = _inferred_fields(records, known, pa)
            if new and keys:
                names = ", ".join(f"'{field.name}'" for field in new)
                raise ValueError(
                    f"{identifier} has upsert_keys, which cannot update a row "
                    f"written before a column was added, and this batch brings "
                    f"the columns {names} that the table lacks. Name every column "
                    f"in schemas and create the table again: run once with "
                    f"table_policy: drop_and_create, which deletes its rows, then "
                    f"set it back to create"
                )
            if new:
                with table.update_schema() as update:
                    update.union_by_name(pa.schema(new))
                self.schemas[identifier] = table.schema().as_arrow()
        if isinstance(records, FlatRows):
            df = _flat_to_table(
                records, self.schemas[identifier], identifier not in self._pinned, pa
            )
            if df is not None:
                table.append(df, snapshot_properties=properties)
                return
            records = records.rows()
        records = parse_iso_columns(
            records, _time_columns(self.schemas[identifier], pa)
        )
        if keys:
            latest = {tuple(r[k] for k in keys): r for r in records}
            df = _rows_to_table(list(latest.values()), self.schemas[identifier], pa)
            table.upsert(df, join_cols=keys)
        else:
            df = _rows_to_table(records, self.schemas[identifier], pa)
            table.append(df, snapshot_properties=properties)

    def _resolve_table(
        self, identifier: str, records: Union[FlatRows, List[dict]], pa: Any
    ) -> Any:
        """
        Returns the loaded table for an identifier, creating it on first use.

        The schema comes from `schemas` when the caller pinned one, and from every
        row of this first batch otherwise. Either way the created table's own schema
        becomes the cast target for later batches, so a table that already existed
        governs rather than the records that happen to arrive first. `table_policy`
        decides whether the namespace and table are created (`create`), the table is
        dropped first (`drop_and_create`), or the table must exist (`manual`).

        Args:
            identifier (str): A `namespace.table` identifier.
            records (Union[FlatRows, List[dict]]): The first batch destined for this table.
            pa (Any): Injected reference to the `pyarrow` module.

        Returns:
            Any: The pyiceberg `Table` to append to.
        """
        table = self._tables.get(identifier)
        if table is not None:
            return table

        namespace = identifier.rsplit(".", 1)[0]

        schema = self.schemas.get(identifier)
        if schema is None:
            # A column null in every row, such as a low-level event's task, is left
            # out until a batch gives it a value
            schema = pa.schema(_inferred_fields(records, [], pa))
        catalog = self._load_catalog()
        if self.table_policy == "manual":
            table = catalog.load_table(identifier)
        else:
            catalog.create_namespace_if_not_exists(namespace)
            if self.table_policy == "drop_and_create" and catalog.table_exists(
                identifier
            ):
                catalog.drop_table(identifier)
            table = catalog.create_table_if_not_exists(
                identifier, schema=schema, location=self.locations.get(identifier)
            )

        # Read the cast target back from the table rather than trusting what was sent,
        # because a table that already existed keeps the schema it was created with.
        self.schemas[identifier] = table.schema().as_arrow()
        self._tables[identifier] = table
        return table

    def _load_catalog(self) -> Any:
        """
        Returns the catalog, building it from `catalog_properties` on first use.

        Returns:
            Any: The pyiceberg `Catalog`.
        """
        if self.catalog is None:
            from pyiceberg.catalog import load_catalog

            name, properties = self._catalog_arguments()
            address = str(properties.get("uri") or name)
            lock = _CATALOG_LOCKS.setdefault(address, threading.Lock())
            # PyIceberg sets no time limit, so a sink does not wait without end for
            # one whose catalog never answers
            held = lock.acquire(timeout=_CATALOG_WAIT)
            try:
                self.catalog = load_catalog(name, **properties)
            finally:
                if held:
                    lock.release()
        return self.catalog

    def _catalog_arguments(self) -> Tuple[Optional[str], Dict[str, Any]]:
        """
        Renders `catalog_properties` as PyIceberg reads them.

        Returns:
            Tuple[Optional[str], Dict[str, Any]]: The catalog's `name`, or None when
            none is given, and the other properties, each scalar as a string.
        """
        properties = {
            key: _catalog_property(value)
            for key, value in (self.catalog_properties or {}).items()
        }
        return properties.pop("name", None), properties
