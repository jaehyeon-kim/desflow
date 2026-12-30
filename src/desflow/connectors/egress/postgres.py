import asyncio
import itertools
import logging
import operator
import queue
import time
import weakref
from collections import Counter, deque
from collections.abc import Callable, Iterator, Mapping
from datetime import datetime
from typing import Any, NamedTuple

import asyncpg
import orjson

from desflow.connectors._postgres import ensure_schema, pool_sizes
from desflow.connectors._postgres import fold as _fold
from desflow.connectors._retry import connect_with_retry, is_temporary_postgres_error
from desflow.connectors.egress.base import (
    BaseEgress,
    keep_keyed,
    parse_iso_columns,
    parse_iso_time,
    warn_skipped,
)

logger = logging.getLogger(__name__)

# What PostgreSQL or asyncpg says of a value that a column or a constraint refuses
_REFUSED_VALUES = (asyncpg.DataError, asyncpg.IntegrityConstraintViolationError)

TABLE_POLICIES = ("create", "drop_and_create", "manual")

# information_schema data types whose columns take a Python datetime or date.
# asyncpg rejects an ISO string for these, so such strings are converted first.
_TIME_TYPES = {
    "timestamp without time zone": "timestamp",
    "timestamp with time zone": "timestamptz",
    "date": "date",
}


def _table_spec(name: str, spec: Any) -> tuple[dict[str, str], list[str]]:
    """
    Reads one entry of `tables` into its columns and primary key.

    Args:
        name (str): The table name, used in errors.
        spec (Any): A mapping with `columns` (column name to SQL type) and an
            optional `primary_key` (a column name or a list of them).

    Returns:
        tuple[dict[str, str], list[str]]: The columns and the primary key columns.

    Raises:
        ValueError: If the entry has no columns, has an unknown key, or names a
            primary key column it does not define.
    """
    if not isinstance(spec, Mapping) or not isinstance(spec.get("columns"), Mapping):
        raise ValueError(
            f"Table '{name}' needs 'columns', a mapping of column name to SQL type"
        )
    unknown = set(spec) - {"columns", "primary_key"}
    if unknown:
        raise ValueError(
            f"Table '{name}' has unknown key(s) {sorted(unknown)}; "
            "the keys are columns and primary_key"
        )
    columns = {str(column): str(sql) for column, sql in spec["columns"].items()}
    if not columns:
        raise ValueError(f"Table '{name}' needs at least one column")
    key = spec.get("primary_key") or []
    primary_key = [key] if isinstance(key, str) else [str(k) for k in key]
    missing = [k for k in primary_key if k not in columns]
    if missing:
        raise ValueError(
            f"Table '{name}' has primary key column(s) {missing} not in its columns"
        )
    return columns, primary_key


# The schema that holds a table, as PostgreSQL resolves its name ($1), and the schema
# that holds the table of the same name without a schema ($2). A table that does not
# exist yet is created in the first schema of `search_path` that exists.
_RESOLVE_SCHEMAS_SQL = """
SELECT
    (SELECT n.nspname FROM pg_class c
     JOIN pg_namespace n ON n.oid = c.relnamespace
     WHERE c.oid = to_regclass($1)) AS table_schema,
    COALESCE(
        (SELECT n.nspname FROM pg_class c
         JOIN pg_namespace n ON n.oid = c.relnamespace
         WHERE c.oid = to_regclass($2)),
        current_schema(),
        'public'
    ) AS bare_schema
"""

# The columns of a table that several batches may be written to in one statement, with
# whether a column left out of an INSERT is null, so that a null can stand for it. A view,
# a table with rules or with triggers of its own gives no row, because one statement in
# place of several can change what those do. Nor does a table with a deferrable unique
# constraint, or a column that is always generated, because COPY takes rows there that
# the INSERT of this sink is refused. A column whose name needs quotes is left out,
# because the statements do not quote names.
_JOINED_COLUMNS_SQL = """
SELECT a.attname AS column_name, c.relname AS table_name, n.nspname AS schema_name,
       NOT a.atthasdef AND a.attidentity = '' AND t.typdefault IS NULL
           AS null_when_left_out
FROM pg_attribute a
JOIN pg_class c ON c.oid = a.attrelid
JOIN pg_namespace n ON n.oid = c.relnamespace
JOIN pg_type t ON t.oid = a.atttypid
WHERE a.attrelid = $1::regclass AND a.attnum > 0 AND NOT a.attisdropped
  AND c.relkind IN ('r', 'p') AND NOT c.relhasrules
  AND NOT EXISTS (
      SELECT 1 FROM pg_trigger g WHERE g.tgrelid = c.oid AND NOT g.tgisinternal)
  AND NOT EXISTS (
      SELECT 1 FROM pg_index i WHERE i.indrelid = c.oid AND NOT i.indimmediate)
  AND a.attidentity <> 'a'
  AND a.attname ~ '^[a-z_][a-z0-9_$]*$'
  AND a.attname NOT IN (SELECT word FROM pg_get_keywords() WHERE catcode IN ('R', 'T'))
"""

# The records written in one transaction: how many at first and at most. The number
# doubles after a fast write and halves after a slow one, in seconds.
_FIRST_JOINED = 1000
_MOST_JOINED = 40000
_FAST_WRITE = 0.25
_SLOW_WRITE = 1.0
# The shapes of payloads remembered, for a model whose payloads never have the same keys
_MOST_PLANS = 1000

# The columns of some rows, and the rows
_Run = tuple[tuple[str, ...], list[tuple]]


class _Plan(NamedTuple):
    """How a row is read from an event whose payload has certain keys.

    Attributes:
        columns: The table's columns that the row fills, by their names in the table.
        from_value: Reads the first of them from the payload.
        from_record: Reads the rest from the record around the payload, or None.
        routed: Whether the payload has a `__table__`.
        needs_key: Whether a column is filled only when the record has a `key`.
        key_of: Reads the upsert keys from the row, or None without `upsert_keys`.
        keyless: Whether the payload lacks an upsert key, so that no row is written.
        source: For each column, whether it comes from the payload, and its key.
    """

    columns: tuple[str, ...]
    from_value: Callable[[Any], tuple]
    from_record: Callable[[Any], tuple] | None
    routed: bool
    needs_key: bool
    key_of: Callable[[Any], tuple] | None
    keyless: bool
    source: dict[str, tuple[bool, str]]


def _getter(keys: list) -> Callable[[Any], tuple]:
    """Returns a function that reads `keys` from a mapping or a row, as a tuple."""
    if not keys:
        return lambda source: ()
    if len(keys) == 1:
        only = keys[0]
        return lambda source: (source[only],)
    return operator.itemgetter(*keys)


def _parsed_times(values: tuple, kind: str) -> list:
    """Applies `parse_iso_time` to the values of one column."""
    if kind == "timestamptz":
        parse = datetime.fromisoformat
        try:
            return [parse(v) if type(v) is str else v for v in values]
        except ValueError:
            pass  # one of them is no ISO time, and is kept as it is
    return [parse_iso_time(value, kind) for value in values]


class _Backlog(queue.Queue):
    """The batches a sink has taken and not written, then those of its queue."""

    def __init__(self, taken: deque, waiting: queue.Queue) -> None:
        super().__init__()
        self._taken = taken
        self._waiting = waiting

    def get(self, block: bool = True, timeout: float | None = None) -> Any:
        if self._taken:
            return self._taken.popleft()
        return self._waiting.get(block, timeout)


def _folded(record: dict) -> dict:
    """
    Returns a record with its keys folded as PostgreSQL reads the columns.

    When two keys name one column, the first is kept, as `_column_runs` keeps it.

    Args:
        record: A row bound for the table.

    Returns:
        dict: Each column's value, by the column's lower-case name.
    """
    folded: dict = {}
    for key, value in record.items():
        folded.setdefault(_fold(key), value)
    return folded


def _label_row(record: dict) -> dict:
    """
    Returns the row a ground-truth record is written as.

    `old`, `new` and `label` can hold any JSON value, so they are written as JSON
    text, which a TEXT or a JSONB column takes.

    Args:
        record: A record with `stream_type` "label".

    Returns:
        dict: `sim_ts`, `timestamp`, `path`, `old`, `new` and `label`.
    """
    return {
        "sim_ts": record.get("sim_ts"),
        "timestamp": record.get("timestamp"),
        "path": record.get("path"),
        "old": orjson.dumps(record.get("old")).decode(),
        "new": orjson.dumps(record.get("new")).decode(),
        "label": orjson.dumps(record.get("label")).decode(),
    }


def _create_table_sql(
    name: str, columns: dict[str, str], primary_key: list[str]
) -> str:
    """
    Builds the `CREATE TABLE IF NOT EXISTS` statement for a `tables` entry.

    Names are not quoted, matching the `INSERT` statements this connector writes,
    so both refer to the same table and columns.

    Args:
        name (str): The table name.
        columns (dict[str, str]): Column name to SQL type.
        primary_key (list[str]): The primary key columns, or an empty list.

    Returns:
        str: The statement.
    """
    parts = [f"{column} {sql}" for column, sql in columns.items()]
    if primary_key:
        parts.append(f"PRIMARY KEY ({', '.join(primary_key)})")
    return f"CREATE TABLE IF NOT EXISTS {name} ({', '.join(parts)})"


class PostgresEgress(BaseEgress):
    """
    Asynchronous egress provider for persisting simulation data to PostgreSQL.

    This connector handles long-term storage of simulation results or
    continuous generation of relational CDC data, performing bulk inserts
    of batched data into a specified PostgreSQL table using asyncpg.

    Batches that wait in the queue are written together in one transaction, with COPY
    where the table takes it. When that write fails, they are written one at a time, so
    only the batch with the bad record is lost.

    By default a record whose key already exists is skipped (`ON CONFLICT DO
    NOTHING`). Name the key columns in `upsert_keys` to update the existing row
    instead, which a simulation needs when it changes rows it wrote earlier, such
    as an order moving from processing to shipped.

    A payload field `__table__` names the table of that event, and is removed from the
    row. An entry writes the events of its own `table_name` and ignores the others, so
    one entry per table, all fed by the same events, splits a stream into tables. Names
    are compared as PostgreSQL reads them: `Orders` and `public.orders` are the table
    `orders`. A sink warns once about a `__table__` that no PostgresEgress of the
    process writes, which is usually a misspelt name. An
    entry with `upsert_keys` is keyed: it skips an event with a null or missing key column,
    and logs one warning at the end of each batch with the count. Before 1.0.0 such an
    event stopped the batch with an error.

    An ISO time string bound for a timestamp or date column is converted to a
    `datetime` or `date` first, because asyncpg rejects the string itself.

    Tables named in `tables` are created at start when they do not exist, so a run
    needs no separate schema step.

    An event's row also carries the record's `key` as `event_id`, and its `task` and
    `instance`, unless the payload has fields of those names. A ground-truth record,
    sent to a sink added with `when: labels`, is written as `sim_ts`, `timestamp`,
    `path`, `old`, `new` and `label`, the last three as JSON text.

    Examples:
        Updating orders as their status changes:

        ```python
        egress = PostgresEgress(
            "postgresql://user:password@127.0.0.1:5432/db",
            table_name="orders",
            upsert_keys=["order_id"],
        )
        ```

        Creating the table at start, in the shape a YAML file gives:

        ```python
        egress = PostgresEgress(
            "postgresql://user:password@127.0.0.1:5432/db",
            tables={
                "orders": {
                    "columns": {"order_id": "INT", "status": "TEXT"},
                    "primary_key": ["order_id"],
                }
            },
        )
        ```
    """

    # The sinks that are running, so a sink can tell whether another one of its model
    # writes the table a record names. A sink is in it from the start of `run` to its
    # end, so the sinks of a model that has ended are not counted.
    _writers: weakref.WeakSet = weakref.WeakSet()

    def __init__(
        self,
        connection_dsn: str,
        table_name: str | None = None,
        upsert_keys: list[str] | str | None = None,
        tables: dict[str, Any] | None = None,
        table_policy: str = "create",
        **kwargs: Any,
    ):
        """
        Initializes the PostgresEgress with connection details.

        Args:
            connection_dsn: PostgreSQL connection string (DSN).
            table_name: Target table for simulation records. Defaults to the one
                table in `tables` when it names exactly one, and to
                "simulation_data" when `tables` is not given.
            upsert_keys: Optional key columns, a list or one column name. When given, a record whose key
                already exists updates that row's other columns, and the columns
                need a unique index or constraint. When None, such a record is
                skipped.
            tables: Optional tables to create at start when they do not exist. Each
                table name maps to `columns`, a mapping of column name to SQL type,
                and an optional `primary_key`, a column name or a list of them.
            table_policy: What the sink does about the tables in `tables` when the
                run starts. `create`, the default, creates the schema of a qualified
                name (`CREATE SCHEMA IF NOT EXISTS`) and the table when they do not
                exist. `drop_and_create` also drops the table first
                (`DROP TABLE IF EXISTS`). `manual` creates nothing.
            **kwargs: Additional connection pool arguments for asyncpg.

        Raises:
            ValueError: If a `tables` entry is malformed, if `table_policy` is not one
                of its three words, or if `tables` names several tables and
                `table_name` does not say which one to write to.
        """
        if table_policy not in TABLE_POLICIES:
            raise ValueError(
                f"table_policy '{table_policy}' is not one of {', '.join(TABLE_POLICIES)}"
            )
        self.table_policy = table_policy
        self.tables: dict[str, tuple[dict[str, str], list[str]]] = {
            str(name): _table_spec(str(name), spec)
            for name, spec in (tables or {}).items()
        }
        if table_name is None:
            if len(self.tables) > 1:
                raise ValueError(
                    f"tables names {sorted(self.tables)}; set table_name to the one "
                    "this egress writes to"
                )
            table_name = next(iter(self.tables), "simulation_data")
        self.dsn = connection_dsn
        self.table_name = table_name
        if isinstance(upsert_keys, str):
            upsert_keys = [upsert_keys]
        self.upsert_keys = list(upsert_keys) if upsert_keys else None
        self.kwargs = kwargs
        self.pool: asyncpg.Pool | None = None
        self.valid_columns: set[str] = set()
        self.time_columns: dict[str, str] = {}
        # The schemas that `_writes` compares a routed name in, until the sink
        # connects and reads them from the database's `search_path`
        self.table_schema = "public"
        self.bare_schema = "public"
        # Whether `table_schema` and `bare_schema` are read from the database yet
        self._resolved = False
        self._unrouted_warned: set[str] = set()
        # Names that no table of this sink matched while another sink was starting
        self._unrouted_pending: set[str] = set()
        self._forget_table()

    def _forget_table(self) -> None:
        """Forgets what an earlier run read of the table, so each run reads it again."""
        # Each column that batches written together may fill, with whether it is null
        # when it is left out. Empty when each batch is written on its own
        self._joined_columns: dict[str, bool] = {}
        self._copy_target: tuple[str, str] = ("", "")
        # COPY takes the least time for a record, but it cannot skip or update a row
        # that exists. The first refusal ends its use for the run
        self._copies = not self.upsert_keys
        self._joined_limit = _FIRST_JOINED
        self._plans: dict[tuple, _Plan] = {}
        self._routes: dict[str, bool] = {}

    def _warn_unrouted(self, target: str) -> None:
        """Warns once that no running PostgresEgress writes the table a record names.

        A sink that has not connected yet does not know its schema, so the check waits
        until every running sink has read it, and a record of a table that a sink
        still starting writes is not reported. Until then the name is kept, and
        `_check_unrouted` checks it when the last sink has read its schema."""
        if target in self._unrouted_warned:
            return
        if not all(w._resolved for w in self._writers):
            self._unrouted_pending.add(target)
            return
        self._unrouted_warned.add(target)
        if not any(w._writes(target) for w in self._writers):
            logger.warning(
                f"PostgresEgress skips records whose __table__ is {target!r}: no "
                f"running PostgresEgress writes a table of that name."
            )

    def _check_unrouted(self) -> None:
        """Checks the names kept while a sink was starting, once every sink has read
        its schema."""
        if not all(w._resolved for w in self._writers):
            return
        pending, self._unrouted_pending = self._unrouted_pending, set()
        for target in sorted(pending):
            self._warn_unrouted(target)

    def _writes(self, target: str) -> bool:
        """
        Returns whether a record routed to `target` is for this sink's table.

        The statements do not quote names, so PostgreSQL folds a name to lower case.
        A name without a schema is the table of that name in `bare_schema`, the
        first schema of `search_path` that holds one.

        Args:
            target (str): A table name, such as `Orders` or `shop.orders`.

        Returns:
            bool: Whether `target` names the table in `table_schema` that this sink
                writes.
        """
        schema, _, name = _fold(target).rpartition(".")
        own_name = _fold(self.table_name).rpartition(".")[2]
        return name == own_name and (schema or self.bare_schema) == self.table_schema

    async def _init_pool(self) -> None:
        if self.pool is None:
            self.pool = await asyncpg.create_pool(
                dsn=self.dsn, **pool_sizes(self.kwargs)
            )
            logger.info(f"PostgresEgress connected to {self.table_name}")

            # Cache valid columns to safely ignore extra injected fields (like sim_ts)
            self.valid_columns = set()
            self._forget_table()
            assert self.pool is not None
            async with self.pool.acquire() as conn:
                for name, (columns, primary_key) in self.tables.items():
                    if self.table_policy == "manual":
                        break
                    try:
                        await ensure_schema(conn, name)
                        if self.table_policy == "drop_and_create":
                            await conn.execute(f"DROP TABLE IF EXISTS {name}")
                        await conn.execute(
                            _create_table_sql(name, columns, primary_key)
                        )
                    except (
                        asyncpg.exceptions.DuplicateTableError,
                        asyncpg.exceptions.UniqueViolationError,
                    ):
                        # Another writer created it between the existence check
                        # and the create, which IF NOT EXISTS does not guard.
                        pass
                schemas = await conn.fetchrow(
                    _RESOLVE_SCHEMAS_SQL,
                    self.table_name,
                    self.table_name.rpartition(".")[2],
                )
                self.bare_schema = schemas["bare_schema"]
                self.table_schema = (
                    schemas["table_schema"]
                    or _fold(self.table_name).rpartition(".")[0]
                    or self.bare_schema
                )
                self._resolved = True
                for writer in list(PostgresEgress._writers):
                    writer._check_unrouted()
                # The one table the statements reach: PostgreSQL folds the name's case
                # and resolves it through `search_path` here as it does in them
                try:
                    rows = await conn.fetch(
                        "SELECT attname AS column_name, "
                        "format_type(atttypid, NULL) AS data_type "
                        "FROM pg_attribute WHERE attrelid = $1::regclass "
                        "AND attnum > 0 AND NOT attisdropped",
                        self.table_name,
                    )
                except asyncpg.exceptions.UndefinedTableError:
                    rows = []
                self.valid_columns = {row["column_name"] for row in rows}
                self.time_columns = {
                    row["column_name"]: _TIME_TYPES[row.get("data_type")]
                    for row in rows
                    if row.get("data_type") in _TIME_TYPES
                }
                if not self.valid_columns:
                    logger.warning(
                        f"Table '{self.table_name}' does not exist or has no columns! "
                        f"Its records are counted as lost."
                    )
                elif self.upsert_keys:
                    missing = [
                        k
                        for k in self.upsert_keys
                        if _fold(k) not in self.valid_columns
                    ]
                    if missing:
                        raise ValueError(
                            f"Table '{self.table_name}' has no column(s) "
                            f"{sorted(missing)} to use as upsert keys"
                        )
                if self.valid_columns:
                    await self._read_joined_columns(conn)

    async def _read_joined_columns(self, conn: Any) -> None:
        """Reads whether batches may be written together, and to which columns."""
        try:
            rows = await conn.fetch(_JOINED_COLUMNS_SQL, self.table_name)
        except asyncpg.PostgresError as error:
            # A server without one of these catalogue columns, such as PostgreSQL 9.6
            logger.debug(f"PostgresEgress writes each batch on its own: {error}")
            return
        rows = [row for row in rows if row.get("table_name")]
        if rows:
            self._copy_target = (rows[0]["schema_name"], rows[0]["table_name"])
            self._joined_columns = {
                row["column_name"]: row["null_when_left_out"] for row in rows
            }

    def _time_keys(self, records: list[dict]) -> dict[str, str]:
        """
        Returns the payload keys that name a time column, with each column's kind.

        PostgreSQL folds a column name to lower case, so a key `CreatedAt` names the
        column `createdat`, and `time_columns` holds the folded names.

        Args:
            records: The rows bound for the table.

        Returns:
            dict[str, str]: Each key as the records spell it, to the kind of the time
                column it names, as `parse_iso_time` takes it.
        """
        # Most records of a batch have the same keys, so each key is folded once
        return {
            key: self.time_columns[_fold(key)]
            for key in dict.fromkeys(itertools.chain.from_iterable(records))
            if _fold(key) in self.time_columns
        }

    def _column_runs(self, records: list[dict]) -> list[tuple[list[str], list[dict]]]:
        """
        Splits a batch into runs of consecutive records that carry the same columns.

        Only columns the table has are kept. A record with none of them is dropped.
        The statements do not quote names, so PostgreSQL reads a payload key in lower
        case, and a key matches the column it names in any case. When two keys name
        one column, the first is kept.

        Args:
            records: The batch's records, in the order they arrived.

        Returns:
            list[tuple[list[str], list[dict]]]: Each run's columns and its records.
        """
        runs: list[tuple[list[str], list[dict]]] = []
        # Most records of a batch have the same keys, so the columns are found once
        found: dict[tuple, list[str]] = {}
        for record in records:
            shape = tuple(record)
            keys = found.get(shape)
            if keys is None:
                columns: dict[str, str] = {}
                for k in record:
                    if _fold(k) in self.valid_columns:
                        columns.setdefault(_fold(k), k)
                keys = found[shape] = list(columns.values())
            if not keys:
                continue
            if runs and runs[-1][0] == keys:
                runs[-1][1].append(record)
            else:
                runs.append((keys, [record]))
        return runs

    def _insert_query(self, keys: list[str]) -> str:
        """
        Builds the insert statement for a batch's columns.

        Without `upsert_keys` a conflicting record is skipped, which keeps a
        restarted simulation from failing on rows it already wrote. With
        `upsert_keys` it updates the columns the record carries, apart from the
        keys themselves.

        Args:
            keys: The batch's columns, in the order of the values.

        Returns:
            str: The `INSERT` statement, with one `$n` placeholder per column.

        Raises:
            ValueError: If a key column in `upsert_keys` is missing from the batch.
        """
        columns = ", ".join(keys)
        placeholders = ", ".join(f"${i + 1}" for i in range(len(keys)))
        query = f"INSERT INTO {self.table_name} ({columns}) VALUES ({placeholders})"
        if not self.upsert_keys:
            return f"{query} ON CONFLICT DO NOTHING"
        folded_keys = {_fold(k) for k in keys}
        missing = [k for k in self.upsert_keys if _fold(k) not in folded_keys]
        if missing:
            raise ValueError(
                f"Records for {self.table_name} lack the upsert key column(s) {missing}"
            )
        conflict = ", ".join(self.upsert_keys)
        key_columns = {_fold(k) for k in self.upsert_keys}
        updates = [k for k in keys if _fold(k) not in key_columns]
        if not updates:
            return f"{query} ON CONFLICT ({conflict}) DO NOTHING"
        assignments = ", ".join(f"{k} = EXCLUDED.{k}" for k in updates)
        return f"{query} ON CONFLICT ({conflict}) DO UPDATE SET {assignments}"

    def _rows(self, batch: list) -> list[dict]:
        """
        Turns a batch into the rows of this sink's table.

        A label record becomes a row of its own. An event or telemetry record whose
        value is a mapping becomes that mapping, with the envelope fields when
        `envelope` is on, unless its `__table__` names another table or a keyed
        entry finds a null or missing key column. One warning gives the counts of the
        records skipped.

        Args:
            batch: The batch's records, in the order they arrived.

        Returns:
            list[dict]: The rows, in the order of their records.
        """
        # Support multi-table multiplexing using a __table__ key
        clean_batch = []
        skipped: Counter = Counter()
        keyed = bool(self.upsert_keys)
        for item in batch:
            if item.get("stream_type") == "label":
                clean_batch.append(_label_row(item))
                continue
            # `item` is an EventPayload or TelemetryPayload dict.
            # The actual user data is in `item["value"]`.
            payload = item.get("value")
            if not isinstance(payload, dict):
                # PostgresEgress requires dictionaries (or Pydantic models
                # dumped to dicts). A telemetry reading that is a number
                # is not written either, and is skipped without a warning
                if item.get("stream_type") != "telemetry":
                    skipped["not_mapping"] += 1
                continue
            # Merge the simulation metadata into the payload so it CAN be inserted if the user configured their schema to accept it
            payload_copy = payload.copy()
            if self.envelope:
                payload_copy["sim_ts"] = item.get("sim_ts")
                payload_copy["timestamp"] = item.get("timestamp")
                if "key" in item:
                    payload_copy["event_id"] = item["key"]
                    # A payload field of the same name wins, as in flat files
                    for field in ("task", "instance"):
                        payload_copy.setdefault(field, item.get(field))
                if "path_id" in item:
                    payload_copy["path_id"] = item["path_id"]
            # A null or empty `__table__` is no route: the record goes to this table
            target = payload_copy.pop("__table__", None) or self.table_name
            if type(target) is not str:
                skipped["not_text"] += 1
                continue
            if not self._writes(target):
                self._warn_unrouted(target)
                continue
            if keyed and not keep_keyed(
                [_folded(payload_copy)],
                [_fold(k) for k in self.upsert_keys or []],
                skipped,
            ):
                continue
            clean_batch.append(payload_copy)
        warn_skipped(self, skipped, "__table__")
        return clean_batch

    async def run(self, egress_queue: queue.Queue) -> None:
        """
        Main execution loop for PostgreSQL data persistence.

        If PostgreSQL does not answer at start, the sink retries with a back-off that
        grows to one minute, as the Kafka sinks do. An error that no wait fixes, such
        as a table definition the server refuses, ends the task at once.

        Args:
            egress_queue: A thread-safe queue containing batches of simulation data.

        Raises:
            ValueError: If a column in `upsert_keys` is not in the table.
            asyncpg.PostgresError: If the server refuses a setting, such as the
                password or a table definition.
        """
        # Schemas read in an earlier run may have changed, so other sinks wait for
        # this one to read them again
        self._resolved = False
        PostgresEgress._writers.add(self)
        try:
            await connect_with_retry(
                self._init_pool,
                self._close_pool,
                "PostgresEgress",
                is_temporary_postgres_error,
            )
            await self._write_forever(egress_queue)
        finally:
            PostgresEgress._writers.discard(self)
            # A sink that ends before it read its schema no longer holds back the
            # names the other sinks kept
            for writer in list(PostgresEgress._writers):
                writer._check_unrouted()
            await self._close_pool()

    async def _close_pool(self) -> None:
        """Closes the pool and forgets it, so the next run makes its own in its own
        event loop and sets the tables up again."""
        pool, self.pool = self.pool, None
        if pool is not None:
            await pool.close()

    def _plan(self, shape: tuple) -> _Plan | None:
        """
        Finds how a row is read from an event, by the rules of `_rows` and
        `_column_runs`.

        Args:
            shape: The keys of the event's payload, in their order.

        Returns:
            _Plan | None: The plan, or None when such a record is left to `_rows`.
        """
        # Each key of the row `_rows` makes, with whether it comes from the payload
        source: dict[str, tuple[bool, str]] = {key: (True, key) for key in shape}
        if self.envelope:
            source["sim_ts"] = (False, "sim_ts")
            source["timestamp"] = (False, "timestamp")
            source["event_id"] = (False, "key")
            source.setdefault("task", (False, "task"))
            source.setdefault("instance", (False, "instance"))
        source.pop("__table__", None)
        found: dict[str, tuple[bool, str]] = {}
        for key, place in source.items():
            if _fold(key) in self.valid_columns:
                found.setdefault(_fold(key), place)
        if not found.keys() <= self._joined_columns.keys():
            return None
        value = {c: key for c, (in_value, key) in found.items() if in_value}
        record = {c: key for c, (in_value, key) in found.items() if not in_value}
        columns = (*value, *record)
        keys = [_fold(key) for key in self.upsert_keys or []]
        keyless = not found.keys() >= set(keys)
        if len(self._plans) >= _MOST_PLANS:
            self._plans.clear()
        plan = self._plans[shape] = _Plan(
            columns,
            _getter(list(value.values())),
            _getter(list(record.values())) if record else None,
            "__table__" in shape,
            not record.keys().isdisjoint({"event_id", "task", "instance"}),
            _getter([columns.index(key) for key in keys])
            if keys and not keyless
            else None,
            keyless,
            found,
        )
        return plan

    def _plain_runs(self, batch: list) -> tuple[list[_Run], int] | None:
        """
        Turns a batch of plain events into rows, without a copy of each record.

        It gives the rows that `_rows`, `parse_iso_columns` and `_column_runs` give. A
        batch with a record that needs more than its values read, such as a label or
        a value that is not a mapping, gives None and is left to them.

        Args:
            batch: The batch's records, in the order they arrived.

        Returns:
            tuple[list[_Run], int] | None: Each run of rows with the same columns, and
                the number of records skipped for a null or missing upsert key.
        """
        try:
            found = self._runs_of_events(batch)
            if found is None:
                return None
            runs, skipped = found
            return [self._with_times(run) for run in runs], skipped
        except Exception:
            # Whatever is wrong with a record, `_write_batch` meets and reports it
            return None

    def _runs_of_events(self, batch: list) -> tuple[list[_Run], int] | None:
        """Reads the rows of `_plain_runs`, their times still as text."""
        if {item["stream_type"] for item in batch} != {"event"}:
            # A reading that is a number is not written
            batch = [
                item
                for item in batch
                if item["stream_type"] != "telemetry" or isinstance(item["value"], dict)
            ]
            if any(item["stream_type"] != "event" for item in batch):
                return None
        payloads = [item["value"] for item in batch]
        if any(kind is not dict for kind in set(map(type, payloads))):
            return None
        shapes = dict.fromkeys(map(tuple, payloads))
        if len(shapes) > 1:
            together = self._rows_together(batch, payloads, list(shapes))
            if together is not None:
                return [together], 0
        runs: list[_Run] = []
        skipped, unmatched, end = 0, False, 0
        # Most records have the keys of the record before them, so those that follow each
        # other are read at once
        for shape, group in itertools.groupby(payloads, key=tuple):
            values = list(group)
            start, end = end, end + len(values)
            records = batch[start:end]
            plan = self._plans.get(shape) or self._plan(shape)
            if plan is None:
                return None
            if plan.routed:
                here = [self._routed_here(value["__table__"]) for value in values]
                if not all(here):
                    values = list(itertools.compress(values, here))
                    records = list(itertools.compress(records, here))
                    if not values:
                        continue
            if plan.keyless:
                skipped += len(values)
                continue
            if plan.needs_key and not all(["key" in record for record in records]):
                return None
            if "path_id" in self.valid_columns and any(
                ["path_id" in record for record in records]
            ):
                return None
            if not plan.columns:
                unmatched = True
                continue
            rows = list(map(plan.from_value, values))
            if plan.from_record is not None:
                rows = list(map(operator.add, rows, map(plan.from_record, records)))
            if plan.key_of is not None:
                key_of = plan.key_of
                kept = [row for row in rows if None not in key_of(row)]
                skipped += len(rows) - len(kept)
                rows = kept
            if rows:
                runs.append((plan.columns, rows))
        # `_write_batch` warns about a batch with no column of the table
        return None if unmatched and not runs else (runs, skipped)

    def _rows_together(
        self, batch: list, payloads: list[dict], shapes: list[tuple]
    ) -> _Run | None:
        """
        Reads the rows of events with different payloads as one run, a column at a time.

        Records with other keys follow each other in most models, and a run for each
        takes longer than all else the sink does. A column that some of them lack is
        null there, as `_joined_runs` makes it.

        Args:
            batch: The events, in the order they arrived.
            payloads: The payload of each.
            shapes: The different keys of the payloads.

        Returns:
            _Run | None: The run, or None when the rows do not fit one: with
                `upsert_keys`, a route in a payload, a column with a default that a
                payload lacks, or a column that not all of them read from the same key.
        """
        if self.upsert_keys or any("__table__" in shape for shape in shapes):
            return None
        source: dict[str, tuple[bool, str]] = {}
        plans = [self._plans.get(shape) or self._plan(shape) for shape in shapes]
        for plan in plans:
            if plan is None or not plan.columns:
                return None
            for column, place in plan.source.items():
                if source.setdefault(column, place) != place:
                    return None
        # Reading `event_id` raises for a record without a key, so it needs no check
        if (
            source.get("event_id") != (False, "key")
            and any(plan and plan.needs_key for plan in plans)
            and not all(["key" in record for record in batch])
        ):
            return None
        if "path_id" in self.valid_columns and any(
            ["path_id" in record for record in batch]
        ):
            return None
        # In the order of the table, so that the runs of all batches have one order
        columns = tuple(column for column in self._joined_columns if column in source)
        parts: list[Iterator] = []
        for column in columns:
            in_value, key = source[column]
            if all(plan and column in plan.source for plan in plans):
                read = operator.itemgetter(key)
                parts.append(map(read, payloads if in_value else batch))
            elif self._joined_columns[column]:
                # Faster than a comprehension, which runs Python code for each value
                parts.append(map(dict.get, payloads, itertools.repeat(key)))
            else:
                return None
        return columns, list(zip(*parts))

    def _routed_here(self, target: Any) -> bool:
        """Returns whether a record whose `__table__` is `target` is for this table."""
        if not target:
            return True
        here = self._routes.get(target)
        if here is None:
            if type(target) is not str:
                raise TypeError(f"__table__ is not text: {target!r}")
            if len(self._routes) >= _MOST_PLANS:
                self._routes.clear()
            here = self._routes[target] = self._writes(target)
        if not here:
            self._warn_unrouted(target)
        return here

    def _with_times(self, run: _Run) -> _Run:
        """Returns a run with the ISO strings of its time columns converted."""
        columns, rows = run
        kinds = [self.time_columns.get(column) for column in columns]
        if not any(kinds):
            return run
        values = [
            _parsed_times(part, kind) if kind else part
            for part, kind in zip(zip(*rows), kinds)
        ]
        return columns, list(zip(*values))

    def _joined_runs(self, runs: list[_Run]) -> list[_Run]:
        """
        Joins consecutive runs that one statement can write.

        A row without a column that another row has gets a null there, when the table
        gives that column no default, because PostgreSQL then stores a null for a column
        left out. An upsert joins only rows with the same columns, because a null would
        replace the value of the row that exists.

        Args:
            runs: The runs of one or more batches, in the order they arrived.

        Returns:
            list[_Run]: The runs to write, each in one statement, in the same order.
        """
        # Each statement's columns, the columns of the runs in it, and the runs
        groups: list[tuple[dict[str, None], set[tuple], list[_Run]]] = []
        for run in runs:
            columns = run[0]
            if groups:
                known, joined, parts = groups[-1]
                # A run joins while its columns are those of one that did: a column added
                # since then may be left out too
                if columns not in joined and self._may_join(known, columns):
                    known.update(dict.fromkeys(columns))
                    joined.add(columns)
                if columns in joined:
                    parts.append(run)
                    continue
            groups.append((dict.fromkeys(columns), {columns}, [run]))
        statements = []
        for known, joined, parts in groups:
            # In the order of rows that have every column, which are then used as they are
            full = max(joined, key=len)
            wanted = full if len(full) == len(known) else tuple(known)
            statements.append((wanted, self._with_nulls(wanted, joined, parts)))
        return statements

    def _may_join(self, known: dict[str, None], columns: tuple[str, ...]) -> bool:
        """Returns whether rows with `columns` fit a statement with the `known` ones."""
        differ = known.keys() ^ columns
        return not differ or (
            not self.upsert_keys
            and all(self._joined_columns[column] for column in differ)
        )

    @staticmethod
    def _with_nulls(
        wanted: tuple[str, ...], joined: set[tuple], parts: list[_Run]
    ) -> list[tuple]:
        """Returns the rows of `parts` with the `wanted` columns, null where a row has
        none."""
        picks = {}
        for columns in joined - {wanted}:
            # The null added at the end of a row stands for each column it lacks
            places = {column: at for at, column in enumerate(columns)}
            picks[columns] = _getter([places.get(column, -1) for column in wanted])
        rows: list[tuple] = []
        for columns, some in parts:
            pick = picks.get(columns)
            rows += some if pick is None else [pick((*row, None)) for row in some]
        return rows

    async def _write_joined(
        self, runs: list[_Run], backlog: queue.Queue
    ) -> Exception | None:
        """
        Writes the rows of several batches in one transaction.

        Args:
            runs: The rows, in the order they arrived.
            backlog: The batches that wait behind them.

        Returns:
            Exception | None: The error, after which the batches are written one at a
                time. When the connection ended during the commit, that may write rows a
                second time. None when the rows were written, or are counted as lost
                because that happened after the run had ended.
        """
        unwritten = sum(len(rows) for _, rows in runs)
        if not unwritten:
            return None
        started = time.monotonic()
        sent = False
        assert self.pool is not None
        try:
            async with self.pool.acquire() as conn:
                async with conn.transaction():
                    for columns, rows in self._joined_runs(runs):
                        if self._copies:
                            schema, table = self._copy_target
                            await conn.copy_records_to_table(
                                table, records=rows, columns=columns, schema_name=schema
                            )
                        else:
                            query = self._insert_query(list(columns))
                            await conn.executemany(query, rows)
                    sent = True
                logger.debug(f"Inserted {unwritten} records into {self.table_name}")
                unwritten = 0
        except Exception as error:
            refused = isinstance(
                error, asyncpg.PostgresError
            ) and not is_temporary_postgres_error(error)
            if not unwritten and not self._ending:
                # The rows are committed, and the connection failed as it was given back
                logger.warning(f"{self.table_name}: a connection was lost: {error}")
                return None
            if not sent or not self._ending or (unwritten and refused):
                return error
            await self._give_up(error, unwritten, backlog)
            return None
        self._note_answer()
        seconds = time.monotonic() - started
        if seconds < _FAST_WRITE:
            self._joined_limit = min(self._joined_limit * 2, _MOST_JOINED)
        elif seconds > _SLOW_WRITE:
            self._joined_limit = max(self._joined_limit // 2, 1)
        return None

    async def _give_up(
        self, error: Exception, unwritten: int, backlog: queue.Queue
    ) -> None:
        """Counts the records of a failed write as lost, and waits before the next."""
        logger.error(f"Error inserting batch into {self.table_name}: {error}")
        self.lost_records += unwritten
        # Back-off on database failures to prevent rapid crash looping
        if not self._drop_backlog(
            backlog, "PostgresEgress", is_temporary_postgres_error(error)
        ):
            await asyncio.sleep(1)

    async def _insert(self, conn: Any, keys: Any, parts: list[list[tuple]]) -> int:
        """
        Writes the rows of one statement, without those that the table refuses.

        PostgreSQL writes all rows of a statement or none. When a value is at fault, the
        rows are written in halves until each row at fault stands alone.

        Args:
            conn: The connection.
            keys: The columns of the rows.
            parts: The rows, the first ones last. What is written or refused is taken
                out, so after an error the call can be made again with the rest.

        Returns:
            int: The number of rows refused.

        Raises:
            Exception: An error that is not about the value of a row.
        """
        query = self._insert_query(keys)
        refused, first, total = 0, None, sum(map(len, parts))
        try:
            while parts:
                rows = parts[-1]
                try:
                    await conn.executemany(query, rows)
                except _REFUSED_VALUES as error:
                    if len(rows) > 1:
                        half = len(rows) // 2
                        parts[-1:] = [rows[half:], rows[:half]]
                        continue
                    refused += 1
                    first = first or error
                parts.pop()
        finally:
            self.lost_records += refused
            if refused:
                logger.error(
                    f"{self.table_name} refused {refused} of {total} rows. The first "
                    f"error: {first}"
                )
        return refused

    async def _write_batch(self, batch: list, backlog: queue.Queue) -> None:
        """
        Writes one batch on its own, and counts what it cannot write as lost. While
        the server cannot be reached, the batch is kept and tried again.

        Args:
            batch: The batch's records, in the order they arrived.
            backlog: The batches that wait behind it.
        """
        unwritten = len(batch)
        try:
            clean_batch = self._rows(batch)
            if not clean_batch:
                return

            # The records carry times as ISO strings, which asyncpg rejects for
            # a timestamp or date column.
            clean_batch = parse_iso_columns(clean_batch, self._time_keys(clean_batch))

            # Each run of records with the same columns is one statement, in the
            # order they arrived. A statement built from one record's columns
            # would set another record's missing columns to NULL on an upsert.
            runs = self._column_runs(clean_batch)
            if not runs:
                logger.warning(
                    f"No matching columns for table {self.table_name}. Skipping."
                )
                if not self.valid_columns:
                    # The table does not exist, so what it should hold is lost
                    self.lost_records += len(clean_batch)
                return

            assert self.pool is not None
            written = unwritten = sum(len(records) for _, records in runs)
            waiting = deque(
                (keys, [[tuple(data.get(k) for k in keys) for data in records]])
                for keys, records in runs
            )
            while waiting:
                try:
                    async with self.pool.acquire() as conn:
                        while waiting:
                            keys, parts = waiting[0]
                            written -= await self._insert(conn, keys, parts)
                            waiting.popleft()
                except Exception as error:
                    unwritten = sum(len(rows) for _, parts in waiting for rows in parts)
                    if self._ending or not is_temporary_postgres_error(error):
                        raise
                    # The statements that were written are not sent again
                    await self._wait_to_retry(
                        f"Error inserting batch into {self.table_name}", error
                    )
            self._note_answer()
            logger.debug(f"Inserted {written} records into {self.table_name}")
        except Exception as e:
            await self._give_up(e, unwritten, backlog)

    def _take(self, egress_queue: queue.Queue) -> deque:
        """
        Takes the batches to write next, and counts each in `active_tasks`.

        The queue is asked again only while it holds a batch or the sink holds none,
        because `flush_egress` reads a request to an empty queue as the end of the
        writes.

        Args:
            egress_queue: The queue of the sink.

        Returns:
            deque: One batch or more, with about `_joined_limit` records at most when
                batches may be written together.

        Raises:
            queue.Empty: If no batch waits.
        """
        taken: deque = deque()
        records = 0
        while not taken or (
            self._joined_columns
            and records < self._joined_limit
            and not egress_queue.empty()
        ):
            # Raised first, so the count is never 0 while the sink holds a batch
            self.active_tasks += 1
            try:
                batch = egress_queue.get_nowait()
            except queue.Empty:
                self.active_tasks -= 1
                raise
            taken.append(batch)
            records += len(batch)
        return taken

    async def _write_taken(self, taken: deque, egress_queue: queue.Queue) -> None:
        """
        Writes the batches taken: together where they allow it, and one at a time
        where they do not or where the write of them together failed.

        Args:
            taken: The batches, in the order they arrived. It is empty at the end.
            egress_queue: The queue that later batches wait in.
        """
        backlog = _Backlog(taken, egress_queue)
        while taken:
            held = len(taken)
            group: list = []
            runs: list[_Run] = []
            keyless: list[int] = []
            while taken and self._joined_columns:
                plain = self._plain_runs(taken[0])
                if plain is None:
                    break
                group.append(taken.popleft())
                runs += plain[0]
                keyless.append(plain[1])
            error = await self._write_joined(runs, backlog) if group else None
            if group and error is None:
                # The end of the run may have dropped the batches behind these too
                self.active_tasks -= held - len(taken)
                for skipped in keyless:
                    warn_skipped(self, Counter(no_key=skipped), "__table__")
                continue
            taken.extendleft(reversed(group))
            lost = self.lost_records
            for _ in range(len(group) or 1):
                if taken:
                    held = len(taken)
                    await self._write_batch(taken.popleft(), backlog)
                    # A fall in the count tells the teardown that the sink goes on
                    self.active_tasks -= held - len(taken)
            if (
                error is not None
                and self.lost_records == lost
                and not is_temporary_postgres_error(error)
            ):
                # The rows were good, so it is COPY that the table refuses, as it does
                # for a row whose key exists or for a table with row-level security
                self._copies = False

    async def _write_forever(self, egress_queue: queue.Queue) -> None:
        """Writes the batches of the queue until the task is cancelled."""
        self.active_tasks = 0
        try:
            while True:
                try:
                    taken = self._take(egress_queue)
                except queue.Empty:
                    # Yield to the event loop if the queue is empty
                    await asyncio.sleep(0.1)
                    continue
                await self._write_taken(taken, egress_queue)
        finally:
            self.active_tasks = 0
