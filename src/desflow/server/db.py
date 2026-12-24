"""The database: its tables, its connections and everything that differs by database.

Each write is one `UnitOfWork`, which commits or rolls back as a whole.
"""

import contextlib
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, AsyncIterator, Callable, List, Optional

import sqlalchemy as sa
from sqlalchemy.dialects import postgresql
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine, create_async_engine

metadata = sa.MetaData()


class UtcDateTime(sa.TypeDecorator):
    """A time with its zone. SQLite stores none, so a time is written in UTC and read
    back with UTC."""

    impl = sa.DateTime(timezone=True)
    cache_ok = True

    def process_bind_param(self, value: Any, dialect: Any) -> Any:
        """The time in UTC, as the database stores it.

        Args:
            value: The time, with a zone, or None.
            dialect: The dialect of the database.
        """
        if value is None:
            return None
        if value.tzinfo is None:
            raise ValueError(f"{value!r} has no time zone")
        utc = value.astimezone(timezone.utc)
        return utc.replace(tzinfo=None) if dialect.name == "sqlite" else utc

    def process_result_value(self, value: Any, dialect: Any) -> Any:
        """The time as read, with its zone.

        Args:
            value: The time the database gave, or None.
            dialect: The dialect of the database.
        """
        if value is None or value.tzinfo is not None:
            return value
        return value.replace(tzinfo=timezone.utc)


Json = sa.JSON(none_as_null=True).with_variant(
    postgresql.JSONB(none_as_null=True), "postgresql"
)
# A change's new value is never missing, so None in it is the JSON value null
JsonValue = sa.JSON().with_variant(postgresql.JSONB(), "postgresql")
# SQLite numbers only a column whose type is INTEGER
Identity = sa.BigInteger().with_variant(sa.Integer(), "sqlite")
RunId = sa.Uuid(as_uuid=False)

simulations = sa.Table(
    "simulations",
    metadata,
    sa.Column("name", sa.Text, primary_key=True),
    sa.Column("kind", sa.Text, nullable=False),
    sa.Column("current_version", sa.Text),
    sa.Column("created_at", UtcDateTime, nullable=False),
    sa.Column("updated_at", UtcDateTime, nullable=False),
    sa.Column("deleted_at", UtcDateTime),
    sa.CheckConstraint("kind IN ('yaml', 'python')", name="simulations_kind"),
    sa.ForeignKeyConstraint(
        ["name", "current_version"],
        ["simulation_versions.simulation", "simulation_versions.version"],
        name="simulations_current_version_fk",
        deferrable=True,
        initially="DEFERRED",
        use_alter=True,
    ),
)

versions = sa.Table(
    "simulation_versions",
    metadata,
    sa.Column("simulation", sa.ForeignKey("simulations.name"), primary_key=True),
    sa.Column("version", sa.Text, primary_key=True),
    sa.Column("files", Json, nullable=False),
    sa.Column("entry_file", sa.Text, nullable=False),
    sa.Column("parse_status", sa.Text, nullable=False),
    sa.Column("parse_error", sa.Text),
    sa.Column("sim_id", sa.Text),
    sa.Column("factor", sa.Double),
    sa.Column("until_seconds", sa.Double),
    sa.Column("registry_paths", Json),
    sa.Column("explain", Json),
    sa.Column("detected_at", UtcDateTime, nullable=False),
    sa.Column("parsed_at", UtcDateTime),
)

schedules = sa.Table(
    "schedules",
    metadata,
    sa.Column("schedule_id", Identity, primary_key=True),
    sa.Column("name", sa.Text, nullable=False, unique=True),
    sa.Column("simulation", sa.ForeignKey("simulations.name"), nullable=False),
    sa.Column("version", sa.Text),
    sa.Column("cron", sa.Text, nullable=False),
    sa.Column("timezone", sa.Text, nullable=False),
    sa.Column("params", Json, nullable=False),
    sa.Column("until_seconds", sa.Double),
    sa.Column("factor", sa.Double),
    sa.Column("seed", sa.BigInteger),
    sa.Column("logical_start_time", sa.Text),
    sa.Column("go_live_at", sa.Text),
    sa.Column("enabled", sa.Boolean, nullable=False),
    sa.Column("overlap", sa.Text, nullable=False),
    sa.Column("catchup", sa.Text, nullable=False),
    sa.Column("max_catchup", sa.Integer, nullable=False),
    sa.Column("last_due_at", UtcDateTime),
    sa.Column("next_run_at", UtcDateTime),
    sa.Column("last_error", sa.Text),
    sa.Column("created_by", sa.Text),
    sa.Column("created_at", UtcDateTime, nullable=False),
    sa.Column("updated_at", UtcDateTime, nullable=False),
    sa.ForeignKeyConstraint(
        ["simulation", "version"],
        ["simulation_versions.simulation", "simulation_versions.version"],
        name="schedules_version_fk",
    ),
    sa.Index("schedules_due", "next_run_at"),
    sqlite_autoincrement=True,
)

runs = sa.Table(
    "runs",
    metadata,
    sa.Column("run_id", RunId, primary_key=True),
    sa.Column("simulation", sa.Text, nullable=False),
    sa.Column("version", sa.Text, nullable=False),
    sa.Column("status", sa.Text, nullable=False),
    sa.Column("params", Json, nullable=False),
    sa.Column("until_seconds", sa.Double),
    sa.Column("factor", sa.Double),
    sa.Column("logical_start_time", sa.Text),
    sa.Column("go_live_at", sa.Text),
    sa.Column("seed", sa.BigInteger),
    sa.Column("started_by", sa.Text, nullable=False),
    sa.Column("actor", sa.Text),
    sa.Column("reason", sa.Text),
    sa.Column("request_key", sa.Text, unique=True),
    sa.Column(
        "schedule_id",
        Identity,
        sa.ForeignKey("schedules.schedule_id", ondelete="SET NULL"),
    ),
    sa.Column("scheduled_for", UtcDateTime),
    sa.Column("one_at_a_time", sa.Boolean, nullable=False),
    sa.Column("pid", sa.Integer),
    sa.Column("created_at", UtcDateTime, nullable=False),
    sa.Column("started_at", UtcDateTime),
    sa.Column("sim_ts", sa.Double),
    sa.Column("last_step_at", UtcDateTime),
    sa.Column("stop_requested_at", UtcDateTime),
    sa.Column("ended_at", UtcDateTime),
    sa.Column("changes_not_stored", sa.Integer, nullable=False),
    sa.Column("failure_sent_at", UtcDateTime),
    sa.Column("exit_code", sa.Integer),
    sa.Column("error", sa.Text),
    sa.ForeignKeyConstraint(
        ["simulation", "version"],
        ["simulation_versions.simulation", "simulation_versions.version"],
        name="runs_version_fk",
    ),
    sa.UniqueConstraint("schedule_id", "scheduled_for", name="runs_due_once"),
    sa.Index("runs_schedule_active", "schedule_id"),
    sa.Index("runs_simulation_created", "simulation", "created_at"),
    sa.Index("runs_created", "created_at"),
)

run_transitions = sa.Table(
    "run_transitions",
    metadata,
    sa.Column("from_status", sa.Text, primary_key=True),
    sa.Column("to_status", sa.Text, primary_key=True),
)

param_changes = sa.Table(
    "param_changes",
    metadata,
    sa.Column("change_id", Identity, primary_key=True),
    sa.Column(
        "run_id",
        RunId,
        sa.ForeignKey("runs.run_id", ondelete="CASCADE"),
        nullable=False,
    ),
    sa.Column("applied_at", UtcDateTime, nullable=False),
    sa.Column("sim_ts", sa.Double, nullable=False),
    sa.Column("path", sa.Text, nullable=False),
    sa.Column("old_value", JsonValue),
    sa.Column("new_value", JsonValue, nullable=False),
    sa.Column("source", sa.Text, nullable=False),
    sa.Column("actor", sa.Text),
    sa.Column("reason", sa.Text),
    sa.Index("param_changes_run", "run_id", "change_id"),
    sqlite_autoincrement=True,
)


def utc_now() -> datetime:
    """The time now, with its zone."""
    return datetime.now(timezone.utc)


class UnitOfWork:
    """One transaction that writes, and what is done once it has been committed.

    Attributes:
        connection: The connection the repositories write through.
    """

    def __init__(self, connection: AsyncConnection):
        self.connection = connection
        self._after: List[Callable[[], None]] = []

    def after_commit(self, call: Callable[[], None]) -> None:
        """Calls a function once the transaction is committed, and not at all when it
        is rolled back.

        Args:
            call: The function, which returns at once.
        """
        self._after.append(call)

    @contextlib.asynccontextmanager
    async def savepoint(self) -> AsyncIterator[None]:
        """A part of the transaction that can be undone alone, with the functions it
        queued for after the commit."""
        before = len(self._after)
        try:
            async with self.connection.begin_nested():
                yield
        except BaseException:
            del self._after[before:]
            raise

    def _committed(self) -> None:
        for call in self._after:
            call()


class Database:
    """The server's database.

    Args:
        url: A SQLAlchemy async URL.
    """

    def __init__(self, url: str):
        self.engine: AsyncEngine = create_async_engine(
            url, json_serializer=_to_json, connect_args={"timeout": 5}
        )
        sa.event.listen(self.engine.sync_engine, "connect", _on_connect)
        sa.event.listen(self.engine.sync_engine, "begin", _on_begin)
        self._writes = self.engine.execution_options(writes=True)

    @contextlib.asynccontextmanager
    async def write(self) -> AsyncIterator[UnitOfWork]:
        """A transaction that writes. On SQLite writers take turns from its start, so
        what one reads is still true when it writes."""
        async with self._writes.begin() as connection:
            work = UnitOfWork(connection)
            yield work
        work._committed()

    @contextlib.asynccontextmanager
    async def read(self) -> AsyncIterator[AsyncConnection]:
        """A connection that only reads, which no writer holds up."""
        async with self.engine.connect() as connection:
            yield connection

    async def migrate(self) -> None:
        """Brings the schema to the newest revision, from an empty database or an
        older one."""
        async with self._writes.begin() as connection:
            await connection.run_sync(_upgrade)

    async def close(self) -> None:
        """Closes every connection."""
        await self.engine.dispose()


def open_database(url: str) -> Database:
    """The database at a URL, whose folder is made when it is missing.

    Args:
        url: A SQLAlchemy async URL.
    """
    path = sa.make_url(url).database
    if path:
        Path(path).parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    return Database(url)


def _to_json(value: Any) -> str:
    import orjson

    options = orjson.OPT_NON_STR_KEYS | orjson.OPT_SERIALIZE_NUMPY
    return orjson.dumps(value, default=str, option=options).decode()


def _on_connect(connection: Any, record: Any) -> None:
    # The driver's own transaction handling is off, because it starts a transaction
    # only at the first write; `_on_begin` starts each one
    connection.isolation_level = None
    cursor = connection.cursor()
    for setting in ("foreign_keys=ON", "journal_mode=WAL", "busy_timeout=5000"):
        cursor.execute(f"PRAGMA {setting}")
    cursor.close()


def _on_begin(connection: Any) -> None:
    writes = connection.get_execution_options().get("writes", False)
    connection.exec_driver_sql("BEGIN IMMEDIATE" if writes else "BEGIN")


def _upgrade(connection: Any, revision: Optional[str] = "head") -> None:
    from alembic import command
    from alembic.config import Config

    config = Config()
    config.set_main_option("script_location", "desflow.server:migrations")
    config.attributes["connection"] = connection
    command.upgrade(config, revision or "head")
