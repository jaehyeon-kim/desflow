"""The database: its tables, its connections and everything that differs by database.

Each write is one `UnitOfWork`, which commits or rolls back as a whole.
"""

import asyncio
import contextlib
import logging
from datetime import datetime, timezone
from pathlib import Path
from typing import (
    Any,
    AsyncIterator,
    Awaitable,
    Callable,
    Dict,
    List,
    Optional,
    TypeVar,
    Union,
)

import sqlalchemy as sa
from sqlalchemy.dialects import postgresql
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine, create_async_engine
from sqlalchemy.pool import NullPool

from desflow.server.errors import ConfigError

logger = logging.getLogger(__name__)

# How long a connection and a statement may take, in seconds. The second is shorter than
# the time after which a silent worker loses its runs
CONNECT_LIMIT = 5.0
STATEMENT_LIMIT = 20.0

T = TypeVar("T")
metadata = sa.MetaData()
# The key of the advisory lock that PostgreSQL holds during a migration
MIGRATION_LOCK = 1_684_370_291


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


class ModelText(sa.TypeDecorator):
    """A text that comes from a model or its log. PostgreSQL stores no NUL character, so
    each is replaced."""

    impl = sa.Text
    cache_ok = True

    def process_bind_param(self, value: Any, dialect: Any) -> Any:
        """The text without NUL characters.

        Args:
            value: The text, or None.
            dialect: The dialect of the database.
        """
        return value if value is None else value.replace("\0", _NO_NUL)


_NO_NUL = "\ufffd"
Json = sa.JSON(none_as_null=True).with_variant(
    postgresql.JSONB(none_as_null=True), "postgresql"
)
# A change's new value is never missing, so None in it is the JSON value null
JsonValue = sa.JSON().with_variant(postgresql.JSONB(), "postgresql")
# 64 bits on both. SQLite numbers only a column whose type is INTEGER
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
    # How many runs it has had, deleted ones included
    sa.Column("run_count", sa.Integer, nullable=False, server_default="0"),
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
    sa.Column("parse_error", ModelText),
    sa.Column("sim_id", ModelText),
    sa.Column("factor", sa.Double),
    sa.Column("until_seconds", sa.Double),
    sa.Column("registry_paths", Json),
    sa.Column("explain", Json),
    sa.Column("pattern", Json),
    sa.Column("evaluation", Json),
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
    sa.Column("last_error", ModelText),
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
    sa.Column("changes_not_stored", Identity, nullable=False),
    sa.Column("failure_sent_at", UtcDateTime),
    sa.Column("exit_code", sa.Integer),
    sa.Column("error", ModelText),
    # Counts the runs of its simulation from 1
    sa.Column("number", sa.Integer, nullable=False, server_default="0"),
    sa.Column("worker_id", sa.Text),
    sa.ForeignKeyConstraint(
        ["simulation", "version"],
        ["simulation_versions.simulation", "simulation_versions.version"],
        name="runs_version_fk",
    ),
    sa.UniqueConstraint("schedule_id", "scheduled_for", name="runs_due_once"),
    sa.Index("runs_schedule_active", "schedule_id"),
    sa.Index("runs_simulation_created", "simulation", "created_at"),
    sa.Index("runs_created", "created_at"),
    sa.Index("runs_number", "simulation", "number", unique=True),
    sa.Index("runs_queue", "created_at"),
    sa.Index("runs_active", "status"),
    sa.Index("runs_ended", "ended_at"),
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
    sa.Column("path", ModelText, nullable=False),
    sa.Column("old_value", JsonValue),
    sa.Column("new_value", JsonValue, nullable=False),
    sa.Column("source", sa.Text, nullable=False),
    sa.Column("actor", sa.Text),
    sa.Column("reason", sa.Text),
    # The one key of a mapping variable that changed, whose values the two above are
    sa.Column("key", ModelText),
    sa.Column("removed", sa.Boolean, nullable=False, server_default=sa.false()),
    sa.Index("param_changes_run", "run_id", "change_id"),
    sqlite_autoincrement=True,
)

# The tables of `desflow worker`, which only the `postgres` executor uses. Their SQL
# is in worker_tables.py
workers = sa.Table(
    "workers",
    metadata,
    sa.Column("worker_id", sa.Text, primary_key=True),
    sa.Column("host", sa.Text, nullable=False),
    sa.Column("pid", sa.Integer, nullable=False),
    sa.Column("max_runs", sa.Integer, nullable=False),
    sa.Column("started_at", UtcDateTime, nullable=False),
    sa.Column("last_heartbeat", UtcDateTime, nullable=False),
)

change_requests = sa.Table(
    "change_requests",
    metadata,
    sa.Column("request_id", Identity, primary_key=True),
    sa.Column(
        "run_id",
        RunId,
        sa.ForeignKey("runs.run_id", ondelete="CASCADE"),
        nullable=False,
    ),
    sa.Column("payload", Json, nullable=False),
    sa.Column("created_at", UtcDateTime, nullable=False),
    sa.Column("done_at", UtcDateTime),
    sa.Column("result", Json),
    sa.Index("change_requests_open", "run_id", "request_id"),
    sqlite_autoincrement=True,
)

run_messages = sa.Table(
    "run_messages",
    metadata,
    sa.Column("run_id", RunId, primary_key=True),
    sa.Column("number", sa.BigInteger, primary_key=True, autoincrement=False),
    sa.Column("written_at", UtcDateTime, nullable=False),
    # `after`, the number of the last item before them, and the `messages`
    # Not JSONB, which would change the order of the keys of each record
    sa.Column("content", sa.JSON, nullable=False),
)


secrets = sa.Table(
    "secrets",
    metadata,
    sa.Column("name", sa.Text, primary_key=True),
    sa.Column("simulations", Json, nullable=False),
    # Encrypted: the name, the simulations and the value
    sa.Column("content", sa.Text, nullable=False),
    sa.Column("created_at", UtcDateTime, nullable=False),
    sa.Column("updated_at", UtcDateTime, nullable=False),
    sa.Column("updated_by", sa.Text),
)


# An evaluation of an AI agent, which is a run that waits for the agent's calls
evaluations = sa.Table(
    "evaluations",
    metadata,
    sa.Column(
        "run_id",
        RunId,
        sa.ForeignKey("runs.run_id", ondelete="CASCADE"),
        primary_key=True,
    ),
    sa.Column("token_hash", sa.Text, nullable=False),
    # `none` when nothing is wrong
    sa.Column("fault", sa.Text, nullable=False),
    # Counted from the start of the run
    sa.Column("fault_at", sa.Double),
    sa.Column("status", sa.Text, nullable=False),
    # The values the agent has set, by path
    sa.Column("held", Json, nullable=False),
    # Whether the agent was told to call `advance` again for the end of its last step
    sa.Column("step_not_seen", sa.Boolean, nullable=False),
    # The number of the last command, and of the last one the run has carried out
    sa.Column("asked", sa.Integer, nullable=False),
    sa.Column("seen", sa.Integer, nullable=False),
    # What the agent sees since then. As text, so its bytes stay the same
    sa.Column("observation", ModelText),
    sa.Column("calls", sa.Integer, nullable=False),
    sa.Column("last_call_at", UtcDateTime),
    sa.Column("answer", Json),
    sa.Column("measured", sa.Double),
    sa.Column("score", sa.Double),
    sa.Column("parts", Json),
    sa.Column("ended_at", UtcDateTime),
    sa.CheckConstraint(
        "status IN ('open', 'answered', 'expired', 'void')", name="evaluations_status"
    ),
    sa.Index("evaluations_status", "status"),
)

evaluation_calls = sa.Table(
    "evaluation_calls",
    metadata,
    sa.Column("call_id", Identity, primary_key=True),
    sa.Column(
        "run_id",
        RunId,
        sa.ForeignKey("runs.run_id", ondelete="CASCADE"),
        nullable=False,
    ),
    sa.Column("called_at", UtcDateTime, nullable=False),
    sa.Column("tool", sa.Text, nullable=False),
    sa.Column("arguments", Json, nullable=False),
    sa.Column("answer", ModelText, nullable=False),
    sa.Column("refused", sa.Boolean, nullable=False),
    sa.Index("evaluation_calls_run", "run_id", "call_id"),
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


def connection_settings(
    url: Union[str, sa.URL], statements: bool = True
) -> Dict[str, Any]:
    """How long the driver waits. A connection that dies without a word, as after a
    failover, would otherwise be waited for without end.

    Args:
        url: The database's URL.
        statements: Whether a statement has a limit too, on PostgreSQL.
    """
    settings: Dict[str, Any] = {"timeout": CONNECT_LIMIT}
    if statements and sa.make_url(url).get_backend_name() == "postgresql":
        settings["command_timeout"] = STATEMENT_LIMIT
    return settings


class Database:
    """The server's database.

    Args:
        url: A SQLAlchemy async URL.
    """

    def __init__(self, url: str):
        self.engine: AsyncEngine = create_async_engine(
            url,
            json_serializer=_to_json,
            connect_args=connection_settings(url),
            # A connection that the server has closed is replaced and not used
            pool_pre_ping=True,
        )
        self.is_postgres = self.engine.dialect.name == "postgresql"
        if not self.is_postgres:
            sa.event.listen(self.engine.sync_engine, "connect", _on_connect)
            sa.event.listen(self.engine.sync_engine, "begin", _on_begin)
        self._writes = self.engine.execution_options(writes=True)
        self._turn = asyncio.Lock()

    @contextlib.asynccontextmanager
    async def write(self) -> AsyncIterator[UnitOfWork]:
        """A transaction that writes. The writers of this process take turns from its
        start, so what one reads is still true when it writes. On SQLite those of other
        processes do too; on PostgreSQL the rows that a worker also writes need a lock.
        """
        async with self._turn, self._writes.begin() as connection:
            work = UnitOfWork(connection)
            yield work
        work._committed()

    @contextlib.asynccontextmanager
    async def read(self) -> AsyncIterator[AsyncConnection]:
        """A connection that only reads, which no writer holds up."""
        async with self.engine.connect() as connection:
            yield connection

    async def create_missing(self) -> None:
        """Creates the PostgreSQL database when its server does not have it, which needs
        the right to create databases.

        Raises:
            ConfigError: If it cannot be reached or created.
        """
        try:
            async with self.read():
                return
        except Exception as exc:
            if not is_missing(exc):
                raise ConfigError(
                    f"the database cannot be used: {reason_of(exc)}"
                ) from exc
        name = self.engine.url.database or ""
        admin = create_async_engine(
            self.engine.url.set(database="postgres"),
            poolclass=NullPool,
            isolation_level="AUTOCOMMIT",
            connect_args=connection_settings(self.engine.url),
        )
        try:
            async with admin.connect() as connection:
                quoted = '"' + name.replace('"', '""') + '"'
                await connection.exec_driver_sql(f"CREATE DATABASE {quoted}")
        except Exception as exc:
            raise ConfigError(
                f"the database {name!r} does not exist and cannot be created: "
                f"{reason_of(exc)}"
            ) from exc
        logger.info("The database %r has been created.", name)

    async def migrate(self) -> None:
        """Brings the schema to the newest revision, from an empty database or an
        older one.

        Raises:
            ConfigError: If a newer version of desflow has migrated the database.
        """
        if not self.is_postgres:
            async with self._writes.begin() as connection:
                await connection.run_sync(_upgrade)
            return
        # A change of a large table can take longer than any other statement
        engine = create_async_engine(
            self.engine.url,
            poolclass=NullPool,
            connect_args=connection_settings(self.engine.url, statements=False),
        )
        async with engine.begin() as connection:
            # `desflow clean` can start at the same moment
            await connection.execute(
                sa.select(sa.func.pg_advisory_xact_lock(MIGRATION_LOCK))
            )
            await connection.run_sync(_upgrade)

    async def is_ready(self) -> bool:
        """Whether the schema is this version's, for a worker, which leaves migrations
        to the server.

        Raises:
            ConfigError: If a newer version of desflow has migrated the database.
        """
        async with self.read() as connection:
            revision = await connection.run_sync(_revision)
        _check_known(revision)
        return revision == _script().get_current_head()

    async def close(self) -> None:
        """Closes every connection."""
        await self.engine.dispose()


def open_database(url: str) -> Database:
    """The database at a URL, whose folder is made when it is missing.

    Args:
        url: A SQLAlchemy async URL.

    Raises:
        ConfigError: If the database's driver is not installed.
    """
    parts = sa.make_url(url)
    if parts.database and parts.get_backend_name() == "sqlite":
        Path(parts.database).parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    try:
        return Database(url)
    except ImportError:
        raise ConfigError(
            "a PostgreSQL database needs the postgres extra. Install it with "
            "pip install 'desflow[server,postgres]'"
        ) from None


def is_missing(exc: BaseException) -> bool:
    """Whether an error says that the PostgreSQL server has no database of this name.

    Args:
        exc: The error of a connection.
    """
    found = getattr(exc, "orig", None) or exc
    return getattr(found, "sqlstate", None) == "3D000"


def is_outage(exc: BaseException) -> bool:
    """Whether an error says that the database cannot be used now, so that the same
    write can work later.

    Args:
        exc: The error of a read or a write.
    """
    if isinstance(exc, (sa.exc.OperationalError, sa.exc.InterfaceError, OSError)):
        return True  # a refused connection is an OSError with asyncpg
    if not isinstance(exc, sa.exc.DBAPIError):
        return False
    # A connection error, a full disk or memory, or a server that shuts down
    state = getattr(exc.orig, "sqlstate", None) or ""
    return exc.connection_invalidated or state[:2] in ("08", "53", "57")


def reason_of(exc: BaseException) -> str:
    """What an error says, or its type when it says nothing, as one of a time limit.

    Args:
        exc: The error.
    """
    return str(exc) or type(exc).__name__


async def patient(work: Callable[[], Awaitable[T]], what: str) -> T:
    """Calls a function that uses the database, again each second while the database
    cannot be used.

    Args:
        work: The function, which starts from the beginning at each call.
        what: What it does, for the log.
    """
    waiting = False
    while True:
        try:
            return await work()
        except Exception as exc:
            if not is_outage(exc):
                raise
            if not waiting:
                logger.warning("%s waits for the database: %s", what, reason_of(exc))
            waiting = True
        await asyncio.sleep(1.0)


def _to_json(value: Any) -> str:
    import orjson

    options = orjson.OPT_NON_STR_KEYS | orjson.OPT_SERIALIZE_NUMPY
    data = orjson.dumps(value, default=str, option=options)
    if b"\\u0000" in data:
        data = orjson.dumps(_without_nul(orjson.loads(data)))
    return data.decode()


def _without_nul(value: Any) -> Any:
    if isinstance(value, str):
        return value.replace("\0", _NO_NUL)
    if isinstance(value, list):
        return [_without_nul(item) for item in value]
    if isinstance(value, dict):
        return {_without_nul(key): _without_nul(item) for key, item in value.items()}
    return value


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


def _config() -> Any:
    from alembic.config import Config

    config = Config()
    config.set_main_option("script_location", "desflow.server:migrations")
    return config


def _script() -> Any:
    from alembic.script import ScriptDirectory

    return ScriptDirectory.from_config(_config())


def _revision(connection: Any) -> Optional[str]:
    """The revision of a database's schema, or None for an empty one."""
    from alembic.runtime.migration import MigrationContext

    return MigrationContext.configure(connection).get_current_revision()


def _check_known(revision: Optional[str]) -> None:
    """Refuses a revision that only a newer version of desflow knows."""
    known = {one.revision for one in _script().walk_revisions()}
    if revision is not None and revision not in known:
        raise ConfigError(
            "a newer version of desflow has changed this database. Use the same "
            "version of desflow for the server and every worker"
        )


def _upgrade(connection: Any, revision: Optional[str] = "head") -> None:
    from alembic import command

    _check_known(_revision(connection))
    config = _config()
    config.attributes["connection"] = connection
    command.upgrade(config, revision or "head")
