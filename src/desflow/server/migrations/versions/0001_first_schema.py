"""The first schema: simulations, versions, schedules, runs and parameter changes.

It imports nothing from desflow, so a later change to the server cannot change what
this revision made.
"""

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision = "0001"
down_revision = None

_TIME = sa.DateTime(timezone=True)
_JSON = sa.JSON().with_variant(postgresql.JSONB(), "postgresql")
_KEY = sa.BigInteger().with_variant(sa.Integer(), "sqlite")
_ACTIVE = "status IN ('queued', 'starting', 'running', 'stopping')"
_TRANSITIONS = [
    ("queued", "starting"),
    ("queued", "cancelled"),
    ("queued", "lost"),
    ("starting", "running"),
    ("starting", "failed"),
    ("starting", "stopping"),
    ("starting", "lost"),
    ("running", "finished"),
    ("running", "failed"),
    ("running", "stopping"),
    ("running", "lost"),
    ("stopping", "stopped"),
    ("stopping", "failed"),
    ("stopping", "lost"),
]
_SQLITE_TRIGGER = """
CREATE TRIGGER runs_status_transition BEFORE UPDATE OF status ON runs
WHEN NEW.status <> OLD.status AND NOT EXISTS (
    SELECT 1 FROM run_transitions
    WHERE from_status = OLD.status AND to_status = NEW.status)
BEGIN
    SELECT RAISE(ABORT, 'this run status change is not allowed');
END
"""
_POSTGRESQL_FUNCTION = """
CREATE FUNCTION check_run_transition() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.status IS DISTINCT FROM OLD.status AND NOT EXISTS (
        SELECT 1 FROM run_transitions
        WHERE from_status = OLD.status AND to_status = NEW.status
    ) THEN
        RAISE EXCEPTION 'run %: % to % is not allowed',
            OLD.run_id, OLD.status, NEW.status;
    END IF;
    RETURN NEW;
END
$$
"""
_POSTGRESQL_TRIGGER = """
CREATE TRIGGER runs_status_transition BEFORE UPDATE OF status ON runs
    FOR EACH ROW EXECUTE FUNCTION check_run_transition()
"""


def _current_version_key() -> sa.ForeignKeyConstraint:
    return sa.ForeignKeyConstraint(
        ["name", "current_version"],
        ["simulation_versions.simulation", "simulation_versions.version"],
        name="simulations_current_version_fk",
        deferrable=True,
        initially="DEFERRED",
    )


def upgrade() -> None:
    """Makes every table, the status trigger and the rows it reads."""
    sqlite = op.get_bind().dialect.name == "sqlite"
    op.create_table(
        "simulations",
        sa.Column("name", sa.Text, primary_key=True),
        sa.Column("kind", sa.Text, nullable=False),
        sa.Column("current_version", sa.Text),
        sa.Column("created_at", _TIME, nullable=False),
        sa.Column("updated_at", _TIME, nullable=False),
        sa.Column("deleted_at", _TIME),
        sa.CheckConstraint("kind IN ('yaml', 'python')", name="simulations_kind"),
        # SQLite cannot add a key to a table later, and does not mind that the other
        # table is not there yet
        *([_current_version_key()] if sqlite else []),
    )
    op.create_table(
        "simulation_versions",
        sa.Column(
            "simulation", sa.Text, sa.ForeignKey("simulations.name"), primary_key=True
        ),
        sa.Column("version", sa.Text, primary_key=True),
        sa.Column("files", _JSON, nullable=False),
        sa.Column("entry_file", sa.Text, nullable=False),
        sa.Column("parse_status", sa.Text, nullable=False),
        sa.Column("parse_error", sa.Text),
        sa.Column("sim_id", sa.Text),
        sa.Column("factor", sa.Double),
        sa.Column("until_seconds", sa.Double),
        sa.Column("registry_paths", _JSON),
        sa.Column("explain", _JSON),
        sa.Column("detected_at", _TIME, nullable=False),
        sa.Column("parsed_at", _TIME),
        sa.CheckConstraint(
            "entry_file IN ('main.yaml', 'main.py')", name="versions_entry_file"
        ),
        sa.CheckConstraint(
            "parse_status IN ('pending', 'ok', 'error')", name="versions_parse_status"
        ),
        sa.CheckConstraint(
            "(parse_status = 'ok') = "
            "(registry_paths IS NOT NULL AND sim_id IS NOT NULL)",
            name="versions_ok_has_paths",
        ),
        sa.CheckConstraint(
            "(parse_status = 'error') = (parse_error IS NOT NULL)",
            name="versions_error_has_text",
        ),
    )
    if not sqlite:
        op.create_foreign_key(
            "simulations_current_version_fk",
            "simulations",
            "simulation_versions",
            ["name", "current_version"],
            ["simulation", "version"],
            deferrable=True,
            initially="DEFERRED",
        )
    op.create_table(
        "schedules",
        sa.Column("schedule_id", _KEY, primary_key=True),
        sa.Column("name", sa.Text, nullable=False, unique=True),
        sa.Column(
            "simulation", sa.Text, sa.ForeignKey("simulations.name"), nullable=False
        ),
        sa.Column("version", sa.Text),
        sa.Column("cron", sa.Text, nullable=False),
        sa.Column("timezone", sa.Text, nullable=False),
        sa.Column("params", _JSON, nullable=False),
        sa.Column("until_seconds", sa.Double),
        sa.Column("factor", sa.Double),
        sa.Column("seed", sa.BigInteger),
        sa.Column("logical_start_time", sa.Text),
        sa.Column("go_live_at", sa.Text),
        sa.Column("enabled", sa.Boolean, nullable=False),
        sa.Column("overlap", sa.Text, nullable=False),
        sa.Column("catchup", sa.Text, nullable=False),
        sa.Column("max_catchup", sa.Integer, nullable=False),
        sa.Column("last_due_at", _TIME),
        sa.Column("next_run_at", _TIME),
        sa.Column("last_error", sa.Text),
        sa.Column("created_by", sa.Text),
        sa.Column("created_at", _TIME, nullable=False),
        sa.Column("updated_at", _TIME, nullable=False),
        sa.ForeignKeyConstraint(
            ["simulation", "version"],
            ["simulation_versions.simulation", "simulation_versions.version"],
            name="schedules_version_fk",
        ),
        sa.CheckConstraint("until_seconds > 0", name="schedules_until"),
        sa.CheckConstraint("factor >= 0", name="schedules_factor"),
        sa.CheckConstraint(
            "overlap IN ('skip', 'allow', 'replace')", name="schedules_overlap"
        ),
        sa.CheckConstraint(
            "catchup IN ('none', 'latest', 'all')", name="schedules_catchup"
        ),
        sa.CheckConstraint(
            "max_catchup BETWEEN 1 AND 1000", name="schedules_max_catchup"
        ),
        sa.CheckConstraint(
            "NOT enabled OR next_run_at IS NOT NULL", name="schedules_enabled_has_next"
        ),
        sqlite_autoincrement=True,
    )
    op.create_index(
        "schedules_due",
        "schedules",
        ["next_run_at"],
        sqlite_where=sa.text("enabled"),
        postgresql_where=sa.text("enabled"),
    )
    op.create_table(
        "runs",
        sa.Column("run_id", sa.Uuid, primary_key=True),
        sa.Column("simulation", sa.Text, nullable=False),
        sa.Column("version", sa.Text, nullable=False),
        sa.Column("status", sa.Text, nullable=False),
        sa.Column("params", _JSON, nullable=False),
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
            _KEY,
            sa.ForeignKey("schedules.schedule_id", ondelete="SET NULL"),
        ),
        sa.Column("scheduled_for", _TIME),
        sa.Column("one_at_a_time", sa.Boolean, nullable=False),
        sa.Column("pid", sa.Integer),
        sa.Column("created_at", _TIME, nullable=False),
        sa.Column("started_at", _TIME),
        sa.Column("sim_ts", sa.Double),
        sa.Column("last_step_at", _TIME),
        sa.Column("stop_requested_at", _TIME),
        sa.Column("ended_at", _TIME),
        sa.Column("changes_not_stored", sa.Integer, nullable=False),
        sa.Column("failure_sent_at", _TIME),
        sa.Column("exit_code", sa.Integer),
        sa.Column("error", sa.Text),
        sa.ForeignKeyConstraint(
            ["simulation", "version"],
            ["simulation_versions.simulation", "simulation_versions.version"],
            name="runs_version_fk",
        ),
        sa.UniqueConstraint("schedule_id", "scheduled_for", name="runs_due_once"),
        sa.CheckConstraint(
            "status IN ('queued', 'starting', 'running', 'stopping', "
            "'finished', 'failed', 'stopped', 'cancelled', 'lost')",
            name="runs_status",
        ),
        sa.CheckConstraint("until_seconds > 0", name="runs_until"),
        sa.CheckConstraint("factor >= 0", name="runs_factor"),
        sa.CheckConstraint(f"(ended_at IS NULL) = ({_ACTIVE})", name="runs_ended"),
    )
    op.create_index(
        "runs_schedule_active",
        "runs",
        ["schedule_id"],
        sqlite_where=sa.text(_ACTIVE),
        postgresql_where=sa.text(_ACTIVE),
    )
    op.create_index("runs_simulation_created", "runs", ["simulation", "created_at"])
    op.create_index("runs_created", "runs", ["created_at"])
    transitions = op.create_table(
        "run_transitions",
        sa.Column("from_status", sa.Text, primary_key=True),
        sa.Column("to_status", sa.Text, primary_key=True),
    )
    op.bulk_insert(
        transitions,
        [{"from_status": old, "to_status": new} for old, new in _TRANSITIONS],
    )
    if sqlite:
        op.execute(_SQLITE_TRIGGER)
    else:
        op.execute(_POSTGRESQL_FUNCTION)
        op.execute(_POSTGRESQL_TRIGGER)
    op.create_table(
        "param_changes",
        sa.Column("change_id", _KEY, primary_key=True),
        sa.Column(
            "run_id",
            sa.Uuid,
            sa.ForeignKey("runs.run_id", ondelete="CASCADE"),
            nullable=False,
        ),
        sa.Column("applied_at", _TIME, nullable=False),
        sa.Column("sim_ts", sa.Double, nullable=False),
        sa.Column("path", sa.Text, nullable=False),
        sa.Column("old_value", _JSON),
        sa.Column("new_value", _JSON, nullable=False),
        sa.Column("source", sa.Text, nullable=False),
        sa.Column("actor", sa.Text),
        sa.Column("reason", sa.Text),
        sa.CheckConstraint(
            "source IN ('user', 'scenario', 'schedule', 'ingress', 'model')",
            name="param_changes_source",
        ),
        sqlite_autoincrement=True,
    )
    op.create_index("param_changes_run", "param_changes", ["run_id", "change_id"])
