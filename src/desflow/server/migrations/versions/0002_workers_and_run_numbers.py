"""The second schema: a number for each run of a simulation, and the tables through which
the server and its workers talk. On SQLite those tables stay empty.
"""

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision = "0002"
down_revision = "0001"

_TIME = sa.DateTime(timezone=True)
_JSON = sa.JSON().with_variant(postgresql.JSONB(), "postgresql")
_KEY = sa.BigInteger().with_variant(sa.Integer(), "sqlite")


def _number_runs() -> None:
    """Numbers the runs of each simulation in the order they were made."""
    connection = op.get_bind()
    runs = sa.table(
        "runs",
        sa.column("run_id", sa.Uuid),
        sa.column("simulation", sa.Text),
        sa.column("created_at", _TIME),
        sa.column("number", sa.Integer),
    )
    ordered = sa.select(runs.c.run_id, runs.c.simulation).order_by(
        runs.c.created_at, runs.c.run_id
    )
    counts: "dict[str, int]" = {}
    rows = []
    for run_id, simulation in connection.execute(ordered).all():
        counts[simulation] = counts.get(simulation, 0) + 1
        rows.append({"id": run_id, "of_run": counts[simulation]})
    if not rows:
        return
    connection.execute(
        sa.update(runs)
        .where(runs.c.run_id == sa.bindparam("id", type_=sa.Uuid))
        .values(number=sa.bindparam("of_run", type_=sa.Integer)),
        rows,
    )
    simulations = sa.table(
        "simulations", sa.column("name", sa.Text), sa.column("run_count", sa.Integer)
    )
    connection.execute(
        sa.update(simulations)
        .where(simulations.c.name == sa.bindparam("simulation", type_=sa.Text))
        .values(run_count=sa.bindparam("total", type_=sa.Integer)),
        [{"simulation": name, "total": total} for name, total in counts.items()],
    )


def upgrade() -> None:
    """Adds the columns, numbers the runs there are, and makes the three tables."""
    postgres = op.get_bind().dialect.name == "postgresql"
    op.add_column(
        "simulations",
        sa.Column("run_count", sa.Integer, nullable=False, server_default="0"),
    )
    op.add_column(
        "runs", sa.Column("number", sa.Integer, nullable=False, server_default="0")
    )
    op.add_column("runs", sa.Column("worker_id", sa.Text))
    _number_runs()
    op.create_index("runs_number", "runs", ["simulation", "number"], unique=True)
    op.create_index(
        "runs_queue",
        "runs",
        ["created_at"],
        sqlite_where=sa.text("status = 'queued'"),
        postgresql_where=sa.text("status = 'queued'"),
    )
    if postgres:
        # A fast run without an end passes 2^31 changes in less than a day
        op.alter_column("runs", "changes_not_stored", type_=sa.BigInteger)
    op.create_table(
        "workers",
        sa.Column("worker_id", sa.Text, primary_key=True),
        sa.Column("host", sa.Text, nullable=False),
        sa.Column("pid", sa.Integer, nullable=False),
        sa.Column("max_runs", sa.Integer, nullable=False),
        sa.Column("started_at", _TIME, nullable=False),
        sa.Column("last_heartbeat", _TIME, nullable=False),
    )
    op.create_table(
        "change_requests",
        sa.Column("request_id", _KEY, primary_key=True),
        sa.Column(
            "run_id",
            sa.Uuid,
            sa.ForeignKey("runs.run_id", ondelete="CASCADE"),
            nullable=False,
        ),
        sa.Column("payload", _JSON, nullable=False),
        sa.Column("created_at", _TIME, nullable=False),
        sa.Column("done_at", _TIME),
        sa.Column("result", _JSON),
        sqlite_autoincrement=True,
    )
    op.create_index(
        "change_requests_open",
        "change_requests",
        ["run_id", "request_id"],
        sqlite_where=sa.text("done_at IS NULL"),
        postgresql_where=sa.text("done_at IS NULL"),
    )
    # What the pages show of a run while it is active. A crash of the database empties
    # an unlogged table, which costs only that, and it has no key to `runs`
    op.create_table(
        "run_messages",
        sa.Column("run_id", sa.Uuid, primary_key=True),
        sa.Column("number", sa.BigInteger, primary_key=True, autoincrement=False),
        sa.Column("written_at", _TIME, nullable=False),
        # Not JSONB, which would change the order of the keys of each record
        sa.Column("content", sa.JSON, nullable=False),
        prefixes=["UNLOGGED"] if postgres else [],
    )
