"""The sixth schema: the evaluations of AI agents and their calls."""

from typing import Any

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision = "0006"
down_revision = "0005"


def upgrade() -> None:
    """Adds the two tables, whose rows are deleted with their run."""
    json = sa.JSON().with_variant(postgresql.JSONB(), "postgresql")
    moment = sa.DateTime(timezone=True)
    identity = sa.BigInteger().with_variant(sa.Integer(), "sqlite")

    def run_id(**given: Any) -> sa.Column:
        key = sa.ForeignKey("runs.run_id", ondelete="CASCADE")
        return sa.Column("run_id", sa.Uuid(as_uuid=False), key, **given)

    op.create_table(
        "evaluations",
        run_id(primary_key=True),
        sa.Column("token_hash", sa.Text, nullable=False),
        sa.Column("fault", sa.Text, nullable=False),
        sa.Column("fault_at", sa.Double),
        sa.Column("status", sa.Text, nullable=False),
        sa.Column("held", json, nullable=False),
        sa.Column("step_not_seen", sa.Boolean, nullable=False),
        sa.Column("asked", sa.Integer, nullable=False),
        sa.Column("seen", sa.Integer, nullable=False),
        sa.Column("observation", sa.Text),
        sa.Column("calls", sa.Integer, nullable=False),
        sa.Column("last_call_at", moment),
        sa.Column("answer", json),
        sa.Column("measured", sa.Double),
        sa.Column("score", sa.Double),
        sa.Column("parts", json),
        sa.Column("ended_at", moment),
        sa.CheckConstraint(
            "status IN ('open', 'answered', 'expired', 'void')",
            name="evaluations_status",
        ),
    )
    op.create_index("evaluations_status", "evaluations", ["status"])
    op.create_table(
        "evaluation_calls",
        sa.Column("call_id", identity, primary_key=True),
        run_id(nullable=False),
        sa.Column("called_at", moment, nullable=False),
        sa.Column("tool", sa.Text, nullable=False),
        sa.Column("arguments", json, nullable=False),
        sa.Column("answer", sa.Text, nullable=False),
        sa.Column("refused", sa.Boolean, nullable=False),
        sqlite_autoincrement=True,
    )
    op.create_index("evaluation_calls_run", "evaluation_calls", ["run_id", "call_id"])
