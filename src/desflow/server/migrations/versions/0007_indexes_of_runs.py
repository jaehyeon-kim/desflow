"""The seventh schema: the indexes by which the active and the ended runs are found."""

from alembic import op

revision = "0007"
down_revision = "0006"


def upgrade() -> None:
    """Adds the two indexes. The pages and the loops ask for the active runs every few
    seconds, and a server can hold many ended ones."""
    op.create_index("runs_active", "runs", ["status"])
    op.create_index("runs_ended", "runs", ["ended_at"])
