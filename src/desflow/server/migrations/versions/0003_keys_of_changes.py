"""The third schema: the key of a mapping variable that a parameter change set or
removed."""

import sqlalchemy as sa
from alembic import op

revision = "0003"
down_revision = "0002"


def upgrade() -> None:
    """Adds the two columns. The key is empty for a change of a whole value."""
    op.add_column("param_changes", sa.Column("key", sa.Text))
    removed = sa.Column(
        "removed", sa.Boolean, nullable=False, server_default=sa.false()
    )
    op.add_column("param_changes", removed)
