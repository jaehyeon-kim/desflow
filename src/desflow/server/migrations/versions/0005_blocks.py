"""The fifth schema: the `pattern` and `evaluation` blocks of a version."""

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision = "0005"
down_revision = "0004"


def upgrade() -> None:
    """Adds the two columns, which are empty for a version without the block."""
    json = sa.JSON().with_variant(postgresql.JSONB(), "postgresql")
    for name in ("pattern", "evaluation"):
        op.add_column("simulation_versions", sa.Column(name, json))
