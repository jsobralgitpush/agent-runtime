"""Add optional reasons to workflow lifecycle events."""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "0019"
down_revision: str | None = "0018"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.add_column(
        "workflow_lifecycle_events",
        sa.Column("reason", sa.String(length=1000), nullable=True),
    )


def downgrade() -> None:
    op.drop_column("workflow_lifecycle_events", "reason")
