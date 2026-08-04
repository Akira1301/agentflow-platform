"""add failed outbox status

Revision ID: 20260804_0010
Revises: 20260803_0009
"""

from collections.abc import Sequence

from alembic import op

revision: str = "20260804_0010"
down_revision: str | None = "20260803_0009"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.drop_constraint("outbox_status", "outbox_events", type_="check")
    op.create_check_constraint(
        "outbox_status",
        "outbox_events",
        "status IN ('pending', 'processing', 'published', 'failed')",
    )


def downgrade() -> None:
    op.execute("UPDATE outbox_events SET status = 'pending' WHERE status = 'failed'")
    op.drop_constraint("outbox_status", "outbox_events", type_="check")
    op.create_check_constraint(
        "outbox_status",
        "outbox_events",
        "status IN ('pending', 'processing', 'published')",
    )
