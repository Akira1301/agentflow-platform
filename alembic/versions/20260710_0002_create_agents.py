"""Create agents table."""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "20260710_0002"
down_revision: str | None = "20260710_0001"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.create_table(
        "agents",
        sa.Column("id", sa.Uuid(), nullable=False),
        sa.Column("name", sa.String(length=255), nullable=False),
        sa.Column("description", sa.Text(), nullable=False),
        sa.Column("system_prompt", sa.Text(), nullable=False),
        sa.Column("model", sa.String(length=255), nullable=False),
        sa.Column("temperature", sa.Float(), nullable=False),
        sa.Column("max_steps", sa.Integer(), nullable=False),
        sa.Column("timeout_seconds", sa.Integer(), nullable=False),
        sa.Column("status", sa.String(length=8), nullable=False),
        sa.Column("version", sa.Integer(), nullable=False),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("updated_at", sa.DateTime(timezone=True), nullable=False),
        sa.CheckConstraint(
            "status IN ('draft', 'active', 'disabled')", name="agent_status"
        ),
        sa.CheckConstraint(
            "temperature >= 0 AND temperature <= 2",
            name="agent_temperature_range",
        ),
        sa.CheckConstraint(
            "max_steps >= 1 AND max_steps <= 50", name="agent_max_steps_range"
        ),
        sa.CheckConstraint(
            "timeout_seconds >= 5 AND timeout_seconds <= 3600",
            name="agent_timeout_range",
        ),
        sa.CheckConstraint("version >= 1", name="agent_version_positive"),
        sa.PrimaryKeyConstraint("id", name=op.f("pk_agents")),
    )
    op.create_index(op.f("ix_agents_status"), "agents", ["status"], unique=False)


def downgrade() -> None:
    op.drop_index(op.f("ix_agents_status"), table_name="agents")
    op.drop_table("agents")
