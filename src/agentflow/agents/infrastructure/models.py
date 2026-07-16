from datetime import datetime
from uuid import UUID

from sqlalchemy import CheckConstraint, DateTime, Enum, Float, Integer, String, Text
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import Mapped, mapped_column

from agentflow.agents.domain.entity import AgentStatus
from agentflow.infrastructure.database.base import Base


class AgentModel(Base):
    __tablename__ = "agents"
    __table_args__ = (
        CheckConstraint(
            "temperature >= 0 AND temperature <= 2",
            name="agent_temperature_range",
        ),
        CheckConstraint(
            "max_steps >= 1 AND max_steps <= 50",
            name="agent_max_steps_range",
        ),
        CheckConstraint(
            "timeout_seconds >= 5 AND timeout_seconds <= 3600",
            name="agent_timeout_range",
        ),
        CheckConstraint("version >= 1", name="agent_version_positive"),
    )

    id: Mapped[UUID] = mapped_column(primary_key=True)
    name: Mapped[str] = mapped_column(String(255), nullable=False)
    description: Mapped[str] = mapped_column(Text, nullable=False)
    system_prompt: Mapped[str] = mapped_column(Text, nullable=False)
    model: Mapped[str] = mapped_column(String(255), nullable=False)
    temperature: Mapped[float] = mapped_column(Float, nullable=False)
    max_steps: Mapped[int] = mapped_column(Integer, nullable=False)
    timeout_seconds: Mapped[int] = mapped_column(Integer, nullable=False)
    tool_names: Mapped[list[str]] = mapped_column(JSONB, nullable=False, default=list)
    status: Mapped[AgentStatus] = mapped_column(
        Enum(
            AgentStatus,
            name="agent_status",
            native_enum=False,
            create_constraint=True,
            values_callable=lambda enum: [item.value for item in enum],
        ),
        nullable=False,
        index=True,
    )
    version: Mapped[int] = mapped_column(Integer, nullable=False)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False
    )
