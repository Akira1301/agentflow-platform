from datetime import datetime
from typing import Self
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

from agentflow.agents.domain.entity import AgentStatus


class AgentCreate(BaseModel):
    name: str
    description: str = ""
    system_prompt: str = ""
    model: str
    temperature: float = Field(default=0.7, ge=0, le=2)
    max_steps: int = Field(default=10, ge=1, le=50)
    timeout_seconds: int = Field(default=300, ge=5, le=3600)
    tool_names: tuple[str, ...] = ()

    @field_validator("name")
    @classmethod
    def validate_name(cls, value: str) -> str:
        value = value.strip()
        if not value:
            raise ValueError("Agent name must not be blank")
        return value


class AgentUpdate(BaseModel):
    version: int = Field(ge=1)
    name: str | None = None
    description: str | None = None
    system_prompt: str | None = None
    model: str | None = None
    temperature: float | None = Field(default=None, ge=0, le=2)
    max_steps: int | None = Field(default=None, ge=1, le=50)
    timeout_seconds: int | None = Field(default=None, ge=5, le=3600)
    tool_names: tuple[str, ...] | None = None

    @field_validator("name")
    @classmethod
    def validate_name(cls, value: str | None) -> str | None:
        if value is None:
            return value
        value = value.strip()
        if not value:
            raise ValueError("Agent name must not be blank")
        return value

    @model_validator(mode="after")
    def validate_changes(self) -> Self:
        changed_fields = self.model_fields_set - {"version"}
        if not changed_fields:
            raise ValueError("At least one field must be provided")
        if any(getattr(self, field) is None for field in changed_fields):
            raise ValueError("Agent fields cannot be null")
        return self


class AgentVersionRequest(BaseModel):
    version: int = Field(ge=1)


class AgentResponse(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: UUID
    name: str
    description: str
    system_prompt: str
    model: str
    temperature: float
    max_steps: int
    timeout_seconds: int
    tool_names: tuple[str, ...]
    status: AgentStatus
    version: int
    created_at: datetime
    updated_at: datetime


class AgentListResponse(BaseModel):
    items: list[AgentResponse]
    total: int
    offset: int
    limit: int
