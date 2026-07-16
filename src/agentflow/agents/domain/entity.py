import re
from dataclasses import dataclass
from datetime import UTC, datetime
from enum import StrEnum
from uuid import UUID, uuid4

from agentflow.agents.domain.errors import (
    AgentStatusTransitionError,
    AgentValidationError,
)


class AgentStatus(StrEnum):
    DRAFT = "draft"
    ACTIVE = "active"
    DISABLED = "disabled"


@dataclass(slots=True)
class Agent:
    id: UUID
    name: str
    description: str
    system_prompt: str
    model: str
    temperature: float
    max_steps: int
    timeout_seconds: int
    status: AgentStatus
    version: int
    created_at: datetime
    updated_at: datetime
    tool_names: tuple[str, ...] = ()

    def __post_init__(self) -> None:
        self.name = self._validate_name(self.name)
        self._validate_limits(
            temperature=self.temperature,
            max_steps=self.max_steps,
            timeout_seconds=self.timeout_seconds,
        )
        if self.version < 1:
            raise AgentValidationError("version must be greater than zero")
        self.tool_names = self._validate_tool_names(self.tool_names)

    @classmethod
    def create(
        cls,
        *,
        name: str,
        description: str,
        system_prompt: str,
        model: str,
        temperature: float,
        max_steps: int,
        timeout_seconds: int,
        tool_names: tuple[str, ...] = (),
    ) -> "Agent":
        now = datetime.now(UTC)
        return cls(
            id=uuid4(),
            name=name,
            description=description,
            system_prompt=system_prompt,
            model=model,
            temperature=temperature,
            max_steps=max_steps,
            timeout_seconds=timeout_seconds,
            status=AgentStatus.DRAFT,
            version=1,
            created_at=now,
            updated_at=now,
            tool_names=tool_names,
        )

    def update(
        self,
        *,
        name: str | None = None,
        description: str | None = None,
        system_prompt: str | None = None,
        model: str | None = None,
        temperature: float | None = None,
        max_steps: int | None = None,
        timeout_seconds: int | None = None,
        tool_names: tuple[str, ...] | None = None,
    ) -> None:
        next_name = self.name if name is None else self._validate_name(name)
        next_temperature = self.temperature if temperature is None else temperature
        next_max_steps = self.max_steps if max_steps is None else max_steps
        next_timeout = (
            self.timeout_seconds if timeout_seconds is None else timeout_seconds
        )
        self._validate_limits(
            temperature=next_temperature,
            max_steps=next_max_steps,
            timeout_seconds=next_timeout,
        )

        self.name = next_name
        self.description = self.description if description is None else description
        self.system_prompt = (
            self.system_prompt if system_prompt is None else system_prompt
        )
        self.model = self.model if model is None else model
        self.temperature = next_temperature
        self.max_steps = next_max_steps
        self.timeout_seconds = next_timeout
        if tool_names is not None:
            self.tool_names = self._validate_tool_names(tool_names)
        self._touch()

    def activate(self) -> None:
        if self.status not in {AgentStatus.DRAFT, AgentStatus.DISABLED}:
            raise AgentStatusTransitionError(
                f"Cannot activate agent with status {self.status}"
            )
        self.status = AgentStatus.ACTIVE
        self._touch()

    def deactivate(self) -> None:
        if self.status is not AgentStatus.ACTIVE:
            raise AgentStatusTransitionError(
                f"Cannot deactivate agent with status {self.status}"
            )
        self.status = AgentStatus.DISABLED
        self._touch()

    def _touch(self) -> None:
        self.version += 1
        self.updated_at = datetime.now(UTC)

    @staticmethod
    def _validate_name(name: str) -> str:
        normalized_name = name.strip()
        if not normalized_name:
            raise AgentValidationError("Agent name must not be blank")
        return normalized_name

    @staticmethod
    def _validate_limits(
        *, temperature: float, max_steps: int, timeout_seconds: int
    ) -> None:
        if not 0 <= temperature <= 2:
            raise AgentValidationError("temperature must be between 0 and 2")
        if not 1 <= max_steps <= 50:
            raise AgentValidationError("max_steps must be between 1 and 50")
        if not 5 <= timeout_seconds <= 3600:
            raise AgentValidationError("timeout_seconds must be between 5 and 3600")

    @staticmethod
    def _validate_tool_names(tool_names: tuple[str, ...]) -> tuple[str, ...]:
        if len(tool_names) != len(set(tool_names)):
            raise AgentValidationError("tool_names must be unique")
        if any(not re.fullmatch(r"[a-z][a-z0-9_]*", name) for name in tool_names):
            raise AgentValidationError("tool_names contain an invalid tool name")
        return tuple(tool_names)
