from dataclasses import dataclass
from enum import StrEnum
from typing import Generic, TypeVar

from pydantic import BaseModel

StructuredModel = TypeVar("StructuredModel", bound=BaseModel)


class MessageRole(StrEnum):
    SYSTEM = "system"
    DEVELOPER = "developer"
    USER = "user"
    ASSISTANT = "assistant"
    TOOL = "tool"


@dataclass(frozen=True, slots=True)
class LLMMessage:
    role: MessageRole
    content: str


@dataclass(frozen=True, slots=True)
class CompletionRequest:
    messages: tuple[LLMMessage, ...]
    model: str | None = None
    temperature: float | None = None
    max_tokens: int | None = None
    stop: tuple[str, ...] | None = None

    def __post_init__(self) -> None:
        if not self.messages:
            raise ValueError("At least one message is required")
        if self.temperature is not None and not 0 <= self.temperature <= 2:
            raise ValueError("temperature must be between 0 and 2")
        if self.max_tokens is not None and self.max_tokens < 1:
            raise ValueError("max_tokens must be greater than zero")


@dataclass(frozen=True, slots=True)
class StructuredCompletionRequest(Generic[StructuredModel]):  # noqa: UP046
    completion: CompletionRequest
    response_model: type[StructuredModel]
    schema_name: str | None = None
    strict: bool = True


@dataclass(frozen=True, slots=True)
class TokenUsage:
    prompt_tokens: int
    completion_tokens: int
    total_tokens: int


@dataclass(frozen=True, slots=True)
class CompletionResponse:
    content: str
    model: str
    finish_reason: str | None
    usage: TokenUsage
    duration_ms: float
    request_id: str | None = None


@dataclass(frozen=True, slots=True)
class StructuredCompletionResponse(Generic[StructuredModel]):  # noqa: UP046
    output: StructuredModel
    raw_response: CompletionResponse
