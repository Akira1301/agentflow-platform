from enum import StrEnum
from typing import Any, Self
from uuid import UUID

from pydantic import BaseModel, Field, model_validator


class PlanOutput(BaseModel):
    steps: list[str] = Field(min_length=1)
    rationale: str


class Citation(BaseModel):
    document_id: UUID
    chunk_id: UUID


class FinalAnswer(BaseModel):
    summary: str = Field(min_length=1)
    evidence: list[str] = Field(min_length=1)
    recommendations: list[str] = Field(min_length=1)
    confidence: float = Field(ge=0, le=1)
    citations: list[Citation] = Field(default_factory=list)


class ActionType(StrEnum):
    CALL_TOOL = "call_tool"
    FINISH = "finish"
    ASK_FOR_CLARIFICATION = "ask_for_clarification"
    FAIL = "fail"


class ActionSelection(BaseModel):
    action: ActionType
    reason: str = Field(min_length=1)
    tool_name: str | None = None
    arguments: dict[str, Any] = Field(default_factory=dict)
    clarification_question: str | None = None

    @model_validator(mode="after")
    def validate_action(self) -> Self:
        if self.action is ActionType.CALL_TOOL and not self.tool_name:
            raise ValueError("tool_name is required for call_tool")
        if (
            self.action is ActionType.ASK_FOR_CLARIFICATION
            and not self.clarification_question
        ):
            raise ValueError(
                "clarification_question is required for ask_for_clarification"
            )
        return self


class AvailableTool(BaseModel):
    name: str
    description: str
    input_schema: dict[str, Any]
    output_schema: dict[str, Any]
