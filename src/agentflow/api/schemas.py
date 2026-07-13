from typing import Literal

from pydantic import BaseModel


class HealthResponse(BaseModel):
    status: Literal["ok"]


class ReadinessResponse(BaseModel):
    status: Literal["ready"]


class ErrorDetail(BaseModel):
    code: str
    message: str
    correlation_id: str | None


class ErrorResponse(BaseModel):
    error: ErrorDetail
