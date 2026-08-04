from pydantic import BaseModel


class AnalyticsOverviewResponse(BaseModel):
    total_runs: int
    successful_runs: int
    success_rate: float
    average_duration_ms: float
    p95_duration_ms: float
    average_steps: float


class ModelUsageResponse(BaseModel):
    model: str
    prompt_tokens: int
    completion_tokens: int
    total_tokens: int
    estimated_cost: float
    call_count: int


class ToolErrorRateResponse(BaseModel):
    tool_name: str
    call_count: int
    error_count: int
    error_rate: float
