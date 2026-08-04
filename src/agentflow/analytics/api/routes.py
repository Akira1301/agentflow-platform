from fastapi import APIRouter

from agentflow.analytics.api.dependencies import AnalyticsServiceDependency
from agentflow.analytics.api.schemas import (
    AnalyticsOverviewResponse,
    ModelUsageResponse,
    ToolErrorRateResponse,
)

router = APIRouter(prefix="/api/v1/analytics", tags=["analytics"])


@router.get("/overview", response_model=AnalyticsOverviewResponse)
async def overview(service: AnalyticsServiceDependency) -> dict[str, float | int]:
    return await service.overview()


@router.get("/llm", response_model=list[ModelUsageResponse])
async def llm_usage(service: AnalyticsServiceDependency) -> list[dict[str, object]]:
    return await service.llm_usage()


@router.get("/tools", response_model=list[ToolErrorRateResponse])
async def tool_errors(service: AnalyticsServiceDependency) -> list[dict[str, object]]:
    return await service.tool_errors()
