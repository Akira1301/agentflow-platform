from typing import Annotated, cast

from fastapi import Depends, Request

from agentflow.analytics.ports import AnalyticsStore
from agentflow.analytics.service import AnalyticsService


def get_analytics_service(request: Request) -> AnalyticsService:
    return AnalyticsService(cast(AnalyticsStore, request.app.state.analytics_store))


AnalyticsServiceDependency = Annotated[AnalyticsService, Depends(get_analytics_service)]
