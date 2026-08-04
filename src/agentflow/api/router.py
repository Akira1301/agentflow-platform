from fastapi import APIRouter, Depends

from agentflow.agents.api.routes import router as agents_router
from agentflow.analytics.api.routes import router as analytics_router
from agentflow.api.auth import require_api_access
from agentflow.api.routes.health import router as health_router
from agentflow.api.routes.metrics import router as metrics_router
from agentflow.knowledge.api.routes import router as knowledge_router
from agentflow.runs.api.routes import router as runs_router
from agentflow.runs.api.stream import router as run_stream_router

api_router = APIRouter()
api_router.include_router(health_router)
api_router.include_router(metrics_router)
protected = [Depends(require_api_access)]
api_router.include_router(agents_router, dependencies=protected)
api_router.include_router(runs_router, dependencies=protected)
api_router.include_router(run_stream_router)
api_router.include_router(knowledge_router, dependencies=protected)
api_router.include_router(analytics_router, dependencies=protected)
