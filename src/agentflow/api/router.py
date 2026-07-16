from fastapi import APIRouter

from agentflow.agents.api.routes import router as agents_router
from agentflow.api.routes.health import router as health_router
from agentflow.knowledge.api.routes import router as knowledge_router
from agentflow.runs.api.routes import router as runs_router

api_router = APIRouter()
api_router.include_router(health_router)
api_router.include_router(agents_router)
api_router.include_router(runs_router)
api_router.include_router(knowledge_router)
