from fastapi import APIRouter

from agentflow.agents.api.routes import router as agents_router
from agentflow.api.routes.health import router as health_router

api_router = APIRouter()
api_router.include_router(health_router)
api_router.include_router(agents_router)
