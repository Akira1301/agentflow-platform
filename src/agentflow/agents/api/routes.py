from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, Depends, Query, Response, status

from agentflow.agents.api.dependencies import get_agent_service
from agentflow.agents.api.schemas import (
    AgentCreate,
    AgentListResponse,
    AgentResponse,
    AgentUpdate,
    AgentVersionRequest,
)
from agentflow.agents.application.service import AgentService
from agentflow.agents.domain.entity import AgentStatus

router = APIRouter(prefix="/agents", tags=["agents"])
Service = Annotated[AgentService, Depends(get_agent_service)]


@router.post("", response_model=AgentResponse, status_code=status.HTTP_201_CREATED)
async def create_agent(body: AgentCreate, service: Service) -> AgentResponse:
    agent = await service.create(**body.model_dump())
    return AgentResponse.model_validate(agent)


@router.get("", response_model=AgentListResponse)
async def list_agents(
    service: Service,
    offset: Annotated[int, Query(ge=0)] = 0,
    limit: Annotated[int, Query(ge=1, le=100)] = 20,
    status_filter: Annotated[AgentStatus | None, Query(alias="status")] = None,
) -> AgentListResponse:
    page = await service.list(offset=offset, limit=limit, status=status_filter)
    return AgentListResponse(
        items=[AgentResponse.model_validate(agent) for agent in page.items],
        total=page.total,
        offset=page.offset,
        limit=page.limit,
    )


@router.get("/{agent_id}", response_model=AgentResponse)
async def get_agent(agent_id: UUID, service: Service) -> AgentResponse:
    return AgentResponse.model_validate(await service.get(agent_id))


@router.patch("/{agent_id}", response_model=AgentResponse)
async def update_agent(
    agent_id: UUID, body: AgentUpdate, service: Service
) -> AgentResponse:
    changes = body.model_dump(exclude={"version"}, exclude_unset=True)
    agent = await service.update(agent_id, expected_version=body.version, **changes)
    return AgentResponse.model_validate(agent)


@router.delete("/{agent_id}", status_code=status.HTTP_204_NO_CONTENT)
async def delete_agent(
    agent_id: UUID,
    service: Service,
    version: Annotated[int, Query(ge=1)],
) -> Response:
    await service.delete(agent_id, expected_version=version)
    return Response(status_code=status.HTTP_204_NO_CONTENT)


@router.post("/{agent_id}/activate", response_model=AgentResponse)
async def activate_agent(
    agent_id: UUID, body: AgentVersionRequest, service: Service
) -> AgentResponse:
    agent = await service.activate(agent_id, expected_version=body.version)
    return AgentResponse.model_validate(agent)


@router.post("/{agent_id}/deactivate", response_model=AgentResponse)
async def deactivate_agent(
    agent_id: UUID, body: AgentVersionRequest, service: Service
) -> AgentResponse:
    agent = await service.deactivate(agent_id, expected_version=body.version)
    return AgentResponse.model_validate(agent)
