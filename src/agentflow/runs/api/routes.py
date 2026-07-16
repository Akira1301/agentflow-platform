from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, Depends, status

from agentflow.runs.api.dependencies import get_run_service
from agentflow.runs.api.schemas import (
    RunCreate,
    RunResponse,
    RunStepResponse,
    RunVersionRequest,
)
from agentflow.runs.application.service import RunService

router = APIRouter(prefix="/api/v1/runs", tags=["runs"])
Service = Annotated[RunService, Depends(get_run_service)]


@router.post("", response_model=RunResponse, status_code=status.HTTP_201_CREATED)
async def create_run(body: RunCreate, service: Service) -> RunResponse:
    run = await service.create(agent_id=body.agent_id, input=body.input)
    return RunResponse.model_validate(run)


@router.get("/{run_id}", response_model=RunResponse)
async def get_run(run_id: UUID, service: Service) -> RunResponse:
    return RunResponse.model_validate(await service.get(run_id))


@router.get("/{run_id}/steps", response_model=list[RunStepResponse])
async def get_run_steps(run_id: UUID, service: Service) -> list[RunStepResponse]:
    steps = await service.get_steps(run_id)
    return [RunStepResponse.model_validate(step) for step in steps]


@router.post("/{run_id}/cancel", response_model=RunResponse)
async def cancel_run(
    run_id: UUID, body: RunVersionRequest, service: Service
) -> RunResponse:
    run = await service.cancel(run_id, expected_version=body.version)
    return RunResponse.model_validate(run)
