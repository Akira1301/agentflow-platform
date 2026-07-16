import asyncio
import os
from collections.abc import AsyncIterator

import pytest
from pydantic import BaseModel
from sqlalchemy import select

from agentflow.agents.domain.entity import Agent
from agentflow.agents.infrastructure.models import AgentModel
from agentflow.agents.infrastructure.repository import SqlAlchemyAgentRepository
from agentflow.infrastructure.database.connection import Database
from agentflow.llm.exceptions import LLMResponseError
from agentflow.llm.mock import MockLLMProvider
from agentflow.llm.models import (
    CompletionResponse,
    StructuredCompletionResponse,
    TokenUsage,
)
from agentflow.runs.domain.entities import Run, RunStatus, RunStepStatus
from agentflow.runs.infrastructure.models import RunModel, RunStepModel
from agentflow.runs.infrastructure.repositories import (
    SqlAlchemyRunRepository,
    SqlAlchemyRunStepRepository,
)
from agentflow.tools.builtins import register_builtin_tools
from agentflow.tools.domain import ToolCallStatus
from agentflow.tools.models import ToolCallModel
from agentflow.tools.registry import ToolRegistry
from agentflow.tools.sqlalchemy import SqlAlchemyToolCallRecorder
from agentflow.workflows.errors import (
    WorkflowExecutionError,
    WorkflowTimedOutError,
)
from agentflow.workflows.schemas import (
    ActionSelection,
    ActionType,
    FinalAnswer,
    PlanOutput,
)
from agentflow.workflows.service import WorkflowExecutionService
from agentflow.workflows.sqlalchemy import SqlAlchemyWorkflowPersistence

pytestmark = pytest.mark.integration


def raw_response(content: str) -> CompletionResponse:
    return CompletionResponse(
        content=content,
        model="mock-model",
        finish_reason="stop",
        usage=TokenUsage(prompt_tokens=10, completion_tokens=5, total_tokens=15),
        duration_ms=1,
    )


def plan_response() -> StructuredCompletionResponse[PlanOutput]:
    output = PlanOutput(
        steps=["Understand the question", "Prepare recommendations"],
        rationale="A short plan is enough",
    )
    return StructuredCompletionResponse(
        output=output, raw_response=raw_response(output.model_dump_json())
    )


def answer_response() -> StructuredCompletionResponse[FinalAnswer]:
    output = FinalAnswer(
        summary="The workflow completed successfully.",
        evidence=["The request was analyzed."],
        recommendations=["Follow the generated plan."],
        confidence=0.9,
    )
    return StructuredCompletionResponse(
        output=output, raw_response=raw_response(output.model_dump_json())
    )


def action_response(
    action: ActionType,
    *,
    tool_name: str | None = None,
    arguments: dict | None = None,
) -> StructuredCompletionResponse[ActionSelection]:
    output = ActionSelection(
        action=action,
        reason="Continue the workflow",
        tool_name=tool_name,
        arguments=arguments or {},
    )
    return StructuredCompletionResponse(
        output=output, raw_response=raw_response(output.model_dump_json())
    )


@pytest.fixture
async def workflow_database() -> AsyncIterator[Database]:
    database_url = os.getenv("AGENTFLOW_TEST_DATABASE_URL")
    if database_url is None:
        pytest.skip("AGENTFLOW_TEST_DATABASE_URL is not configured")

    database = Database(database_url)
    async with database.engine.begin() as connection:
        await connection.run_sync(ToolCallModel.__table__.drop, checkfirst=True)
        await connection.run_sync(RunStepModel.__table__.drop, checkfirst=True)
        await connection.run_sync(RunModel.__table__.drop, checkfirst=True)
        await connection.run_sync(AgentModel.__table__.drop, checkfirst=True)
        await connection.run_sync(AgentModel.__table__.create)
        await connection.run_sync(RunModel.__table__.create)
        await connection.run_sync(RunStepModel.__table__.create)
        await connection.run_sync(ToolCallModel.__table__.create)
    try:
        yield database
    finally:
        async with database.engine.begin() as connection:
            await connection.run_sync(ToolCallModel.__table__.drop, checkfirst=True)
            await connection.run_sync(RunStepModel.__table__.drop, checkfirst=True)
            await connection.run_sync(RunModel.__table__.drop, checkfirst=True)
            await connection.run_sync(AgentModel.__table__.drop, checkfirst=True)
        await database.close()


async def create_run(
    database: Database,
    *,
    tool_names: tuple[str, ...] = (),
    max_steps: int = 10,
) -> Run:
    agent = Agent.create(
        name="Workflow agent",
        description="",
        system_prompt="Give a concise and useful answer.",
        model="mock-model",
        temperature=0,
        max_steps=max_steps,
        timeout_seconds=5,
        tool_names=tool_names,
    )
    agent.activate()
    run = Run.create(
        agent_id=agent.id,
        input={"question": "What is the next step?"},
        max_steps=agent.max_steps,
    )
    async with database.session_factory() as session:
        await SqlAlchemyAgentRepository(session).add(agent)
        await SqlAlchemyRunRepository(session).add(run)
        await session.commit()
    return run


def tool_registry(database: Database, *, max_retries: int = 0) -> ToolRegistry:
    registry = ToolRegistry(
        recorder=SqlAlchemyToolCallRecorder(database.session_factory),
        max_retries=max_retries,
        retry_base_delay_seconds=0,
    )
    register_builtin_tools(registry)
    return registry


async def stored_run_and_steps(database: Database, run: Run) -> tuple[Run, tuple]:
    async with database.session_factory() as session:
        stored = await SqlAlchemyRunRepository(session).get(run.id)
        assert stored is not None
        steps = await SqlAlchemyRunStepRepository(session).list_for_run(run.id)
        return stored, tuple(steps)


async def test_full_workflow_completes_and_persists_every_step(
    workflow_database: Database,
) -> None:
    run = await create_run(workflow_database)
    provider = MockLLMProvider(
        [plan_response(), action_response(ActionType.FINISH), answer_response()]
    )
    service = WorkflowExecutionService(
        llm_provider=provider,
        persistence=SqlAlchemyWorkflowPersistence(workflow_database.session_factory),
        tool_registry=tool_registry(workflow_database),
    )

    answer = await service.execute(run.id)

    stored, steps = await stored_run_and_steps(workflow_database, run)
    assert answer.confidence == 0.9
    assert stored.status is RunStatus.COMPLETED
    assert stored.current_step == 5
    assert stored.result == answer.model_dump(mode="json")
    assert [step.node_name for step in steps] == [
        "load_context",
        "plan",
        "select_action",
        "generate_final_answer",
        "validate_answer",
    ]
    assert all(step.status is RunStepStatus.COMPLETED for step in steps)


async def test_workflow_failure_marks_step_and_run_failed(
    workflow_database: Database,
) -> None:
    run = await create_run(workflow_database)
    service = WorkflowExecutionService(
        llm_provider=MockLLMProvider([LLMResponseError("LLM failed")]),
        persistence=SqlAlchemyWorkflowPersistence(workflow_database.session_factory),
        tool_registry=tool_registry(workflow_database),
    )

    with pytest.raises(WorkflowExecutionError):
        await service.execute(run.id)

    stored, steps = await stored_run_and_steps(workflow_database, run)
    assert stored.status is RunStatus.FAILED
    assert stored.error == "LLM failed"
    assert [step.status for step in steps] == [
        RunStepStatus.COMPLETED,
        RunStepStatus.FAILED,
    ]


async def test_workflow_timeout_marks_step_and_run_timed_out(
    workflow_database: Database,
) -> None:
    run = await create_run(workflow_database)
    service = WorkflowExecutionService(
        llm_provider=MockLLMProvider([plan_response()], response_delay_seconds=0.1),
        persistence=SqlAlchemyWorkflowPersistence(workflow_database.session_factory),
        tool_registry=tool_registry(workflow_database),
        timeout_cap_seconds=0.02,
    )

    with pytest.raises(WorkflowTimedOutError):
        await service.execute(run.id)

    stored, steps = await stored_run_and_steps(workflow_database, run)
    assert stored.status is RunStatus.TIMED_OUT
    assert stored.error == "Run timed out"
    assert [step.status for step in steps] == [
        RunStepStatus.COMPLETED,
        RunStepStatus.FAILED,
    ]


async def test_workflow_calls_assigned_tool_and_persists_tool_call(
    workflow_database: Database,
) -> None:
    run = await create_run(workflow_database, tool_names=("calculator",))
    provider = MockLLMProvider(
        [
            plan_response(),
            action_response(
                ActionType.CALL_TOOL,
                tool_name="calculator",
                arguments={"expression": "6 * 7"},
            ),
            action_response(ActionType.FINISH),
            answer_response(),
        ]
    )
    service = WorkflowExecutionService(
        llm_provider=provider,
        persistence=SqlAlchemyWorkflowPersistence(workflow_database.session_factory),
        tool_registry=tool_registry(workflow_database),
    )

    await service.execute(run.id)

    stored, steps = await stored_run_and_steps(workflow_database, run)
    assert stored.status is RunStatus.COMPLETED
    assert [step.node_name for step in steps] == [
        "load_context",
        "plan",
        "select_action",
        "execute_tool",
        "evaluate_result",
        "select_action",
        "generate_final_answer",
        "validate_answer",
    ]
    async with workflow_database.session_factory() as session:
        call = (await session.scalars(select(ToolCallModel))).one()
        assert call.status is ToolCallStatus.COMPLETED
        assert call.run_id == run.id
        assert call.output == {"result": 42.0}
    select_request = provider.requests[1]
    assert "input_schema" in select_request.completion.messages[-1].content
    assert "calculator" in select_request.completion.messages[-1].content


async def test_workflow_fails_when_tool_returns_error(
    workflow_database: Database,
) -> None:
    run = await create_run(workflow_database, tool_names=("calculator",))
    provider = MockLLMProvider(
        [
            plan_response(),
            action_response(
                ActionType.CALL_TOOL,
                tool_name="calculator",
                arguments={"expression": "1 / 0"},
            ),
        ]
    )
    service = WorkflowExecutionService(
        llm_provider=provider,
        persistence=SqlAlchemyWorkflowPersistence(workflow_database.session_factory),
        tool_registry=tool_registry(workflow_database),
    )

    with pytest.raises(WorkflowExecutionError):
        await service.execute(run.id)

    stored, _ = await stored_run_and_steps(workflow_database, run)
    assert stored.status is RunStatus.FAILED
    async with workflow_database.session_factory() as session:
        call = (await session.scalars(select(ToolCallModel))).one()
        assert call.status is ToolCallStatus.FAILED


class SlowInput(BaseModel):
    value: int


class SlowOutput(BaseModel):
    value: int


class SlowTool:
    name = "slow_tool"
    description = "A deliberately slow test tool"
    input_schema = SlowInput
    output_schema = SlowOutput
    timeout_seconds = 0.001
    idempotent = False
    sensitive_fields: frozenset[str] = frozenset()

    async def execute(self, parameters: SlowInput) -> SlowOutput:
        await asyncio.sleep(0.05)
        return SlowOutput(value=parameters.value)


async def test_workflow_persists_tool_timeout(workflow_database: Database) -> None:
    run = await create_run(workflow_database, tool_names=("slow_tool",))
    registry = tool_registry(workflow_database)
    registry.register(SlowTool())
    provider = MockLLMProvider(
        [
            plan_response(),
            action_response(
                ActionType.CALL_TOOL,
                tool_name="slow_tool",
                arguments={"value": 1},
            ),
        ]
    )
    service = WorkflowExecutionService(
        llm_provider=provider,
        persistence=SqlAlchemyWorkflowPersistence(workflow_database.session_factory),
        tool_registry=registry,
    )

    with pytest.raises(WorkflowExecutionError):
        await service.execute(run.id)

    async with workflow_database.session_factory() as session:
        call = (await session.scalars(select(ToolCallModel))).one()
        assert call.status is ToolCallStatus.TIMED_OUT


async def test_workflow_rejects_unknown_or_unassigned_tool(
    workflow_database: Database,
) -> None:
    run = await create_run(workflow_database, tool_names=("calculator",))
    provider = MockLLMProvider(
        [
            plan_response(),
            action_response(
                ActionType.CALL_TOOL,
                tool_name="unknown_tool",
                arguments={},
            ),
        ]
    )
    service = WorkflowExecutionService(
        llm_provider=provider,
        persistence=SqlAlchemyWorkflowPersistence(workflow_database.session_factory),
        tool_registry=tool_registry(workflow_database),
    )

    with pytest.raises(WorkflowExecutionError):
        await service.execute(run.id)

    async with workflow_database.session_factory() as session:
        assert (await session.scalars(select(ToolCallModel))).all() == []


async def test_workflow_stops_before_exceeding_step_limit(
    workflow_database: Database,
) -> None:
    run = await create_run(workflow_database, tool_names=("calculator",), max_steps=3)
    provider = MockLLMProvider(
        [
            plan_response(),
            action_response(
                ActionType.CALL_TOOL,
                tool_name="calculator",
                arguments={"expression": "1 + 1"},
            ),
        ]
    )
    service = WorkflowExecutionService(
        llm_provider=provider,
        persistence=SqlAlchemyWorkflowPersistence(workflow_database.session_factory),
        tool_registry=tool_registry(workflow_database),
    )

    with pytest.raises(WorkflowExecutionError):
        await service.execute(run.id)

    stored, steps = await stored_run_and_steps(workflow_database, run)
    assert stored.status is RunStatus.FAILED
    assert stored.current_step == 3
    assert len(steps) == 3


async def test_workflow_enforces_total_tool_call_limit(
    workflow_database: Database,
) -> None:
    run = await create_run(workflow_database, tool_names=("calculator",))
    call = action_response(
        ActionType.CALL_TOOL,
        tool_name="calculator",
        arguments={"expression": "1 + 1"},
    )
    provider = MockLLMProvider([plan_response(), call, call])
    service = WorkflowExecutionService(
        llm_provider=provider,
        persistence=SqlAlchemyWorkflowPersistence(workflow_database.session_factory),
        tool_registry=tool_registry(workflow_database),
        max_tool_calls=1,
    )

    with pytest.raises(WorkflowExecutionError):
        await service.execute(run.id)

    async with workflow_database.session_factory() as session:
        calls = (await session.scalars(select(ToolCallModel))).all()
        assert len(calls) == 1
