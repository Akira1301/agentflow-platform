import asyncio
from uuid import UUID

from agentflow.llm.provider import LLMProvider
from agentflow.runs.domain.entities import RunStatus
from agentflow.tools.registry import ToolRegistry
from agentflow.workflows.errors import (
    WorkflowClarificationRequiredError,
    WorkflowExecutionError,
    WorkflowStateError,
    WorkflowTimedOutError,
)
from agentflow.workflows.graph import build_workflow
from agentflow.workflows.persistence import WorkflowPersistence
from agentflow.workflows.schemas import ActionType, FinalAnswer
from agentflow.workflows.state import WorkflowState


class WorkflowExecutionService:
    def __init__(
        self,
        *,
        llm_provider: LLMProvider,
        persistence: WorkflowPersistence,
        tool_registry: ToolRegistry,
        timeout_cap_seconds: float | None = None,
        max_tool_calls: int = 3,
        tool_result_max_chars: int = 4000,
    ) -> None:
        self._llm_provider = llm_provider
        self._persistence = persistence
        self._timeout_cap_seconds = timeout_cap_seconds
        self._tool_registry = tool_registry
        self._max_tool_calls = max_tool_calls
        self._tool_result_max_chars = tool_result_max_chars

    async def execute(self, run_id: UUID) -> FinalAnswer:
        context = await self._persistence.load_run_context(run_id)
        await self._persistence.mark_running(run_id)
        initial_state = WorkflowState(
            run_id=context.run_id,
            user_input=context.user_input,
            system_prompt=context.system_prompt,
            messages=[],
            plan=None,
            current_step=context.current_step,
            max_steps=context.max_steps,
            final_answer=None,
            errors=[],
            status=RunStatus.RUNNING,
            allowed_tool_names=context.tool_names,
            available_tools=[],
            selected_action=None,
            tool_result=None,
            tool_call_count=0,
            max_tool_calls=self._max_tool_calls,
        )
        workflow = build_workflow(
            llm_provider=self._llm_provider,
            persistence=self._persistence,
            model=context.model,
            temperature=context.temperature,
            tool_registry=self._tool_registry,
            tool_result_max_chars=self._tool_result_max_chars,
        )

        timeout_seconds = context.timeout_seconds
        if self._timeout_cap_seconds is not None:
            timeout_seconds = min(timeout_seconds, self._timeout_cap_seconds)
        try:
            async with asyncio.timeout(timeout_seconds):
                final_state = await workflow.ainvoke(
                    initial_state,
                    config={"recursion_limit": context.max_steps + 2},
                )
        except TimeoutError as exc:
            await self._persistence.mark_timed_out(run_id)
            raise WorkflowTimedOutError("Workflow execution timed out") from exc
        except Exception as exc:
            await self._persistence.mark_failed(run_id, error=str(exc))
            raise WorkflowExecutionError("Workflow execution failed") from exc

        answer = final_state.get("final_answer")
        if not isinstance(answer, FinalAnswer):
            action = final_state.get("selected_action")
            if action is not None and action.action is ActionType.ASK_FOR_CLARIFICATION:
                await self._persistence.mark_waiting_for_user(run_id)
                raise WorkflowClarificationRequiredError(
                    action.clarification_question or "Clarification is required"
                )
            if action is not None and action.action is ActionType.FAIL:
                error = action.reason
                await self._persistence.mark_failed(run_id, error=error)
                raise WorkflowExecutionError(error)
            error = "Workflow finished without a final answer"
            await self._persistence.mark_failed(run_id, error=error)
            raise WorkflowStateError(error)
        await self._persistence.mark_completed(
            run_id, result=answer.model_dump(mode="json")
        )
        return answer
