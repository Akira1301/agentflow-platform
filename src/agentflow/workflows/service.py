import asyncio
from datetime import UTC, datetime
from time import perf_counter
from uuid import UUID, uuid4

from opentelemetry.trace import Status, StatusCode

from agentflow.analytics.context import (
    AnalyticsContext,
    analytics_context,
    set_analytics_context,
)
from agentflow.core.reliability import RetryPolicy
from agentflow.llm.provider import LLMProvider
from agentflow.llm.reliability import CircuitBreakingLLMProvider
from agentflow.observability.metrics import (
    ACTIVE_RUNS,
    COMPLETED_RUNS,
    FAILED_RUNS,
    RETRIES,
    RUN_DURATION,
)
from agentflow.observability.tracing import tracer
from agentflow.runs.domain.entities import RunStatus
from agentflow.tools.registry import ToolRegistry
from agentflow.workflows.checkpoint import restore_checkpoint
from agentflow.workflows.errors import (
    WorkflowCancelledError,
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
        node_timeout_seconds: float = 30,
        node_max_retries: int = 1,
        node_retry_base_delay_seconds: float = 0.25,
        node_retry_max_delay_seconds: float = 5,
        node_retry_jitter_ratio: float = 0.2,
        token_budget: int = 20000,
        circuit_breaker_failure_threshold: int = 5,
        circuit_breaker_reset_timeout_seconds: float = 30,
    ) -> None:
        self._llm_provider = CircuitBreakingLLMProvider(
            llm_provider,
            failure_threshold=circuit_breaker_failure_threshold,
            reset_timeout_seconds=circuit_breaker_reset_timeout_seconds,
        )
        self._persistence = persistence
        self._timeout_cap_seconds = timeout_cap_seconds
        self._tool_registry = tool_registry
        self._max_tool_calls = max_tool_calls
        self._tool_result_max_chars = tool_result_max_chars
        self._node_timeout_seconds = node_timeout_seconds
        self._node_retry_policy = RetryPolicy(
            max_retries=node_max_retries,
            base_delay_seconds=node_retry_base_delay_seconds,
            max_delay_seconds=node_retry_max_delay_seconds,
            jitter_ratio=node_retry_jitter_ratio,
            on_retry=lambda: RETRIES.labels(component="workflow_node").inc(),
        )
        self._token_budget = token_budget

    async def mark_running(
        self,
        run_id: UUID,
        *,
        correlation_id: UUID | None = None,
        causation_id: UUID | None = None,
    ) -> None:
        context = await self._persistence.load_run_context(run_id)
        if context.status is not RunStatus.QUEUED:
            raise WorkflowStateError(f"Run {run_id} is not queued")
        await self._persistence.mark_running(
            run_id,
            correlation_id=correlation_id or uuid4(),
            causation_id=causation_id,
        )

    async def fail_interrupted(
        self,
        run_id: UUID,
        *,
        correlation_id: UUID | None = None,
        causation_id: UUID | None = None,
    ) -> None:
        await self._persistence.mark_failed(
            run_id,
            error="Workflow execution was interrupted and cannot be safely resumed",
            correlation_id=correlation_id or uuid4(),
            causation_id=causation_id,
        )

    async def execute(
        self,
        run_id: UUID,
        *,
        start_run: bool = True,
        correlation_id: UUID | None = None,
        causation_id: UUID | None = None,
    ) -> FinalAnswer:
        started_at = perf_counter()
        ACTIVE_RUNS.inc()
        with tracer(__name__).start_as_current_span("workflow.execute") as span:
            span.set_attribute("workflow.start_run", start_run)
            try:
                answer = await self._execute_impl(
                    run_id,
                    start_run=start_run,
                    correlation_id=correlation_id,
                    causation_id=causation_id,
                )
            except (WorkflowExecutionError, WorkflowStateError) as error:
                FAILED_RUNS.inc()
                span.set_attribute("workflow.outcome", "failed")
                span.record_exception(error)
                span.set_status(Status(StatusCode.ERROR))
                raise
            except Exception as error:
                span.record_exception(error)
                span.set_status(Status(StatusCode.ERROR))
                raise
            else:
                COMPLETED_RUNS.inc()
                span.set_attribute("workflow.outcome", "completed")
                return answer
            finally:
                ACTIVE_RUNS.dec()
                RUN_DURATION.observe(perf_counter() - started_at)

    async def _execute_impl(
        self,
        run_id: UUID,
        *,
        start_run: bool = True,
        correlation_id: UUID | None = None,
        causation_id: UUID | None = None,
    ) -> FinalAnswer:
        correlation_id = correlation_id or uuid4()
        context = await self._persistence.load_run_context(run_id)
        expected_status = RunStatus.QUEUED if start_run else RunStatus.RUNNING
        if context.status is not expected_status:
            raise WorkflowStateError(
                f"Run {run_id} must be {expected_status.value} before execution"
            )
        if start_run:
            await self._persistence.mark_running(
                run_id,
                correlation_id=correlation_id,
                causation_id=causation_id,
            )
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
            tokens_used=0,
            token_budget=self._token_budget,
        )
        steps = await self._persistence.load_steps(run_id)
        checkpoint = restore_checkpoint(
            initial_state, steps, tool_registry=self._tool_registry
        )
        initial_state = checkpoint.state
        entry_node = checkpoint.entry_node

        timeout_seconds = context.timeout_seconds
        if self._timeout_cap_seconds is not None:
            timeout_seconds = min(timeout_seconds, self._timeout_cap_seconds)
        if context.started_at is not None:
            elapsed = max(0.0, (datetime.now(UTC) - context.started_at).total_seconds())
            timeout_seconds -= elapsed
        if timeout_seconds <= 0:
            await self._persistence.mark_timed_out(
                run_id,
                correlation_id=correlation_id,
                causation_id=causation_id,
            )
            raise WorkflowTimedOutError("Workflow timeout budget is exhausted")
        context_token = set_analytics_context(
            AnalyticsContext(run_id=context.run_id, agent_id=context.agent_id)
        )
        try:
            try:
                async with asyncio.timeout(timeout_seconds):
                    if entry_node is None:
                        final_state = initial_state
                    else:
                        workflow = build_workflow(
                            llm_provider=self._llm_provider,
                            persistence=self._persistence,
                            model=context.model,
                            temperature=context.temperature,
                            tool_registry=self._tool_registry,
                            tool_result_max_chars=self._tool_result_max_chars,
                            entry_node=entry_node,
                            node_timeout_seconds=self._node_timeout_seconds,
                            node_retry_policy=self._node_retry_policy,
                        )
                        final_state = await workflow.ainvoke(
                            initial_state,
                            config={
                                "recursion_limit": max(
                                    2,
                                    context.max_steps - context.current_step + 2,
                                )
                            },
                        )
            finally:
                analytics_context.reset(context_token)
        except TimeoutError as exc:
            await self._persistence.mark_timed_out(
                run_id,
                correlation_id=correlation_id,
                causation_id=causation_id,
            )
            raise WorkflowTimedOutError("Workflow execution timed out") from exc
        except WorkflowCancelledError:
            raise
        except Exception as exc:
            await self._persistence.mark_failed(
                run_id,
                error=f"Workflow execution failed ({type(exc).__name__})",
                correlation_id=correlation_id,
                causation_id=causation_id,
            )
            raise WorkflowExecutionError("Workflow execution failed") from exc

        answer = final_state.get("final_answer")
        if not isinstance(answer, FinalAnswer):
            action = final_state.get("selected_action")
            if action is not None and action.action is ActionType.ASK_FOR_CLARIFICATION:
                await self._persistence.mark_waiting_for_user(
                    run_id,
                    correlation_id=correlation_id,
                    causation_id=causation_id,
                )
                raise WorkflowClarificationRequiredError(
                    action.clarification_question or "Clarification is required"
                )
            if action is not None and action.action is ActionType.FAIL:
                error = action.reason
                await self._persistence.mark_failed(
                    run_id,
                    error=error,
                    correlation_id=correlation_id,
                    causation_id=causation_id,
                )
                raise WorkflowExecutionError(error)
            error = "Workflow finished without a final answer"
            await self._persistence.mark_failed(
                run_id,
                error=error,
                correlation_id=correlation_id,
                causation_id=causation_id,
            )
            raise WorkflowStateError(error)
        await self._persistence.mark_completed(
            run_id,
            result=answer.model_dump(mode="json"),
            correlation_id=correlation_id,
            causation_id=causation_id,
        )
        return answer
