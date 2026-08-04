from sqlalchemy import update

from agentflow.infrastructure.database.connection import SessionFactory
from agentflow.runs.events import RunStreamEvent, RunStreamEventType
from agentflow.runs.infrastructure.event_repository import (
    SqlAlchemyRunStreamEventRepository,
)
from agentflow.tools.domain import ToolCall, ToolCallStatus
from agentflow.tools.exceptions import ToolPersistenceError
from agentflow.tools.models import ToolCallModel


class SqlAlchemyToolCallRecorder:
    def __init__(self, session_factory: SessionFactory) -> None:
        self._session_factory = session_factory

    async def start(self, call: ToolCall) -> None:
        async with self._session_factory() as session:
            try:
                session.add(
                    ToolCallModel(
                        id=call.id,
                        run_id=call.run_id,
                        tool_name=call.tool_name,
                        input=call.input,
                        status=call.status,
                        output=call.output,
                        error=call.error,
                        attempt_count=call.attempt_count,
                        duration_ms=call.duration_ms,
                        created_at=call.created_at,
                        finished_at=call.finished_at,
                    )
                )
                if call.run_id is not None:
                    await SqlAlchemyRunStreamEventRepository(session).add(
                        RunStreamEvent.create(
                            run_id=call.run_id,
                            event_type=RunStreamEventType.TOOL_STARTED,
                            payload={
                                "tool_call_id": str(call.id),
                                "tool_name": call.tool_name,
                            },
                        )
                    )
                await session.commit()
            except Exception as error:
                await session.rollback()
                raise ToolPersistenceError("Could not persist tool call") from error

    async def finish(self, call: ToolCall) -> None:
        async with self._session_factory() as session:
            try:
                result = await session.execute(
                    update(ToolCallModel)
                    .where(ToolCallModel.id == call.id)
                    .values(
                        status=call.status,
                        output=call.output,
                        error=call.error,
                        attempt_count=call.attempt_count,
                        duration_ms=call.duration_ms,
                        finished_at=call.finished_at,
                    )
                )
                if result.rowcount != 1:
                    raise ToolPersistenceError("Tool call was not found")
                if call.run_id is not None:
                    event_type = (
                        RunStreamEventType.TOOL_COMPLETED
                        if call.status is ToolCallStatus.COMPLETED
                        else RunStreamEventType.TOOL_FAILED
                    )
                    payload = {
                        "tool_call_id": str(call.id),
                        "tool_name": call.tool_name,
                        "status": call.status.value,
                        "duration_ms": call.duration_ms,
                    }
                    if event_type is RunStreamEventType.TOOL_COMPLETED:
                        payload["result"] = call.output
                    await SqlAlchemyRunStreamEventRepository(session).add(
                        RunStreamEvent.create(
                            run_id=call.run_id,
                            event_type=event_type,
                            payload=payload,
                        )
                    )
                await session.commit()
            except ToolPersistenceError:
                await session.rollback()
                raise
            except Exception as error:
                await session.rollback()
                raise ToolPersistenceError("Could not update tool call") from error
