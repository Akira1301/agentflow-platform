from typing import Protocol
from uuid import UUID

from agentflow.tools.domain import ToolCall


class ToolCallRecorder(Protocol):
    async def start(self, call: ToolCall) -> None: ...

    async def finish(self, call: ToolCall) -> None: ...


class InMemoryToolCallRecorder:
    def __init__(self) -> None:
        self.calls: dict[UUID, ToolCall] = {}

    async def start(self, call: ToolCall) -> None:
        self.calls[call.id] = call

    async def finish(self, call: ToolCall) -> None:
        self.calls[call.id] = call
