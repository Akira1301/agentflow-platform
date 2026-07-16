from typing import Protocol, TypeVar

from pydantic import BaseModel

InputT = TypeVar("InputT", bound=BaseModel, contravariant=True)
OutputT = TypeVar("OutputT", bound=BaseModel, covariant=True)


class Tool(Protocol[InputT, OutputT]):
    name: str
    description: str
    input_schema: type[InputT]
    output_schema: type[OutputT]
    timeout_seconds: float
    idempotent: bool
    sensitive_fields: frozenset[str]

    async def execute(self, parameters: InputT) -> OutputT: ...
