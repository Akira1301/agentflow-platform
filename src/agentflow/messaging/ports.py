from dataclasses import dataclass
from typing import Protocol


@dataclass(frozen=True, slots=True)
class ConsumedMessage:
    topic: str
    partition: int
    offset: int
    key: bytes | None
    value: bytes


class MessageProducer(Protocol):
    async def start(self) -> None: ...

    async def stop(self) -> None: ...

    async def publish(self, topic: str, *, key: bytes, value: bytes) -> None: ...


class MessageConsumer(Protocol):
    async def start(self) -> None: ...

    async def stop(self) -> None: ...

    async def getone(self) -> ConsumedMessage: ...

    async def commit(self, message: ConsumedMessage) -> None: ...

    async def rewind(self, message: ConsumedMessage) -> None: ...
