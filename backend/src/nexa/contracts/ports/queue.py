from typing import Protocol

from ..run import EnqueueResult, EnqueueSpec


class JobQueuePort(Protocol):
    async def enqueue(self, spec: EnqueueSpec) -> EnqueueResult: ...
