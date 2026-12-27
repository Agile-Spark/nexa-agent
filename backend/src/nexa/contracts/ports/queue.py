# ruff: noqa: E501,E701,E702,E401,E402,F401,F403,F405,I001
from __future__ import annotations

from collections.abc import Mapping
from typing import Any, Protocol

from ..run import EnqueueResult, EnqueueSpec


class JobQueuePort(Protocol):
    async def enqueue(self, spec: EnqueueSpec) -> EnqueueResult: ...
    async def retry_stalled(self, stalled_seconds: float) -> int: ...
