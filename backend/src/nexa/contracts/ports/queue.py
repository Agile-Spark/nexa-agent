# ruff: noqa: E501,E701,E702,F401,I001
from __future__ import annotations

from collections.abc import Mapping
from typing import Any, Protocol


class JobQueuePort(Protocol):
    async def enqueue(
        self,
        queue: str,
        task_name: str,
        payload: Mapping[str, Any],
        *,
        connection: Any | None = None,
    ) -> str: ...
