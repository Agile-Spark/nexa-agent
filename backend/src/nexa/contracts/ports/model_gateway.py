from __future__ import annotations

from collections.abc import AsyncIterator
from typing import Protocol

from ..model import ChatRequest, ChatResponse, ChatStreamEvent, LedgerOutcome, Usage


class RunLedgerHook(Protocol):
    async def record(
        self,
        run_id: str,
        call_id: str,
        attempt: int,
        provider: str,
        model: str,
        usage: Usage,
        outcome: LedgerOutcome,
    ) -> None: ...


class ModelGatewayPort(Protocol):
    async def acomplete(self, request: ChatRequest) -> ChatResponse: ...
    def astream(self, request: ChatRequest) -> AsyncIterator[ChatStreamEvent]: ...
