from __future__ import annotations

from typing import Protocol

from ..model import ChatRequest, ChatResponse, Usage


class RunLedgerHook(Protocol):
    async def record(
        self,
        run_id: str,
        call_id: str,
        attempt: int,
        provider: str,
        model: str,
        usage: Usage,
        outcome: str,
    ) -> None: ...


class ModelGatewayPort(Protocol):
    async def acomplete(self, request: ChatRequest) -> ChatResponse: ...
    async def astream(self, request: ChatRequest): ...
