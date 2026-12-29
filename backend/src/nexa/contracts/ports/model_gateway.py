from __future__ import annotations

from collections.abc import AsyncIterator, Callable, Iterator
from contextlib import contextmanager
from contextvars import ContextVar
from typing import Protocol

from ..model import (
    ChatRequest,
    ChatResponse,
    ChatStreamEvent,
    EmbedRequest,
    EmbedResponse,
    LedgerOutcome,
    RerankRequest,
    RerankResponse,
    Usage,
)

_attempt_observer: ContextVar[
    tuple[ChatRequest, Callable[[Usage], None], Callable[[], int] | None] | None
] = ContextVar("chat_attempt_observer", default=None)


@contextmanager
def observe_chat_attempts(
    request: ChatRequest,
    observer: Callable[[Usage], None],
    *,
    before_attempt: Callable[[], int] | None = None,
) -> Iterator[None]:
    """Observe usage and optionally provide a token cap before each completion attempt."""
    token = _attempt_observer.set((request, observer, before_attempt))
    try:
        yield
    finally:
        _attempt_observer.reset(token)


def chat_attempt_callbacks(
    request: ChatRequest,
) -> tuple[Callable[[Usage], None] | None, Callable[[], int] | None]:
    registered = _attempt_observer.get()
    if registered is not None and registered[0] is request:
        return registered[1], registered[2]
    return None, None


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
    async def aembed(self, request: EmbedRequest) -> EmbedResponse: ...
    async def arerank(self, request: RerankRequest) -> RerankResponse: ...
