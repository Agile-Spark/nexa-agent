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
    tuple[
        ChatRequest | EmbedRequest | RerankRequest,
        Callable[[Usage], None],
        Callable[[], int | None] | None,
        Callable[[], None] | None,
    ]
    | None
] = ContextVar("model_attempt_observer", default=None)


@contextmanager
def observe_model_attempts(
    request: ChatRequest | EmbedRequest | RerankRequest,
    observer: Callable[[Usage], None],
    *,
    before_attempt: Callable[[], int | None] | None = None,
    on_attempt: Callable[[], None] | None = None,
) -> Iterator[None]:
    """Observe usage and optionally check budget before each provider attempt."""
    token = _attempt_observer.set((request, observer, before_attempt, on_attempt))
    try:
        yield
    finally:
        _attempt_observer.reset(token)


observe_chat_attempts = observe_model_attempts


def model_attempt_callbacks(
    request: ChatRequest | EmbedRequest | RerankRequest,
) -> tuple[
    Callable[[Usage], None] | None, Callable[[], int | None] | None, Callable[[], None] | None
]:
    registered = _attempt_observer.get()
    if registered is not None and registered[0] is request:
        return registered[1], registered[2], registered[3]
    return None, None, None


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
