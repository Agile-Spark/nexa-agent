from __future__ import annotations

from collections.abc import AsyncIterator, Callable, Iterator
from contextlib import contextmanager
from contextvars import ContextVar
from typing import Protocol

from ..model import ChatRequest, ChatResponse, ChatStreamEvent, LedgerOutcome, Usage

_attempt_observer: ContextVar[tuple[ChatRequest, Callable[[Usage], None]] | None] = ContextVar(
    "chat_attempt_observer", default=None
)


@contextmanager
def observe_chat_attempts(
    request: ChatRequest, observer: Callable[[Usage], None]
) -> Iterator[None]:
    """Observe usage for one completion without changing the model request DTO."""
    token = _attempt_observer.set((request, observer))
    try:
        yield
    finally:
        _attempt_observer.reset(token)


def chat_attempt_observer(request: ChatRequest) -> Callable[[Usage], None] | None:
    registered = _attempt_observer.get()
    if registered is not None and registered[0] is request:
        return registered[1]
    return None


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
