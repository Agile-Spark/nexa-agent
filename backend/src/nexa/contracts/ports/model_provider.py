from __future__ import annotations

from collections.abc import AsyncIterator
from typing import Protocol

from ..model import (
    ChatRequest,
    ChatResponse,
    ChatStreamChunk,
    EmbedRequest,
    EmbedResponse,
    RerankRequest,
    RerankResponse,
)


class ModelProviderPort(Protocol):
    async def acomplete(
        self, request: ChatRequest, *, deployment: str | None = None
    ) -> ChatResponse: ...

    def astream(
        self, request: ChatRequest, *, deployment: str | None = None
    ) -> AsyncIterator[ChatStreamChunk]: ...

    async def aembed(
        self, request: EmbedRequest, *, deployment: str | None = None
    ) -> EmbedResponse: ...

    async def arerank(
        self, request: RerankRequest, *, deployment: str | None = None
    ) -> RerankResponse: ...
