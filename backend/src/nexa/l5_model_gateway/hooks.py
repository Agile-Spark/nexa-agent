from typing import Protocol

from ..contracts.model import ChatRequest, ChatResponse


class ModelHook(Protocol):
    async def before_request(self, request: ChatRequest) -> ChatRequest: ...
    async def after_response(
        self, request: ChatRequest, response: ChatResponse
    ) -> ChatResponse: ...


class NoopModelHook:
    async def before_request(self, request: ChatRequest) -> ChatRequest:
        return request

    async def after_response(self, request: ChatRequest, response: ChatResponse) -> ChatResponse:
        return response
