from __future__ import annotations

import json
from collections.abc import AsyncIterator, Awaitable, Callable, Mapping, Sequence
from contextlib import asynccontextmanager, suppress
from dataclasses import dataclass, field, replace
from typing import Any

from pydantic import BaseModel

from ..contracts.errors import (
    ModelRequestError,
    ModelResponseError,
    StructuredOutputValidationError,
    ToolArgumentsValidationError,
)
from ..contracts.model import (
    ChatRequest,
    ChatResponse,
    ChatStreamChunk,
    ChatStreamEvent,
    EmbedRequest,
    EmbedResponse,
    ModelCapability,
    RerankRequest,
    RerankResponse,
    ToolCall,
    ToolCallDelta,
)
from ..contracts.ports.model_gateway import RunLedgerHook
from ..contracts.ports.model_provider import ModelProviderPort
from .hooks import ModelHook
from .ledger import LedgerRecorder
from .router import ModelRouter, _Attempt

type ToolModels = Mapping[str, type[BaseModel]]


def _strict_schema(schema: dict[str, Any]) -> dict[str, Any]:
    if not isinstance(schema, dict):
        return schema
    # OpenAI strict mode requires closed objects and every property to be required.
    for key in ("properties", "$defs"):
        for value in schema.get(key, {}).values():
            _strict_schema(value)
    for key in ("anyOf", "allOf", "oneOf", "prefixItems"):
        for value in schema.get(key, ()):
            _strict_schema(value)
    if isinstance(schema.get("items"), dict):
        _strict_schema(schema["items"])
    if schema.get("type") == "object":
        if schema.setdefault("additionalProperties", False) is not False:
            raise ModelRequestError(
                "Strict response models cannot allow additional object properties"
            )
        if "properties" in schema:
            schema["required"] = list(schema["properties"])
    if schema.get("default") is None:
        schema.pop("default", None)
    return schema


def _prepare_response_format(request: ChatRequest, response_model: type[BaseModel] | None):
    fmt = request.response_format
    if fmt is None:
        if response_model is None:
            return request
        return replace(
            request,
            response_format={
                "type": "json_schema",
                "json_schema": {
                    "name": response_model.__name__,
                    "schema": _strict_schema(response_model.model_json_schema()),
                    "strict": True,
                },
            },
        )
    schema = fmt.get("json_schema") if isinstance(fmt, Mapping) else None
    if (
        not isinstance(schema, Mapping)
        or fmt.get("type") != "json_schema"
        or not isinstance(schema.get("name"), str)
        or not schema["name"].strip()
        or not isinstance(schema.get("schema"), Mapping)
        or schema.get("strict") is not True
    ):
        raise ModelRequestError("response_format must be a strict json_schema")
    return request


def _reject_constant(token: str):
    raise ValueError(f"Invalid JSON value: {token}")


def _validate_tool_calls(
    calls: tuple[ToolCall, ...], tool_models: ToolModels
) -> tuple[ToolCall, ...]:
    validated = []
    for call in calls:
        if not all(isinstance(value, str) and value.strip() for value in (call.call_id, call.name)):
            raise ToolArgumentsValidationError("Tool call ID and name are required")
        try:
            args = call.arguments
            if isinstance(args, str):
                args = json.loads(args, parse_constant=_reject_constant)
            if not isinstance(args, Mapping):
                raise ValueError
            args = dict(args)
            if any(not isinstance(key, str) for key in args):
                raise ValueError
            json.dumps(args, allow_nan=False)
            if call.name in tool_models:
                tool_models[call.name].model_validate(args, strict=True)
        except (ValueError, TypeError, RecursionError):
            raise ToolArgumentsValidationError(
                f"Invalid arguments for tool {call.name!r}"
            ) from None
        validated.append(replace(call, arguments=args))
    return tuple(validated)


def _validate_structured_output(content: str | None, model: type[BaseModel]) -> BaseModel:
    if not content:
        raise StructuredOutputValidationError("Structured output was empty")
    try:
        json.loads(content, parse_constant=_reject_constant)
        return model.model_validate_json(content, strict=True)
    except (ValueError, RecursionError):
        raise StructuredOutputValidationError("Invalid structured output") from None


def _validate_response(response: ChatResponse, model: type[BaseModel] | None, tools: ToolModels):
    return replace(
        response,
        tool_calls=_validate_tool_calls(response.tool_calls, tools),
        parsed=_validate_structured_output(response.content, model) if model else response.parsed,
    )


def _validate_hook_response(
    response: ChatResponse, original: ChatResponse, model: type[BaseModel] | None, tools: ToolModels
) -> ChatResponse:
    parsed = response.parsed
    if model is not None:
        if response.content != original.content:
            content_parsed = _validate_structured_output(response.content, model)
        else:
            content_parsed = original.parsed
        try:
            if isinstance(parsed, BaseModel):
                # model_validate can trust an existing instance without checking its fields.
                parsed = parsed.model_dump(round_trip=True, warnings=False)
            if parsed is not None:
                parsed = model.model_validate(parsed, strict=True, by_name=True)
        except (ValueError, TypeError, RecursionError):
            raise StructuredOutputValidationError(
                "Invalid structured output from model hook"
            ) from None
        if response.parsed is None or (
            response.parsed is original.parsed and response.content != original.content
        ):
            parsed = content_parsed
    return replace(
        response, tool_calls=_validate_tool_calls(response.tool_calls, tools), parsed=parsed
    )


@dataclass
class _ToolFragments:
    name: str | None = None
    parts: list[str] = field(default_factory=list)


class _StreamToolCallAccumulator:
    def __init__(self) -> None:
        self._indices: dict[int, str] = {}
        self._calls: dict[str, _ToolFragments] = {}

    def add(self, delta: ToolCallDelta) -> None:
        call_id = delta.call_id
        previous = self._indices.get(delta.index)
        if call_id is None:
            call_id = previous
        if not isinstance(call_id, str) or not call_id.strip():
            raise ToolArgumentsValidationError("Missing stream tool call ID")
        if previous is not None and previous != call_id:
            raise ToolArgumentsValidationError("Conflicting stream tool call ID")
        self._indices[delta.index] = call_id
        call = self._calls.setdefault(call_id, _ToolFragments())
        if delta.name:
            if call.name is not None and call.name != delta.name:
                raise ToolArgumentsValidationError("Conflicting stream tool call name")
            call.name = delta.name
        if not isinstance(delta.arguments_delta, str):
            raise ToolArgumentsValidationError("Invalid stream tool argument fragment")
        call.parts.append(delta.arguments_delta)

    def calls(self) -> tuple[ToolCall, ...]:
        calls = []
        for call_id, call in self._calls.items():
            if not call.name:
                raise ToolArgumentsValidationError("Missing stream tool call name")
            try:
                args = json.loads("".join(call.parts), parse_constant=_reject_constant)
            except (ValueError, RecursionError):
                raise ToolArgumentsValidationError("Invalid stream tool arguments") from None
            if not isinstance(args, dict):
                raise ToolArgumentsValidationError("Stream tool arguments must be a JSON object")
            calls.append(ToolCall(call_id, call.name, args))
        return tuple(calls)


@asynccontextmanager
async def _provider_stream(stream: AsyncIterator[ChatStreamChunk]):
    close = getattr(stream, "aclose", None)
    try:
        yield stream
    except BaseException:
        if close is not None:
            with suppress(Exception):
                await close()
        raise
    else:
        if close is not None:
            await close()


class ModelGateway:
    def __init__(
        self,
        provider: ModelProviderPort,
        router: ModelRouter,
        *,
        ledger_hook: RunLedgerHook | None = None,
        hooks: Sequence[ModelHook] = (),
    ) -> None:
        self._provider = provider
        self._router = router
        self._ledger = LedgerRecorder(ledger_hook)
        self._hooks = tuple(hooks)

    async def _prepare_chat(
        self, request: ChatRequest, model: type[BaseModel] | None
    ) -> tuple[ChatRequest, AsyncIterator[_Attempt]]:
        request = _prepare_response_format(request, model)
        attempts = self._chat_attempts(request)
        original = request
        for hook in self._hooks:
            request = await hook.before_request(request)
        if request is not original:
            request = _prepare_response_format(request, model)
            if original.response_format is not None and request.response_format is None:
                raise ModelRequestError("A model hook removed the required response_format")
            if (original.tools or original.tool_choice) and not (
                request.tools or request.tool_choice
            ):
                raise ModelRequestError("A model hook removed the required tool calling parameters")
            attempts = self._chat_attempts(request)
        return request, attempts

    async def _finalize_response(
        self,
        request: ChatRequest,
        response: ChatResponse,
        model: type[BaseModel] | None,
        tools: ToolModels,
    ) -> ChatResponse:
        original = response = _validate_response(response, model, tools)
        if not self._hooks:
            return response
        for hook in self._hooks:
            response = await hook.after_response(request, response)
        return _validate_hook_response(response, original, model, tools)

    def _chat_attempts(self, request: ChatRequest) -> AsyncIterator[_Attempt]:
        return self._router.attempts(
            request.model,
            "chat",
            structured=request.response_format is not None,
            tools=bool(request.tools or request.tool_choice),
        )

    async def acomplete(
        self,
        request: ChatRequest,
        *,
        response_model: type[BaseModel] | None = None,
        tool_models: ToolModels | None = None,
    ) -> ChatResponse:
        call_id = self._ledger.new_call_id()
        run_id = request.run_id or ""
        request, attempts = await self._prepare_chat(request, response_model)
        async for attempt in attempts:
            async with self._router.record(attempt, self._ledger, run_id, call_id):
                response = await self._provider.acomplete(
                    request, deployment=attempt.deployment.deployment_id
                )
                attempt.usage = response.usage
                attempt.provider, attempt.model = response.provider, response.model
                attempt.retry_allowed = False
                response = await self._finalize_response(
                    request, response, response_model, tool_models or {}
                )
            if attempt.error is None:
                return response
        raise AssertionError("Router completed without a model response")

    async def astream(
        self,
        request: ChatRequest,
        *,
        response_model: type[BaseModel] | None = None,
        tool_models: ToolModels | None = None,
    ) -> AsyncIterator[ChatStreamEvent]:
        call_id = self._ledger.new_call_id()
        run_id = request.run_id or ""
        request, attempts = await self._prepare_chat(request, response_model)
        async for attempt in attempts:
            async with self._router.record(attempt, self._ledger, run_id, call_id):
                text_parts = []
                tool_calls = _StreamToolCallAccumulator()
                finish = None
                incomplete = False
                received_chunk = False
                stream = self._provider.astream(
                    request, deployment=attempt.deployment.deployment_id
                )
                async with _provider_stream(stream):
                    async for chunk in stream:
                        received_chunk = True
                        if chunk.usage is not None:
                            attempt.usage = chunk.usage
                        if chunk.provider is not None:
                            attempt.provider = chunk.provider
                        if chunk.model is not None:
                            attempt.model = chunk.model
                        finish = chunk.finish_reason or finish
                        if chunk.finish_reason not in (None, "stop", "tool_calls", "function_call"):
                            incomplete = True
                        for delta in chunk.tool_call_deltas:
                            tool_calls.add(delta)
                        if chunk.text_delta:
                            text_parts.append(chunk.text_delta)
                            attempt.retry_allowed = False
                            yield ChatStreamEvent(kind="content_delta", text_delta=chunk.text_delta)
                if not received_chunk:
                    raise ModelResponseError("Model returned an empty stream")
                calls = tool_calls.calls()
                if calls and incomplete:
                    raise ToolArgumentsValidationError("Incomplete stream tool calls")
                attempt.retry_allowed = False
                response = await self._finalize_response(
                    request,
                    ChatResponse(
                        "".join(text_parts),
                        calls,
                        usage=attempt.usage,
                        provider=attempt.provider,
                        model=attempt.model,
                    ),
                    response_model,
                    tool_models or {},
                )
                if response.tool_calls and incomplete:
                    raise ToolArgumentsValidationError("Incomplete stream tool calls")
            if attempt.error is not None:
                continue
            if response.tool_calls:
                yield ChatStreamEvent(
                    kind="tool_calls",
                    tool_calls=response.tool_calls,
                    provider=response.provider,
                    model=response.model,
                )
            yield ChatStreamEvent(
                kind="completed",
                tool_calls=response.tool_calls,
                parsed=response.parsed,
                usage=response.usage,
                provider=response.provider,
                model=response.model,
                finish_reason=finish,
            )
            return

    async def _query[
        Request: (EmbedRequest, RerankRequest),
        Response: (EmbedResponse, RerankResponse),
    ](
        self,
        request: Request,
        capability: ModelCapability,
        invoke: Callable[[Request, str], Awaitable[Response]],
    ) -> Response:
        call_id = self._ledger.new_call_id()
        async for attempt in self._router.attempts(request.model, capability):
            async with self._router.record(attempt, self._ledger, request.run_id or "", call_id):
                response = await invoke(request, attempt.deployment.deployment_id)
                attempt.provider, attempt.model, attempt.usage = (
                    response.provider,
                    response.model,
                    response.usage,
                )
            if attempt.error is None:
                return response
        raise AssertionError("Router completed without a model response")

    async def aembed(self, request: EmbedRequest) -> EmbedResponse:
        return await self._query(
            request,
            "embedding",
            lambda req, deployment: self._provider.aembed(req, deployment=deployment),
        )

    async def arerank(self, request: RerankRequest) -> RerankResponse:
        return await self._query(
            request,
            "rerank",
            lambda req, deployment: self._provider.arerank(req, deployment=deployment),
        )


ChatClient = ModelGateway
