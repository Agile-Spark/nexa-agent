from __future__ import annotations

import dataclasses
import json
import types
from collections.abc import AsyncIterator, Awaitable, Callable, Mapping, Sequence
from contextlib import asynccontextmanager, suppress
from copy import deepcopy
from dataclasses import dataclass, field, replace
from typing import Any, Union, get_args, get_origin, get_type_hints

from pydantic import BaseModel, RootModel, TypeAdapter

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
    ModelDeploymentSpec,
    RerankRequest,
    RerankResponse,
    ToolCall,
    ToolCallDelta,
)
from ..contracts.ports.model_gateway import RunLedgerHook, model_attempt_callbacks
from ..contracts.ports.model_provider import ModelProviderPort
from .hooks import ModelHook
from .ledger import LedgerRecorder
from .router import ModelRouter, _Attempt

type ToolModels = Mapping[str, type[BaseModel]]

_TOOL_FINISH_REASONS = ("tool_calls", "function_call")


def _strict_schema(schema: Mapping[str, Any], *, generated: bool) -> None:
    # OpenAI strict mode requires closed objects and every property to be required.
    if schema.get("patternProperties"):
        raise ModelRequestError("Strict response models cannot use patternProperties")
    schema_type = schema.get("type")
    object_type = schema_type == "object" or (
        isinstance(schema_type, list) and "object" in schema_type
    )
    if object_type or {"properties", "additionalProperties"} & schema.keys():
        closed = schema.get("additionalProperties", False if generated else None) is False
        if not closed:
            raise ModelRequestError(
                "Strict response models cannot allow additional object properties"
            )
        if generated and isinstance(schema, dict):
            schema["additionalProperties"] = False
            if "properties" in schema:
                schema["required"] = list(schema["properties"])
    if generated and isinstance(schema, dict) and schema.get("default") is None:
        schema.pop("default", None)
    children = []
    for key in ("properties", "$defs", "definitions", "dependentSchemas"):
        bucket = schema.get(key)
        if isinstance(bucket, Mapping):
            children.extend(bucket.values())
    for key in ("anyOf", "allOf", "oneOf", "prefixItems"):
        bucket = schema.get(key)
        if isinstance(bucket, (list, tuple)):
            children.extend(bucket)
    children.extend(schema.get(key) for key in ("items", "contains", "not", "if", "then", "else"))
    for child in children:
        if isinstance(child, Mapping):
            _strict_schema(child, generated=generated)


def _strict_root(schema: Mapping[str, Any], *, generated: bool) -> None:
    if schema.get("type") != "object" or "anyOf" in schema:
        raise ModelRequestError("Strict response schema root must be an object")
    _strict_schema(schema, generated=generated)


def _prepare_response_format(request: ChatRequest, response_model: type[BaseModel] | None):
    fmt = request.response_format
    if fmt is None:
        if response_model is None:
            return request
        generated = response_model.model_json_schema()
        ref = generated.get("$ref")
        if isinstance(ref, str) and ref.startswith("#/$defs/"):
            definition = generated.get("$defs", {}).get(ref.removeprefix("#/$defs/"), {})
            generated = {
                **definition,
                **{key: val for key, val in generated.items() if key != "$ref"},
            }
        _strict_root(generated, generated=True)
        return replace(
            request,
            response_format={
                "type": "json_schema",
                "json_schema": {
                    "name": response_model.__name__,
                    "schema": generated,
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
    _strict_root(schema["schema"], generated=False)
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


def _validation_input(value: Any) -> Any:
    # Use Python field values, including excluded and aliased fields. Serializers
    # describe output and can discard data required for validating input.
    if isinstance(value, RootModel):
        return _validation_input(value.root)
    if isinstance(value, BaseModel):
        return {key: _validation_input(item) for key, item in dict(value).items()}
    if dataclasses.is_dataclass(value) and not isinstance(value, type):
        values = {
            field.name: _validation_input(getattr(value, field.name))
            for field in dataclasses.fields(value)
        }
        return type(value)(**values)
    if isinstance(value, dict):
        return {key: _validation_input(item) for key, item in value.items()}
    if isinstance(value, list):
        return [_validation_input(item) for item in value]
    if isinstance(value, tuple):
        return tuple(_validation_input(item) for item in value)
    if isinstance(value, (set, frozenset)):
        return type(value)(_validation_input(item) for item in value)
    return value


def _field_snapshot(value: Any) -> tuple[type, Any]:
    # Include types so changing an int to an equal-valued bool still triggers validation.
    if isinstance(value, BaseModel):
        fields = value.root if isinstance(value, RootModel) else dict(value)
        return type(value), _field_snapshot(fields)
    if dataclasses.is_dataclass(value) and not isinstance(value, type):
        return type(value), tuple(
            (field.name, _field_snapshot(getattr(value, field.name)))
            for field in dataclasses.fields(value)
        )
    if isinstance(value, Mapping):
        return dict, tuple(
            (_field_snapshot(key), _field_snapshot(item)) for key, item in value.items()
        )
    if isinstance(value, (list, tuple, set, frozenset)):
        return type(value), tuple(_field_snapshot(item) for item in value)
    return type(value), value


def _strict_revalidate(value: Any, annotation: Any) -> None:
    if annotation is Any:
        return
    origin = get_origin(annotation)
    args = get_args(annotation)
    if origin in (Union, types.UnionType):
        for candidate in args:
            if candidate is type(None) and value is None:
                return
            try:
                _strict_revalidate(value, candidate)
                return
            except (TypeError, ValueError):
                continue
        raise TypeError("strict union validation failed")
    if isinstance(annotation, type) and issubclass(annotation, BaseModel):
        nested = TypeAdapter(annotation).validate_python(value, strict=True)
        _strict_revalidate_model(nested, annotation)
        return
    if dataclasses.is_dataclass(annotation):
        if not isinstance(value, annotation):
            raise TypeError("strict dataclass validation failed")
        hints = get_type_hints(annotation)
        for data_field in dataclasses.fields(annotation):
            _strict_revalidate(getattr(value, data_field.name), hints.get(data_field.name, Any))
        return
    if isinstance(annotation, type) and annotation in (bool, int, float, str):
        if type(value) is not annotation:
            raise TypeError("strict scalar validation failed")
        return
    if origin in (set, frozenset, list, tuple):
        if not isinstance(value, origin):
            raise TypeError("strict collection validation failed")
        if origin is tuple and args and args[-1] is not Ellipsis:
            for item, item_type in zip(value, args, strict=True):
                _strict_revalidate(item, item_type)
            return
        item_type = args[0] if args else Any
        for item in value:
            _strict_revalidate(item, item_type)
        return
    if origin is dict:
        if not isinstance(value, dict):
            raise TypeError("strict mapping validation failed")
        key_type, item_type = args or (Any, Any)
        for key, item in value.items():
            _strict_revalidate(key, key_type)
            _strict_revalidate(item, item_type)
        return
    TypeAdapter(annotation).validate_python(value, strict=True)


def _strict_revalidate_model(value: BaseModel, model: type[BaseModel]) -> None:
    fields = value.model_fields if isinstance(value, type) else model.model_fields
    for name, model_field in fields.items():
        if hasattr(value, name):
            _strict_revalidate(getattr(value, name), model_field.annotation)


def _validate_hook_response(
    response: ChatResponse,
    original: ChatResponse,
    original_fields: Any,
    model: type[BaseModel] | None,
    tools: ToolModels,
) -> ChatResponse:
    parsed = response.parsed
    if model is not None:
        if response.content != original.content or parsed is None:
            content_parsed = _validate_structured_output(response.content, model)
        else:
            content_parsed = original.parsed
        try:
            if isinstance(parsed, BaseModel):
                # model_validate can trust an existing instance without checking its fields.
                if parsed is not original.parsed or _field_snapshot(parsed) != original_fields:
                    _strict_revalidate_model(parsed, model)
                    parsed = model.model_validate(
                        _validation_input(parsed), strict=True, by_alias=False, by_name=True
                    )
            elif parsed is not None:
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


def _validate_tool_finish(
    finish: str | None,
    calls: tuple[ToolCall, ...],
    *,
    tool_choice: str | Mapping[str, Any] | None,
    requested: bool,
) -> None:
    choice = tool_choice
    required = choice == "required"
    if choice == "none" and (calls or finish in _TOOL_FINISH_REASONS):
        raise ToolArgumentsValidationError("Tool calls are forbidden by tool_choice='none'")
    if required and not calls:
        raise ToolArgumentsValidationError("tool_choice requires a tool call")
    if isinstance(choice, Mapping) and calls:
        selected_function = choice.get("function")
        selected = selected_function.get("name") if isinstance(selected_function, Mapping) else None
        if not isinstance(selected, str) or any(call.name != selected for call in calls):
            raise ToolArgumentsValidationError("Tool call does not match tool_choice")
    if finish in _TOOL_FINISH_REASONS and not calls:
        raise ToolArgumentsValidationError("Tool call finish reason without any tool calls")
    if (calls or requested) and finish not in (None, "stop", *_TOOL_FINISH_REASONS):
        raise ToolArgumentsValidationError("Incomplete tool calls")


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
        self,
        request: ChatRequest,
        model: type[BaseModel] | None,
        *,
        before_attempt: Callable[[], int | None] | None = None,
        on_attempt: Callable[[], None] | None = None,
    ) -> tuple[ChatRequest, AsyncIterator[tuple[_Attempt, ChatRequest]]]:
        request = _prepare_response_format(request, model)
        attempts = self._chat_attempts(request, before_attempt, on_attempt)
        if not self._hooks:
            return request, attempts
        required_format = request.response_format is not None
        response_format = (
            deepcopy(_field_snapshot(request.response_format)) if required_format else None
        )
        tools = deepcopy(_field_snapshot(request.tools)) if request.tools else None
        tool_choice = (
            deepcopy(_field_snapshot(request.tool_choice))
            if request.tool_choice is not None
            else None
        )
        for hook in self._hooks:
            request = await hook.before_request(request)
        if required_format and request.response_format is None:
            raise ModelRequestError("A model hook removed the required response_format")
        if required_format and _field_snapshot(request.response_format) != response_format:
            raise ModelRequestError("A model hook changed the required response format")
        if (tools is not None and _field_snapshot(request.tools) != tools) or (
            tool_choice is not None and _field_snapshot(request.tool_choice) != tool_choice
        ):
            raise ModelRequestError("A model hook changed the required tool calling parameters")
        request = _prepare_response_format(request, model)
        return request, self._chat_attempts(request, before_attempt, on_attempt)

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
        original_fields = deepcopy(_field_snapshot(original.parsed)) if model else None
        for hook in self._hooks:
            response = await hook.after_response(request, response)
        return _validate_hook_response(response, original, original_fields, model, tools)

    def _chat_attempts(
        self,
        request: ChatRequest,
        before_attempt: Callable[[], int | None] | None,
        on_attempt: Callable[[], None] | None,
    ) -> AsyncIterator[tuple[_Attempt, ChatRequest]]:
        validate = getattr(self._provider, "validate_chat_request", None)
        attempt_request = request

        def preflight(deployment: ModelDeploymentSpec) -> object:
            nonlocal attempt_request
            if before_attempt is not None and (cap := before_attempt()) is not None:
                if request.max_tokens is not None:
                    cap = min(request.max_tokens, cap)
                attempt_request = replace(request, max_tokens=cap)

            if validate is not None:
                return validate(attempt_request, deployment=deployment.deployment_id)
            return None

        attempts = self._router.attempts(
            request.model,
            "chat",
            structured=request.response_format is not None,
            tools=bool(request.tools or request.tool_choice),
            preflight=preflight if validate is not None or before_attempt is not None else None,
            before_attempt=on_attempt,
        )
        return ((attempt, attempt_request) async for attempt in attempts)

    async def acomplete(
        self,
        request: ChatRequest,
        *,
        response_model: type[BaseModel] | None = None,
        tool_models: ToolModels | None = None,
    ) -> ChatResponse:
        call_id = self._ledger.new_call_id()
        run_id = request.run_id or ""
        on_usage, before_attempt, on_attempt = model_attempt_callbacks(request)
        request, attempts = await self._prepare_chat(
            request, response_model, before_attempt=before_attempt, on_attempt=on_attempt
        )
        async for attempt, attempt_request in attempts:
            async with self._router.record(
                attempt, self._ledger, run_id, call_id, on_usage=on_usage
            ):
                response = await self._provider.acomplete(
                    attempt_request, deployment=attempt.deployment.deployment_id
                )
                attempt.usage = response.usage
                attempt.provider, attempt.model = response.provider, response.model
                attempt.retry_allowed = False
                finish = response.finish_reason
                requested = bool(request.tools or request.tool_choice)
                _validate_tool_finish(
                    finish,
                    response.tool_calls,
                    tool_choice=request.tool_choice,
                    requested=requested,
                )
                response = await self._finalize_response(
                    attempt_request, response, response_model, tool_models or {}
                )
                _validate_tool_finish(
                    finish,
                    response.tool_calls,
                    tool_choice=request.tool_choice,
                    requested=requested,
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
        async for attempt, attempt_request in attempts:
            async with self._router.record(attempt, self._ledger, run_id, call_id):
                text_parts = []
                tool_calls = _StreamToolCallAccumulator()
                finish = None
                received_chunk = False
                stream = self._provider.astream(
                    attempt_request, deployment=attempt.deployment.deployment_id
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
                        reason = chunk.finish_reason
                        if (
                            reason is not None
                            and finish in (None, "stop", *_TOOL_FINISH_REASONS)
                            and (reason != "stop" or finish not in _TOOL_FINISH_REASONS)
                        ):
                            finish = reason
                        for delta in chunk.tool_call_deltas:
                            tool_calls.add(delta)
                        if chunk.text_delta:
                            text_parts.append(chunk.text_delta)
                            attempt.retry_allowed = False
                            yield ChatStreamEvent(kind="content_delta", text_delta=chunk.text_delta)
                if not received_chunk:
                    raise ModelResponseError("Model returned an empty stream")
                calls = tool_calls.calls()
                requested = bool(request.tools or request.tool_choice)
                _validate_tool_finish(
                    finish, calls, tool_choice=request.tool_choice, requested=requested
                )
                attempt.retry_allowed = False
                response = await self._finalize_response(
                    request,
                    ChatResponse(
                        "".join(text_parts),
                        calls,
                        usage=attempt.usage,
                        provider=attempt.provider,
                        model=attempt.model,
                        finish_reason=finish,
                    ),
                    response_model,
                    tool_models or {},
                )
                _validate_tool_finish(
                    finish,
                    response.tool_calls,
                    tool_choice=request.tool_choice,
                    requested=requested,
                )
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
        on_usage, before_attempt, on_attempt = model_attempt_callbacks(request)
        async for attempt in self._router.attempts(
            request.model,
            capability,
            preflight=(lambda _: before_attempt()) if before_attempt is not None else None,
            before_attempt=on_attempt,
        ):
            async with self._router.record(
                attempt, self._ledger, request.run_id or "", call_id, on_usage=on_usage
            ):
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
