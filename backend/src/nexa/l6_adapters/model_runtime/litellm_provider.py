from __future__ import annotations

import json
import math
from collections.abc import AsyncIterator, Mapping
from contextlib import asynccontextmanager, contextmanager, suppress
from dataclasses import replace
from typing import Any

import litellm
import openai
from litellm.litellm_core_utils.streaming_handler import CustomStreamWrapper
from pydantic import BaseModel

from ...contracts.errors import (
    ModelNotRegisteredError,
    ModelRequestError,
    ModelResponseError,
    ModelUnavailableError,
    StructuredOutputUnsupportedError,
    ToolArgumentsValidationError,
    ToolCallingUnsupportedError,
)
from ...contracts.model import (
    ChatRequest,
    ChatResponse,
    ChatStreamChunk,
    EmbedRequest,
    EmbedResponse,
    ModelCapability,
    ModelDeploymentSpec,
    RerankHit,
    RerankRequest,
    RerankResponse,
    RerankUsage,
    ToolCall,
    ToolCallDelta,
    Usage,
)
from .config import ModelRuntimeConfig, resolve_env_references
from .errors import translate_provider_error
from .local_bge_m3 import LocalBgeM3Embedder, validate_vectors


# The OpenAI embedding adapter uses "max_retries or DEFAULT_MAX_RETRIES".
# Keep the zero value when LiteLLM tests its truthiness.
class _ZeroRetries(int):
    def __bool__(self) -> bool:
        return True


@asynccontextmanager
async def _translate_errors():
    try:
        yield
    except Exception as error:
        translated = translate_provider_error(error)
        if translated is error:
            raise
        for name in ("observed_provider", "observed_model", "observed_usage"):
            if hasattr(error, name):
                with suppress(Exception):
                    setattr(translated, name, getattr(error, name))
        raise translated from None


def _get(value: Any, key: str, default: Any = None) -> Any:
    return value.get(key, default) if isinstance(value, Mapping) else getattr(value, key, default)


def _optional_text(value: Any, field: str) -> str | None:
    if value is not None and not isinstance(value, str):
        raise ModelResponseError(f"Invalid provider field: {field}")
    return value


def _items(value: Any, field: str) -> list | tuple:
    if not isinstance(value, (list, tuple)):
        raise ModelResponseError(f"Invalid provider field: {field}")
    return value


def _usage(raw: Any) -> Usage | None:
    if raw is None:
        return None
    counts = tuple(
        _get(raw, key, 0) for key in ("prompt_tokens", "completion_tokens", "total_tokens")
    )
    if any(type(value) is not int or value < 0 for value in counts):
        raise ModelResponseError("Invalid provider usage")
    return Usage(*counts)


def _rerank_usage(raw: Any) -> tuple[Usage, bool]:
    usage = _get(raw, "usage")
    provider_usage = _get(raw, "provider_usage")
    meta = _get(raw, "meta")
    tokens = _get(meta, "tokens")
    billed = _get(meta, "billed_units")

    invalid = False

    def count(*fields: tuple[Any, str]) -> int | None:
        nonlocal invalid
        for source, field in fields:
            value = _get(source, field)
            if value is None:
                continue
            if type(value) is int and value >= 0:
                return value
            invalid = True
        return None

    prompt = count(
        (usage, "prompt_tokens"),
        (usage, "input_tokens"),
        (provider_usage, "prompt_tokens"),
        (provider_usage, "input_tokens"),
        (tokens, "input_tokens"),
        (billed, "input_tokens"),
    )
    completion = (
        count(
            (usage, "completion_tokens"),
            (usage, "output_tokens"),
            (provider_usage, "completion_tokens"),
            (provider_usage, "output_tokens"),
            (tokens, "output_tokens"),
            (billed, "output_tokens"),
        )
        or 0
    )
    total = count(
        (usage, "total_tokens"),
        (provider_usage, "total_tokens"),
        (tokens, "total_tokens"),
        (billed, "total_tokens"),
    )
    search_units = count(
        (usage, "search_units"),
        (provider_usage, "search_units"),
        (billed, "search_units"),
        (tokens, "search_units"),
    )
    prompt = prompt or 0
    total = total if total is not None else prompt + completion
    if search_units is not None:
        return RerankUsage(prompt, completion, total, search_units=search_units), invalid
    return Usage(prompt, completion, total), invalid


def _reject_constant(token: str):
    raise ValueError(f"Invalid JSON value: {token}")


def _tool_call(raw: Any) -> ToolCall:
    function = _get(raw, "function")
    call_id = _get(raw, "id")
    name = _get(function, "name")
    args = _get(function, "arguments")
    try:
        arguments = (
            json.loads(args, parse_constant=_reject_constant) if isinstance(args, str) else args
        )
        if not isinstance(arguments, dict):
            raise ValueError
        if not all(isinstance(value, str) and value.strip() for value in (call_id, name)):
            raise ValueError
    except (ValueError, RecursionError):
        raise ToolArgumentsValidationError("Invalid provider tool call") from None
    return ToolCall(call_id, name, arguments)


def _tool_delta(raw: Any) -> ToolCallDelta:
    index = _get(raw, "index")
    function = _get(raw, "function")
    if type(index) is not int or index < 0:
        raise ModelResponseError("Invalid tool call delta index")
    return ToolCallDelta(
        index,
        _optional_text(_get(raw, "id"), "tool call id"),
        _optional_text(_get(function, "name"), "tool name"),
        _optional_text(_get(function, "arguments"), "tool arguments delta") or "",
    )


@contextmanager
def _response_metadata(
    raw: Any, deployment: ModelDeploymentSpec, *, stream: CustomStreamWrapper | None = None
):
    model = None
    usage = None
    try:
        model = _optional_text(_get(raw, "model"), "model")
        if stream is not None:
            # LiteLLM puts the requested model on its synthesized chunks.
            reported = _optional_text(
                _get(_get(raw, "_hidden_params"), "provider_response_model"), "model"
            )
            model = reported or (None if model == stream.model else model)
        usage = _usage(_get(raw, "usage"))
        yield model, usage
    except ModelResponseError as error:
        error.observed_provider = deployment.provider
        error.observed_model = model
        error.observed_usage = usage
        if stream is not None and usage is None:
            # LiteLLM keeps usage on choice chunks internally until the final usage event.
            with suppress(ModelResponseError):
                error.observed_usage = _usage(stream.final_usage())
        raise


def _attach_observation(error: BaseException, *, provider: str, model: str, usage: Usage | None):
    for name, value in (
        ("observed_provider", provider),
        ("observed_model", model),
        ("observed_usage", usage),
    ):
        if value is not None:
            with suppress(Exception):
                setattr(error, name, value)


def _chat_response(raw: Any, *, provider: str, model: str, usage: Usage) -> ChatResponse:
    choices = _items(_get(raw, "choices"), "choices")
    if len(choices) > 1:
        raise ModelResponseError("Multiple chat candidates are not supported")
    message = _get(choices[0], "message") if choices else None
    if message is None:
        raise ModelResponseError("Missing chat response message")
    text = _optional_text(_get(message, "content"), "content")
    calls = _get(message, "tool_calls")
    if text is None and not calls and _get(message, "role") != "assistant":
        raise ModelResponseError("Missing chat response payload")
    return ChatResponse(
        content=text,
        tool_calls=tuple(_tool_call(item) for item in _items(calls, "tool_calls"))
        if calls is not None
        else (),
        usage=usage,
        provider=provider,
        model=model,
        finish_reason=_optional_text(_get(choices[0], "finish_reason"), "finish_reason"),
    )


def _stream_chunk(
    raw: Any, *, provider: str, model: str | None, usage: Usage | None
) -> ChatStreamChunk:
    choices = _items(_get(raw, "choices"), "choices")
    if len(choices) > 1:
        raise ModelResponseError("Multiple chat candidates are not supported")
    choice = choices[0] if choices else None
    index = _get(choice, "index", 0)
    if type(index) is not int or index != 0:
        raise ModelResponseError("Invalid chat stream choice index")
    delta = _get(choice, "delta")
    finish = _optional_text(_get(choice, "finish_reason"), "finish_reason")
    if choice is not None and delta is None and finish is None:
        raise ModelResponseError("Missing chat stream delta")
    tools = _get(delta, "tool_calls")
    return ChatStreamChunk(
        text_delta=_optional_text(_get(delta, "content"), "delta.content") or "",
        tool_call_deltas=tuple(_tool_delta(item) for item in _items(tools, "delta.tool_calls"))
        if tools is not None
        else (),
        usage=usage,
        provider=provider,
        model=model,
        finish_reason=finish,
    )


async def _checked_openai_stream(stream: openai.AsyncStream) -> AsyncIterator[Any]:
    # LiteLLM may discard or misclassify malformed choices during normalization.
    async with stream:
        async for chunk in stream:
            choices = _get(chunk, "choices")
            if not isinstance(choices, (list, tuple)) or len(choices) > 1:
                raise openai.APIResponseValidationError(stream.response, body=None)
            for choice in choices:
                index = _get(choice, "index")
                delta = _get(choice, "delta")
                finish = _get(choice, "finish_reason")
                if (
                    type(index) is not int
                    or index != 0
                    or (delta is not None and not isinstance(delta, (Mapping, BaseModel)))
                    or (finish is not None and not isinstance(finish, str))
                    or (delta is None and not finish)
                ):
                    raise openai.APIResponseValidationError(stream.response, body=None)
            yield chunk


def _bedrock_native_output(fields: Any) -> bool:
    match fields:
        case (
            {"output_format": Mapping()}
            | {"output_config": {"format": _}}
            | {"outputConfig": {"textFormat": Mapping()}}
        ):
            return True
    return False


def _schema_has_nontrivial_constraints(schema: Any) -> bool:
    if not isinstance(schema, Mapping):
        return False
    constraint_keys = {
        "minimum",
        "maximum",
        "exclusiveMinimum",
        "exclusiveMaximum",
        "multipleOf",
        "minLength",
        "maxLength",
        "pattern",
        "minItems",
        "maxItems",
        "uniqueItems",
        "format",
        "const",
        "enum",
    }
    if constraint_keys & schema.keys():
        return True
    for key in ("properties", "patternProperties", "$defs", "definitions", "dependentSchemas"):
        children = schema.get(key)
        if isinstance(children, Mapping) and any(
            _schema_has_nontrivial_constraints(item) for item in children.values()
        ):
            return True
    for key in ("items", "contains", "not", "if", "then", "else", "additionalProperties"):
        if _schema_has_nontrivial_constraints(schema.get(key)):
            return True
    for key in ("anyOf", "allOf", "oneOf", "prefixItems"):
        if any(_schema_has_nontrivial_constraints(item) for item in schema.get(key, ())):
            return True
    return False


def _validate_native_chat_params(params: dict[str, Any]) -> None:
    extra_body = params.get("extra_body")
    extra_body = extra_body if isinstance(extra_body, Mapping) else {}
    native_tools = {key for key in ("tools", "tool_choice") if key in params}
    if {"tools", "tool_choice", "response_format"} & extra_body.keys():
        raise ModelRequestError("extra_body cannot set native tool or response format parameters")

    model, provider, _, _ = litellm.get_llm_provider(
        params["model"],
        custom_llm_provider=params.get("custom_llm_provider"),
        api_base=params.get("api_base"),
    )
    if provider in ("bedrock", "bedrock_converse"):
        # The SDK can retry with a synthetic tool, without the output schema,
        # or over the non-streaming endpoint. Inspect deployment and body fields, too.
        if "response_format" in params or any(
            _bedrock_native_output(fields)
            for fields in (
                params,
                extra_body,
                params.get("additionalModelRequestFields"),
                extra_body.get("additionalModelRequestFields"),
            )
        ):
            raise StructuredOutputUnsupportedError(
                "Bedrock structured output cannot guarantee a single native request"
            )
        if any(
            _get(_get(tool, "function"), "strict") is True
            or "strict" in (_get(tool, "toolSpec") or {})
            for tool in params.get("tools", ())
        ):
            raise ToolCallingUnsupportedError(
                "Bedrock strict tools cannot guarantee a single native request"
            )
    if "response_format" in params and not litellm.supports_response_schema(
        model, custom_llm_provider=provider
    ):
        raise StructuredOutputUnsupportedError(
            "LiteLLM route cannot guarantee native structured output"
        )
    if provider in {"anthropic", "bedrock", "bedrock_converse"} and "response_format" in params:
        schema = _get(params["response_format"], "json_schema")
        if _schema_has_nontrivial_constraints(_get(schema, "schema")):
            raise StructuredOutputUnsupportedError(
                "LiteLLM native schema conversion would weaken response constraints"
            )
    if native_tools:
        # Ollama generate emulates tools in the prompt. Ollama chat sends tools
        # natively but its transformation drops tool_choice.
        if provider == "ollama" or (provider == "ollama_chat" and "tool_choice" in native_tools):
            raise ToolCallingUnsupportedError("LiteLLM route cannot send native tool parameters")
        choice = params.get("tool_choice")
        tools = params.get("tools") or ()
        if choice is not None and not tools:
            raise ToolCallingUnsupportedError("tool_choice requires at least one tool")
        if isinstance(choice, Mapping):
            selected = _get(_get(choice, "function"), "name")
            names = [_get(_get(tool, "function"), "name") for tool in tools]
            if not isinstance(selected, str) or selected not in names:
                raise ToolCallingUnsupportedError("tool_choice names an unavailable tool")
            if provider in {"moonshot", "kimi", "kimi_k2"} and len(names) != 1:
                raise ToolCallingUnsupportedError(
                    "LiteLLM route cannot preserve named tool choice with multiple tools"
                )
        supported = litellm.get_supported_openai_params(
            model, custom_llm_provider=provider, base_model=params.get("base_model")
        )
        if not native_tools.issubset(supported or ()):
            raise ToolCallingUnsupportedError("LiteLLM route cannot send native tool parameters")
    if extra_body.get("n", params.get("n", 1)) != 1:
        raise ModelRequestError("Multiple chat candidates are not supported")


class LiteLLMModelProvider:
    def __init__(
        self,
        config: ModelRuntimeConfig,
        *,
        local_embedder: LocalBgeM3Embedder | None = None,
    ) -> None:
        self._config = config
        self._local_embedder = local_embedder
        self._deployments = {spec.deployment_id: spec for spec in config.router.deployments}

    def _target(self, model: str, capability: ModelCapability, deployment: str | None):
        target = (
            self._deployments.get(deployment)
            if deployment is not None
            else next(
                (
                    spec
                    for spec in self._deployments.values()
                    if spec.logical_model == model and spec.capability == capability
                ),
                None,
            )
        )
        if target is None or target.capability != capability:
            raise ModelNotRegisteredError(f"No {capability} deployment for {model!r}")
        return target

    def _params(self, target: ModelDeploymentSpec, timeout: float | None, **overrides):
        params = dict(self._config.deployment_params.get(target.deployment_id, {}))
        for key in ("model_list", "retry_policy", "context_window_fallback_dict"):
            params.pop(key, None)
        params = resolve_env_references(params)
        params.update({key: value for key, value in overrides.items() if value is not None})
        params.update(
            model=target.provider_model,
            fallbacks=[],
            num_retries=0,
            max_retries=_ZeroRetries(0) if target.capability == "embedding" else 0,
            timeout=timeout if timeout is not None else self._config.router.timeout,
        )
        return params

    def _chat_params(self, target: ModelDeploymentSpec, request: ChatRequest, *, stream: bool):
        params = self._params(
            target,
            request.timeout,
            messages=list(request.messages),
            tools=list(request.tools) if request.tools else None,
            tool_choice=request.tool_choice,
            response_format=request.response_format,
            temperature=request.temperature,
            max_tokens=request.max_tokens,
        )
        params.update(stream=stream, drop_params=False)
        native_fields = ("tools", "tool_choice", "response_format")
        for key in native_fields:
            if getattr(request, key) in (None, ()):
                params.pop(key, None)
        if any(key in params for key in native_fields):
            # additional_drop_params can remove nested fields even with drop_params=False.
            params.pop("additional_drop_params", None)
        _validate_native_chat_params(params)
        for key in ("functions", "function_call", "functions_unsupported_model"):
            params.pop(key, None)
        if stream:
            params["stream_options"] = {"include_usage": True}
        return params

    def validate_chat_request(self, request: ChatRequest, *, deployment: str | None = None) -> None:
        try:
            target = self._target(request.model, "chat", deployment)
            _validate_native_chat_params(self._chat_params(target, request, stream=False))
        except Exception as error:
            translated = translate_provider_error(error)
            if translated is error:
                raise
            raise translated from None

    async def acomplete(
        self, request: ChatRequest, *, deployment: str | None = None
    ) -> ChatResponse:
        target = self._target(request.model, "chat", deployment)
        async with _translate_errors():
            raw = await litellm.acompletion(**self._chat_params(target, request, stream=False))
            with _response_metadata(raw, target) as (model, usage):
                return _chat_response(
                    raw,
                    provider=target.provider,
                    model=model or target.provider_model,
                    usage=usage or Usage(),
                )

    async def astream(
        self, request: ChatRequest, *, deployment: str | None = None
    ) -> AsyncIterator[ChatStreamChunk]:
        target = self._target(request.model, "chat", deployment)
        async with _translate_errors():
            stream = await litellm.acompletion(**self._chat_params(target, request, stream=True))
            if not hasattr(stream, "__aiter__"):
                raise ModelResponseError("Provider did not return an async stream")
            close = getattr(stream, "aclose", None)
            sdk_stream = stream if isinstance(stream, CustomStreamWrapper) else None
            if sdk_stream is not None and isinstance(
                sdk_stream.completion_stream, openai.AsyncStream
            ):
                sdk_stream.completion_stream = _checked_openai_stream(sdk_stream.completion_stream)
            observed_usage = None
            observed_model = target.provider_model
            try:
                async for chunk in stream:
                    with _response_metadata(chunk, target, stream=sdk_stream) as (model, usage):
                        if usage is not None:
                            observed_usage = usage
                        if model is not None:
                            observed_model = model
                        decoded = _stream_chunk(
                            chunk, provider=target.provider, model=model, usage=usage
                        )
                    yield decoded
            except BaseException as error:
                if observed_usage is None and sdk_stream is not None:
                    with suppress(ModelResponseError):
                        observed_usage = _usage(sdk_stream.final_usage())
                _attach_observation(
                    error, provider=target.provider, model=observed_model, usage=observed_usage
                )
                if close is not None:
                    with suppress(Exception):
                        await close()
                raise
            else:
                if close is not None:
                    await close()

    async def aembed(
        self, request: EmbedRequest, *, deployment: str | None = None
    ) -> EmbedResponse:
        target = self._target(request.model, "embedding", deployment)
        if target.provider == "local":
            if self._local_embedder is None:
                raise ModelUnavailableError("Local embedding is not configured")
            return await self._local_embedder.aembed(
                replace(
                    request,
                    timeout=request.timeout
                    if request.timeout is not None
                    else self._config.router.timeout,
                )
            )
        async with _translate_errors():
            raw = await litellm.aembedding(
                **self._params(target, request.timeout, input=list(request.texts))
            )
            observed_model = _optional_text(_get(raw, "model"), "model") or target.provider_model
            observed_usage = _usage(_get(raw, "usage")) or Usage()
            data = _items(_get(raw, "data"), "embeddings")
            indices = [_get(item, "index") for item in data]
            if any(index is not None for index in indices):
                if any(type(index) is not int for index in indices) or sorted(indices) != list(
                    range(len(data))
                ):
                    raise ModelResponseError("Invalid embedding indices")
                data = sorted(data, key=lambda item: _get(item, "index"))
            try:
                vectors = validate_vectors(
                    [_get(item, "embedding") for item in data], len(request.texts), 1024
                )
            except ModelResponseError as error:
                _attach_observation(
                    error,
                    provider=target.provider,
                    model=observed_model,
                    usage=observed_usage,
                )
                raise
            return EmbedResponse(
                vectors,
                observed_model,
                target.provider,
                observed_usage,
            )

    async def arerank(
        self, request: RerankRequest, *, deployment: str | None = None
    ) -> RerankResponse:
        target = self._target(request.model, "rerank", deployment)
        async with _translate_errors():
            raw = await litellm.arerank(
                **self._params(
                    target,
                    request.timeout,
                    query=request.query,
                    documents=list(request.documents),
                    top_n=request.top_n,
                )
            )
            observed_usage, invalid_usage = _rerank_usage(raw)
            observed_model = target.provider_model
            try:
                observed_model = _optional_text(_get(raw, "model"), "model") or observed_model
                hits = []
                for item in _items(_get(raw, "results"), "rerank results"):
                    index = _get(item, "index")
                    score = _get(item, "relevance_score")
                    if type(index) is not int or not 0 <= index < len(request.documents):
                        raise ModelResponseError("Rerank result index out of bounds")
                    if type(score) not in (int, float) or not -math.inf < score < math.inf:
                        raise ModelResponseError("Invalid rerank score")
                    hits.append(RerankHit(index, float(score)))
                if invalid_usage:
                    raise ModelResponseError("Invalid provider usage")
            except ModelResponseError as error:
                _attach_observation(
                    error, provider=target.provider, model=observed_model, usage=observed_usage
                )
                raise
            return RerankResponse(tuple(hits), observed_model, target.provider, observed_usage)
