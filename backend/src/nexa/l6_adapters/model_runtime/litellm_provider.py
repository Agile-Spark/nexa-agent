from __future__ import annotations

import json
import math
from collections.abc import AsyncIterator, Mapping
from contextlib import asynccontextmanager, suppress
from dataclasses import replace
from typing import Any

import litellm

from ...contracts.errors import (
    ModelNotRegisteredError,
    ModelRequestError,
    ModelResponseError,
    ModelUnavailableError,
    StructuredOutputUnsupportedError,
    ToolArgumentsValidationError,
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


def _chat_response(raw: Any, deployment: ModelDeploymentSpec) -> ChatResponse:
    choices = _items(_get(raw, "choices"), "choices")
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
        usage=_usage(_get(raw, "usage")) or Usage(),
        provider=deployment.provider,
        model=_optional_text(_get(raw, "model"), "model") or deployment.provider_model,
    )


def _stream_chunk(raw: Any, deployment: ModelDeploymentSpec) -> ChatStreamChunk:
    choices = _items(_get(raw, "choices"), "choices")
    choice = choices[0] if choices else None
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
        usage=_usage(_get(raw, "usage")),
        provider=deployment.provider,
        model=_optional_text(_get(raw, "model"), "model"),
        finish_reason=finish,
    )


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
        extra_body = params.get("extra_body")
        if isinstance(extra_body, Mapping) and any(key in extra_body for key in native_fields):
            raise ModelRequestError(
                "extra_body cannot set native tool or response format parameters"
            )
        if request.response_format is not None:
            _, provider, _, _ = litellm.get_llm_provider(
                params["model"],
                custom_llm_provider=params.get("custom_llm_provider"),
                api_base=params.get("api_base"),
            )
            # Bedrock can retry with a synthetic tool or switch off streaming after an HTTP error.
            if provider in ("bedrock", "bedrock_converse"):
                raise StructuredOutputUnsupportedError(
                    "Bedrock structured output cannot guarantee a single native request"
                )
        for key in ("functions", "function_call"):
            params.pop(key, None)
        if stream:
            params["stream_options"] = {"include_usage": True}
        return params

    async def acomplete(
        self, request: ChatRequest, *, deployment: str | None = None
    ) -> ChatResponse:
        target = self._target(request.model, "chat", deployment)
        async with _translate_errors():
            raw = await litellm.acompletion(**self._chat_params(target, request, stream=False))
            return _chat_response(raw, target)

    async def astream(
        self, request: ChatRequest, *, deployment: str | None = None
    ) -> AsyncIterator[ChatStreamChunk]:
        target = self._target(request.model, "chat", deployment)
        async with _translate_errors():
            stream = await litellm.acompletion(**self._chat_params(target, request, stream=True))
            if not hasattr(stream, "__aiter__"):
                raise ModelResponseError("Provider did not return an async stream")
            close = getattr(stream, "aclose", None)
            try:
                async for chunk in stream:
                    yield _stream_chunk(chunk, target)
            except BaseException:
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
            data = _items(_get(raw, "data"), "embeddings")
            indices = [_get(item, "index") for item in data]
            if any(index is not None for index in indices):
                if any(type(index) is not int for index in indices) or sorted(indices) != list(
                    range(len(data))
                ):
                    raise ModelResponseError("Invalid embedding indices")
                data = sorted(data, key=lambda item: _get(item, "index"))
            vectors = validate_vectors(
                [_get(item, "embedding") for item in data], len(request.texts), 1024
            )
            return EmbedResponse(
                vectors,
                _optional_text(_get(raw, "model"), "model") or target.provider_model,
                target.provider,
                _usage(_get(raw, "usage")) or Usage(),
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
            hits = []
            for item in _items(_get(raw, "results"), "rerank results"):
                index = _get(item, "index")
                score = _get(item, "relevance_score")
                if type(index) is not int or not 0 <= index < len(request.documents):
                    raise ModelResponseError("Rerank result index out of bounds")
                if type(score) not in (int, float) or not -math.inf < score < math.inf:
                    raise ModelResponseError("Invalid rerank score")
                hits.append(RerankHit(index, float(score)))
            return RerankResponse(
                tuple(hits),
                _optional_text(_get(raw, "model"), "model") or target.provider_model,
                target.provider,
                _usage(_get(raw, "usage")) or Usage(),
            )
