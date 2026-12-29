from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from types import MappingProxyType
from typing import Any, Literal

LedgerOutcome = Literal["success", "error", "timeout", "cancelled"]
ModelCapability = Literal["chat", "embedding", "rerank"]
RoutingStrategy = Literal["sequential", "round-robin", "simple-shuffle"]

_EMPTY_FALLBACKS: Mapping[str, tuple[str, ...]] = MappingProxyType({})


@dataclass(frozen=True, slots=True)
class ToolCall:
    call_id: str
    name: str
    arguments: Mapping[str, Any]


@dataclass(frozen=True, slots=True)
class Usage:
    prompt_tokens: int = 0
    completion_tokens: int = 0
    total_tokens: int = 0


@dataclass(frozen=True, slots=True, kw_only=True)
class RerankUsage(Usage):
    search_units: int


@dataclass(frozen=True, slots=True)
class ChatRequest:
    model: str
    messages: tuple[Mapping[str, Any], ...]
    tools: tuple[Mapping[str, Any], ...] = ()
    tool_choice: str | Mapping[str, Any] | None = None
    response_format: Mapping[str, Any] | None = None
    temperature: float | None = None
    max_tokens: int | None = None
    run_id: str | None = None
    timeout: float | None = None


@dataclass(frozen=True, slots=True)
class ChatResponse:
    content: str | None = None
    tool_calls: tuple[ToolCall, ...] = ()
    parsed: Any | None = None
    usage: Usage = Usage()
    provider: str | None = None
    model: str | None = None
    finish_reason: str | None = None


@dataclass(frozen=True, slots=True)
class ToolCallDelta:
    index: int
    call_id: str | None = None
    name: str | None = None
    arguments_delta: str = ""


@dataclass(frozen=True, slots=True)
class ChatStreamChunk:
    text_delta: str = ""
    tool_call_deltas: tuple[ToolCallDelta, ...] = ()
    usage: Usage | None = None
    provider: str | None = None
    model: str | None = None
    finish_reason: str | None = None


@dataclass(frozen=True, slots=True)
class ChatStreamEvent:
    kind: Literal["content_delta", "tool_calls", "completed"]
    text_delta: str = ""
    tool_calls: tuple[ToolCall, ...] = ()
    parsed: Any | None = None
    usage: Usage = Usage()
    provider: str | None = None
    model: str | None = None
    finish_reason: str | None = None


@dataclass(frozen=True, slots=True)
class EmbedRequest:
    model: str
    texts: tuple[str, ...]
    run_id: str | None = None
    timeout: float | None = None


@dataclass(frozen=True, slots=True)
class EmbedResponse:
    vectors: tuple[tuple[float, ...], ...]
    model: str
    provider: str | None = None
    usage: Usage = Usage()


@dataclass(frozen=True, slots=True)
class RerankRequest:
    model: str
    query: str
    documents: tuple[str, ...]
    top_n: int | None = None
    run_id: str | None = None
    timeout: float | None = None


@dataclass(frozen=True, slots=True)
class RerankHit:
    index: int
    score: float


@dataclass(frozen=True, slots=True)
class RerankResponse:
    hits: tuple[RerankHit, ...]
    model: str
    provider: str | None = None
    usage: Usage = Usage()


@dataclass(frozen=True, slots=True)
class ModelDeploymentSpec:
    deployment_id: str
    logical_model: str
    provider: str
    provider_model: str
    capability: ModelCapability = "chat"
    supports_structured_output: bool = False
    supports_tools: bool = False


@dataclass(frozen=True, slots=True)
class CircuitBreakerConfig:
    failure_threshold: int = 5
    recovery_timeout_seconds: float = 30.0


@dataclass(frozen=True, slots=True)
class ModelRouterConfig:
    deployments: tuple[ModelDeploymentSpec, ...]
    num_retries: int = 0
    timeout: float = 60.0
    retry_backoff_seconds: float = 0.0
    routing_strategy: RoutingStrategy = "sequential"
    fallbacks: Mapping[str, tuple[str, ...]] = _EMPTY_FALLBACKS
    circuit_breaker: CircuitBreakerConfig = CircuitBreakerConfig()
