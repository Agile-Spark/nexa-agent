from __future__ import annotations

import math
import os
from collections.abc import Iterator
from dataclasses import dataclass
from pathlib import Path
from types import MappingProxyType
from typing import Any, get_args

import yaml
from dotenv import dotenv_values
from litellm.types.litellm_params import RoutingStrategyName
from litellm.types.router import RoutingStrategy

from ...contracts.errors import ModelRequestError
from ...contracts.model import (
    CircuitBreakerConfig,
    ModelDeploymentSpec,
    ModelRouterConfig,
)
from ...contracts.model import RoutingStrategy as NexaRoutingStrategy


@dataclass(frozen=True, slots=True)
class ModelRuntimeConfig:
    router: ModelRouterConfig
    deployment_params: dict[str, dict[str, Any]]


def _mapping(value: Any, field: str) -> dict:
    if not isinstance(value, dict):
        raise ModelRequestError(f"{field} must be a mapping")
    return value


def _name(value: Any, field: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise ModelRequestError(f"{field} must be a non-empty string")
    return value


def _number(value: Any, field: str, *, positive: bool = False) -> float:
    try:
        number = float(value) if type(value) in (int, float) else math.nan
    except OverflowError:
        number = math.nan
    if not math.isfinite(number) or number < 0 or (positive and number == 0):
        raise ModelRequestError(f"{field} has an invalid numeric value")
    return number


def _integer(value: Any, field: str, minimum: int) -> int:
    if type(value) is not int or value < minimum:
        raise ModelRequestError(f"{field} must be an integer >= {minimum}")
    return value


def _fallbacks(value: Any) -> dict[str, tuple[str, ...]]:
    if not isinstance(value, list):
        raise ModelRequestError("fallbacks must be a list of mappings")
    fallbacks = {}
    for entry in value:
        for primary, targets in _mapping(entry, "fallbacks entry").items():
            primary = _name(primary, "fallback source")
            if primary in fallbacks or not isinstance(targets, list):
                raise ModelRequestError("fallback sources must be unique and map to a list")
            fallbacks[primary] = tuple(_name(target, "fallback target") for target in targets)
    return fallbacks


def _router(raw: Any, deployments: tuple[ModelDeploymentSpec, ...]) -> ModelRouterConfig:
    data = {} if raw is None else _mapping(raw, "router_settings")
    circuit_raw = data.get("circuit_breaker")
    circuit = {} if circuit_raw is None else _mapping(circuit_raw, "circuit_breaker")
    raw_strategy = data.get("routing_strategy")
    strategy = "sequential" if raw_strategy is None else raw_strategy
    if type(strategy) is not str:
        raise ModelRequestError("routing_strategy must be a string")
    if strategy not in get_args(NexaRoutingStrategy):
        if strategy not in (
            *get_args(RoutingStrategyName),
            *(item.value for item in RoutingStrategy),
        ):
            raise ModelRequestError("unsupported routing_strategy")
        # The legacy Router keeps its strategy. Nexa uses stable deployment order
        # when the strategy depends on LiteLLM's runtime metrics or state.
        strategy = "sequential"
    return ModelRouterConfig(
        deployments=deployments,
        num_retries=_integer(
            data.get("num_retries") if data.get("num_retries") is not None else 0, "num_retries", 0
        ),
        timeout=_number(
            data.get("timeout") if data.get("timeout") is not None else 60.0,
            "timeout",
            positive=True,
        ),
        retry_backoff_seconds=_number(
            data.get("retry_backoff_seconds")
            if data.get("retry_backoff_seconds") is not None
            else 0.0,
            "retry_backoff_seconds",
        ),
        routing_strategy=strategy,
        fallbacks=MappingProxyType(
            _fallbacks(data.get("fallbacks") if data.get("fallbacks") is not None else [])
        ),
        circuit_breaker=CircuitBreakerConfig(
            failure_threshold=_integer(circuit.get("failure_threshold", 5), "failure_threshold", 1),
            recovery_timeout_seconds=_number(
                circuit.get("recovery_timeout_seconds", 30.0),
                "recovery_timeout_seconds",
                positive=True,
            ),
        ),
    )


_ENV_PREFIX = "os.environ/"


def resolve_env_references(node: Any) -> Any:
    if isinstance(node, str) and node.startswith(_ENV_PREFIX):
        name = node.removeprefix(_ENV_PREFIX)
        if not (value := os.getenv(name)):
            raise ModelRequestError(f"Missing model configuration environment variable {name!r}")
        return value
    if isinstance(node, dict):
        return {key: resolve_env_references(value) for key, value in node.items()}
    if isinstance(node, list):
        return [resolve_env_references(value) for value in node]
    return node


def _referenced_env_names(node: Any) -> Iterator[str]:
    if isinstance(node, str) and node.startswith(_ENV_PREFIX):
        yield node.removeprefix(_ENV_PREFIX)
    elif isinstance(node, (dict, list)):
        for value in node.values() if isinstance(node, dict) else node:
            yield from _referenced_env_names(value)


def _export_referenced_env(params: dict, env_file: Path | None) -> None:
    missing = set(_referenced_env_names(params)) - os.environ.keys()
    if not missing:
        return
    override = os.getenv("RAG_ENV_FILE", "").strip()
    path = env_file or (
        Path(override) if override else Path(__file__).resolve().parents[4] / ".env"
    )
    if override and env_file is None and (not path.is_absolute() or not path.is_file()):
        raise ModelRequestError("RAG_ENV_FILE must point to an existing absolute path")
    if path.is_file():
        values = dotenv_values(path)
        for name in missing:
            if values.get(name):
                os.environ.setdefault(name, values[name])


def load_model_config(path: str | Path, *, env_file: Path | None = None) -> ModelRuntimeConfig:
    try:
        raw = yaml.safe_load(Path(path).read_text(encoding="utf-8"))
    except (OSError, ValueError, yaml.YAMLError):
        raise ModelRequestError("Could not read model config YAML") from None
    data = _mapping(raw, "model config")
    model_list = data.get("model_list")
    if not isinstance(model_list, list) or not model_list:
        raise ModelRequestError("model_list must be a non-empty list")
    deployments = []
    params = {}
    for index, entry in enumerate(model_list, start=1):
        entry = _mapping(entry, "model_list entry")
        logical = _name(entry.get("model_name"), "model_name")
        config = _mapping(entry.get("litellm_params"), "litellm_params")
        physical = _name(config.get("model"), "litellm_params.model")
        raw_info = entry.get("model_info")
        info = _mapping({} if raw_info is None else raw_info, "model_info")
        mode = str(info.get("mode") or "chat").lower()
        if mode == "completion":
            mode = "chat"
        if mode not in ("chat", "embedding", "rerank"):
            raise ModelRequestError("unsupported model_info.mode")
        structured = info.get("supports_structured_output", False)
        tools = info.get("supports_tools", False)
        if type(structured) is not bool or type(tools) is not bool:
            raise ModelRequestError("model capabilities must be booleans")
        provider = _name(info.get("provider", physical.split("/", 1)[0]), "provider")
        deployment = _name(info.get("deployment_id", f"{logical}#{index}"), "deployment_id")
        if deployment in params:
            raise ModelRequestError("duplicate deployment_id")
        deployments.append(
            ModelDeploymentSpec(deployment, logical, provider, physical, mode, structured, tools)
        )
        params[deployment] = config
    legacy_settings = data.get("router_settings")
    nexa_settings = data.get("nexa_router_settings")
    if legacy_settings is None and nexa_settings is None:
        settings = None
    elif nexa_settings is None:
        settings = legacy_settings
    elif legacy_settings is None:
        settings = nexa_settings
    else:
        settings = {
            **_mapping(legacy_settings, "router_settings"),
            **_mapping(nexa_settings, "nexa_router_settings"),
        }
    router = _router({} if settings is None else settings, tuple(deployments))
    _export_referenced_env(params, env_file)
    return ModelRuntimeConfig(router, params)
