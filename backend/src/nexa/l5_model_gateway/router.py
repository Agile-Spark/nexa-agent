from __future__ import annotations

import asyncio
import inspect
import random
import time
from collections import defaultdict
from collections.abc import AsyncIterator, Callable
from contextlib import asynccontextmanager
from dataclasses import dataclass

from ..contracts.errors import (
    CircuitBreakerOpenError,
    ModelNotRegisteredError,
    ModelUnavailableError,
    StructuredOutputUnsupportedError,
    ToolCallingUnsupportedError,
)
from ..contracts.model import ModelCapability, ModelDeploymentSpec, ModelRouterConfig, Usage
from .ledger import LedgerRecorder


def _retryable(error: BaseException | None) -> bool:
    return isinstance(error, ModelUnavailableError) and not isinstance(
        error, CircuitBreakerOpenError
    )


@dataclass
class _Circuit:
    failures: int = 0
    opened_at: float | None = None
    probing: bool = False
    generation: int = 0


@dataclass
class _Attempt:
    deployment: ModelDeploymentSpec
    circuit: _Circuit
    generation: int
    number: int
    retry_allowed: bool = True
    error: BaseException | None = None
    provider: str | None = None
    model: str | None = None
    usage: Usage = Usage()


class ModelRouter:
    def __init__(
        self,
        config: ModelRouterConfig,
        *,
        clock: Callable[[], float] = time.monotonic,
        local_embedding_model: str | None = None,
    ) -> None:
        self.config = config
        self._clock = clock
        self._local_embedding_model = local_embedding_model
        self._deployments: dict[tuple[ModelCapability, str], list[ModelDeploymentSpec]] = (
            defaultdict(list)
        )
        self._circuits = {}
        self._next_offsets: dict[tuple[ModelCapability, str], int] = defaultdict(int)
        for spec in config.deployments:
            self._deployments[spec.capability, spec.logical_model].append(spec)
            self._circuits[spec.deployment_id] = _Circuit()

    def _candidates(
        self, model: str, capability: ModelCapability, *, structured: bool, tools: bool
    ) -> list[list[ModelDeploymentSpec]]:
        if (capability, model) not in self._deployments:
            raise ModelNotRegisteredError(f"No {capability} deployments for {model!r}")
        local_only = capability == "embedding" and model == self._local_embedding_model
        groups = [
            [
                spec
                for spec in self._deployments.get((capability, name), ())
                if (not local_only or spec.provider == "local")
                and (not structured or spec.supports_structured_output is True)
            ]
            for name in (model, *self.config.fallbacks.get(model, ()))
        ]
        if structured and not any(groups):
            raise StructuredOutputUnsupportedError(f"No structured output deployment for {model!r}")
        if tools:
            groups = [[spec for spec in group if spec.supports_tools is True] for group in groups]
            if not any(groups):
                raise ToolCallingUnsupportedError(f"No tool calling deployment for {model!r}")
        return groups

    def _position(self, group: list[ModelDeploymentSpec]) -> int:
        if self.config.routing_strategy == "simple-shuffle":
            random.shuffle(group)
        if self.config.routing_strategy == "round-robin":
            key = (group[0].capability, group[0].logical_model)
            start = self._next_offsets[key]
            self._next_offsets[key] = (start + 1) % len(group)
            return start % len(group)
        return 0

    def _available(self, circuit: _Circuit) -> bool:
        return circuit.opened_at is None or (
            not circuit.probing
            and self._clock() - circuit.opened_at
            >= self.config.circuit_breaker.recovery_timeout_seconds
        )

    def _finish(self, attempt: _Attempt) -> None:
        circuit = attempt.circuit
        if attempt.generation != circuit.generation:
            return
        probe = circuit.probing
        circuit.probing = False
        if attempt.error is None:
            circuit.failures = 0
            circuit.opened_at = None
            if probe:
                circuit.generation += 1
        elif probe and not isinstance(attempt.error, (asyncio.CancelledError, GeneratorExit)):
            circuit.opened_at = self._clock()
            circuit.generation += 1
        elif _retryable(attempt.error):
            circuit.failures += 1
            if circuit.failures >= self.config.circuit_breaker.failure_threshold:
                circuit.opened_at = self._clock()
                circuit.generation += 1

    def attempts(
        self,
        model: str,
        capability: ModelCapability,
        *,
        structured: bool = False,
        tools: bool = False,
        preflight: Callable[[ModelDeploymentSpec], object] | None = None,
        before_attempt: Callable[[], object] | None = None,
    ) -> AsyncIterator[_Attempt]:
        groups = self._candidates(model, capability, structured=structured, tools=tools)
        return self._attempts(model, capability, groups, preflight, before_attempt)

    async def _attempts(
        self,
        model: str,
        capability: ModelCapability,
        groups: list[list[ModelDeploymentSpec]],
        preflight: Callable[[ModelDeploymentSpec], object] | None,
        before_attempt: Callable[[], object] | None,
    ) -> AsyncIterator[_Attempt]:
        number = 0
        last_error = None
        preflight_error = None
        for group in groups:
            if not group:
                continue
            position = self._position(group)
            for retry in range(1 + self.config.num_retries):
                if retry and self.config.retry_backoff_seconds:
                    await asyncio.sleep(self.config.retry_backoff_seconds)
                for _ in group:
                    spec = group[position]
                    position = (position + 1) % len(group)
                    circuit = self._circuits[spec.deployment_id]
                    if not self._available(circuit):
                        continue
                    if preflight is not None:
                        try:
                            result = preflight(spec)
                            if inspect.isawaitable(result):
                                await result
                        except (
                            StructuredOutputUnsupportedError,
                            ToolCallingUnsupportedError,
                        ) as error:
                            preflight_error = error
                            continue
                    # A concurrent call can open the circuit during async preflight.
                    if self._available(circuit):
                        if before_attempt is not None:
                            before_attempt()
                        circuit.probing = circuit.opened_at is not None
                        break
                else:
                    break
                number += 1
                attempt = _Attempt(spec, circuit, circuit.generation, number)
                yield attempt
                if attempt.error is None:
                    return
                last_error = attempt.error
        if last_error is not None:
            raise last_error
        if preflight_error is not None:
            raise preflight_error
        raise CircuitBreakerOpenError(f"All {capability} deployments for {model!r} are open")

    @asynccontextmanager
    async def record(
        self,
        attempt: _Attempt,
        ledger: LedgerRecorder,
        run_id: str,
        call_id: str,
        *,
        on_usage: Callable[[Usage], None] | None = None,
    ):
        try:
            try:
                yield
            except (Exception, asyncio.CancelledError, GeneratorExit) as error:
                attempt.error = error
                attempt.provider = getattr(error, "observed_provider", None) or attempt.provider
                attempt.model = getattr(error, "observed_model", None) or attempt.model
                attempt.usage = getattr(error, "observed_usage", None) or attempt.usage
                if not (attempt.retry_allowed and _retryable(error)):
                    raise
        finally:
            self._finish(attempt)
            spec = attempt.deployment
            await ledger.record_attempt(
                run_id,
                call_id,
                attempt.number,
                attempt.provider if attempt.provider is not None else spec.provider,
                attempt.model if attempt.model is not None else spec.provider_model,
                attempt.usage,
                attempt.error,
            )
            if on_usage is not None and not isinstance(
                attempt.error, (asyncio.CancelledError, GeneratorExit)
            ):
                on_usage(attempt.usage)
