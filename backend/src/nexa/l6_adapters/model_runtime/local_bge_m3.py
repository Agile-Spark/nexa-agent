from __future__ import annotations

import asyncio
import math
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from importlib.util import find_spec
from pathlib import Path
from threading import Event
from typing import Protocol

from ...contracts.errors import (
    ModelRequestError,
    ModelResponseError,
    ModelTimeoutError,
    ModelUnavailableError,
)
from ...contracts.model import EmbedRequest, EmbedResponse

_REQUIRED_FILES = ("config.json", "modules.json", "tokenizer.json", "sentencepiece.bpe.model")


class Encoder(Protocol):
    def encode(self, sentences: list[str], *, batch_size: int) -> Sequence[Sequence[float]]: ...


@dataclass(frozen=True, slots=True)
class LocalBgeM3Config:
    model_name: str = "bge-m3"
    model_dir: Path | None = None
    device: str = "auto"
    dim: int = 1024
    batch_size: int = 8


def _load_model(path: Path, device: str) -> Encoder:
    from sentence_transformers import SentenceTransformer

    if device == "auto":
        import torch

        device = "mps" if torch.backends.mps.is_available() else "cpu"
    return SentenceTransformer(str(path), device=device, local_files_only=True)


def _has_dependencies() -> bool:
    return find_spec("sentence_transformers") is not None


def validate_vectors(
    raw: Sequence[Sequence[float]], count: int, dim: int
) -> tuple[tuple[float, ...], ...]:
    try:
        if len(raw) != count or any(len(vector) != dim for vector in raw):
            raise ValueError
        if any(isinstance(value, (str, bytes, bool)) for vector in raw for value in vector):
            raise ValueError
        vectors = tuple(tuple(float(value) for value in vector) for vector in raw)
        if any(not math.isfinite(value) for vector in vectors for value in vector):
            raise ValueError
    except (TypeError, ValueError, OverflowError):
        raise ModelResponseError("Invalid embedding count, dimensions or values") from None
    return vectors


class LocalBgeM3Embedder:
    def __init__(
        self,
        config: LocalBgeM3Config,
        *,
        model_loader: Callable[[Path, str], Encoder] = _load_model,
        dependency_checker: Callable[[], bool] = _has_dependencies,
    ) -> None:
        if config.device not in ("auto", "cpu", "mps"):
            raise ModelRequestError("Unsupported local embedding device")
        if any(type(value) is not int or value < 1 for value in (config.dim, config.batch_size)):
            raise ModelRequestError("Local embedding dimensions and batch size must be positive")
        self.config = config
        self._model_loader = model_loader
        self._dependency_checker = dependency_checker
        self._encoder: Encoder | None = None
        self._lock = asyncio.Lock()

    def check_available(self) -> Path:
        path = self.config.model_dir
        if not self._dependency_checker():
            raise ModelUnavailableError("Local embedding requires sentence-transformers")
        if path is None or not all((path / file).is_file() for file in _REQUIRED_FILES):
            raise ModelUnavailableError("Local BGE-M3 weights are unavailable")
        return path

    def _embed(self, request: EmbedRequest, abandoned: Event) -> EmbedResponse:
        try:
            if abandoned.is_set():
                raise ModelTimeoutError("Local BGE-M3 embedding was abandoned")
            if self._encoder is None:
                path = self.check_available()
                self._encoder = self._model_loader(path, self.config.device)
            if abandoned.is_set():
                raise ModelTimeoutError("Local BGE-M3 embedding was abandoned")
            raw = self._encoder.encode(list(request.texts), batch_size=self.config.batch_size)
        except (ImportError, OSError, RuntimeError):
            raise ModelUnavailableError("Local BGE-M3 could not encode the input") from None
        vectors = validate_vectors(raw, len(request.texts), self.config.dim)
        normalized = []
        for vector in vectors:
            scale = max(map(abs, vector))
            if not scale:
                raise ModelResponseError("Cannot normalize a zero embedding")
            scaled = tuple(value / scale for value in vector)
            norm = math.hypot(*scaled)
            normalized.append(tuple(value / norm for value in scaled))
        return EmbedResponse(tuple(normalized), self.config.model_name, "local")

    async def aembed(self, request: EmbedRequest) -> EmbedResponse:
        try:
            async with asyncio.timeout(request.timeout):
                await self._lock.acquire()
                abandoned = Event()
                try:
                    worker = asyncio.create_task(asyncio.to_thread(self._embed, request, abandoned))
                    # Keep the model locked until the worker exits, even if its caller is cancelled.
                    return await asyncio.shield(worker)
                except asyncio.CancelledError:
                    abandoned.set()
                    worker.add_done_callback(self._release_abandoned_worker)
                    raise
                finally:
                    if not abandoned.is_set():
                        self._lock.release()
        except TimeoutError:
            raise ModelTimeoutError("Local BGE-M3 embedding timed out") from None

    def _release_abandoned_worker(self, worker: asyncio.Task[EmbedResponse]) -> None:
        self._lock.release()
        if not worker.cancelled():
            worker.exception()
