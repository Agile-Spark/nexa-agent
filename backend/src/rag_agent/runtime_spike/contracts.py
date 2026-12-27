# ruff: noqa: E501
"""隔离的运行时 Spike 契约。"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from typing import Any, Protocol

from langchain_core.runnables import RunnableConfig
from langgraph.checkpoint.base import ChannelVersions, Checkpoint, CheckpointMetadata
from psycopg import AsyncConnection


@dataclass(frozen=True)
class EnqueueResult:
    job_id: int | None
    deduplicated: bool = False


@dataclass(frozen=True)
class _CheckpointWrite:
    config: RunnableConfig
    checkpoint: Checkpoint
    metadata: CheckpointMetadata
    new_versions: ChannelVersions


@dataclass(frozen=True)
class _Writes:
    config: RunnableConfig
    writes: tuple[tuple[str, Any], ...]
    task_id: str
    task_path: str


class CheckpointBatch:
    """图执行期间的不可变交接对象，只由 L6 flush 消费。"""

    def __init__(self, *, thread_id: str, checkpoint_ns: str, operations: Sequence[Any]) -> None:
        self._thread_id = thread_id
        self._checkpoint_ns = checkpoint_ns
        self._operations = tuple(operations)

    @property
    def thread_id(self) -> str:
        return self._thread_id

    @property
    def checkpoint_ns(self) -> str:
        return self._checkpoint_ns

    def _iter_operations(self) -> tuple[Any, ...]:
        return self._operations

    @property
    def operation_count(self) -> int:
        return len(self._operations)

    @property
    def is_empty(self) -> bool:
        return not self._operations

    @property
    def latest_checkpoint_id(self) -> str | None:
        for op in reversed(self._operations):
            if isinstance(op, _CheckpointWrite):
                return op.checkpoint["id"]
        return None


class JobQueuePort(Protocol):
    async def defer_in_tx(
        self,
        conn: AsyncConnection[Any],
        *,
        task_name: str,
        payload: dict[str, Any],
        queueing_lock: str | None = None,
    ) -> EnqueueResult: ...


class StaleLeaseError(RuntimeError):
    pass


class ExactCheckpointRequiredError(ValueError):
    pass


class ExactCheckpointNotFoundError(ExactCheckpointRequiredError):
    pass
