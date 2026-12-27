# ruff: noqa: E501,E701,E702,E401,E402,F401,F403,F405,I001
# ruff: noqa: E501
from __future__ import annotations

import sys
from collections.abc import Sequence
from copy import deepcopy
from typing import Any

from langchain_core.runnables import RunnableConfig
from langgraph.checkpoint.base import (
    BaseCheckpointSaver,
    ChannelVersions,
    Checkpoint,
    CheckpointMetadata,
    CheckpointTuple,
)
from langgraph.checkpoint.postgres.aio import AsyncPostgresSaver
from langgraph.pregel._checkpoint import acheckpoint_superseded
from psycopg import AsyncConnection
from dataclasses import dataclass


@dataclass(frozen=True, slots=True)
class _CheckpointWrite:
    config: RunnableConfig
    checkpoint: Checkpoint
    metadata: CheckpointMetadata
    new_versions: ChannelVersions


@dataclass(frozen=True, slots=True)
class _Writes:
    config: RunnableConfig
    writes: tuple[tuple[str, Any], ...]
    task_id: str
    task_path: str


class CheckpointBatch:
    def __init__(self, *, thread_id: str, checkpoint_ns: str, operations: Sequence[Any]) -> None:
        self._thread_id, self._checkpoint_ns, self._operations = (
            thread_id,
            checkpoint_ns,
            tuple(operations),
        )

    @property
    def thread_id(self):
        return self._thread_id

    @property
    def checkpoint_ns(self):
        return self._checkpoint_ns

    def _iter_operations(self):
        return self._operations

    @property
    def operation_count(self):
        return len(self._operations)

    @property
    def is_empty(self):
        return not self._operations

    @property
    def latest_checkpoint_id(self):
        for op in reversed(self._operations):
            if isinstance(op, _CheckpointWrite):
                return op.checkpoint["id"]
        return None


from nexa.contracts.errors import ExactCheckpointNotFoundError, ExactCheckpointRequiredError


class DeferredPostgresSaver(BaseCheckpointSaver):
    def __init__(
        self, backing: AsyncPostgresSaver, *, require_exact_checkpoint_id: bool = True
    ) -> None:
        super().__init__(serde=backing.serde)
        self.backing = backing
        self.require_exact_checkpoint_id = require_exact_checkpoint_id
        self._operations: list[Any] = []

    def get_next_version(self, current: str | None, channel: None) -> str:
        return self.backing.get_next_version(current, channel)

    async def aput(
        self,
        config: RunnableConfig,
        checkpoint: Checkpoint,
        metadata: CheckpointMetadata,
        new_versions: ChannelVersions,
    ) -> RunnableConfig:
        cfg = deepcopy(config)
        self._operations.append(
            _CheckpointWrite(cfg, deepcopy(checkpoint), deepcopy(metadata), deepcopy(new_versions))
        )
        return {
            "configurable": {
                "thread_id": cfg["configurable"]["thread_id"],
                "checkpoint_ns": cfg["configurable"]["checkpoint_ns"],
                "checkpoint_id": checkpoint["id"],
            }
        }

    async def aput_writes(
        self,
        config: RunnableConfig,
        writes: Sequence[tuple[str, Any]],
        task_id: str,
        task_path: str = "",
    ) -> None:
        self._operations.append(
            _Writes(deepcopy(config), tuple(deepcopy(writes)), task_id, task_path)
        )

    def take_batch(
        self, *, thread_id: str | None = None, checkpoint_ns: str = ""
    ) -> CheckpointBatch:
        configurable = (
            self._operations[0].config.get("configurable", {}) if self._operations else {}
        )
        batch = CheckpointBatch(
            thread_id=thread_id or configurable.get("thread_id", ""),
            checkpoint_ns=checkpoint_ns or configurable.get("checkpoint_ns", ""),
            operations=tuple(self._operations),
        )
        self._operations.clear()
        return batch

    async def aget_tuple(self, config: RunnableConfig) -> CheckpointTuple | None:
        if self.require_exact_checkpoint_id and not config.get("configurable", {}).get(
            "checkpoint_id"
        ):
            # LangGraph 1.3.5 compares the already loaded exact snapshot with the head.
            if sys._getframe(1).f_code is not acheckpoint_superseded.__code__:
                raise ExactCheckpointRequiredError("checkpoint_id is required for restore")
        result = await self.backing.aget_tuple(config)
        if (
            self.require_exact_checkpoint_id
            and config.get("configurable", {}).get("checkpoint_id")
            and result is None
        ):
            raise ExactCheckpointNotFoundError(
                f"checkpoint_id was not found: {config['configurable']['checkpoint_id']}"
            )
        return result

    async def flush(self, conn: AsyncConnection[Any], batch: CheckpointBatch) -> str | None:
        saver = AsyncPostgresSaver(conn, serde=self.serde)
        for operation in batch._iter_operations():
            if isinstance(operation, _CheckpointWrite):
                await saver.aput(
                    operation.config,
                    operation.checkpoint,
                    operation.metadata,
                    operation.new_versions,
                )
            else:
                await saver.aput_writes(
                    operation.config, list(operation.writes), operation.task_id, operation.task_path
                )
        return batch.latest_checkpoint_id
