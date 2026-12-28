from __future__ import annotations

import sys
from collections.abc import Sequence
from copy import deepcopy
from dataclasses import dataclass
from typing import Any

from langchain_core.runnables import RunnableConfig
from langgraph.checkpoint.base import (
    BaseCheckpointSaver,
    ChannelVersions,
    Checkpoint,
    CheckpointMetadata,
    CheckpointTuple,
    empty_checkpoint,
    get_serializable_checkpoint_metadata,
)
from langgraph.checkpoint.postgres.aio import AsyncPostgresSaver
from langgraph.pregel._checkpoint import acheckpoint_superseded
from langgraph.pregel._task_status import read_task_statuses
from langgraph.types import Interrupt
from psycopg import AsyncConnection
from psycopg_pool import AsyncConnectionPool

from nexa.contracts.errors import ExactCheckpointNotFoundError, ExactCheckpointRequiredError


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
    def __init__(
        self,
        *,
        thread_id: str,
        checkpoint_ns: str,
        operations: Sequence[Any],
        _include_subgraphs: bool = False,
    ) -> None:
        self._include_subgraphs = _include_subgraphs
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

    def validate_scope(self, thread_id: str, checkpoint_ns: str) -> None:
        if (self.thread_id, self.checkpoint_ns) != (thread_id, checkpoint_ns):
            raise ValueError("checkpoint batch scope mismatch")
        if any(
            scope_thread != thread_id or (scope_ns != checkpoint_ns and not self._include_subgraphs)
            for scope_thread, scope_ns in (_scope(op.config) for op in self._operations)
        ):
            raise ValueError("checkpoint operation scope mismatch")

    def _iter_operations(self):
        return self._operations

    @property
    def operation_count(self):
        return len(self._operations)

    @property
    def is_empty(self):
        return not self._operations

    @property
    def latest_checkpoint_id(self) -> str | None:
        for op in reversed(self._operations):
            if isinstance(op, _CheckpointWrite) and _scope(op.config)[1] == self.checkpoint_ns:
                return op.checkpoint["id"]
        return None

    @property
    def writes_checkpoint_id(self) -> str | None:
        """Exact target of a non-empty batch containing only writes."""
        if self.is_empty or self.latest_checkpoint_id is not None:
            return None
        targets = {
            op.config["configurable"].get("checkpoint_id")
            for op in self._operations
            if _scope(op.config)[1] == self.checkpoint_ns
        }
        if len(targets) == 1:
            return targets.pop()
        return None


def _scope(config: RunnableConfig) -> tuple[str, str]:
    configurable = config["configurable"]
    return configurable["thread_id"], configurable.get("checkpoint_ns", "")


def _checkpoint_address(config: RunnableConfig) -> RunnableConfig:
    thread_id, checkpoint_ns = _scope(config)
    return {
        "configurable": {
            "thread_id": thread_id,
            "checkpoint_ns": checkpoint_ns,
            "checkpoint_id": config["configurable"].get("checkpoint_id"),
        }
    }


class DeferredPostgresSaver(BaseCheckpointSaver):
    def __init__(
        self,
        backing: AsyncPostgresSaver | AsyncConnectionPool,
        *,
        require_exact_checkpoint_id: bool = True,
    ) -> None:
        super().__init__(serde=backing.serde if isinstance(backing, AsyncPostgresSaver) else None)
        self._backing = backing
        self.require_exact_checkpoint_id = require_exact_checkpoint_id
        self._operations: dict[tuple[str, str], list[_CheckpointWrite | _Writes]] = {}
        self._session_thread: str | None = None
        self._starting_fresh = False

    @property
    def saver(self) -> DeferredPostgresSaver:
        return self

    def open_session(self, thread_id: str, checkpoint_id: str | None) -> DeferredPostgresSaver:
        saver = DeferredPostgresSaver(self.backing)
        saver._session_thread = thread_id
        saver._starting_fresh = checkpoint_id is None
        return saver

    @property
    def backing(self) -> AsyncPostgresSaver:
        if isinstance(self._backing, AsyncConnectionPool):
            self._backing = AsyncPostgresSaver(self._backing, serde=self.serde)
        return self._backing

    async def stage_checkpoint(
        self,
        thread_id: str,
        parent_checkpoint_id: str | None,
    ) -> CheckpointBatch:
        saver = self.open_session(thread_id, parent_checkpoint_id)
        config: RunnableConfig = {"configurable": {"thread_id": thread_id, "checkpoint_ns": ""}}
        if parent_checkpoint_id is not None:
            config["configurable"]["checkpoint_id"] = parent_checkpoint_id
            await saver.aget_tuple(config)
        await saver.aput(config, empty_checkpoint(), {}, {})
        return saver.take_batch(thread_id=thread_id)

    def get_next_version(self, current: str | None, channel: None) -> str:
        return self.backing.get_next_version(current, channel)

    async def aput(
        self,
        config: RunnableConfig,
        checkpoint: Checkpoint,
        metadata: CheckpointMetadata,
        new_versions: ChannelVersions,
    ) -> RunnableConfig:
        address = _checkpoint_address(config)
        persisted_metadata = get_serializable_checkpoint_metadata(config, metadata)
        self._operations.setdefault(_scope(address), []).append(
            _CheckpointWrite(
                address, deepcopy(checkpoint), deepcopy(persisted_metadata), deepcopy(new_versions)
            )
        )
        return {"configurable": {**address["configurable"], "checkpoint_id": checkpoint["id"]}}

    async def aput_writes(
        self,
        config: RunnableConfig,
        writes: Sequence[tuple[str, Any]],
        task_id: str,
        task_path: str = "",
    ) -> None:
        self._operations.setdefault(_scope(config), []).append(
            _Writes(_checkpoint_address(config), tuple(deepcopy(writes)), task_id, task_path)
        )

    def take_batch(
        self, *, thread_id: str | None = None, checkpoint_ns: str = ""
    ) -> CheckpointBatch:
        if self._session_thread is not None:
            if thread_id != self._session_thread or checkpoint_ns:
                raise ValueError("select the session's root checkpoint scope")
            batch = CheckpointBatch(
                thread_id=thread_id,
                checkpoint_ns="",
                operations=[operation for ops in self._operations.values() for operation in ops],
                _include_subgraphs=True,
            )
            batch.validate_scope(thread_id, "")
            self._operations.clear()
            return batch
        if thread_id is None:
            if len(self._operations) > 1:
                raise ValueError("select a checkpoint scope explicitly")
            thread_id, checkpoint_ns = next(iter(self._operations), ("", checkpoint_ns))
        return CheckpointBatch(
            thread_id=thread_id,
            checkpoint_ns=checkpoint_ns,
            operations=self._operations.pop((thread_id, checkpoint_ns), ()),
        )

    async def aget_tuple(self, config: RunnableConfig) -> CheckpointTuple | None:
        configurable = config.get("configurable", {})
        if self._session_thread is not None:
            if configurable.get("thread_id") != self._session_thread:
                raise ExactCheckpointRequiredError("checkpoint thread must match the session")
            if not configurable.get("checkpoint_id") and self._starting_fresh:
                return None
        if self.require_exact_checkpoint_id and not configurable.get("checkpoint_id"):
            # LangGraph compares an addressed snapshot with the head. Subgraph reads
            # without an ID are scoped by the parent task's checkpoint namespace.
            subgraph = self._session_thread is not None and configurable.get("checkpoint_ns")
            if not subgraph and sys._getframe(1).f_code is not acheckpoint_superseded.__code__:
                raise ExactCheckpointRequiredError("checkpoint_id is required for restore")
        result = await self.backing.aget_tuple(config)
        if (
            self.require_exact_checkpoint_id
            and configurable.get("checkpoint_id")
            and result is None
        ):
            raise ExactCheckpointNotFoundError(
                f"checkpoint_id was not found: {config['configurable']['checkpoint_id']}"
            )
        return result

    async def has_pending_interrupt(
        self,
        conn: AsyncConnection[Any],
        *,
        thread_id: str,
        checkpoint_ns: str,
        checkpoint_id: str,
        interrupt_id: str,
    ) -> bool:
        saver = AsyncPostgresSaver(conn, serde=self.serde)
        checkpoint = await saver.aget_tuple(
            {
                "configurable": {
                    "thread_id": thread_id,
                    "checkpoint_ns": checkpoint_ns,
                    "checkpoint_id": checkpoint_id,
                }
            }
        )
        return checkpoint is not None and any(
            isinstance(interrupt, Interrupt) and interrupt.id == interrupt_id
            for status in read_task_statuses(checkpoint.pending_writes or ()).values()
            for interrupt in status.pending_interrupts
        )

    async def flush(self, conn: AsyncConnection[Any], batch: CheckpointBatch) -> str | None:
        batch.validate_scope(batch.thread_id, batch.checkpoint_ns)
        saver = AsyncPostgresSaver(conn, serde=self.serde)
        checkpoint_id = None
        if not batch.is_empty and batch.latest_checkpoint_id is None:
            checkpoint_id = batch.writes_checkpoint_id
            if not checkpoint_id:
                raise ValueError("checkpoint writes require one exact checkpoint ID")
        for operation in batch._iter_operations():
            if isinstance(operation, _CheckpointWrite):
                config = await saver.aput(
                    operation.config,
                    operation.checkpoint,
                    operation.metadata,
                    operation.new_versions,
                )
                if _scope(config)[1] == batch.checkpoint_ns:
                    checkpoint_id = config["configurable"]["checkpoint_id"]
            else:
                await saver.aput_writes(
                    operation.config, list(operation.writes), operation.task_id, operation.task_path
                )
        return checkpoint_id
