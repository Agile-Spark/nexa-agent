from __future__ import annotations

import json
import sys
from collections.abc import AsyncIterator, Sequence
from copy import deepcopy
from dataclasses import dataclass
from typing import Any

from langchain_core.runnables import RunnableConfig
from langgraph.checkpoint.base import (
    INTERRUPT,
    RESUME,
    WRITES_IDX_MAP,
    BaseCheckpointSaver,
    ChannelVersions,
    Checkpoint,
    CheckpointMetadata,
    CheckpointTuple,
    empty_checkpoint,
    get_serializable_checkpoint_metadata,
    writes_sort_key,
)
from langgraph.checkpoint.postgres.aio import AsyncPostgresSaver
from langgraph.pregel._checkpoint import acheckpoint_superseded
from langgraph.pregel._task_status import read_task_statuses
from langgraph.types import Interrupt
from psycopg import AsyncConnection
from psycopg.types.json import Jsonb
from psycopg_pool import AsyncConnectionPool

from nexa.contracts.errors import (
    ApprovalMismatch,
    CheckpointEncodingError,
    ExactCheckpointNotFoundError,
    ExactCheckpointRequiredError,
)
from nexa.contracts.run import validate_json_input

_SUBGRAPH_HEADS = "nexa_subgraph_heads"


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


@dataclass(frozen=True, slots=True)
class _RootBindings:
    config: RunnableConfig
    heads: dict[str, str]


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
        self._start_id: str | None = None
        self._subgraph_heads: dict[str, str] | None = None

    @property
    def saver(self) -> DeferredPostgresSaver:
        return self

    def open_session(self, thread_id: str, checkpoint_id: str | None) -> DeferredPostgresSaver:
        saver = DeferredPostgresSaver(self.backing)
        saver._session_thread = thread_id
        saver._start_id = checkpoint_id
        saver._subgraph_heads = {} if checkpoint_id is None else None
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
        scope = _scope(address)
        if self._session_thread is not None and not scope[1]:
            await self._load_subgraph_heads()
        persisted_metadata = get_serializable_checkpoint_metadata(config, metadata)
        try:
            staged = _CheckpointWrite(
                address, deepcopy(checkpoint), deepcopy(persisted_metadata), deepcopy(new_versions)
            )
            # PostgresSaver stores primitive channel values inline and versions
            # changed nonprimitive values as blobs.
            inline = {}
            for channel, value in staged.checkpoint["channel_values"].items():
                if value is None or isinstance(value, (str, int, float, bool)):
                    inline[channel] = value
                elif channel in staged.new_versions:
                    self.serde.dumps_typed(value)
            for document in ({**staged.checkpoint, "channel_values": inline}, staged.metadata):
                validate_json_input(document)
                json.dumps(document, allow_nan=False)
        except (TypeError, ValueError, OverflowError, RecursionError) as exc:
            raise CheckpointEncodingError("checkpoint cannot be staged for storage") from exc
        self._operations.setdefault(scope, []).append(staged)
        return {"configurable": {**address["configurable"], "checkpoint_id": checkpoint["id"]}}

    async def aput_writes(
        self,
        config: RunnableConfig,
        writes: Sequence[tuple[str, Any]],
        task_id: str,
        task_path: str = "",
    ) -> None:
        staged = []
        for channel, value in writes:
            try:
                copied = deepcopy(value)
                self.serde.dumps_typed(copied)
            except (TypeError, ValueError, OverflowError, RecursionError) as exc:
                if channel in (INTERRUPT, RESUME):
                    raise ApprovalMismatch(
                        "approval cannot be staged for checkpoint storage"
                    ) from exc
                raise CheckpointEncodingError("pending write cannot be staged for storage") from exc
            staged.append((channel, copied))
        self._operations.setdefault(_scope(config), []).append(
            _Writes(_checkpoint_address(config), tuple(staged), task_id, task_path)
        )

    def take_batch(
        self, *, thread_id: str | None = None, checkpoint_ns: str = ""
    ) -> CheckpointBatch:
        if self._session_thread is not None:
            if thread_id != self._session_thread or checkpoint_ns:
                raise ValueError("select the session's root checkpoint scope")
            heads = dict(self._subgraph_heads or {})
            for (scope_thread, ns), operations in self._operations.items():
                if scope_thread == thread_id and ns:
                    if latest := self._staged_checkpoint(operations):
                        heads[ns] = latest.checkpoint["id"]
            root = self._staged_checkpoint(self._operations.get((thread_id, ""), ()))
            operations: list[_CheckpointWrite | _Writes | _RootBindings] = [
                operation for ops in self._operations.values() for operation in ops
            ]
            if root is not None:
                root.metadata[_SUBGRAPH_HEADS] = heads
            elif self._start_id is not None and heads != (self._subgraph_heads or {}):
                # A child can pause again while the root is still in the same
                # superstep. Update the existing root's bindings with its writes.
                operations.append(_RootBindings(self._root_config(), heads))
            batch = CheckpointBatch(
                thread_id=thread_id,
                checkpoint_ns="",
                operations=operations,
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

    @staticmethod
    def _staged_checkpoint(
        operations: Sequence[_CheckpointWrite | _Writes], checkpoint_id: str | None = None
    ) -> _CheckpointWrite | None:
        checkpoints = (
            op
            for op in operations
            if isinstance(op, _CheckpointWrite)
            and (checkpoint_id is None or op.checkpoint["id"] == checkpoint_id)
        )
        return max(checkpoints, key=lambda op: op.checkpoint["id"], default=None)

    def _check_session_scope(self, config: RunnableConfig) -> tuple[str, str]:
        thread_id, ns = _scope(config)
        if self._session_thread is not None and thread_id != self._session_thread:
            raise ExactCheckpointRequiredError("checkpoint thread must match the session")
        return thread_id, ns

    def _root_config(self) -> RunnableConfig:
        return {
            "configurable": {
                "thread_id": self._session_thread,
                "checkpoint_ns": "",
                "checkpoint_id": self._start_id,
            }
        }

    async def _load_subgraph_heads(self) -> dict[str, str] | None:
        if self._subgraph_heads is None and self._start_id is not None:
            root = await self.backing.aget_tuple(self._root_config())
            if root is None:
                raise ExactCheckpointNotFoundError("session root checkpoint was not found")
            heads = root.metadata.get(_SUBGRAPH_HEADS)
            if heads is not None:
                self._subgraph_heads = dict(heads)
        return self._subgraph_heads

    def _with_staged_writes(self, saved: CheckpointTuple) -> CheckpointTuple:
        operations = self._operations.get(_scope(saved.config), ())
        writes = [
            op
            for op in operations
            if isinstance(op, _Writes)
            and op.config["configurable"]["checkpoint_id"] == saved.checkpoint["id"]
        ]
        if not writes:
            return saved

        # PostgreSQL returns pending writes in task-path order. Keep existing
        # regular writes and upsert the reserved channels as its saver does.
        pending = list(saved.pending_writes or ())
        paths: dict[str, str] = {}
        offsets: dict[str, int] = {}
        slots: dict[tuple[str, int], int] = {}
        for offset, (task, channel, _) in enumerate(pending):
            idx = WRITES_IDX_MAP.get(channel)
            if idx is None:
                idx = offsets.get(task, 0)
                offsets[task] = idx + 1
            slots[task, idx] = offset
        for op in writes:
            upsert = all(channel in WRITES_IDX_MAP for channel, _ in op.writes)
            paths[op.task_id] = op.task_path
            for idx, (channel, value) in enumerate(op.writes):
                key = (op.task_id, WRITES_IDX_MAP.get(channel, idx))
                write = (op.task_id, channel, deepcopy(value))
                if key not in slots:
                    slots[key] = len(pending)
                    pending.append(write)
                elif upsert:
                    pending[slots[key]] = write
        if not saved.pending_writes:
            pending = [
                pending[slots[key]]
                for key in sorted(slots, key=lambda key: writes_sort_key(paths[key[0]], *key))
            ]
        return saved._replace(pending_writes=pending)

    async def _read_checkpoint(
        self, config: RunnableConfig, *, use_staged: bool = True
    ) -> CheckpointTuple | None:
        if not use_staged:
            return await self.backing.aget_tuple(config)
        checkpoint_id = config["configurable"].get("checkpoint_id")
        staged = self._staged_checkpoint(self._operations.get(_scope(config), ()), checkpoint_id)
        if staged is not None:
            address = _checkpoint_address(staged.config)
            address["configurable"]["checkpoint_id"] = staged.checkpoint["id"]
            saved = CheckpointTuple(
                address,
                deepcopy(staged.checkpoint),
                deepcopy(staged.metadata),
                deepcopy(staged.config) if staged.config["configurable"]["checkpoint_id"] else None,
                [],
            )
        else:
            saved = await self.backing.aget_tuple(config)
        return self._with_staged_writes(saved) if saved is not None else None

    async def aget_tuple(self, config: RunnableConfig) -> CheckpointTuple | None:
        thread_id, ns = self._check_session_scope(config)
        checkpoint_id = config["configurable"].get("checkpoint_id")
        checking_head = sys._getframe(1).f_code is acheckpoint_superseded.__code__
        original_id = checkpoint_id
        if not checkpoint_id:
            if self._session_thread is not None:
                if staged := self._staged_checkpoint(self._operations.get((thread_id, ns), ())):
                    checkpoint_id = staged.checkpoint["id"]
                elif ns:
                    heads = await self._load_subgraph_heads()
                    if heads is None:
                        raise ExactCheckpointRequiredError("root has no bound subgraph checkpoints")
                    checkpoint_id = heads.get(ns)
                    if checkpoint_id is None:
                        return None
                elif self._start_id is None:
                    return None
            if not checkpoint_id and self.require_exact_checkpoint_id and not checking_head:
                raise ExactCheckpointRequiredError("checkpoint_id is required for restore")

        address = _checkpoint_address(config)
        address["configurable"]["checkpoint_id"] = checkpoint_id
        result = await self._read_checkpoint(address, use_staged=self._session_thread is not None)
        if (
            checkpoint_id
            and result is None
            and (self.require_exact_checkpoint_id or not original_id)
        ):
            raise ExactCheckpointNotFoundError(f"checkpoint_id was not found: {checkpoint_id}")
        return result

    async def alist(
        self,
        config: RunnableConfig | None,
        *,
        filter: dict[str, Any] | None = None,
        before: RunnableConfig | None = None,
        limit: int | None = None,
    ) -> AsyncIterator[CheckpointTuple]:
        if self._session_thread is None:
            async for saved in self.backing.alist(
                config, filter=filter, before=before, limit=limit
            ):
                yield saved
            return
        if config is None:
            raise ExactCheckpointRequiredError("checkpoint history requires a thread and namespace")
        thread_id, ns = self._check_session_scope(config)
        if before is not None:
            boundary = before["configurable"]
            if boundary.get("thread_id", thread_id) != thread_id:
                raise ExactCheckpointRequiredError(
                    "checkpoint history boundary must match the session"
                )
        else:
            boundary = {}
        bound = boundary.get("checkpoint_id")
        if before is not None and not bound:
            raise ExactCheckpointRequiredError(
                "checkpoint history boundary requires a checkpoint_id"
            )
        address = _checkpoint_address(config)
        exact = address["configurable"]["checkpoint_id"]
        heads = await self._load_subgraph_heads()
        head = (heads or {}).get(ns) if ns else self._start_id
        if staged := self._staged_checkpoint(self._operations.get((thread_id, ns), ())):
            head = staged.checkpoint["id"]
        if head is None and ns and heads is None and bound is not None:
            # Legacy roots have no namespace bindings. LangGraph may still
            # replay from its explicit, exclusive historical boundary.
            if self._start_id is not None and bound > self._start_id:
                raise ExactCheckpointRequiredError("history boundary exceeds the session root")
            async for saved in self.backing.alist(
                address, filter=filter, before=before, limit=limit
            ):
                yield self._with_staged_writes(saved)
            return

        while head is not None and (limit is None or limit > 0):
            address["configurable"]["checkpoint_id"] = head
            saved = await self._read_checkpoint(_checkpoint_address(address))
            if saved is None:
                raise ExactCheckpointNotFoundError(f"checkpoint_id was not found: {head}")
            if (
                (bound is None or head < bound)
                and (exact is None or head == exact)
                and (
                    not filter
                    or all(saved.metadata.get(key) == value for key, value in filter.items())
                )
            ):
                yield saved
                if limit is not None:
                    limit -= 1
            head = (
                saved.parent_config["configurable"]["checkpoint_id"]
                if saved.parent_config
                else None
            )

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
            elif isinstance(operation, _RootBindings):
                await conn.execute(
                    """UPDATE runtime.checkpoints SET metadata = metadata || %s
                       WHERE thread_id = %s AND checkpoint_ns = '' AND checkpoint_id = %s""",
                    (Jsonb({_SUBGRAPH_HEADS: operation.heads}), batch.thread_id, checkpoint_id),
                )
            else:
                await saver.aput_writes(
                    operation.config, list(operation.writes), operation.task_id, operation.task_path
                )
        return checkpoint_id
