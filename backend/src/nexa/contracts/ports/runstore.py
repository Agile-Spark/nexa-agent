from __future__ import annotations

from collections.abc import AsyncGenerator, Awaitable, Callable, Sequence
from contextlib import AbstractAsyncContextManager
from typing import Any, Protocol

from ..run import (
    ApprovalDecisionCommand,
    ChatSessionRecord,
    CreateRunResult,
    EnqueueSpec,
    EventNotification,
    ResumeSignal,
    RunEvent,
    RunRecord,
    RunSnapshot,
    StaleRunCandidate,
    TransitionCommand,
    TransitionResult,
)


class RunReaderPort(Protocol):
    async def get_run(self, tenant_id: str, run_id: str) -> RunRecord | None: ...


class RunStorePort(RunReaderPort, Protocol):
    async def get_session(self, tenant_id: str, session_id: str) -> ChatSessionRecord | None: ...
    async def replay_run(
        self, tenant_id: str, principal_id: str, key: str, request_digest: str
    ) -> CreateRunResult | None: ...
    async def create_run_with_snapshot(
        self,
        *,
        snapshot: RunSnapshot,
        session: ChatSessionRecord,
        create_session: bool,
        idempotency_key: str | None,
        next_job: EnqueueSpec,
        chat_compat: bool = False,
        legacy_chat_history: Callable[[], Awaitable[list[dict[str, Any]] | None]] | None = None,
    ) -> CreateRunResult: ...
    async def get_snapshot(self, tenant_id: str, run_id: str) -> RunSnapshot | None: ...
    async def acquire_lease(
        self,
        tenant_id: str,
        run_id: str,
        owner_id: str,
        ttl_seconds: float,
        expected_state_version: int | None = None,
    ) -> RunRecord: ...
    async def renew_lease(
        self, tenant_id: str, run_id: str, owner_id: str, fencing_token: int, ttl_seconds: float
    ) -> bool: ...
    async def commit_transition(self, cmd: TransitionCommand) -> TransitionResult: ...
    async def record_approval_decision(self, cmd: ApprovalDecisionCommand) -> TransitionResult: ...
    async def list_unconsumed_signals(
        self,
        tenant_id: str,
        run_id: str,
        *,
        limit: int = 100,
    ) -> tuple[ResumeSignal, ...]: ...
    async def list_expired_running_runs(self) -> tuple[StaleRunCandidate, ...]: ...
    async def recover_stalled_queued_jobs(self, stalled_seconds: float) -> int: ...

    async def count_active_snapshot_refs(
        self,
        tenant_id: str,
        ref_kind: str,
        ref_key: str,
        ref_version: str,
        *,
        alias_ref_keys: Sequence[str] = (),
    ) -> int: ...


class ApprovalStorePort(Protocol):
    async def record_approval_decision(self, cmd: ApprovalDecisionCommand) -> TransitionResult: ...


class OperationLedgerPort(Protocol):
    async def get_operation(self, tenant_id: str, operation_id: str): ...
    async def reserve_once(self, record: Any): ...
    async def update_status(self, record: Any): ...


class EventStreamPort(Protocol):
    async def list_events_after(
        self,
        tenant_id: str,
        run_id: str,
        after_seq: int,
        *,
        visibility: str = "client",
        limit: int = 100,
        through_seq: int | None = None,
    ) -> tuple[RunEvent, ...]: ...
    def listen_run_events(
        self,
        tenant_id: str,
        run_id: str,
    ) -> AbstractAsyncContextManager[AsyncGenerator[EventNotification, None]]: ...
    async def publish_event(self, notification: EventNotification) -> bool: ...
    async def list_unpublished_events(self, limit: int = 100) -> tuple[RunEvent, ...]: ...
    async def record_publish_failure(
        self, notification: EventNotification, *, max_attempts: int = 5
    ) -> bool: ...
