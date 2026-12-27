# ruff: noqa: E501,E701,E702,E401,E402,F401,F403,F405,I001
from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import Any, Protocol

from ..run import (
    ApprovalDecisionCommand,
    ChatSessionRecord,
    CreateRunResult,
    EventCursor,
    EventNotification,
    RunRecord,
    RunSnapshot,
    RunEvent,
    StaleRunCandidate,
    TransitionCommand,
    TransitionResult,
)


class RunStorePort(Protocol):
    async def create_run_with_snapshot(
        self,
        *,
        tenant_id: str,
        principal_id: str,
        run_id: str,
        snapshot: RunSnapshot,
        session: ChatSessionRecord,
        input_payload: Mapping[str, Any],
        idempotency_key: str | None = None,
        next_job: Any | None = None,
    ) -> CreateRunResult: ...
    async def get_run(self, tenant_id: str, run_id: str) -> RunRecord | None: ...
    async def get_snapshot(self, tenant_id: str, run_id: str) -> RunSnapshot | None: ...
    async def ensure_session(self, session: ChatSessionRecord) -> ChatSessionRecord: ...
    async def get_session(self, tenant_id: str, session_id: str) -> ChatSessionRecord | None: ...
    async def acquire_lease(
        self,
        tenant_id: str,
        run_id: str,
        owner_id: str,
        ttl_seconds: float,
        expected_state_version: int | None = None,
    ): ...
    async def renew_lease(
        self, tenant_id: str, run_id: str, owner_id: str, fencing_token: int, ttl_seconds: float
    ) -> bool: ...
    async def commit_transition(self, cmd: TransitionCommand) -> TransitionResult: ...
    async def record_approval_decision(self, cmd: ApprovalDecisionCommand) -> TransitionResult: ...
    async def list_unconsumed_signals(self, tenant_id: str, run_id: str): ...
    async def list_expired_running_runs(self) -> Sequence[StaleRunCandidate]: ...
    async def recover_stalled_queued_jobs(self, stalled_seconds: float) -> int: ...


class EventStreamPort(Protocol):
    async def list_events_after(
        self,
        tenant_id: str,
        run_id: str,
        after_seq: int,
        *,
        visibility: str = "client",
        limit: int = 100,
    ): ...
    async def list_unpublished_events(self, limit: int = 100): ...
    async def mark_events_published(self, notifications: Sequence[EventNotification]) -> None: ...
    async def record_publish_failure(
        self, notification: EventNotification, *, max_attempts: int = 5
    ) -> None: ...
    async def notify_events(self, events: Sequence[RunEvent]) -> None: ...
    def listen_run_events(self, tenant_id: str, run_id: str): ...
