# ruff: noqa: E501,E701,E702,F401,I001
from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import Any, Protocol

from ..run import (
    EventCursor,
    EventNotification,
    RunEvent,
    RunSnapshot,
    TransitionCommand,
    TransitionResult,
)


class RunStorePort(Protocol):
    async def acquire_lease(
        self, tenant_id: str, run_id: str, owner_id: str, ttl_seconds: float
    ) -> int: ...
    async def renew_lease(
        self, tenant_id: str, run_id: str, owner_id: str, fencing_token: int, ttl_seconds: float
    ) -> bool: ...
    async def commit_transition(
        self,
        tenant_id: str,
        run_id: str,
        fencing_token: int,
        events: Sequence[Mapping[str, Any]],
        snapshot: RunSnapshot,
    ) -> None: ...
    async def get_snapshot(self, tenant_id: str, run_id: str) -> RunSnapshot | None: ...


class ApprovalStorePort(Protocol):
    async def get_approval(self, tenant_id: str, approval_id: str): ...
    async def consume_approval(self, tenant_id: str, approval_id: str): ...


class OperationLedgerPort(Protocol):
    async def get_operation(self, tenant_id: str, operation_id: str): ...
    async def reserve_once(self, record: Any): ...
    async def update_status(self, record: Any): ...


class EventStreamPort(Protocol):
    async def list_events_after(self, tenant_id: str, cursor: EventCursor): ...
