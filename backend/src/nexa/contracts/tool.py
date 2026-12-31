from __future__ import annotations

from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass
from datetime import datetime
from typing import Any, Literal

from .security import SecurityContext

ToolHandler = Callable[[SecurityContext, Mapping[str, Any]], Awaitable[Mapping[str, Any]]]


@dataclass(frozen=True, slots=True)
class ToolSpec:
    name: str
    version: str
    description: str
    input_schema: Mapping[str, Any]
    output_schema: Mapping[str, Any]
    effect: Literal["read", "write"]
    required_scopes: tuple[str, ...]
    approval_policy: Literal["never", "policy_driven", "always"]
    supports_idempotency: bool
    supports_lookup: bool


@dataclass(frozen=True, slots=True)
class WritePlan:
    operation_id: str
    logical_step: str
    tool_name: str
    tool_version: str
    target_resource: str
    arguments: Mapping[str, Any]


@dataclass(frozen=True, slots=True)
class ApprovalRecord:
    tenant_id: str
    approval_id: str
    run_id: str
    principal_id: str
    tool_name: str
    tool_version: str
    target_resource: str
    canonical_args_hash: str
    operation_id: str
    status: Literal["pending", "approved", "rejected", "expired", "consumed", "invalidated"]
    expires_at: datetime
    decided_by: str | None = None
    decided_at: datetime | None = None


@dataclass(frozen=True, slots=True)
class OperationRecord:
    tenant_id: str
    operation_id: str
    run_id: str
    logical_step: str
    tool_name: str
    tool_version: str
    target_resource: str
    canonical_args_hash: str
    approval_id: str | None
    fencing_token: int
    status: Literal["intent", "in_flight", "succeeded", "failed", "unknown", "manual_review"]
    updated_at: datetime
    provider_ref: str | None = None
    result_payload: Mapping[str, Any] | None = None
