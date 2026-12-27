# ruff: noqa: E501,E701,E702,E401,E402,F401,F403,F405,I001
from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass, field
from datetime import datetime
from enum import StrEnum
from typing import Any, Literal, Protocol

from .security import SecurityContext


class RunStatus(StrEnum):
    QUEUED = "queued"
    RUNNING = "running"
    WAITING_APPROVAL = "waiting_approval"
    RECONCILING = "reconciling"
    MANUAL_REVIEW = "manual_review"
    BLOCKED_VERSION = "blocked_version"
    SUCCEEDED = "succeeded"
    FAILED = "failed"
    CANCELLED = "cancelled"


TERMINAL_RUN_STATUSES = frozenset({RunStatus.SUCCEEDED, RunStatus.FAILED, RunStatus.CANCELLED})


@dataclass(frozen=True, slots=True)
class RunSnapshot:
    snapshot_id: str
    tenant_id: str
    run_id: str
    scene_id: str
    scene_version: str
    state_codec_version: str = "v1"
    prompt_versions: Mapping[str, str] = field(default_factory=dict)
    tool_versions: Mapping[str, str] = field(default_factory=dict)
    policy_version: str = "v1"
    model_route_version: str = "v1"
    index_versions: Mapping[str, str] = field(default_factory=dict)
    manifest_digest: str = ""
    created_at: datetime | None = None
    input_payload: Mapping[str, Any] = field(default_factory=dict)
    request_digest: str | None = None


@dataclass(frozen=True, slots=True)
class ChatSessionRecord:
    tenant_id: str
    session_id: str
    principal_id: str
    active_run_id: str | None = None
    title: str = ""
    created_at: datetime | None = None
    updated_at: datetime | None = None


@dataclass(frozen=True, slots=True)
class RunRecord:
    tenant_id: str
    run_id: str
    session_id: str | None
    principal_id: str
    status: RunStatus
    state_version: int = 0
    snapshot_id: str | None = None
    checkpoint_id: str | None = None
    last_seq: int = 0
    lease_owner: str | None = None
    lease_until: datetime | None = None
    fencing_token: int = 0
    idempotency_key: str | None = None
    result_payload: Mapping[str, Any] | None = None
    created_at: datetime | None = None
    updated_at: datetime | None = None


@dataclass(frozen=True, slots=True)
class LeaseToken:
    tenant_id: str
    run_id: str
    owner_id: str
    fencing_token: int
    state_version: int
    lease_until: datetime | None = None


@dataclass(frozen=True, slots=True)
class EnqueueSpec:
    queue: str
    task_name: str
    payload: Mapping[str, Any]
    queueing_lock: str | None = None


@dataclass(frozen=True, slots=True)
class EnqueueResult:
    job_id: int | str | None
    deduplicated: bool = False


@dataclass(frozen=True, slots=True)
class CandidateEvent:
    event_type: str
    payload: Mapping[str, Any] = field(default_factory=dict)
    visibility: Literal["client", "internal"] = "client"
    causality_id: str | None = None


@dataclass(frozen=True, slots=True)
class TransitionCommand:
    tenant_id: str
    run_id: str
    expected_state_version: int
    lease_owner: str
    fencing_token: int
    next_status: RunStatus
    checkpoint_batch: Any | None = None
    checkpoint_id: str | None = None
    approval_draft: ApprovalDraft | None = None
    consumed_signal_ids: tuple[str, ...] = ()
    candidate_events: tuple[CandidateEvent | Mapping[str, Any], ...] = ()
    result_payload: Mapping[str, Any] | None = None
    next_job: EnqueueSpec | None = None


@dataclass(frozen=True, slots=True)
class TransitionResult:
    new_state_version: int
    status: RunStatus
    checkpoint_id: str | None = None
    last_seq: int = 0
    events: tuple[RunEvent, ...] = ()
    approval_id: str | None = None
    enqueued_job_id: int | str | None = None


@dataclass(frozen=True, slots=True)
class ApprovalDecisionCommand:
    tenant_id: str
    run_id: str
    approval_id: str
    actor_id: str
    decision: Literal["approved", "rejected"]
    expected_state_version: int
    interrupt_id: str
    payload: Mapping[str, Any] = field(default_factory=dict)
    next_job: EnqueueSpec | None = None


@dataclass(frozen=True, slots=True)
class StaleRunCandidate:
    tenant_id: str
    run_id: str
    status: RunStatus
    state_version: int
    fencing_token: int
    stalled_job_id: int | None = None


@dataclass(frozen=True, slots=True)
class EventNotification:
    tenant_id: str
    run_id: str
    seq: int


@dataclass(frozen=True, slots=True)
class CreateRunResult:
    run: RunRecord
    snapshot: RunSnapshot
    created: bool
    events: tuple[RunEvent, ...] = ()
    enqueued_job_id: int | str | None = None


@dataclass(frozen=True, slots=True)
class RunEvent:
    tenant_id: str
    run_id: str
    seq: int
    state_version: int
    event_type: str
    payload: Mapping[str, Any]
    created_at: datetime
    visibility: Literal["client", "internal"] = "client"
    causality_id: str | None = None


@dataclass(frozen=True, slots=True)
class EventCursor:
    run_id: str
    seq: int

    def format(self) -> str:
        return f"{self.run_id}:{self.seq}"

    @classmethod
    def parse(cls, raw: str) -> EventCursor:
        parts = raw.rsplit(":", 1)
        if len(parts) != 2 or not parts[0]:
            raise ValueError("invalid event cursor")
        try:
            seq = int(parts[1])
        except ValueError as exc:
            raise ValueError("invalid event cursor") from exc
        if seq < 0:
            raise ValueError("invalid event cursor")
        return cls(parts[0], seq)


@dataclass(frozen=True, slots=True)
class ApprovalDraft:
    operation_id: str
    logical_step: str
    tool_name: str
    tool_version: str
    target_resource: str
    canonical_args_hash: str
    arguments: Mapping[str, Any]
    reason: str | None = None
    expires_at: datetime | None = None


@dataclass(frozen=True, slots=True)
class ResumeSignal:
    signal_id: str
    kind: Literal["approval", "human_input", "reconcile_result"]
    interrupt_id: str | None = None
    payload: Mapping[str, Any] = field(default_factory=dict)


@dataclass(frozen=True, slots=True)
class ScenarioRunContext:
    mode: Literal["live", "resume", "offline_replay"]
    security: SecurityContext
    snapshot: RunSnapshot
    run_id: str
    session_id: str | None = None


@dataclass(frozen=True, slots=True)
class ScenarioOutcome:
    kind: Literal[
        "continue",
        "wait_approval",
        "reconcile",
        "manual_review",
        "succeeded",
        "failed",
        "blocked_version",
    ]
    checkpoint_batch: Any | None = None
    checkpoint_id: str | None = None
    candidate_events: tuple[Mapping[str, Any], ...] = ()
    approval_draft: ApprovalDraft | None = None
    result_payload: Mapping[str, Any] | None = None
    error_code: str | None = None


class Scenario(Protocol):
    scene_id: str
    scene_version: str

    async def advance(
        self, ctx: ScenarioRunContext, checkpoint_id: str | None, signal: ResumeSignal | None
    ) -> ScenarioOutcome: ...
