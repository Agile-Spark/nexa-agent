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


@dataclass(frozen=True, slots=True)
class RunSnapshot:
    snapshot_id: str
    tenant_id: str
    run_id: str
    scene_id: str
    scene_version: str
    state_codec_version: str
    prompt_versions: Mapping[str, str]
    tool_versions: Mapping[str, str]
    policy_version: str
    model_route_version: str
    index_versions: Mapping[str, str]
    manifest_digest: str
    created_at: datetime


@dataclass(frozen=True, slots=True)
class RunEvent:
    tenant_id: str
    run_id: str
    seq: int
    state_version: int
    event_type: str
    payload: Mapping[str, Any]
    visibility: Literal["client", "internal"] = "client"
    causality_id: str | None = None
    created_at: datetime | None = None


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
