# ruff: noqa: E501,E701,E702,E401,E402,F401,F403,F405,I001
from __future__ import annotations

from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass, field
from datetime import UTC, datetime
from enum import StrEnum
from decimal import Decimal
from hashlib import sha256
import json
import math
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


TERMINAL_RUN_STATUSES = frozenset(
    {
        RunStatus.SUCCEEDED,
        RunStatus.FAILED,
        RunStatus.CANCELLED,
        RunStatus.MANUAL_REVIEW,
        RunStatus.BLOCKED_VERSION,
    }
)


def validate_persistable_string(value: str) -> None:
    if "\x00" in value:
        raise ValueError("strings must not contain NUL")
    try:
        value.encode("utf-8", errors="strict")
    except UnicodeEncodeError as exc:
        raise ValueError("strings must be valid UTF-8") from exc


def validate_json_input(value: Any, *, max_depth: int | None = None) -> None:
    stack: list[tuple[Any, int | None]] = [(value, 0)]
    active: set[int] = set()
    while stack:
        value, depth = stack.pop()
        if depth is None:
            active.remove(id(value))
        elif isinstance(value, str):
            validate_persistable_string(value)
        elif isinstance(value, float) and not math.isfinite(value):
            raise ValueError("JSON numbers must be finite")
        elif isinstance(value, (Mapping, list, tuple)):
            if id(value) in active:
                raise ValueError("JSON input must not contain circular references")
            if max_depth is not None and depth >= max_depth:
                raise ValueError(f"JSON input nesting must not exceed {max_depth} levels")
            active.add(id(value))
            # Remove the container from the active path after visiting its children.
            stack.append((value, None))
            if isinstance(value, Mapping):
                for key in value:
                    if not isinstance(key, str):
                        raise ValueError("JSON object keys must be strings")
                    stack.append((key, depth + 1))
                stack.extend((item, depth + 1) for item in value.values())
            else:
                stack.extend((item, depth + 1) for item in value)


def canonical_digest(payload: Mapping[str, Any]) -> str:
    validate_json_input(payload)
    return sha256(
        json.dumps(payload, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()
    ).hexdigest()


def jsonb_canonical(value: Any) -> Any:
    """Normalize JSON to the representation PostgreSQL JSONB returns through json.loads."""

    validate_json_input(value)
    return _jsonb_canonical(value)


def _jsonb_canonical(value: Any) -> Any:
    if isinstance(value, Mapping):
        if any(not isinstance(key, str) for key in value):
            raise ValueError("JSON object keys must be strings")
        return {key: _jsonb_canonical(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [_jsonb_canonical(item) for item in value]
    if isinstance(value, bool) or value is None or isinstance(value, str):
        return value
    if isinstance(value, int):
        return value
    if isinstance(value, float):
        token = json.dumps(value, allow_nan=False)
        if token in {"-0.0", "-0"}:
            return 0.0
        number = Decimal(token)
        if "e" in token.lower():
            # PostgreSQL JSONB expands exponent notation, then returns integral
            # values as ints and keeps a fractional expansion as float.
            if number == number.to_integral_value():
                return int(number)
            return json.loads(format(number, "f"))
        return json.loads(token)
    raise ValueError("JSON values must be objects, arrays, strings, numbers, booleans, or null")


@dataclass(frozen=True, slots=True)
class ScenarioManifest:
    state_codec_version: str
    policy_version: str
    model_route_version: str
    prompt_versions: Mapping[str, str] = field(default_factory=dict)
    tool_versions: Mapping[str, str] = field(default_factory=dict)
    index_versions: Mapping[str, str] = field(default_factory=dict)

    def document(self, scene_id: str, scene_version: str) -> dict[str, Any]:
        return {
            "scene_id": scene_id,
            "scene_version": scene_version,
            "state_codec_version": self.state_codec_version,
            "policy_version": self.policy_version,
            "model_route_version": self.model_route_version,
            "prompt_versions": dict(self.prompt_versions),
            "tool_versions": dict(self.tool_versions),
            "index_versions": dict(self.index_versions),
        }

    def references(self, scene_id: str, scene_version: str) -> tuple[tuple[str, str, str], ...]:
        refs = [
            ("scene", scene_id, scene_version),
            ("state_codec", scene_id, self.state_codec_version),
            ("policy", scene_id, self.policy_version),
            ("model_route", scene_id, self.model_route_version),
        ]
        for kind, versions in (
            ("prompt", self.prompt_versions),
            ("tool", self.tool_versions),
            ("index", self.index_versions),
        ):
            refs.extend((kind, key, version) for key, version in sorted(versions.items()))
        if any(not part.strip() for ref in refs for part in ref):
            raise ValueError("snapshot references require non-empty keys and versions")
        return tuple(refs)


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
    created_at: datetime = field(default_factory=lambda: datetime.now(UTC))
    input_payload: Mapping[str, Any] = field(default_factory=dict)
    request_digest: str = ""
    snapshot_refs: tuple[tuple[str, str, str], ...] = ()

    def manifest(self) -> ScenarioManifest:
        return ScenarioManifest(
            self.state_codec_version,
            self.policy_version,
            self.model_route_version,
            self.prompt_versions,
            self.tool_versions,
            self.index_versions,
        )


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
    mode: Literal["live", "resume", "offline_replay"] = "live"
    cancel_requested: bool = False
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
class ScenarioCompletion:
    event: CandidateEvent
    result_payload: Mapping[str, Any]


# Runs after the lease and version checks, inside the terminal transaction.
FinalizeSuccess = Callable[[], Awaitable[ScenarioCompletion]]


class CheckpointBatchPort(Protocol):
    @property
    def latest_checkpoint_id(self) -> str | None: ...


class ScenarioCheckpointSession(Protocol):
    @property
    def saver(self) -> object: ...

    def take_batch(self, *, thread_id: str) -> CheckpointBatchPort: ...


class ScenarioCheckpointPort(Protocol):
    def open_session(
        self, thread_id: str, checkpoint_id: str | None
    ) -> ScenarioCheckpointSession: ...

    async def stage_checkpoint(
        self,
        thread_id: str,
        parent_checkpoint_id: str | None,
    ) -> CheckpointBatchPort: ...


@dataclass(frozen=True, slots=True)
class TransitionCommand:
    tenant_id: str
    run_id: str
    expected_state_version: int
    lease_owner: str
    fencing_token: int
    next_status: RunStatus
    checkpoint_batch: CheckpointBatchPort | None = None
    checkpoint_id: str | None = None
    approval_draft: ApprovalDraft | None = None
    consumed_signal_ids: tuple[str, ...] = ()
    candidate_events: tuple[CandidateEvent | Mapping[str, Any], ...] = ()
    result_payload: Mapping[str, Any] | None = None
    next_job: EnqueueSpec | None = None
    finalize_success: FinalizeSuccess | None = None
    invalidated_approval_id: str | None = None
    invalidated_approval_status: Literal["invalidated", "expired"] = "invalidated"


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
    ok_audit: Mapping[str, Any] | None = None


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
        if len(parts) != 2 or not parts[0] or not parts[1].isascii() or not parts[1].isdecimal():
            raise ValueError("invalid event cursor")
        seq = int(parts[1])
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
    interrupt_id: str | None = None
    supersedes_approval_id: str | None = None
    supersedes_status: Literal["invalidated", "expired"] = "invalidated"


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
    lease: LeaseToken | None = None
    run_status: RunStatus | None = None
    committed_error_code: str | None = None
    committed_result_payload: Mapping[str, Any] | None = None
    committed_checkpoint_id: str | None = None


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
    checkpoint_batch: CheckpointBatchPort | None = None
    checkpoint_id: str | None = None
    candidate_events: tuple[CandidateEvent | Mapping[str, Any], ...] = ()
    approval_draft: ApprovalDraft | None = None
    result_payload: Mapping[str, Any] | None = None
    error_code: str | None = None
    finalize_success: FinalizeSuccess | None = None
    invalidated_approval_id: str | None = None
    invalidated_approval_status: Literal["invalidated", "expired"] = "invalidated"


@dataclass(frozen=True, slots=True)
class OfflineReplayResult:
    tenant_id: str
    run_id: str
    snapshot_id: str
    scene_id: str
    scene_version: str
    manifest_digest: str
    mode: Literal["offline_replay"]
    source_status: RunStatus
    outcome_kind: Literal[
        "continue",
        "wait_approval",
        "reconcile",
        "manual_review",
        "succeeded",
        "failed",
        "blocked_version",
    ]
    result_payload: Mapping[str, Any] | None = None
    error_code: str | None = None
    candidate_events: tuple[CandidateEvent | Mapping[str, Any], ...] = ()
    blocked_reason: str | None = None


class Scenario(Protocol):
    scene_id: str
    scene_version: str
    manifest: ScenarioManifest

    async def advance(
        self, ctx: ScenarioRunContext, checkpoint_id: str | None, signal: ResumeSignal | None
    ) -> ScenarioOutcome: ...
