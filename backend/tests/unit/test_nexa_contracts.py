import ast
import importlib
import inspect
import sys
import tomllib
from collections.abc import AsyncGenerator, AsyncIterator, Awaitable, Callable, Mapping, Sequence
from contextlib import AbstractAsyncContextManager
from dataclasses import FrozenInstanceError, fields, is_dataclass
from datetime import UTC, datetime
from importlib.util import resolve_name
from pathlib import Path
from typing import Any, Literal, get_type_hints

import pytest

from nexa.contracts import errors
from nexa.contracts.control import KBIndexVersionRecord, KBRecord, SceneReleaseRecord
from nexa.contracts.errors import (
    ActiveReferencesError,
    ApprovalMismatch,
    DomainError,
    ReplayBlocked,
    StaleLease,
    VersionConflict,
)
from nexa.contracts.model import (
    ChatRequest,
    ChatResponse,
    ChatStreamChunk,
    ChatStreamEvent,
    CircuitBreakerConfig,
    EmbedRequest,
    EmbedResponse,
    LedgerOutcome,
    ModelDeploymentSpec,
    ModelRouterConfig,
    RerankHit,
    RerankRequest,
    RerankResponse,
    ToolCall,
    ToolCallDelta,
    Usage,
)
from nexa.contracts.ports.connector_write import WriteLookupResult, WriteLookupStatus
from nexa.contracts.run import (
    ApprovalDraft,
    CandidateEvent,
    CheckpointBatchPort,
    EventCursor,
    FinalizeSuccess,
    LeaseToken,
    OfflineReplayResult,
    ResumeSignal,
    RunEvent,
    RunSnapshot,
    RunStatus,
    ScenarioOutcome,
    ScenarioRunContext,
    TransitionCommand,
)
from nexa.contracts.security import DataScope, SecurityContext
from nexa.contracts.tool import (
    ApprovalRecord,
    ApprovalView,
    OperationRecord,
    ReconcileDecision,
    ReserveDecision,
    ReserveOperationRequest,
    ReserveOperationResult,
    ToolReconcileResult,
    ToolSpec,
    ToolWriteResult,
    ToolWriteStatus,
    WritePlan,
)


def test_package_tree_imports():
    modules = [
        "entrypoints.api",
        "entrypoints.worker",
        "entrypoints.cli",
        "nexa.composition.settings",
        "nexa.composition.container",
        "nexa.composition.wiring",
        "nexa.contracts.security",
        "nexa.contracts.run",
        "nexa.contracts.tool",
        "nexa.contracts.model",
        "nexa.contracts.errors",
        "nexa.contracts.ports.control",
        "nexa.contracts.ports.runstore",
        "nexa.contracts.ports.knowledge",
        "nexa.contracts.ports.connector_read",
        "nexa.contracts.ports.connector_write",
        "nexa.contracts.ports.model_provider",
        "nexa.contracts.ports.queue",
        "nexa.contracts.ports.storage",
        "nexa.contracts.ports.model_gateway",
        "nexa.contracts.ports.extensions",
        "nexa.l1_interface",
        "nexa.l2_application",
        "nexa.l3_scenarios",
        "nexa.l4_capabilities",
        "nexa.l4_capabilities.knowledge",
        "nexa.l4_capabilities.biz.queries",
        "nexa.l4_capabilities.biz.commands",
        "nexa.l5_model_gateway",
        "nexa.l6_adapters",
        "nexa.x1_governance",
        "nexa.x2_observability",
    ]
    for module in modules:
        assert importlib.import_module(module)


def test_run_event_requires_created_at():
    with pytest.raises(TypeError):
        RunEvent("tenant", "run", 1, 1, "started", {})


def _sample_values():
    now = datetime.now(UTC)
    context = SecurityContext(
        "tenant",
        "principal",
        "actor",
        frozenset({"user"}),
        frozenset({"read"}),
        frozenset({"kb"}),
        "request",
        now,
        now,
    )
    snapshot = RunSnapshot(
        "snapshot",
        "tenant",
        "run",
        "scene",
        "1",
        "1",
        {"prompt": "1"},
        {"tool": "1"},
        "policy",
        "route",
        {"kb": "1"},
        "digest",
        now,
    )
    return {
        DataScope: DataScope("tenant"),
        SecurityContext: context,
        RunSnapshot: snapshot,
        RunEvent: RunEvent("tenant", "run", 1, 1, "started", {}, now),
        EventCursor: EventCursor("run", 1),
        ApprovalDraft: ApprovalDraft("op", "step", "tool", "1", "resource", "hash", {}),
        ResumeSignal: ResumeSignal("signal", "approval"),
        ScenarioRunContext: ScenarioRunContext("live", context, snapshot, "run"),
        ScenarioOutcome: ScenarioOutcome("succeeded"),
        ToolSpec: ToolSpec("tool", "1", "description", {}, {}, "read", (), "never", True, True),
        WritePlan: WritePlan("op", "step", "tool", "1", "resource", {}),
        ApprovalRecord: ApprovalRecord(
            "tenant",
            "approval",
            "run",
            "principal",
            "tool",
            "1",
            "resource",
            "hash",
            "op",
            "pending",
            now,
        ),
        OperationRecord: OperationRecord(
            "tenant", "op", "run", "step", "tool", "1", "resource", "hash", None, 1, "intent", now
        ),
        ReserveOperationRequest: ReserveOperationRequest(
            "tenant",
            "run",
            "op",
            "step",
            "tool",
            "1",
            "resource",
            "hash",
            "principal",
            "owner",
            1,
            True,
        ),
        ReserveOperationResult: ReserveOperationResult(
            ReserveDecision.NEW,
            OperationRecord(
                "tenant",
                "op",
                "run",
                "step",
                "tool",
                "1",
                "resource",
                "hash",
                None,
                1,
                "intent",
                now,
            ),
        ),
        ToolWriteResult: ToolWriteResult(
            ToolWriteStatus.EXECUTED, "op", "step", "tool", "1", "resource"
        ),
        ToolReconcileResult: ToolReconcileResult(ReconcileDecision.SUCCEEDED, "op"),
        ApprovalView: ApprovalView(
            ApprovalRecord(
                "tenant",
                "approval",
                "run",
                "principal",
                "tool",
                "1",
                "resource",
                "hash",
                "op",
                "pending",
                now,
            ),
            None,
            None,
            RunStatus.WAITING_APPROVAL,
            1,
        ),
        TransitionCommand: TransitionCommand("tenant", "run", 0, "owner", 1, RunStatus.RUNNING),
        LeaseToken: LeaseToken("tenant", "run", "owner", 1, 0),
        ToolCall: ToolCall("call", "tool", {}),
        Usage: Usage(),
        ChatRequest: ChatRequest("model", ()),
        ChatResponse: ChatResponse(),
        WriteLookupResult: WriteLookupResult(WriteLookupStatus.SUCCEEDED),
    }


def test_core_dtos_are_frozen_dataclasses_and_have_required_fields():
    expected = {
        DataScope: {"tenant_id", "kb_ids", "resource_ids"},
        SecurityContext: {
            "tenant_id",
            "principal_id",
            "actor_id",
            "roles",
            "scopes",
            "allowed_kb_ids",
            "request_id",
            "issued_at",
            "expires_at",
            "principal_kind",
        },
        RunSnapshot: {
            "snapshot_id",
            "tenant_id",
            "run_id",
            "scene_id",
            "scene_version",
            "state_codec_version",
            "prompt_versions",
            "tool_versions",
            "policy_version",
            "model_route_version",
            "index_versions",
            "manifest_digest",
            "created_at",
            "input_payload",
            "request_digest",
            "snapshot_refs",
        },
        RunEvent: {
            "tenant_id",
            "run_id",
            "seq",
            "state_version",
            "event_type",
            "payload",
            "visibility",
            "causality_id",
            "created_at",
        },
        EventCursor: {"run_id", "seq"},
        ApprovalDraft: {
            "operation_id",
            "logical_step",
            "tool_name",
            "tool_version",
            "target_resource",
            "canonical_args_hash",
            "arguments",
            "reason",
            "expires_at",
            "interrupt_id",
            "supersedes_approval_id",
            "supersedes_status",
        },
        ResumeSignal: {"signal_id", "kind", "interrupt_id", "payload"},
        ScenarioRunContext: {
            "mode",
            "security",
            "snapshot",
            "run_id",
            "session_id",
            "lease",
            "run_status",
            "committed_error_code",
            "committed_result_payload",
            "committed_checkpoint_id",
        },
        ScenarioOutcome: {
            "kind",
            "checkpoint_batch",
            "checkpoint_id",
            "candidate_events",
            "approval_draft",
            "result_payload",
            "error_code",
            "finalize_success",
            "invalidated_approval_id",
            "invalidated_approval_status",
        },
        ToolSpec: {
            "name",
            "version",
            "description",
            "input_schema",
            "output_schema",
            "effect",
            "required_scopes",
            "approval_policy",
            "supports_idempotency",
            "supports_lookup",
        },
        WritePlan: {
            "operation_id",
            "logical_step",
            "tool_name",
            "tool_version",
            "target_resource",
            "arguments",
        },
        ApprovalRecord: {
            "tenant_id",
            "approval_id",
            "run_id",
            "principal_id",
            "tool_name",
            "tool_version",
            "target_resource",
            "canonical_args_hash",
            "operation_id",
            "status",
            "expires_at",
            "decided_by",
            "decided_at",
        },
        OperationRecord: {
            "tenant_id",
            "operation_id",
            "run_id",
            "logical_step",
            "tool_name",
            "tool_version",
            "target_resource",
            "canonical_args_hash",
            "approval_id",
            "fencing_token",
            "status",
            "updated_at",
            "provider_ref",
            "result_payload",
        },
        ReserveOperationRequest: {
            "tenant_id",
            "run_id",
            "operation_id",
            "logical_step",
            "tool_name",
            "tool_version",
            "target_resource",
            "canonical_args_hash",
            "principal_id",
            "lease_owner",
            "fencing_token",
            "require_approval",
            "approval_id",
        },
        ReserveOperationResult: {"decision", "operation", "consumed_approval_id"},
        ToolWriteResult: {
            "status",
            "operation_id",
            "logical_step",
            "tool_name",
            "tool_version",
            "target_resource",
            "result_payload",
            "provider_ref",
            "reason",
        },
        ToolReconcileResult: {
            "decision",
            "operation_id",
            "provider_ref",
            "result_payload",
            "reason",
            "logical_step",
            "tool_name",
            "tool_version",
            "target_resource",
        },
        ApprovalView: {
            "approval",
            "interrupt_id",
            "reason",
            "run_status",
            "run_state_version",
            "created_at",
            "updated_at",
        },
        TransitionCommand: {
            "tenant_id",
            "run_id",
            "expected_state_version",
            "lease_owner",
            "fencing_token",
            "next_status",
            "checkpoint_batch",
            "checkpoint_id",
            "approval_draft",
            "consumed_signal_ids",
            "candidate_events",
            "result_payload",
            "next_job",
            "finalize_success",
            "invalidated_approval_id",
            "invalidated_approval_status",
        },
        LeaseToken: {
            "tenant_id",
            "run_id",
            "owner_id",
            "fencing_token",
            "state_version",
            "lease_until",
        },
        ToolCall: {"call_id", "name", "arguments"},
        Usage: {"prompt_tokens", "completion_tokens", "total_tokens"},
        ChatRequest: {
            "model",
            "messages",
            "tools",
            "tool_choice",
            "response_format",
            "temperature",
            "max_tokens",
            "run_id",
            "timeout",
        },
        ChatResponse: {
            "content",
            "tool_calls",
            "parsed",
            "usage",
            "provider",
            "model",
            "finish_reason",
        },
        WriteLookupResult: {"status", "provider_ref", "result_payload"},
    }
    samples = _sample_values()
    expected_types = {
        DataScope: {"tenant_id": str, "kb_ids": frozenset[str], "resource_ids": frozenset[str]},
        SecurityContext: {
            "tenant_id": str,
            "principal_id": str,
            "actor_id": str,
            "roles": frozenset[str],
            "scopes": frozenset[str],
            "allowed_kb_ids": frozenset[str],
            "request_id": str,
            "issued_at": datetime,
            "expires_at": datetime,
            "principal_kind": importlib.import_module("nexa.contracts.security").PrincipalKind,
        },
        RunSnapshot: {
            "snapshot_id": str,
            "tenant_id": str,
            "run_id": str,
            "scene_id": str,
            "scene_version": str,
            "state_codec_version": str,
            "prompt_versions": Mapping[str, str],
            "tool_versions": Mapping[str, str],
            "policy_version": str,
            "model_route_version": str,
            "index_versions": Mapping[str, str],
            "manifest_digest": str,
            "created_at": datetime,
            "input_payload": Mapping[str, Any],
            "request_digest": str,
            "snapshot_refs": tuple[tuple[str, str, str], ...],
        },
        RunEvent: {
            "tenant_id": str,
            "run_id": str,
            "seq": int,
            "state_version": int,
            "event_type": str,
            "payload": Mapping[str, Any],
            "visibility": Literal["client", "internal"],
            "causality_id": str | None,
            "created_at": datetime,
        },
        EventCursor: {"run_id": str, "seq": int},
        ApprovalDraft: {
            "operation_id": str,
            "logical_step": str,
            "tool_name": str,
            "tool_version": str,
            "target_resource": str,
            "canonical_args_hash": str,
            "arguments": Mapping[str, Any],
            "reason": str | None,
            "expires_at": datetime | None,
            "interrupt_id": str | None,
            "supersedes_approval_id": str | None,
            "supersedes_status": Literal["invalidated", "expired"],
        },
        ResumeSignal: {
            "signal_id": str,
            "kind": Literal["approval", "human_input", "reconcile_result"],
            "interrupt_id": str | None,
            "payload": Mapping[str, Any],
        },
        ScenarioRunContext: {
            "mode": Literal["live", "resume", "offline_replay"],
            "security": SecurityContext,
            "snapshot": RunSnapshot,
            "run_id": str,
            "session_id": str | None,
            "lease": LeaseToken | None,
            "run_status": RunStatus | None,
            "committed_error_code": str | None,
            "committed_result_payload": Mapping[str, Any] | None,
            "committed_checkpoint_id": str | None,
        },
        ScenarioOutcome: {
            "kind": Literal[
                "continue",
                "wait_approval",
                "reconcile",
                "manual_review",
                "succeeded",
                "failed",
                "blocked_version",
            ],
            "checkpoint_batch": CheckpointBatchPort | None,
            "checkpoint_id": str | None,
            "candidate_events": tuple[CandidateEvent | Mapping[str, Any], ...],
            "approval_draft": ApprovalDraft | None,
            "result_payload": Mapping[str, Any] | None,
            "error_code": str | None,
            "finalize_success": FinalizeSuccess | None,
            "invalidated_approval_id": str | None,
            "invalidated_approval_status": Literal["invalidated", "expired"],
        },
        ToolSpec: {
            "name": str,
            "version": str,
            "description": str,
            "input_schema": Mapping[str, Any],
            "output_schema": Mapping[str, Any],
            "effect": Literal["read", "write"],
            "required_scopes": tuple[str, ...],
            "approval_policy": Literal["never", "policy_driven", "always"],
            "supports_idempotency": bool,
            "supports_lookup": bool,
        },
        WritePlan: {
            "operation_id": str,
            "logical_step": str,
            "tool_name": str,
            "tool_version": str,
            "target_resource": str,
            "arguments": Mapping[str, Any],
        },
        ApprovalRecord: {
            "tenant_id": str,
            "approval_id": str,
            "run_id": str,
            "principal_id": str,
            "tool_name": str,
            "tool_version": str,
            "target_resource": str,
            "canonical_args_hash": str,
            "operation_id": str,
            "status": Literal[
                "pending", "approved", "rejected", "expired", "consumed", "invalidated"
            ],
            "expires_at": datetime,
            "decided_by": str | None,
            "decided_at": datetime | None,
        },
        OperationRecord: {
            "tenant_id": str,
            "operation_id": str,
            "run_id": str,
            "logical_step": str,
            "tool_name": str,
            "tool_version": str,
            "target_resource": str,
            "canonical_args_hash": str,
            "approval_id": str | None,
            "fencing_token": int,
            "status": Literal[
                "intent", "in_flight", "succeeded", "failed", "unknown", "manual_review"
            ],
            "updated_at": datetime,
            "provider_ref": str | None,
            "result_payload": Mapping[str, Any] | None,
        },
        ReserveOperationRequest: {
            "tenant_id": str,
            "run_id": str,
            "operation_id": str,
            "logical_step": str,
            "tool_name": str,
            "tool_version": str,
            "target_resource": str,
            "canonical_args_hash": str,
            "principal_id": str,
            "lease_owner": str,
            "fencing_token": int,
            "require_approval": bool,
            "approval_id": str | None,
        },
        ReserveOperationResult: {
            "decision": ReserveDecision,
            "operation": OperationRecord,
            "consumed_approval_id": str | None,
        },
        ToolWriteResult: {
            "status": ToolWriteStatus,
            "operation_id": str,
            "logical_step": str,
            "tool_name": str,
            "tool_version": str,
            "target_resource": str,
            "result_payload": Mapping[str, Any] | None,
            "provider_ref": str | None,
            "reason": str | None,
        },
        ToolReconcileResult: {
            "decision": ReconcileDecision,
            "operation_id": str,
            "provider_ref": str | None,
            "result_payload": Mapping[str, Any] | None,
            "reason": str | None,
            "logical_step": str | None,
            "tool_name": str | None,
            "tool_version": str | None,
            "target_resource": str | None,
        },
        ApprovalView: {
            "approval": ApprovalRecord,
            "interrupt_id": str | None,
            "reason": str | None,
            "run_status": RunStatus,
            "run_state_version": int,
            "created_at": datetime | None,
            "updated_at": datetime | None,
        },
        TransitionCommand: {
            "tenant_id": str,
            "run_id": str,
            "expected_state_version": int,
            "lease_owner": str,
            "fencing_token": int,
            "next_status": RunStatus,
            "checkpoint_batch": CheckpointBatchPort | None,
            "checkpoint_id": str | None,
            "approval_draft": ApprovalDraft | None,
            "consumed_signal_ids": tuple[str, ...],
            "candidate_events": tuple[CandidateEvent | Mapping[str, Any], ...],
            "result_payload": Mapping[str, Any] | None,
            "next_job": importlib.import_module("nexa.contracts.run").EnqueueSpec | None,
            "finalize_success": FinalizeSuccess | None,
            "invalidated_approval_id": str | None,
            "invalidated_approval_status": Literal["invalidated", "expired"],
        },
        LeaseToken: {
            "tenant_id": str,
            "run_id": str,
            "owner_id": str,
            "fencing_token": int,
            "state_version": int,
            "lease_until": datetime | None,
        },
        ToolCall: {"call_id": str, "name": str, "arguments": Mapping[str, Any]},
        Usage: {"prompt_tokens": int, "completion_tokens": int, "total_tokens": int},
        ChatRequest: {
            "model": str,
            "messages": tuple[Mapping[str, Any], ...],
            "tools": tuple[Mapping[str, Any], ...],
            "tool_choice": str | Mapping[str, Any] | None,
            "response_format": Mapping[str, Any] | None,
            "temperature": float | None,
            "max_tokens": int | None,
            "run_id": str | None,
            "timeout": float | None,
        },
        ChatResponse: {
            "content": str | None,
            "tool_calls": tuple[ToolCall, ...],
            "parsed": Any | None,
            "usage": Usage,
            "provider": str | None,
            "model": str | None,
            "finish_reason": str | None,
        },
        WriteLookupResult: {
            "status": WriteLookupStatus,
            "provider_ref": str | None,
            "result_payload": Mapping[str, Any] | None,
        },
    }
    for cls, names in expected.items():
        assert is_dataclass(cls) and cls.__dataclass_params__.frozen
        assert {field.name for field in fields(cls)} == names
        assert get_type_hints(cls) == expected_types[cls]
        with pytest.raises(FrozenInstanceError):
            setattr(samples[cls], next(iter(names)), None)


def test_enums_errors_and_event_cursor_contracts():
    from nexa.contracts.run import RunStatus

    assert [status.value for status in RunStatus] == [
        "queued",
        "running",
        "waiting_approval",
        "reconciling",
        "manual_review",
        "blocked_version",
        "succeeded",
        "failed",
        "cancelled",
    ]
    assert [item.value for item in ReserveDecision] == ["new", "reuse", "reconcile"]
    assert [item.value for item in ToolWriteStatus] == [
        "executed",
        "reused",
        "reconcile_required",
        "manual_review",
    ]
    assert [item.value for item in ReconcileDecision] == [
        "succeeded",
        "failed",
        "manual_review",
    ]
    for cls, code in (
        (StaleLease, "stale_lease"),
        (VersionConflict, "version_conflict"),
        (ActiveReferencesError, "active_references_exist"),
        (ApprovalMismatch, "approval_mismatch"),
        (ReplayBlocked, "replay_blocked"),
    ):
        error = cls("message")
        assert isinstance(error, DomainError) and error.code == code and error.message == "message"
    assert issubclass(ActiveReferencesError, VersionConflict)
    from nexa.contracts.run import jsonb_canonical

    assert jsonb_canonical({"n": 1e20, "x": 1.0, "arr": [1e16, 1]}) == {
        "n": 100000000000000000000,
        "x": 1.0,
        "arr": [10000000000000000, 1],
    }
    assert jsonb_canonical({"n": 1.2e20}) == {"n": 120000000000000000000}
    assert jsonb_canonical({"n": -1.2e20}) == {"n": -120000000000000000000}
    assert jsonb_canonical({"n": 1.25e17}) == {"n": 125000000000000000}
    assert jsonb_canonical({"n": -0.0}) == {"n": 0.0}
    assert jsonb_canonical({"n": 1e20}) != {"n": 2}
    with pytest.raises(ValueError, match="JSON object keys must be strings"):
        jsonb_canonical({(1, 2): "overwrite", "(1, 2)": "preserve"})
    with pytest.raises(ValueError, match="JSON object keys must be strings"):
        jsonb_canonical({"nested": {(1, 2): "overwrite", "(1, 2)": "preserve"}})


def test_admin_control_dtos_are_frozen():
    now = datetime.now(UTC)
    samples = {
        SceneReleaseRecord: SceneReleaseRecord(
            "tenant", "scene", "v1", {"prompt": "1"}, "active", now, now
        ),
        KBRecord: KBRecord("tenant", "kb", "Knowledge", "v1", now, now),
        KBIndexVersionRecord: KBIndexVersionRecord(
            "tenant", "kb", "v1", "bge-m3", 1024, "active", now, now
        ),
    }
    expected = {
        SceneReleaseRecord: {
            "tenant_id": str,
            "scene_id": str,
            "scene_version": str,
            "manifest": Mapping[str, Any],
            "status": Literal["draft", "active", "retiring", "retired"],
            "created_at": datetime,
            "updated_at": datetime,
        },
        KBRecord: {
            "tenant_id": str,
            "kb_id": str,
            "name": str,
            "active_index_version": str | None,
            "created_at": datetime,
            "updated_at": datetime,
        },
        KBIndexVersionRecord: {
            "tenant_id": str,
            "kb_id": str,
            "index_version": str,
            "embedding_model": str,
            "dim": int,
            "status": Literal["building", "active", "retiring", "retired"],
            "created_at": datetime,
            "updated_at": datetime,
        },
    }
    for cls, sample in samples.items():
        assert is_dataclass(cls) and cls.__dataclass_params__.frozen
        assert {field.name for field in fields(cls)} == set(expected[cls])
        assert get_type_hints(cls) == expected[cls]
        with pytest.raises(FrozenInstanceError):
            setattr(sample, next(iter(expected[cls])), None)
    assert EventCursor.parse("run:3").format() == "run:3"
    with pytest.raises(ValueError):
        EventCursor.parse("bad")


def test_offline_replay_result_is_frozen():
    sample = OfflineReplayResult(
        "tenant",
        "run",
        "snap",
        "scene",
        "v1",
        "digest",
        "offline_replay",
        RunStatus.SUCCEEDED,
        "succeeded",
        {"ok": True},
        None,
        (CandidateEvent("run.succeeded"),),
        None,
    )
    expected = {
        "tenant_id": str,
        "run_id": str,
        "snapshot_id": str,
        "scene_id": str,
        "scene_version": str,
        "manifest_digest": str,
        "mode": Literal["offline_replay"],
        "source_status": RunStatus,
        "outcome_kind": Literal[
            "continue",
            "wait_approval",
            "reconcile",
            "manual_review",
            "succeeded",
            "failed",
            "blocked_version",
        ],
        "result_payload": Mapping[str, Any] | None,
        "error_code": str | None,
        "candidate_events": tuple[CandidateEvent | Mapping[str, Any], ...],
        "blocked_reason": str | None,
    }
    assert is_dataclass(OfflineReplayResult) and OfflineReplayResult.__dataclass_params__.frozen
    assert OfflineReplayResult.__slots__
    assert {field.name for field in fields(OfflineReplayResult)} == set(expected)
    assert get_type_hints(OfflineReplayResult) == expected
    with pytest.raises(FrozenInstanceError):
        sample.mode = "live"  # type: ignore[misc]
    assert sample.candidate_events[0].event_type == "run.succeeded"


def test_protocol_ports_and_scenario_signatures():
    from nexa.contracts.control import (
        KBIndexStatus,
        KBIndexVersionRecord,
        KBRecord,
        SceneReleaseRecord,
        SceneReleaseStatus,
    )
    from nexa.contracts.ports.connector_read import BizReadPort
    from nexa.contracts.ports.connector_write import BizWritePort
    from nexa.contracts.ports.control import AuditLogPort, ControlStorePort, PolicyEnginePort
    from nexa.contracts.ports.extensions import (
        BudgetPort,
        CredentialResolverPort,
        DataLifecyclePort,
    )
    from nexa.contracts.ports.knowledge import (
        KnowledgeAdminPort,
        KnowledgeIndexPort,
        KnowledgeModelBudget,
        KnowledgeReadPort,
        SearchMode,
    )
    from nexa.contracts.ports.model_gateway import ModelGatewayPort, RunLedgerHook
    from nexa.contracts.ports.model_provider import ModelProviderPort
    from nexa.contracts.ports.queue import JobQueuePort
    from nexa.contracts.ports.runstore import (
        ApprovalStorePort,
        EventStreamPort,
        OperationLedgerPort,
        RunReaderPort,
        RunStorePort,
    )
    from nexa.contracts.ports.storage import ObjectStoragePort
    from nexa.contracts.run import (
        ApprovalDecisionCommand,
        ChatSessionRecord,
        CreateRunResult,
        EnqueueResult,
        EnqueueSpec,
        EventNotification,
        RunRecord,
        Scenario,
        ScenarioManifest,
        StaleRunCandidate,
        TransitionCommand,
        TransitionResult,
    )
    from nexa.contracts.security import AuthSessionRecord, PolicyRecord, PrincipalRecord
    from nexa.contracts.tool import (
        ApprovalView,
        OperationRecord,
        ReserveOperationRequest,
        ReserveOperationResult,
    )

    expected = {
        "control": {
            "ControlStorePort": {
                "get_tenant": ["self", "tenant_id"],
                "count_principals": ["self", "tenant_id"],
                "list_active_users": ["self", "tenant_id"],
                "get_principal": ["self", "tenant_id", "principal_id"],
                "get_principal_by_username_key": ["self", "tenant_id", "username_key"],
                "list_principals": ["self", "tenant_id", "limit", "offset"],
                "create_principal": ["self", "record"],
                "update_principal": [
                    "self",
                    "tenant_id",
                    "principal_id",
                    "status",
                    "roles",
                    "scopes",
                    "password_hash",
                    "updated_at",
                ],
                "create_auth_session": ["self", "session"],
                "get_auth_session_by_digest": ["self", "token_digest"],
                "touch_auth_session": ["self", "tenant_id", "token_digest", "last_seen_at"],
                "revoke_auth_session": ["self", "tenant_id", "token_digest", "revoked_at"],
                "revoke_principal_sessions": ["self", "tenant_id", "principal_id", "revoked_at"],
                "get_active_policy": ["self", "tenant_id"],
                "run_in_account_lock": ["self", "tenant_id", "fn"],
                "run_in_control_write": ["self", "tenant_id", "fn"],
                "append_audit": ["self", "ctx", "event"],
                "persist_audit": ["self", "ctx", "event"],
                "get_scene_release": ["self", "tenant_id", "scene_id", "scene_version"],
                "list_scene_releases": ["self", "tenant_id", "scene_id", "status"],
                "upsert_scene_release": ["self", "record"],
                "update_scene_release_status": [
                    "self",
                    "tenant_id",
                    "scene_id",
                    "scene_version",
                    "status",
                    "updated_at",
                ],
                "get_kb": ["self", "tenant_id", "kb_id"],
                "upsert_kb": ["self", "record"],
                "set_kb_active_index_version": [
                    "self",
                    "tenant_id",
                    "kb_id",
                    "active_index_version",
                    "updated_at",
                ],
                "get_kb_index_version": ["self", "tenant_id", "kb_id", "index_version"],
                "list_kb_index_versions": ["self", "tenant_id", "kb_id", "status"],
                "upsert_kb_index_version": ["self", "record"],
                "update_kb_index_version_status": [
                    "self",
                    "tenant_id",
                    "kb_id",
                    "index_version",
                    "status",
                    "updated_at",
                ],
            },
            "PolicyEnginePort": {"authorize": ["self", "ctx", "action", "resource", "attrs"]},
            "AuditLogPort": {
                "append": ["self", "ctx", "event"],
                "persist": ["self", "ctx", "event"],
            },
        },
        "runstore": {
            "RunReaderPort": {"get_run": ["self", "tenant_id", "run_id"]},
            "RunStorePort": {
                "get_session": ["self", "tenant_id", "session_id"],
                "replay_run": ["self", "tenant_id", "principal_id", "key", "request_digest"],
                "create_run_with_snapshot": [
                    "self",
                    "snapshot",
                    "session",
                    "create_session",
                    "idempotency_key",
                    "next_job",
                    "chat_compat",
                    "legacy_chat_history",
                ],
                "get_snapshot": ["self", "tenant_id", "run_id"],
                "acquire_lease": [
                    "self",
                    "tenant_id",
                    "run_id",
                    "owner_id",
                    "ttl_seconds",
                    "expected_state_version",
                ],
                "renew_lease": [
                    "self",
                    "tenant_id",
                    "run_id",
                    "owner_id",
                    "fencing_token",
                    "ttl_seconds",
                ],
                "commit_transition": ["self", "cmd"],
                "record_approval_decision": ["self", "cmd"],
                "list_unconsumed_signals": ["self", "tenant_id", "run_id", "limit"],
                "list_expired_running_runs": ["self"],
                "recover_stalled_queued_jobs": ["self", "stalled_seconds"],
                "count_active_snapshot_refs": [
                    "self",
                    "tenant_id",
                    "ref_kind",
                    "ref_key",
                    "ref_version",
                    "alias_ref_keys",
                ],
                "get_approval": ["self", "tenant_id", "approval_id"],
                "list_approvals": [
                    "self",
                    "tenant_id",
                    "run_id",
                    "principal_id",
                    "status",
                    "limit",
                    "offset",
                ],
                "list_visible_approvals": [
                    "self",
                    "tenant_id",
                    "run_id",
                    "principal_id",
                    "status",
                    "limit",
                    "offset",
                    "is_visible",
                ],
            },
            "ApprovalStorePort": {
                "record_approval_decision": ["self", "cmd"],
                "get_approval": ["self", "tenant_id", "approval_id"],
                "list_approvals": [
                    "self",
                    "tenant_id",
                    "run_id",
                    "principal_id",
                    "status",
                    "limit",
                    "offset",
                ],
                "list_visible_approvals": [
                    "self",
                    "tenant_id",
                    "run_id",
                    "principal_id",
                    "status",
                    "limit",
                    "offset",
                    "is_visible",
                ],
            },
            "OperationLedgerPort": {
                "get_operation": ["self", "tenant_id", "operation_id"],
                "reserve_once": ["self", "req"],
                "assert_active_lease": [
                    "self",
                    "tenant_id",
                    "run_id",
                    "lease_owner",
                    "fencing_token",
                ],
                "update_status": [
                    "self",
                    "tenant_id",
                    "operation_id",
                    "lease_owner",
                    "fencing_token",
                    "expected_statuses",
                    "next_status",
                    "provider_ref",
                    "result_payload",
                ],
            },
            "EventStreamPort": {
                "list_events_after": [
                    "self",
                    "tenant_id",
                    "run_id",
                    "after_seq",
                    "visibility",
                    "limit",
                    "through_seq",
                ],
                "listen_run_events": ["self", "tenant_id", "run_id"],
                "publish_event": ["self", "notification"],
                "list_unpublished_events": ["self", "limit"],
                "record_publish_failure": ["self", "notification", "max_attempts"],
            },
        },
        "knowledge": {
            "KnowledgeModelBudget": {
                "model_call": ["self"],
                "record_usage": ["self", "usage"],
            },
            "KnowledgeIndexPort": {
                "search": [
                    "self",
                    "ctx",
                    "kb_ids",
                    "query",
                    "index_versions",
                    "top_k",
                    "mode",
                    "category",
                    "doc_ids",
                    "run_id",
                    "model_budget",
                ],
                "recheck_evidence": ["self", "ctx", "kb_ids", "hits", "index_versions"],
                "confirm_delivery": [
                    "self",
                    "ctx",
                    "kb_ids",
                    "hits",
                    "index_versions",
                    "run_id",
                    "cited_chunk_ids",
                ],
                "list_documents": [
                    "self",
                    "ctx",
                    "kb_ids",
                    "index_versions",
                    "category",
                    "doc_ids",
                    "title_keywords",
                    "run_id",
                ],
                "resolve_titles": [
                    "self",
                    "ctx",
                    "kb_ids",
                    "titles",
                    "index_versions",
                    "category",
                    "run_id",
                ],
            },
            "KnowledgeReadPort": {
                "retrieve": ["self", "query", "top_k", "mode", "embedding", "category", "doc_ids"],
                "documents": ["self", "category", "doc_ids"],
                "lock_documents": ["self", "doc_ids"],
                "lock_chunks": ["self", "chunk_ids"],
            },
            "KnowledgeAdminPort": {
                "list_kbs": ["self", "ctx"],
                "get_active_index_version": ["self", "ctx", "kb_id"],
            },
        },
        "connector_read": {"BizReadPort": {"query": ["self", "ctx", "resource", "params"]}},
        "connector_write": {
            "BizWritePort": {
                "send": ["self", "ctx", "operation_id", "target_resource", "payload"],
                "lookup": ["self", "ctx", "operation_id"],
            }
        },
        "model_provider": {
            "ModelProviderPort": {
                "acomplete": ["self", "request", "deployment"],
                "astream": ["self", "request", "deployment"],
                "aembed": ["self", "request", "deployment"],
                "arerank": ["self", "request", "deployment"],
            }
        },
        "queue": {"JobQueuePort": {"enqueue": ["self", "spec"]}},
        "storage": {
            "ObjectStoragePort": {
                "put_object": ["self", "key", "data"],
                "get_object": ["self", "key"],
                "delete_object": ["self", "key"],
            }
        },
        "model_gateway": {
            "RunLedgerHook": {
                "record": [
                    "self",
                    "run_id",
                    "call_id",
                    "attempt",
                    "provider",
                    "model",
                    "usage",
                    "outcome",
                ]
            },
            "ModelGatewayPort": {
                "acomplete": ["self", "request"],
                "astream": ["self", "request"],
                "aembed": ["self", "request"],
                "arerank": ["self", "request"],
            },
        },
        "extensions": {"CredentialResolverPort": {}, "DataLifecyclePort": {}, "BudgetPort": {}},
    }
    (result_type,) = ControlStorePort.run_in_account_lock.__type_params__
    (control_write_result,) = ControlStorePort.run_in_control_write.__type_params__
    protocol_annotations = {
        ControlStorePort: {
            "get_tenant": {"tenant_id": str, "return": Mapping[str, Any] | None},
            "count_principals": {"tenant_id": str, "return": int},
            "list_active_users": {"tenant_id": str, "return": tuple[PrincipalRecord, ...]},
            "get_principal": {
                "tenant_id": str,
                "principal_id": str,
                "return": PrincipalRecord | None,
            },
            "get_principal_by_username_key": {
                "tenant_id": str,
                "username_key": str,
                "return": PrincipalRecord | None,
            },
            "list_principals": {
                "tenant_id": str,
                "limit": int,
                "offset": int,
                "return": tuple[tuple[PrincipalRecord, ...], int],
            },
            "create_principal": {"record": PrincipalRecord, "return": PrincipalRecord},
            "update_principal": {
                "tenant_id": str,
                "principal_id": str,
                "status": str | None,
                "roles": frozenset[str] | None,
                "scopes": frozenset[str] | None,
                "password_hash": str | None,
                "updated_at": datetime,
                "return": PrincipalRecord | None,
            },
            "create_auth_session": {"session": AuthSessionRecord, "return": type(None)},
            "get_auth_session_by_digest": {
                "token_digest": str,
                "return": AuthSessionRecord | None,
            },
            "touch_auth_session": {
                "tenant_id": str,
                "token_digest": str,
                "last_seen_at": datetime,
                "return": type(None),
            },
            "revoke_auth_session": {
                "tenant_id": str,
                "token_digest": str,
                "revoked_at": datetime,
                "return": type(None),
            },
            "revoke_principal_sessions": {
                "tenant_id": str,
                "principal_id": str,
                "revoked_at": datetime,
                "return": type(None),
            },
            "get_active_policy": {"tenant_id": str, "return": PolicyRecord | None},
            "run_in_account_lock": {
                "tenant_id": str,
                "fn": Callable[[ControlStorePort], Awaitable[result_type]],
                "return": result_type,
            },
            "run_in_control_write": {
                "tenant_id": str,
                "fn": Callable[[ControlStorePort], Awaitable[control_write_result]],
                "return": control_write_result,
            },
            "append_audit": {
                "ctx": SecurityContext | None,
                "event": Mapping[str, Any],
                "return": type(None),
            },
            "persist_audit": {
                "ctx": SecurityContext | None,
                "event": Mapping[str, Any],
                "return": type(None),
            },
            "get_scene_release": {
                "tenant_id": str,
                "scene_id": str,
                "scene_version": str,
                "return": SceneReleaseRecord | None,
            },
            "list_scene_releases": {
                "tenant_id": str,
                "scene_id": str | None,
                "status": SceneReleaseStatus | None,
                "return": tuple[SceneReleaseRecord, ...],
            },
            "upsert_scene_release": {
                "record": SceneReleaseRecord,
                "return": SceneReleaseRecord,
            },
            "update_scene_release_status": {
                "tenant_id": str,
                "scene_id": str,
                "scene_version": str,
                "status": SceneReleaseStatus,
                "updated_at": datetime,
                "return": SceneReleaseRecord | None,
            },
            "get_kb": {"tenant_id": str, "kb_id": str, "return": KBRecord | None},
            "upsert_kb": {"record": KBRecord, "return": KBRecord},
            "set_kb_active_index_version": {
                "tenant_id": str,
                "kb_id": str,
                "active_index_version": str | None,
                "updated_at": datetime,
                "return": KBRecord | None,
            },
            "get_kb_index_version": {
                "tenant_id": str,
                "kb_id": str,
                "index_version": str,
                "return": KBIndexVersionRecord | None,
            },
            "list_kb_index_versions": {
                "tenant_id": str,
                "kb_id": str,
                "status": KBIndexStatus | None,
                "return": tuple[KBIndexVersionRecord, ...],
            },
            "upsert_kb_index_version": {
                "record": KBIndexVersionRecord,
                "return": KBIndexVersionRecord,
            },
            "update_kb_index_version_status": {
                "tenant_id": str,
                "kb_id": str,
                "index_version": str,
                "status": KBIndexStatus,
                "updated_at": datetime,
                "return": KBIndexVersionRecord | None,
            },
        },
        PolicyEnginePort: {
            "authorize": {
                "ctx": SecurityContext,
                "action": str,
                "resource": str,
                "attrs": Mapping[str, Any] | None,
                "return": bool,
            },
        },
        AuditLogPort: {
            "append": {
                "ctx": SecurityContext | None,
                "event": Mapping[str, Any],
                "return": type(None),
            },
            "persist": {
                "ctx": SecurityContext | None,
                "event": Mapping[str, Any],
                "return": type(None),
            },
        },
        RunReaderPort: {"get_run": {"tenant_id": str, "run_id": str, "return": RunRecord | None}},
        RunStorePort: {
            "get_session": {
                "tenant_id": str,
                "session_id": str,
                "return": ChatSessionRecord | None,
            },
            "replay_run": {
                "tenant_id": str,
                "principal_id": str,
                "key": str,
                "request_digest": str,
                "return": CreateRunResult | None,
            },
            "create_run_with_snapshot": {
                "snapshot": RunSnapshot,
                "session": ChatSessionRecord,
                "create_session": bool,
                "idempotency_key": str | None,
                "next_job": EnqueueSpec,
                "chat_compat": bool,
                "legacy_chat_history": Callable[[], Awaitable[list[dict[str, Any]] | None]] | None,
                "return": CreateRunResult,
            },
            "acquire_lease": {
                "tenant_id": str,
                "run_id": str,
                "owner_id": str,
                "ttl_seconds": float,
                "expected_state_version": int | None,
                "return": RunRecord,
            },
            "renew_lease": {
                "tenant_id": str,
                "run_id": str,
                "owner_id": str,
                "fencing_token": int,
                "ttl_seconds": float,
                "return": bool,
            },
            "commit_transition": {"cmd": TransitionCommand, "return": TransitionResult},
            "record_approval_decision": {
                "cmd": ApprovalDecisionCommand,
                "return": TransitionResult,
            },
            "get_snapshot": {"tenant_id": str, "run_id": str, "return": RunSnapshot | None},
            "list_unconsumed_signals": {
                "tenant_id": str,
                "run_id": str,
                "limit": int,
                "return": tuple[ResumeSignal, ...],
            },
            "list_expired_running_runs": {"return": tuple[StaleRunCandidate, ...]},
            "recover_stalled_queued_jobs": {"stalled_seconds": float, "return": int},
            "count_active_snapshot_refs": {
                "tenant_id": str,
                "ref_kind": str,
                "ref_key": str,
                "ref_version": str,
                "alias_ref_keys": Sequence[str],
                "return": int,
            },
            "get_approval": {
                "tenant_id": str,
                "approval_id": str,
                "return": ApprovalView | None,
            },
            "list_approvals": {
                "tenant_id": str,
                "run_id": str | None,
                "principal_id": str | None,
                "status": str | None,
                "limit": int,
                "offset": int,
                "return": tuple[tuple[ApprovalView, ...], int],
            },
            "list_visible_approvals": {
                "tenant_id": str,
                "run_id": str | None,
                "principal_id": str | None,
                "status": str | None,
                "limit": int,
                "offset": int,
                "is_visible": Callable[[str, str, str], bool] | None,
                "return": tuple[tuple[ApprovalView, ...], int],
            },
        },
        ApprovalStorePort: {
            "record_approval_decision": {
                "cmd": ApprovalDecisionCommand,
                "return": TransitionResult,
            },
            "get_approval": {
                "tenant_id": str,
                "approval_id": str,
                "return": ApprovalView | None,
            },
            "list_approvals": {
                "tenant_id": str,
                "run_id": str | None,
                "principal_id": str | None,
                "status": str | None,
                "limit": int,
                "offset": int,
                "return": tuple[tuple[ApprovalView, ...], int],
            },
            "list_visible_approvals": {
                "tenant_id": str,
                "run_id": str | None,
                "principal_id": str | None,
                "status": str | None,
                "limit": int,
                "offset": int,
                "is_visible": Callable[[str, str, str], bool] | None,
                "return": tuple[tuple[ApprovalView, ...], int],
            },
        },
        OperationLedgerPort: {
            "get_operation": {
                "tenant_id": str,
                "operation_id": str,
                "return": OperationRecord | None,
            },
            "reserve_once": {
                "req": ReserveOperationRequest,
                "return": ReserveOperationResult,
            },
            "assert_active_lease": {
                "tenant_id": str,
                "run_id": str,
                "lease_owner": str,
                "fencing_token": int,
                "return": type(None),
            },
            "update_status": {
                "tenant_id": str,
                "operation_id": str,
                "lease_owner": str,
                "fencing_token": int,
                "expected_statuses": tuple[str, ...],
                "next_status": Literal[
                    "in_flight", "succeeded", "failed", "unknown", "manual_review"
                ],
                "provider_ref": str | None,
                "result_payload": Mapping[str, Any] | None,
                "return": OperationRecord,
            },
        },
        EventStreamPort: {
            "list_events_after": {
                "tenant_id": str,
                "run_id": str,
                "after_seq": int,
                "visibility": str,
                "limit": int,
                "through_seq": int | None,
                "return": tuple[RunEvent, ...],
            },
            "listen_run_events": {
                "tenant_id": str,
                "run_id": str,
                "return": AbstractAsyncContextManager[AsyncGenerator[EventNotification, None]],
            },
            "publish_event": {"notification": EventNotification, "return": bool},
            "list_unpublished_events": {"limit": int, "return": tuple[RunEvent, ...]},
            "record_publish_failure": {
                "notification": EventNotification,
                "max_attempts": int,
                "return": bool,
            },
        },
        KnowledgeModelBudget: {
            "model_call": {"return": type(None)},
            "record_usage": {"usage": Usage, "return": type(None)},
        },
        KnowledgeIndexPort: {
            "search": {
                "ctx": SecurityContext,
                "kb_ids": tuple[str, ...],
                "query": str,
                "index_versions": Mapping[str, str] | None,
                "top_k": int,
                "mode": SearchMode,
                "category": str,
                "doc_ids": Sequence[str] | None,
                "run_id": str | None,
                "model_budget": KnowledgeModelBudget | None,
                "return": Sequence[Mapping[str, Any]],
            },
            "recheck_evidence": {
                "ctx": SecurityContext,
                "kb_ids": tuple[str, ...],
                "hits": Sequence[Mapping[str, Any]],
                "index_versions": Mapping[str, str] | None,
                "return": Sequence[Mapping[str, Any]],
            },
            "confirm_delivery": {
                "ctx": SecurityContext,
                "kb_ids": tuple[str, ...],
                "hits": Sequence[Mapping[str, Any]],
                "index_versions": Mapping[str, str],
                "run_id": str,
                "cited_chunk_ids": Sequence[str],
                "return": Sequence[Mapping[str, Any]],
            },
            "list_documents": {
                "ctx": SecurityContext,
                "kb_ids": tuple[str, ...],
                "index_versions": Mapping[str, str] | None,
                "category": str,
                "doc_ids": Sequence[str] | None,
                "title_keywords": Sequence[str],
                "run_id": str | None,
                "return": Sequence[Mapping[str, Any]],
            },
            "resolve_titles": {
                "ctx": SecurityContext,
                "kb_ids": tuple[str, ...],
                "titles": Sequence[str],
                "index_versions": Mapping[str, str] | None,
                "category": str,
                "run_id": str | None,
                "return": Sequence[str],
            },
        },
        KnowledgeReadPort: {
            "retrieve": {
                "query": str,
                "top_k": int,
                "mode": SearchMode,
                "embedding": Sequence[float] | None,
                "category": str,
                "doc_ids": Sequence[str] | None,
                "return": list[dict[str, Any]],
            },
            "documents": {
                "category": str,
                "doc_ids": Sequence[str] | None,
                "return": list[dict[str, Any]],
            },
            "lock_documents": {"doc_ids": Sequence[str], "return": list[dict[str, Any]]},
            "lock_chunks": {"chunk_ids": Sequence[str], "return": list[dict[str, Any]]},
        },
        KnowledgeAdminPort: {
            "list_kbs": {"ctx": SecurityContext, "return": Sequence[Mapping[str, Any]]},
            "get_active_index_version": {"ctx": SecurityContext, "kb_id": str, "return": str},
        },
        BizReadPort: {
            "query": {
                "ctx": SecurityContext,
                "resource": str,
                "params": Mapping[str, Any],
                "return": Mapping[str, Any],
            },
        },
        BizWritePort: {
            "send": {
                "ctx": SecurityContext,
                "operation_id": str,
                "target_resource": str,
                "payload": Mapping[str, Any],
                "return": Mapping[str, Any],
            },
            "lookup": {
                "ctx": SecurityContext,
                "operation_id": str,
                "return": WriteLookupResult,
            },
        },
        ModelProviderPort: {
            "acomplete": {"request": ChatRequest, "deployment": str | None, "return": ChatResponse},
            "astream": {
                "request": ChatRequest,
                "deployment": str | None,
                "return": AsyncIterator[ChatStreamChunk],
            },
            "aembed": {"request": EmbedRequest, "deployment": str | None, "return": EmbedResponse},
            "arerank": {
                "request": RerankRequest,
                "deployment": str | None,
                "return": RerankResponse,
            },
        },
        JobQueuePort: {"enqueue": {"spec": EnqueueSpec, "return": EnqueueResult}},
        ObjectStoragePort: {
            "put_object": {"key": str, "data": bytes, "return": type(None)},
            "get_object": {"key": str, "return": bytes},
            "delete_object": {"key": str, "return": type(None)},
        },
        RunLedgerHook: {
            "record": {
                "run_id": str,
                "call_id": str,
                "attempt": int,
                "provider": str,
                "model": str,
                "usage": Usage,
                "outcome": LedgerOutcome,
                "return": type(None),
            },
        },
        ModelGatewayPort: {
            "acomplete": {"request": ChatRequest, "return": ChatResponse},
            "astream": {"request": ChatRequest, "return": AsyncIterator[ChatStreamEvent]},
            "aembed": {"request": EmbedRequest, "return": EmbedResponse},
            "arerank": {"request": RerankRequest, "return": RerankResponse},
        },
        CredentialResolverPort: {},
        DataLifecyclePort: {},
        BudgetPort: {},
    }
    keyword_only_parameters = {
        ("KnowledgeIndexPort", "search"): {"mode", "category", "doc_ids", "run_id", "model_budget"},
        ("KnowledgeIndexPort", "recheck_evidence"): {"index_versions"},
        ("KnowledgeIndexPort", "confirm_delivery"): {
            "index_versions",
            "run_id",
            "cited_chunk_ids",
        },
        ("KnowledgeIndexPort", "list_documents"): {
            "index_versions",
            "category",
            "doc_ids",
            "title_keywords",
            "run_id",
        },
        ("KnowledgeIndexPort", "resolve_titles"): {"index_versions", "category", "run_id"},
        ("KnowledgeReadPort", "retrieve"): {"mode", "embedding", "category", "doc_ids"},
        ("KnowledgeReadPort", "documents"): {"category", "doc_ids"},
        ("ModelProviderPort", "arerank"): {"deployment"},
        ("ModelProviderPort", "aembed"): {"deployment"},
        ("ModelProviderPort", "astream"): {"deployment"},
        ("ModelProviderPort", "acomplete"): {"deployment"},
        ("ControlStorePort", "list_principals"): {"limit", "offset"},
        ("ControlStorePort", "update_principal"): {
            "status",
            "roles",
            "scopes",
            "password_hash",
            "updated_at",
        },
        ("ControlStorePort", "list_scene_releases"): {"status"},
        ("ControlStorePort", "update_scene_release_status"): {"updated_at"},
        ("ControlStorePort", "set_kb_active_index_version"): {"updated_at"},
        ("ControlStorePort", "list_kb_index_versions"): {"status"},
        ("ControlStorePort", "update_kb_index_version_status"): {"updated_at"},
        ("RunStorePort", "count_active_snapshot_refs"): {"alias_ref_keys"},
        ("RunStorePort", "list_approvals"): {
            "run_id",
            "principal_id",
            "status",
            "limit",
            "offset",
        },
        ("RunStorePort", "list_visible_approvals"): {
            "run_id",
            "principal_id",
            "status",
            "limit",
            "offset",
            "is_visible",
        },
        ("ApprovalStorePort", "list_approvals"): {
            "run_id",
            "principal_id",
            "status",
            "limit",
            "offset",
        },
        ("ApprovalStorePort", "list_visible_approvals"): {
            "run_id",
            "principal_id",
            "status",
            "limit",
            "offset",
            "is_visible",
        },
        ("OperationLedgerPort", "assert_active_lease"): {
            "tenant_id",
            "run_id",
            "lease_owner",
            "fencing_token",
        },
        ("OperationLedgerPort", "update_status"): {
            "tenant_id",
            "operation_id",
            "lease_owner",
            "fencing_token",
            "expected_statuses",
            "next_status",
            "provider_ref",
            "result_payload",
        },
        ("RunStorePort", "create_run_with_snapshot"): {
            "snapshot",
            "session",
            "create_session",
            "idempotency_key",
            "next_job",
            "chat_compat",
            "legacy_chat_history",
        },
        ("RunStorePort", "list_unconsumed_signals"): {"limit"},
        ("EventStreamPort", "list_events_after"): {"visibility", "limit", "through_seq"},
        ("EventStreamPort", "record_publish_failure"): {"max_attempts"},
    }
    parameter_defaults = {
        ("ModelProviderPort", "arerank"): {"deployment": None},
        ("ModelProviderPort", "aembed"): {"deployment": None},
        ("ModelProviderPort", "astream"): {"deployment": None},
        ("ModelProviderPort", "acomplete"): {"deployment": None},
        ("ControlStorePort", "update_principal"): {
            "status": None,
            "roles": None,
            "scopes": None,
            "password_hash": None,
        },
        ("ControlStorePort", "list_scene_releases"): {"scene_id": None, "status": None},
        ("ControlStorePort", "list_kb_index_versions"): {"status": None},
        ("RunStorePort", "count_active_snapshot_refs"): {"alias_ref_keys": ()},
        ("PolicyEnginePort", "authorize"): {"attrs": None},
        ("KnowledgeIndexPort", "search"): {
            "index_versions": None,
            "top_k": 10,
            "mode": "hybrid",
            "category": "",
            "doc_ids": None,
            "run_id": None,
            "model_budget": None,
        },
        ("KnowledgeIndexPort", "recheck_evidence"): {"index_versions": None},
        ("KnowledgeIndexPort", "list_documents"): {
            "index_versions": None,
            "category": "",
            "doc_ids": None,
            "title_keywords": (),
            "run_id": None,
        },
        ("KnowledgeIndexPort", "resolve_titles"): {
            "index_versions": None,
            "category": "",
            "run_id": None,
        },
        ("RunStorePort", "create_run_with_snapshot"): {
            "chat_compat": False,
            "legacy_chat_history": None,
        },
        ("RunStorePort", "acquire_lease"): {"expected_state_version": None},
        ("RunStorePort", "list_unconsumed_signals"): {"limit": 100},
        ("RunStorePort", "list_approvals"): {
            "run_id": None,
            "principal_id": None,
            "status": None,
            "limit": 50,
            "offset": 0,
        },
        ("RunStorePort", "list_visible_approvals"): {
            "run_id": None,
            "principal_id": None,
            "status": None,
            "limit": 50,
            "offset": 0,
            "is_visible": None,
        },
        ("ApprovalStorePort", "list_approvals"): {
            "run_id": None,
            "principal_id": None,
            "status": None,
            "limit": 50,
            "offset": 0,
        },
        ("ApprovalStorePort", "list_visible_approvals"): {
            "run_id": None,
            "principal_id": None,
            "status": None,
            "limit": 50,
            "offset": 0,
            "is_visible": None,
        },
        ("OperationLedgerPort", "update_status"): {
            "provider_ref": None,
            "result_payload": None,
        },
        ("EventStreamPort", "list_events_after"): {
            "visibility": "client",
            "limit": 100,
            "through_seq": None,
        },
        ("EventStreamPort", "list_unpublished_events"): {"limit": 100},
        ("EventStreamPort", "record_publish_failure"): {"max_attempts": 5},
    }

    for module_name, protocols in expected.items():
        module = importlib.import_module(f"nexa.contracts.ports.{module_name}")
        assert {
            name
            for name, value in vars(module).items()
            if inspect.isclass(value)
            and value.__module__ == module.__name__
            and getattr(value, "_is_protocol", False)
        } == set(protocols)
        for class_name, methods in protocols.items():
            protocol = getattr(module, class_name)
            assert getattr(protocol, "_is_protocol", False)
            assert {
                name
                for name, value in protocol.__dict__.items()
                if not name.startswith("_") and callable(value)
            } == set(methods)
            for method_name, parameters in methods.items():
                method = getattr(protocol, method_name)
                signature = inspect.signature(method)
                assert list(signature.parameters) == parameters
                expected_keyword_only = keyword_only_parameters.get(
                    (class_name, method_name), set()
                )
                expected_defaults = parameter_defaults.get((class_name, method_name), {})
                for parameter_name, parameter in signature.parameters.items():
                    expected_kind = (
                        inspect.Parameter.KEYWORD_ONLY
                        if parameter_name in expected_keyword_only
                        else inspect.Parameter.POSITIONAL_OR_KEYWORD
                    )
                    assert parameter.kind is expected_kind
                    expected_default = expected_defaults.get(
                        parameter_name, inspect.Parameter.empty
                    )
                    assert parameter.default == expected_default
                    assert type(parameter.default) is type(expected_default)
                assert get_type_hints(method) == protocol_annotations[protocol][method_name]
                assert inspect.iscoroutinefunction(method) is (
                    protocol is not KnowledgeModelBudget
                    and method_name not in {"listen_run_events", "astream"}
                )
    assert getattr(Scenario, "_is_protocol", False)
    assert get_type_hints(Scenario) == {
        "scene_id": str,
        "scene_version": str,
        "manifest": ScenarioManifest,
    }
    assert {
        name
        for name, value in Scenario.__dict__.items()
        if not name.startswith("_") and callable(value)
    } == {"advance"}
    advance_parameters = inspect.signature(Scenario.advance).parameters
    assert list(advance_parameters) == ["self", "ctx", "checkpoint_id", "signal"]
    for parameter in advance_parameters.values():
        assert parameter.kind is inspect.Parameter.POSITIONAL_OR_KEYWORD
        assert parameter.default is inspect.Parameter.empty
    assert get_type_hints(Scenario.advance) == {
        "ctx": ScenarioRunContext,
        "checkpoint_id": str | None,
        "signal": ResumeSignal | None,
        "return": ScenarioOutcome,
    }
    assert inspect.iscoroutinefunction(Scenario.advance)
    assert list(inspect.signature(BizWritePort.send).parameters) == [
        "self",
        "ctx",
        "operation_id",
        "target_resource",
        "payload",
    ]
    assert list(inspect.signature(BizWritePort.lookup).parameters) == [
        "self",
        "ctx",
        "operation_id",
    ]


def _unexpected_contract_imports(source: str, path: Path, src_root: Path) -> list[str]:
    package = ".".join(path.relative_to(src_root).parent.parts)
    unexpected = []
    for node in ast.walk(ast.parse(source, filename=str(path))):
        if isinstance(node, ast.Import):
            modules = [alias.name for alias in node.names]
        elif isinstance(node, ast.ImportFrom):
            base_module = None
            if node.level:
                relative_name = "." * node.level + (node.module or "")
                try:
                    base_module = resolve_name(relative_name, package)
                except ImportError:
                    modules = [f"<invalid-relative-import:{relative_name}>"] * len(node.names)
                    base_module = None
            else:
                base_module = node.module
            if base_module is not None:
                modules = [
                    base_module if alias.name == "*" else f"{base_module}.{alias.name}"
                    for alias in node.names
                ]
        else:
            continue

        for module in modules:
            root = module.split(".", 1)[0]
            if root in sys.stdlib_module_names:
                continue
            if module == "nexa.contracts" or module.startswith("nexa.contracts."):
                continue
            unexpected.append(module)
    return unexpected


def test_contract_import_check_rejects_other_nexa_layers():
    src_root = Path("backend/src")
    path = src_root / "nexa" / "contracts" / "ports" / "sample.py"

    assert _unexpected_contract_imports("from ...l3_scenarios import x", path, src_root) == [
        "nexa.l3_scenarios.x"
    ]
    assert _unexpected_contract_imports("from nexa.l3_scenarios import x", path, src_root) == [
        "nexa.l3_scenarios.x"
    ]
    assert _unexpected_contract_imports("from ....outside import x", path, src_root) == [
        "<invalid-relative-import:....outside>"
    ]

    assert _unexpected_contract_imports("from nexa import contracts", path, src_root) == []
    assert _unexpected_contract_imports(
        "from nexa import contracts, l3_scenarios", path, src_root
    ) == ["nexa.l3_scenarios"]
    assert _unexpected_contract_imports("from ... import contracts", path, src_root) == []


def test_contracts_only_import_stdlib_or_contracts_modules():
    src_root = Path(__file__).parents[2] / "src"
    root = src_root / "nexa" / "contracts"
    for path in root.rglob("*.py"):
        unexpected = _unexpected_contract_imports(path.read_text(), path, src_root)
        assert not unexpected, f"unexpected imports {unexpected} in {path}"


@pytest.mark.parametrize(
    ("value", "expected_fields"),
    [
        (ToolCallDelta(0), "index call_id name arguments_delta"),
        (ChatStreamChunk(), "text_delta tool_call_deltas usage provider model finish_reason"),
        (
            ChatStreamEvent("completed"),
            "kind text_delta tool_calls parsed usage provider model finish_reason",
        ),
        (EmbedRequest("embed", ()), "model texts run_id timeout"),
        (EmbedResponse((), "embed"), "vectors model provider usage"),
        (RerankRequest("rank", "q", ()), "model query documents top_n run_id timeout"),
        (RerankHit(0, 1.0), "index score"),
        (RerankResponse((), "rank"), "hits model provider usage"),
        (
            ModelDeploymentSpec("id", "logical", "provider", "physical"),
            "deployment_id logical_model provider provider_model capability "
            "supports_structured_output supports_tools",
        ),
        (CircuitBreakerConfig(), "failure_threshold recovery_timeout_seconds"),
        (
            ModelRouterConfig(()),
            "deployments num_retries timeout retry_backoff_seconds routing_strategy "
            "fallbacks circuit_breaker",
        ),
    ],
)
def test_model_dtos_are_frozen_and_slotted(value, expected_fields):
    assert [field.name for field in fields(value)] == expected_fields.split()
    assert not hasattr(value, "__dict__")
    with pytest.raises(FrozenInstanceError):
        setattr(value, expected_fields.split()[0], None)


@pytest.mark.parametrize(
    ("cls", "parent", "code"),
    [
        (errors.ModelGatewayError, DomainError, "model_gateway_error"),
        (errors.ModelNotRegisteredError, errors.ModelGatewayError, "model_not_registered"),
        (errors.ModelUnavailableError, errors.ModelGatewayError, "model_unavailable"),
        (errors.ModelTimeoutError, errors.ModelUnavailableError, "model_timeout"),
        (errors.ModelRequestError, errors.ModelGatewayError, "model_request_error"),
        (errors.ModelResponseError, errors.ModelGatewayError, "model_response_error"),
        (
            errors.StructuredOutputUnsupportedError,
            errors.ModelRequestError,
            "structured_output_unsupported",
        ),
        (errors.ToolCallingUnsupportedError, errors.ModelRequestError, "tool_calling_unsupported"),
        (
            errors.StructuredOutputValidationError,
            errors.ModelResponseError,
            "structured_output_validation_error",
        ),
        (
            errors.ToolArgumentsValidationError,
            errors.ModelResponseError,
            "tool_arguments_validation_error",
        ),
        (errors.CircuitBreakerOpenError, errors.ModelUnavailableError, "circuit_breaker_open"),
    ],
)
def test_model_error_codes(cls, parent, code):
    assert issubclass(cls, parent)
    assert cls("message").code == code


def test_pyproject_declares_pydantic_and_forbids_pydantic_ai_instructor():
    pyproject = Path(__file__).parents[2] / "pyproject.toml"
    config = tomllib.loads(pyproject.read_text())
    assert "pydantic>=2" in config["project"]["dependencies"]
    dependencies = config["project"]["dependencies"] + [
        dep
        for groups in (config["project"]["optional-dependencies"], config["dependency-groups"])
        for deps in groups.values()
        for dep in deps
    ]
    assert not any("pydantic-ai" in dep or "instructor" in dep for dep in dependencies)
