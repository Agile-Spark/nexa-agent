import ast
import importlib
import inspect
import sys
from dataclasses import FrozenInstanceError, fields, is_dataclass
from datetime import UTC, datetime
from pathlib import Path

import pytest

from nexa.contracts.errors import (
    ApprovalMismatch,
    DomainError,
    ReplayBlocked,
    StaleLease,
    VersionConflict,
)
from nexa.contracts.model import ChatRequest, ChatResponse, ToolCall, Usage
from nexa.contracts.ports.connector_write import WriteLookupResult, WriteLookupStatus
from nexa.contracts.run import (
    ApprovalDraft,
    EventCursor,
    ResumeSignal,
    RunEvent,
    RunSnapshot,
    ScenarioOutcome,
    ScenarioRunContext,
)
from nexa.contracts.security import DataScope, SecurityContext
from nexa.contracts.tool import ApprovalRecord, OperationRecord, ToolSpec, WritePlan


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
        RunEvent: RunEvent("tenant", "run", 1, 1, "started", {}),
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
        },
        ResumeSignal: {"signal_id", "kind", "interrupt_id", "payload"},
        ScenarioRunContext: {"mode", "security", "snapshot", "run_id", "session_id"},
        ScenarioOutcome: {
            "kind",
            "checkpoint_batch",
            "checkpoint_id",
            "candidate_events",
            "approval_draft",
            "result_payload",
            "error_code",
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
        },
        ChatResponse: {"content", "tool_calls", "parsed", "usage", "provider", "model"},
        WriteLookupResult: {"status", "provider_ref", "result_payload"},
    }
    samples = _sample_values()
    for cls, names in expected.items():
        assert is_dataclass(cls) and cls.__dataclass_params__.frozen
        assert {field.name for field in fields(cls)} == names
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
    for cls, code in (
        (StaleLease, "stale_lease"),
        (VersionConflict, "version_conflict"),
        (ApprovalMismatch, "approval_mismatch"),
        (ReplayBlocked, "replay_blocked"),
    ):
        error = cls("message")
        assert isinstance(error, DomainError) and error.code == code and error.message == "message"
    assert EventCursor.parse("run:3").format() == "run:3"
    with pytest.raises(ValueError):
        EventCursor.parse("bad")


def test_protocol_ports_and_scenario_signatures():
    from nexa.contracts.run import Scenario

    expected = {
        "control": {
            "ControlStorePort": {"get_tenant": ["self", "tenant_id"]},
            "PolicyEnginePort": {"authorize": ["self", "ctx", "action", "resource", "attrs"]},
            "AuditLogPort": {"append": ["self", "ctx", "event"]},
        },
        "runstore": {
            "RunStorePort": {
                "acquire_lease": ["self", "tenant_id", "run_id", "owner_id", "ttl_seconds"],
                "renew_lease": [
                    "self",
                    "tenant_id",
                    "run_id",
                    "owner_id",
                    "fencing_token",
                    "ttl_seconds",
                ],
                "commit_transition": [
                    "self",
                    "tenant_id",
                    "run_id",
                    "fencing_token",
                    "events",
                    "snapshot",
                ],
                "get_snapshot": ["self", "tenant_id", "run_id"],
            },
            "ApprovalStorePort": {
                "get_approval": ["self", "tenant_id", "approval_id"],
                "consume_approval": ["self", "tenant_id", "approval_id"],
            },
            "OperationLedgerPort": {
                "get_operation": ["self", "tenant_id", "operation_id"],
                "reserve_once": ["self", "record"],
                "update_status": ["self", "record"],
            },
            "EventStreamPort": {"list_events_after": ["self", "tenant_id", "cursor"]},
        },
        "knowledge": {
            "KnowledgeIndexPort": {
                "search": ["self", "ctx", "kb_ids", "query", "index_versions", "top_k"]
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
                "acomplete": ["self", "args", "kwargs"],
                "astream": ["self", "args", "kwargs"],
                "aembed": ["self", "args", "kwargs"],
                "arerank": ["self", "args", "kwargs"],
            }
        },
        "queue": {
            "JobQueuePort": {"enqueue": ["self", "queue", "task_name", "payload", "connection"]}
        },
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
            "ModelGatewayPort": {"acomplete": ["self", "request"], "astream": ["self", "request"]},
        },
        "extensions": {"CredentialResolverPort": {}, "DataLifecyclePort": {}, "BudgetPort": {}},
    }
    for module_name, protocols in expected.items():
        module = importlib.import_module(f"nexa.contracts.ports.{module_name}")
        for class_name, methods in protocols.items():
            protocol = getattr(module, class_name)
            assert getattr(protocol, "_is_protocol", False)
            for method_name, parameters in methods.items():
                assert (
                    list(inspect.signature(getattr(protocol, method_name)).parameters) == parameters
                )
    assert getattr(Scenario, "_is_protocol", False)
    assert Scenario.__annotations__ == {"scene_id": "str", "scene_version": "str"}
    assert list(inspect.signature(Scenario.advance).parameters) == [
        "self",
        "ctx",
        "checkpoint_id",
        "signal",
    ]
    from nexa.contracts.ports.connector_write import BizWritePort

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


def test_contracts_only_import_stdlib_or_contracts_modules():
    root = Path(__file__).parents[2] / "src" / "nexa" / "contracts"
    stdlib = sys.stdlib_module_names
    for path in root.rglob("*.py"):
        tree = ast.parse(path.read_text(), filename=str(path))
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                names = [alias.name.split(".")[0] for alias in node.names]
            elif isinstance(node, ast.ImportFrom):
                if node.level:
                    continue
                names = [node.module.split(".")[0]] if node.module else []
            else:
                continue
            for name in names:
                assert name in stdlib or name == "nexa", f"unexpected import {name} in {path}"
