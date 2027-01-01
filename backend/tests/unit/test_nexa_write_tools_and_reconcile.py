from dataclasses import replace
from datetime import UTC, datetime, timedelta
from unittest.mock import AsyncMock

import pytest

from nexa.contracts.errors import (
    ApprovalMismatch,
    AuthorizationError,
    ReplayBlocked,
    ResourceNotFoundError,
    ToolArgumentsValidationError,
    ToolExecutionForbiddenError,
)
from nexa.contracts.run import LeaseToken, canonical_digest
from nexa.contracts.security import PrincipalKind, SecurityContext
from nexa.contracts.tool import (
    OperationRecord,
    ReconcileDecision,
    ReserveDecision,
    ReserveOperationRequest,
    ReserveOperationResult,
    ToolWriteStatus,
    WritePlan,
)
from nexa.l4_capabilities.tools import (
    ToolExecutor,
    ToolRegistry,
    register_business_write_tools,
)
from nexa.l6_adapters.connectors import FaultInjectableTicketConnector
from nexa.x1_governance.audit.service import AuditService

ARGS = {"project_key": "ops", "title": "Printer", "priority": "high"}
TARGET = "ticket:ops"
PLAN = WritePlan("op-1", "biz_create_ticket:rev1", "biz_create_ticket", "1", TARGET, ARGS)
LEASE = LeaseToken("tenant", "run-1", "worker-1", 3, 1)


def _security():
    return SecurityContext(
        tenant_id="tenant",
        principal_id="principal",
        request_id="request",
        actor_id="actor",
        principal_kind=PrincipalKind.USER,
        roles=frozenset(),
        scopes=frozenset(),
        allowed_kb_ids=frozenset(),
        issued_at=datetime.now(UTC),
        expires_at=datetime.now(UTC) + timedelta(minutes=1),
    )


class MemoryLedger:
    def __init__(self) -> None:
        self.rows: dict[tuple[str, str], OperationRecord] = {}
        self.reserve_calls = 0
        self.update_calls = 0

    async def get_operation(self, tenant_id: str, operation_id: str) -> OperationRecord | None:
        return self.rows.get((tenant_id, operation_id))

    async def reserve_once(self, req: ReserveOperationRequest) -> ReserveOperationResult:
        self.reserve_calls += 1
        existing = self.rows.get((req.tenant_id, req.operation_id))
        if existing is not None:
            if existing.status == "succeeded":
                return ReserveOperationResult(ReserveDecision.REUSE, existing)
            if existing.status in {"intent", "in_flight", "unknown", "manual_review"}:
                return ReserveOperationResult(ReserveDecision.RECONCILE, existing)
        if req.require_approval and not req.approval_id:
            raise ApprovalMismatch(
                "approval payload mismatch",
                detail={"reason": "approval_not_found"},
            )
        record = OperationRecord(
            req.tenant_id,
            req.operation_id,
            req.run_id,
            req.logical_step,
            req.tool_name,
            req.tool_version,
            req.target_resource,
            req.canonical_args_hash,
            req.approval_id,
            req.fencing_token,
            "in_flight",
            datetime.now(UTC),
        )
        self.rows[(req.tenant_id, req.operation_id)] = record
        return ReserveOperationResult(ReserveDecision.NEW, record, req.approval_id)

    async def update_status(self, **kwargs) -> OperationRecord:
        self.update_calls += 1
        key = (kwargs["tenant_id"], kwargs["operation_id"])
        current = self.rows[key]
        if current.status not in kwargs["expected_statuses"]:
            raise AssertionError("unexpected status")
        updated = replace(
            current,
            status=kwargs["next_status"],
            fencing_token=kwargs["fencing_token"],
            provider_ref=kwargs.get("provider_ref") or current.provider_ref,
            result_payload=kwargs.get("result_payload") or current.result_payload,
            updated_at=datetime.now(UTC),
        )
        self.rows[key] = updated
        return updated


def _harness(*, allowed=True, skip_approval=False, ledger=None, connector=None, policy_mode=None):
    registry = ToolRegistry()
    connector = connector or FaultInjectableTicketConnector()
    register_business_write_tools(registry, connector)
    if policy_mode is not None:
        tool = registry.get("biz_create_ticket")
        registry._tools["biz_create_ticket"] = replace(
            tool, spec=replace(tool.spec, approval_policy=policy_mode)
        )
    ledger = ledger or MemoryLedger()
    policy, audit = AsyncMock(), AsyncMock()

    async def authorize(ctx, action, resource, attrs=None):
        if action.startswith("tool:skip_approval:"):
            return skip_approval
        return allowed

    policy.authorize.side_effect = authorize
    executor = ToolExecutor(registry, policy, AuditService(audit), operation_ledger=ledger)
    return executor, connector, ledger, policy, audit


async def _execute(executor, **kwargs):
    defaults = {
        "target_resource": TARGET,
        "write_plan": PLAN,
        "approval_id": "appr-1",
        "lease": LEASE,
    }
    defaults.update(kwargs)
    return await executor.execute(_security(), "biz_create_ticket", ARGS, **defaults)


async def test_write_tool_requires_assembled_channel():
    executor, connector, *_ = _harness()
    executor._operation_ledger = None
    with pytest.raises(ToolExecutionForbiddenError):
        await _execute(executor)
    assert connector.send_count == 0


@pytest.mark.parametrize(
    "arguments,target",
    [
        ({"project_key": "ops", "title": "Printer"}, TARGET),
        ({**ARGS, "extra": 1}, TARGET),
        (ARGS, "ticket:other"),
        (ARGS, "ops"),
    ],
)
async def test_schema_and_target_resource_are_rejected(arguments, target):
    executor, connector, _, _, audit = _harness()
    plan = replace(PLAN, target_resource=target, arguments=arguments)
    with pytest.raises(ToolArgumentsValidationError):
        await executor.execute(
            _security(),
            "biz_create_ticket",
            arguments,
            target_resource=target,
            write_plan=plan,
            approval_id="appr-1",
            lease=LEASE,
        )
    assert connector.send_count == 0
    row = audit.append.await_args.args[1]
    assert row["result"] == "denied"


async def test_x1_deny_blocks_write_and_audits():
    executor, connector, _, policy, audit = _harness(allowed=False)
    with pytest.raises(AuthorizationError):
        await _execute(executor)
    assert connector.send_count == 0
    assert policy.authorize.await_count == 1
    assert audit.append.await_args.args[1]["result"] == "denied"


async def test_successful_write_goes_through_command_and_ledger():
    executor, connector, ledger, *_ = _harness()
    result = await _execute(executor)
    assert result.status is ToolWriteStatus.EXECUTED
    assert result.result_payload["ticket_id"] == "TKT-op-1"
    assert connector.send_count == 1
    assert ledger.rows[("tenant", "op-1")].status == "succeeded"


@pytest.mark.parametrize(
    ("policy_mode", "skip_approval", "approval_id", "expect_require"),
    [
        ("never", False, None, False),
        ("always", True, "appr-1", True),
        ("policy_driven", False, "appr-1", True),
        ("policy_driven", True, None, False),
    ],
)
async def test_approval_policy_modes(policy_mode, skip_approval, approval_id, expect_require):
    executor, connector, ledger, *_ = _harness(skip_approval=skip_approval, policy_mode=policy_mode)
    if expect_require and approval_id is None:
        with pytest.raises(ApprovalMismatch):
            await _execute(executor, approval_id=None)
        assert connector.send_count == 0
        return
    result = await _execute(executor, approval_id=approval_id)
    assert result.status is ToolWriteStatus.EXECUTED
    reserved = ledger.rows[("tenant", "op-1")]
    assert reserved.approval_id == approval_id
    assert connector.send_count == 1


async def test_reuse_and_reconcile_skip_external_write():
    executor, connector, ledger, *_ = _harness()
    succeeded = OperationRecord(
        "tenant",
        "op-1",
        "run-1",
        PLAN.logical_step,
        "biz_create_ticket",
        "1",
        TARGET,
        canonical_digest(ARGS),
        "appr-1",
        3,
        "succeeded",
        datetime.now(UTC),
        "TKT-op-1",
        {"ticket_id": "TKT-op-1"},
    )
    ledger.rows[("tenant", "op-1")] = succeeded
    reused = await _execute(executor)
    assert reused.status is ToolWriteStatus.REUSED
    assert connector.send_count == 0

    ledger.rows[("tenant", "op-1")] = replace(succeeded, status="in_flight", result_payload=None)
    pending = await _execute(executor)
    assert pending.status is ToolWriteStatus.RECONCILE_REQUIRED
    assert pending.reason == "existing_in_flight"
    assert connector.send_count == 0

    ledger.rows[("tenant", "op-1")] = replace(succeeded, status="manual_review")
    review = await _execute(executor)
    assert review.status is ToolWriteStatus.MANUAL_REVIEW
    assert connector.send_count == 0


@pytest.mark.parametrize(
    "error", [TimeoutError("late"), ConnectionError("down"), RuntimeError("x")]
)
async def test_unknown_write_errors_mark_unknown_not_failed(error):
    connector = FaultInjectableTicketConnector()
    connector.configure_operation("op-1", "accepted_then_unknown", error=error)
    executor, connector, ledger, *_ = _harness(connector=connector)
    result = await _execute(executor)
    assert result.status is ToolWriteStatus.RECONCILE_REQUIRED
    assert result.reason == "write_outcome_unknown"
    assert ledger.rows[("tenant", "op-1")].status == "unknown"
    assert connector.send_count == 1


async def test_reconcile_four_states_and_terminal_short_circuit():
    executor, connector, ledger, *_ = _harness()
    await _execute(executor)
    ledger.rows[("tenant", "op-1")] = replace(
        ledger.rows[("tenant", "op-1")], status="unknown", result_payload=None
    )
    succeeded = await executor.reconcile(_security(), "biz_create_ticket", "op-1", lease=LEASE)
    assert succeeded.decision is ReconcileDecision.SUCCEEDED
    assert succeeded.result_payload["ticket_id"] == "TKT-op-1"
    assert connector.lookup_count == 1
    again = await executor.reconcile(_security(), "biz_create_ticket", "op-1", lease=LEASE)
    assert again.reason == "already_succeeded"
    assert connector.lookup_count == 1

    connector.configure_operation("op-2", "failed", lookup_override="failed")
    plan = replace(PLAN, operation_id="op-2")
    unknown = await _execute(executor, write_plan=plan)
    assert unknown.status is ToolWriteStatus.RECONCILE_REQUIRED
    ledger.rows[("tenant", "op-2")] = replace(
        ledger.rows[("tenant", "op-2")],
        status="unknown",
        result_payload=None,
        provider_ref=None,
    )
    failed = await executor.reconcile(_security(), "biz_create_ticket", "op-2", lease=LEASE)
    assert failed.decision is ReconcileDecision.FAILED
    assert failed.reason == "write_operation_failed"

    ledger.rows[("tenant", "op-3")] = replace(
        ledger.rows[("tenant", "op-1")],
        operation_id="op-3",
        status="in_flight",
        result_payload=None,
    )
    missing = await executor.reconcile(_security(), "biz_create_ticket", "op-3", lease=LEASE)
    assert missing.decision is ReconcileDecision.FAILED
    assert missing.reason == "write_not_accepted"
    assert connector.send_count == 2

    connector.configure_operation("op-4", "indeterminate")
    ledger.rows[("tenant", "op-4")] = replace(
        ledger.rows[("tenant", "op-1")],
        operation_id="op-4",
        status="unknown",
        result_payload=None,
    )
    connector.send_calls.append({"operation_id": "op-4"})
    indeterminate = await executor.reconcile(_security(), "biz_create_ticket", "op-4", lease=LEASE)
    assert indeterminate.decision is ReconcileDecision.MANUAL_REVIEW
    assert indeterminate.reason == "manual_review_required"


async def test_reconcile_without_lookup_goes_manual_review():
    executor, connector, ledger, *_ = _harness()
    tool = executor._registry.get("biz_create_ticket")
    executor._registry._tools["biz_create_ticket"] = replace(
        tool, spec=replace(tool.spec, supports_lookup=False)
    )
    ledger.rows[("tenant", "op-1")] = OperationRecord(
        "tenant",
        "op-1",
        "run-1",
        PLAN.logical_step,
        "biz_create_ticket",
        "1",
        TARGET,
        canonical_digest(ARGS),
        "appr-1",
        3,
        "unknown",
        datetime.now(UTC),
    )
    result = await executor.reconcile(_security(), "biz_create_ticket", "op-1", lease=LEASE)
    assert result.decision is ReconcileDecision.MANUAL_REVIEW
    assert result.reason == "lookup_unsupported"
    assert connector.lookup_count == 0
    assert ledger.rows[("tenant", "op-1")].status == "manual_review"


async def test_offline_replay_reuses_succeeded_and_blocks_otherwise():
    executor, connector, ledger, *_ = _harness()
    ledger.rows[("tenant", "op-1")] = OperationRecord(
        "tenant",
        "op-1",
        "run-1",
        PLAN.logical_step,
        "biz_create_ticket",
        "1",
        TARGET,
        canonical_digest(ARGS),
        "appr-1",
        3,
        "succeeded",
        datetime.now(UTC),
        "TKT-op-1",
        {
            "ticket_id": "TKT-op-1",
            "operation_id": "op-1",
            "project_key": "ops",
            "status": "created",
        },
    )
    reused = await _execute(executor, mode="offline_replay", lease=None, approval_id=None)
    assert reused.status is ToolWriteStatus.REUSED
    assert connector.send_count == 0
    assert ledger.reserve_calls == 0

    ledger.rows.clear()
    with pytest.raises(ReplayBlocked):
        await _execute(executor, mode="offline_replay")
    with pytest.raises(ReplayBlocked, match="lookup"):
        await executor.reconcile(
            _security(), "biz_create_ticket", "op-1", lease=LEASE, mode="offline_replay"
        )
    assert connector.send_count == 0
    assert connector.lookup_count == 0


async def test_reconcile_missing_operation():
    executor, *_ = _harness()
    with pytest.raises(ResourceNotFoundError):
        await executor.reconcile(_security(), "biz_create_ticket", "missing", lease=LEASE)
