from dataclasses import replace
from datetime import UTC, datetime, timedelta
from unittest.mock import AsyncMock, Mock

import pytest

from nexa.contracts.errors import (
    ApprovalMismatch,
    AuthorizationError,
    ControlStoreUnavailableError,
    ReplayBlocked,
    ResourceNotFoundError,
    StaleLease,
    ToolArgumentsValidationError,
    ToolExecutionForbiddenError,
    VersionConflict,
)
from nexa.contracts.ports.connector_write import WriteLookupStatus
from nexa.contracts.ports.control import ControlStorePort
from nexa.contracts.run import LeaseToken, canonical_digest
from nexa.contracts.security import PolicyRecord, PrincipalKind, SecurityContext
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
from nexa.x1_governance.policy.engine import PolicyEngine

ARGS = {"project_key": "ops", "title": "Printer", "priority": "high"}
TARGET = "ticket:ops"
PLAN = WritePlan("op-1", "biz_create_ticket:rev1", "biz_create_ticket", "1", TARGET, ARGS)
LEASE = LeaseToken("tenant", "run-1", "worker-1", 3, 1)


def _security(*, tenant_id="tenant", scopes=frozenset()):
    return SecurityContext(
        tenant_id=tenant_id,
        principal_id="principal",
        request_id="request",
        actor_id="actor",
        principal_kind=PrincipalKind.USER,
        roles=frozenset(),
        scopes=scopes,
        allowed_kb_ids=frozenset(),
        issued_at=datetime.now(UTC),
        expires_at=datetime.now(UTC) + timedelta(minutes=1),
    )


class MemoryLedger:
    def __init__(self) -> None:
        self.rows: dict[tuple[str, str], OperationRecord] = {}
        self.reserve_calls = 0
        self.update_calls = 0
        self.lease_owner = "worker-1"
        self.fencing_token = 3
        self.lease_valid = True

    async def assert_active_lease(
        self,
        *,
        tenant_id: str,
        run_id: str,
        lease_owner: str,
        fencing_token: int,
    ) -> None:
        del tenant_id, run_id
        if (
            not self.lease_valid
            or lease_owner != self.lease_owner
            or fencing_token != self.fencing_token
        ):
            raise StaleLease("stale lease or fencing token")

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

    ledger.rows[("tenant", "op-1")] = replace(succeeded, logical_step="biz_create_ticket:other")
    reused_from_ledger = await _execute(executor)
    assert reused_from_ledger.logical_step == "biz_create_ticket:other"
    loaded = await executor.committed_operation("tenant", "op-1")
    assert loaded is not None and loaded.logical_step == "biz_create_ticket:other"
    reconciled = await executor.reconcile(_security(), "biz_create_ticket", "op-1", lease=LEASE)
    assert reconciled.logical_step == "biz_create_ticket:other"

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
    connector.configure_operation("op-1", "accepted_then_unknown", tenant_id="tenant", error=error)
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
    assert succeeded.logical_step == PLAN.logical_step
    assert succeeded.tool_name == "biz_create_ticket"
    assert succeeded.tool_version == "1"
    assert succeeded.target_resource == TARGET
    assert connector.lookup_count == 1
    again = await executor.reconcile(_security(), "biz_create_ticket", "op-1", lease=LEASE)
    assert again.reason == "already_succeeded"
    assert connector.lookup_count == 1
    ledger.rows[("tenant", "op-1")] = replace(ledger.rows[("tenant", "op-1")], status="failed")
    failed_short = await executor.reconcile(_security(), "biz_create_ticket", "op-1", lease=LEASE)
    assert failed_short.reason == "already_failed"
    assert connector.lookup_count == 1
    ledger.rows[("tenant", "op-1")] = replace(
        ledger.rows[("tenant", "op-1")], status="manual_review"
    )
    review_short = await executor.reconcile(_security(), "biz_create_ticket", "op-1", lease=LEASE)
    assert review_short.reason == "already_manual_review"
    assert connector.lookup_count == 1

    connector.configure_operation("op-2", "failed", tenant_id="tenant", lookup_override="failed")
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

    connector.configure_operation("op-4", "indeterminate", tenant_id="tenant")
    ledger.rows[("tenant", "op-4")] = replace(
        ledger.rows[("tenant", "op-1")],
        operation_id="op-4",
        status="unknown",
        result_payload=None,
    )
    connector.send_calls.append({"operation_id": "op-4", "tenant_id": "tenant"})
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
    reused = await _execute(
        executor, mode="offline_replay", lease=None, approval_id=None, run_id="run-1"
    )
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


def _policy_engine(rules: dict) -> PolicyEngine:
    now = datetime.now(UTC)
    store = Mock(spec=ControlStorePort)
    store.get_active_policy.return_value = PolicyRecord("tenant", "v1", rules, True, now, now)
    return PolicyEngine(store)


async def test_policy_driven_default_allow_does_not_skip_approval():
    registry = ToolRegistry()
    connector = FaultInjectableTicketConnector()
    register_business_write_tools(registry, connector)
    tool = registry.get("biz_create_ticket")
    registry._tools["biz_create_ticket"] = replace(
        tool, spec=replace(tool.spec, approval_policy="policy_driven")
    )
    ledger = MemoryLedger()
    audit = AsyncMock()
    executor = ToolExecutor(
        registry,
        _policy_engine({"default_effect": "allow", "role_scopes": {}, "rules": []}),
        AuditService(audit),
        operation_ledger=ledger,
    )
    ctx = _security(scopes=frozenset({"biz:ticket:write"}))
    with pytest.raises(ApprovalMismatch):
        await executor.execute(
            ctx,
            "biz_create_ticket",
            ARGS,
            target_resource=TARGET,
            write_plan=PLAN,
            approval_id=None,
            lease=LEASE,
        )
    assert connector.send_count == 0
    assert ledger.rows == {}


async def test_policy_driven_explicit_skip_rule_allows_without_approval():
    registry = ToolRegistry()
    connector = FaultInjectableTicketConnector()
    register_business_write_tools(registry, connector)
    tool = registry.get("biz_create_ticket")
    registry._tools["biz_create_ticket"] = replace(
        tool, spec=replace(tool.spec, approval_policy="policy_driven")
    )
    ledger = MemoryLedger()
    audit = AsyncMock()
    executor = ToolExecutor(
        registry,
        _policy_engine(
            {
                "default_effect": "allow",
                "role_scopes": {},
                "rules": [
                    {
                        "id": "skip",
                        "effect": "allow",
                        "roles": ["*"],
                        "actions": ["tool:skip_approval:biz_create_ticket"],
                        "resources": ["*"],
                    },
                    {
                        "id": "deny-skip",
                        "effect": "deny",
                        "roles": ["*"],
                        "actions": ["tool:skip_approval:other_tool"],
                        "resources": ["*"],
                    },
                ],
            }
        ),
        AuditService(audit),
        operation_ledger=ledger,
    )
    ctx = _security(scopes=frozenset({"biz:ticket:write"}))
    result = await executor.execute(
        ctx,
        "biz_create_ticket",
        ARGS,
        target_resource=TARGET,
        write_plan=PLAN,
        approval_id=None,
        lease=LEASE,
    )
    assert result.status is ToolWriteStatus.EXECUTED
    assert connector.send_count == 1


async def test_policy_driven_explicit_deny_keeps_approval_required():
    registry = ToolRegistry()
    connector = FaultInjectableTicketConnector()
    register_business_write_tools(registry, connector)
    tool = registry.get("biz_create_ticket")
    registry._tools["biz_create_ticket"] = replace(
        tool, spec=replace(tool.spec, approval_policy="policy_driven")
    )
    executor = ToolExecutor(
        registry,
        _policy_engine(
            {
                "default_effect": "allow",
                "role_scopes": {},
                "rules": [
                    {
                        "id": "allow-skip",
                        "effect": "allow",
                        "roles": ["*"],
                        "actions": ["tool:skip_approval:biz_create_ticket"],
                        "resources": ["*"],
                    },
                    {
                        "id": "deny-skip",
                        "effect": "deny",
                        "roles": ["*"],
                        "actions": ["tool:skip_approval:biz_create_ticket"],
                        "resources": ["*"],
                    },
                ],
            }
        ),
        AuditService(AsyncMock()),
        operation_ledger=MemoryLedger(),
    )
    ctx = _security(scopes=frozenset({"biz:ticket:write"}))
    with pytest.raises(ApprovalMismatch):
        await executor.execute(
            ctx,
            "biz_create_ticket",
            ARGS,
            target_resource=TARGET,
            write_plan=PLAN,
            approval_id=None,
            lease=LEASE,
        )
    assert connector.send_count == 0


async def test_foreign_lease_tenant_cannot_execute_or_lookup():
    executor, connector, ledger, *_ = _harness()
    foreign = replace(LEASE, tenant_id="other")
    with pytest.raises(StaleLease):
        await _execute(executor, lease=foreign)
    assert connector.send_count == 0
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
        "in_flight",
        datetime.now(UTC),
    )
    with pytest.raises(StaleLease):
        await executor.reconcile(_security(), "biz_create_ticket", "op-1", lease=foreign)
    assert connector.lookup_count == 0


async def test_stale_fence_reconcile_does_not_lookup():
    executor, connector, ledger, *_ = _harness()
    ledger.fencing_token = 9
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
        "in_flight",
        datetime.now(UTC),
    )
    with pytest.raises(StaleLease):
        await executor.reconcile(_security(), "biz_create_ticket", "op-1", lease=LEASE)
    assert connector.lookup_count == 0
    assert ledger.rows[("tenant", "op-1")].status == "in_flight"


async def test_offline_replay_rejects_run_plan_and_target_mismatch():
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
        {"ticket_id": "TKT-op-1"},
    )
    other_run = replace(LEASE, run_id="run-other")
    with pytest.raises(ReplayBlocked):
        await _execute(executor, mode="offline_replay", lease=other_run, approval_id=None)
    with pytest.raises(ReplayBlocked):
        await _execute(
            executor, mode="offline_replay", lease=None, approval_id=None, run_id="run-other"
        )
    with pytest.raises(ReplayBlocked):
        await _execute(executor, mode="offline_replay", lease=None, approval_id=None)
    with pytest.raises(ReplayBlocked):
        await _execute(
            executor,
            mode="offline_replay",
            write_plan=replace(PLAN, tool_version="99"),
            lease=LEASE,
            approval_id=None,
        )
    with pytest.raises(ReplayBlocked):
        await _execute(
            executor,
            mode="offline_replay",
            target_resource="ticket:other",
            lease=LEASE,
            approval_id=None,
        )
    assert connector.send_count == 0
    assert connector.lookup_count == 0


async def test_reconcile_rejects_tool_version_mismatch_without_lookup():
    executor, connector, ledger, *_ = _harness()
    tool = executor._registry.get("biz_create_ticket")
    executor._registry._tools["biz_create_ticket"] = replace(
        tool, spec=replace(tool.spec, version="2")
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
        "in_flight",
        datetime.now(UTC),
    )
    with pytest.raises(VersionConflict):
        await executor.reconcile(_security(), "biz_create_ticket", "op-1", lease=LEASE)
    assert connector.lookup_count == 0
    assert ledger.rows[("tenant", "op-1")].status == "in_flight"


async def test_connector_isolates_tenants_and_fences_late_sends():
    connector = FaultInjectableTicketConnector()
    tenant_a = _security(tenant_id="tenant-a")
    tenant_b = _security(tenant_id="tenant-b")
    connector.configure_operation("op-shared", "succeed", tenant_id="tenant-a")
    connector.configure_operation("op-shared", "failed", tenant_id="tenant-b")
    accepted = await connector.send(tenant_a, "op-shared", TARGET, ARGS)
    assert accepted["project_key"] == "ops"
    lookup_a = await connector.lookup(tenant_a, "op-shared")
    assert lookup_a.status is WriteLookupStatus.SUCCEEDED
    lookup_b = await connector.lookup(tenant_b, "op-shared")
    assert lookup_b.status is WriteLookupStatus.DEFINITELY_NOT_ACCEPTED
    with pytest.raises(RuntimeError):
        await connector.send(
            tenant_b, "op-shared", "ticket:other", {**ARGS, "project_key": "other"}
        )
    lookup_b_after = await connector.lookup(tenant_b, "op-shared")
    assert lookup_b_after.status is WriteLookupStatus.DEFINITELY_NOT_ACCEPTED
    lookup_a_again = await connector.lookup(tenant_a, "op-shared")
    assert lookup_a_again.status is WriteLookupStatus.SUCCEEDED
    assert lookup_a_again.result_payload["project_key"] == "ops"


async def test_in_flight_lookup_is_indeterminate_until_send_finishes():
    import threading

    connector = FaultInjectableTicketConnector()
    entered = threading.Event()
    release = threading.Event()

    def pause() -> None:
        entered.set()
        release.wait(timeout=5)

    connector.configure_operation(
        "op-1",
        "succeed",
        tenant_id="tenant",
        lookup_override="definitely_not_accepted",
        on_before_accept=pause,
    )
    ctx = _security()

    async def do_send():
        return await connector.send(ctx, "op-1", TARGET, ARGS)

    import asyncio

    task = asyncio.create_task(do_send())
    await asyncio.to_thread(entered.wait, 5)
    lookup = await connector.lookup(ctx, "op-1")
    assert lookup.status is WriteLookupStatus.INDETERMINATE
    release.set()
    await task
    done = await connector.lookup(ctx, "op-1")
    assert done.status is WriteLookupStatus.DEFINITELY_NOT_ACCEPTED


async def test_accepted_lookup_reuses_result_while_send_still_finishing():
    import asyncio
    import threading

    connector = FaultInjectableTicketConnector()
    entered = threading.Event()
    release = threading.Event()

    def pause() -> None:
        entered.set()
        release.wait(timeout=5)

    connector.configure_operation(
        "op-1",
        "accepted_then_unknown",
        tenant_id="tenant",
        on_after_accept=pause,
    )
    ctx = _security()

    async def do_send():
        with pytest.raises(TimeoutError):
            await connector.send(ctx, "op-1", TARGET, ARGS)

    task = asyncio.create_task(do_send())
    await asyncio.to_thread(entered.wait, 5)
    lookup = await connector.lookup(ctx, "op-1")
    assert lookup.status is WriteLookupStatus.SUCCEEDED
    assert lookup.result_payload is not None
    assert lookup.result_payload["ticket_id"] == "TKT-op-1"
    release.set()
    await task


async def test_lookup_override_not_accepted_fences_late_send():
    connector = FaultInjectableTicketConnector()
    connector.configure_operation(
        "op-1",
        "succeed",
        tenant_id="tenant",
        lookup_override="definitely_not_accepted",
    )
    ctx = _security()
    lookup = await connector.lookup(ctx, "op-1")
    assert lookup.status is WriteLookupStatus.DEFINITELY_NOT_ACCEPTED
    with pytest.raises(RuntimeError, match="fenced"):
        await connector.send(ctx, "op-1", TARGET, ARGS)
    connector.configure_operation("op-1", "succeed", tenant_id="tenant")
    again = await connector.lookup(ctx, "op-1")
    assert again.status is WriteLookupStatus.DEFINITELY_NOT_ACCEPTED


async def test_rejected_fence_stays_not_accepted_after_indeterminate_send():
    connector = FaultInjectableTicketConnector(default_mode="indeterminate")
    ctx = _security()
    lookup = await connector.lookup(ctx, "op-1")
    assert lookup.status is WriteLookupStatus.DEFINITELY_NOT_ACCEPTED
    with pytest.raises(RuntimeError, match="fenced"):
        await connector.send(ctx, "op-1", TARGET, ARGS)
    again = await connector.lookup(ctx, "op-1")
    assert again.status is WriteLookupStatus.DEFINITELY_NOT_ACCEPTED
    connector.configure_operation(
        "op-1",
        "indeterminate",
        tenant_id="tenant",
        lookup_override="definitely_not_accepted",
    )
    override_lookup = await connector.lookup(ctx, "op-1")
    assert override_lookup.status is WriteLookupStatus.DEFINITELY_NOT_ACCEPTED
    connector.configure_operation("op-1", "indeterminate", tenant_id="tenant")
    restored = await connector.lookup(ctx, "op-1")
    assert restored.status is WriteLookupStatus.DEFINITELY_NOT_ACCEPTED


def test_configure_operation_requires_tenant_id():
    connector = FaultInjectableTicketConnector()
    with pytest.raises(TypeError):
        connector.configure_operation("op-1", "failed")  # type: ignore[call-arg]


async def test_non_authoritative_connector_missing_record_is_indeterminate():
    connector = FaultInjectableTicketConnector(missing_as_not_accepted=False)
    lookup = await connector.lookup(_security(), "op-missing")
    assert lookup.status is WriteLookupStatus.INDETERMINATE
    accepted = await connector.send(_security(), "op-missing", TARGET, ARGS)
    assert accepted["operation_id"] == "op-missing"
    found = await connector.lookup(_security(), "op-missing")
    assert found.status is WriteLookupStatus.SUCCEEDED


async def test_configure_operation_does_not_cross_tenants():
    connector = FaultInjectableTicketConnector()
    tenant_a = _security(tenant_id="tenant-a")
    tenant_b = _security(tenant_id="tenant-b")
    connector.configure_operation("legacy", "failed", tenant_id="tenant-a")
    with pytest.raises(RuntimeError):
        await connector.send(tenant_a, "legacy", TARGET, ARGS)
    accepted = await connector.send(tenant_b, "legacy", TARGET, ARGS)
    assert accepted["operation_id"] == "legacy"
    lookup_b = await connector.lookup(tenant_b, "legacy")
    assert lookup_b.status is WriteLookupStatus.SUCCEEDED
    lookup_a = await connector.lookup(tenant_a, "legacy")
    assert lookup_a.status is WriteLookupStatus.DEFINITELY_NOT_ACCEPTED


async def test_audit_failure_does_not_mask_domain_errors_or_results():
    executor, connector, ledger, _, audit = _harness()
    audit.append.side_effect = RuntimeError("audit down")
    with pytest.raises(ApprovalMismatch):
        await _execute(executor, approval_id=None)
    assert connector.send_count == 0

    connector.configure_operation("op-1", "accepted_then_unknown", tenant_id="tenant")
    result = await _execute(executor)
    assert result.status is ToolWriteStatus.RECONCILE_REQUIRED
    assert result.reason == "write_outcome_unknown"
    assert ledger.rows[("tenant", "op-1")].status == "unknown"

    executor2, connector2, _, _, audit2 = _harness()
    executed = await _execute(executor2)
    assert executed.status is ToolWriteStatus.EXECUTED
    audit2.append.side_effect = RuntimeError("audit down")
    ledger2 = executor2._operation_ledger
    ledger2.rows[("tenant", "op-1")] = replace(
        ledger2.rows[("tenant", "op-1")], status="unknown", result_payload=None
    )
    reconciled = await executor2.reconcile(_security(), "biz_create_ticket", "op-1", lease=LEASE)
    assert reconciled.decision is ReconcileDecision.SUCCEEDED


async def test_write_paths_reuse_ledger_fields_when_get_operation_fails():
    connector = FaultInjectableTicketConnector()
    connector.configure_operation(
        "op-1", "accepted_then_unknown", tenant_id="tenant", error=TimeoutError("late")
    )
    executor, connector, ledger, *_ = _harness(connector=connector)

    async def boom(tenant_id, operation_id):
        del tenant_id, operation_id
        raise ControlStoreUnavailableError("operation ledger unavailable")

    ledger.get_operation = boom
    unknown = await _execute(executor)
    assert unknown.status is ToolWriteStatus.RECONCILE_REQUIRED
    assert unknown.reason == "write_outcome_unknown"
    assert unknown.operation_id == "op-1"
    assert unknown.logical_step == PLAN.logical_step
    assert ledger.rows[("tenant", "op-1")].status == "unknown"
    assert connector.send_count == 1

    executor2, connector2, ledger2, *_ = _harness()
    ledger2.get_operation = boom
    executed = await _execute(executor2)
    assert executed.status is ToolWriteStatus.EXECUTED
    assert executed.operation_id == "op-1"
    assert executed.logical_step == PLAN.logical_step
    assert executed.result_payload["ticket_id"] == "TKT-op-1"
    assert connector2.send_count == 1
    assert ledger2.rows[("tenant", "op-1")].status == "succeeded"


async def test_accepted_write_persist_failure_requires_reconcile():
    executor, connector, ledger, *_ = _harness()
    original = ledger.update_status

    async def fail_succeeded(**kwargs):
        if kwargs.get("next_status") == "succeeded":
            raise ControlStoreUnavailableError("operation ledger unavailable")
        return await original(**kwargs)

    ledger.update_status = fail_succeeded
    result = await _execute(executor)
    assert result.status is ToolWriteStatus.RECONCILE_REQUIRED
    assert result.reason == "write_result_unconfirmed"
    assert connector.send_count == 1
    assert connector.lookup_count == 0
    assert ledger.rows[("tenant", "op-1")].status == "in_flight"


async def test_lookup_exception_publishes_manual_review_required():
    executor, connector, ledger, _, audit = _harness()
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

    async def boom(ctx, operation_id):
        del ctx, operation_id
        raise TimeoutError("lookup timed out")

    connector.lookup = boom
    result = await executor.reconcile(_security(), "biz_create_ticket", "op-1", lease=LEASE)
    assert result.decision is ReconcileDecision.MANUAL_REVIEW
    assert result.reason == "manual_review_required"
    assert ledger.rows[("tenant", "op-1")].status == "manual_review"
    payload = audit.append.await_args.args[1]["payload_jsonb"]
    assert payload["reason"] == "lookup_error"


async def test_reconcile_persist_failure_after_lookup_is_unconfirmed():
    executor, connector, ledger, *_ = _harness()
    await _execute(executor)
    ledger.rows[("tenant", "op-1")] = replace(
        ledger.rows[("tenant", "op-1")], status="unknown", result_payload=None
    )
    original = ledger.update_status

    async def fail_succeeded(**kwargs):
        if kwargs.get("next_status") == "succeeded":
            raise ControlStoreUnavailableError("operation ledger unavailable")
        return await original(**kwargs)

    ledger.update_status = fail_succeeded
    with pytest.raises(ControlStoreUnavailableError) as caught:
        await executor.reconcile(_security(), "biz_create_ticket", "op-1", lease=LEASE)
    assert caught.value.detail == {"reason": "reconcile_result_unconfirmed"}
    assert ledger.rows[("tenant", "op-1")].status == "unknown"
    assert connector.lookup_count == 1


async def test_denied_audit_includes_operation_and_approval_ids():
    class StaleLedger(MemoryLedger):
        async def reserve_once(self, req):
            raise StaleLease("stale lease or fencing token")

    executor, connector, _, _, audit = _harness(ledger=StaleLedger())
    with pytest.raises(StaleLease):
        await _execute(executor)
    assert connector.send_count == 0
    payload = audit.append.await_args.args[1]["payload_jsonb"]
    assert payload["operation_id"] == "op-1"
    assert payload["approval_id"] == "appr-1"
