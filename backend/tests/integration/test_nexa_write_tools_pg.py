import asyncio
import threading
from datetime import UTC, datetime, timedelta
from unittest.mock import AsyncMock

import psycopg
import pytest

from nexa.contracts.errors import StaleLease, ToolExecutionForbiddenError
from nexa.contracts.ports.connector_write import WriteLookupStatus
from nexa.contracts.ports.runstore import OperationLedgerPort
from nexa.contracts.run import LeaseToken, canonical_digest
from nexa.contracts.security import PrincipalKind, SecurityContext
from nexa.contracts.tool import (
    OperationRecord,
    ReconcileDecision,
    ReserveOperationRequest,
    ReserveOperationResult,
    ToolWriteStatus,
    WritePlan,
)
from nexa.l4_capabilities.tools import ToolExecutor, ToolRegistry, register_business_write_tools
from nexa.l6_adapters.connectors import FaultInjectableTicketConnector
from nexa.l6_adapters.db.alembic_runner import upgrade_db
from nexa.l6_adapters.repositories.operation_ledger_repo import PostgresOperationLedgerRepository
from nexa.x1_governance.audit.service import AuditService

pytestmark = pytest.mark.integration

TENANT = "default"
PRINCIPAL = "alice"
ARGS = {"project_key": "ops", "title": "Printer", "priority": "high"}
TARGET = "ticket:ops"
PLAN = WritePlan("op-1", "biz_create_ticket:rev1", "biz_create_ticket", "1", TARGET, ARGS)
HASH = canonical_digest(ARGS)


def _security(*, tenant_id: str = TENANT) -> SecurityContext:
    now = datetime.now(UTC)
    return SecurityContext(
        tenant_id=tenant_id,
        principal_id=PRINCIPAL,
        request_id="request",
        actor_id=PRINCIPAL,
        principal_kind=PrincipalKind.USER,
        roles=frozenset(),
        scopes=frozenset({"biz:ticket:write"}),
        allowed_kb_ids=frozenset(),
        issued_at=now,
        expires_at=now + timedelta(minutes=5),
    )


def _lease(*, owner: str = "worker-1", fence: int = 1, tenant_id: str = TENANT) -> LeaseToken:
    return LeaseToken(tenant_id, "run-1", owner, fence, 1)


def _seed(url: str) -> None:
    with psycopg.connect(url, autocommit=True) as conn:
        conn.execute(
            """INSERT INTO control.principals(
                   tenant_id, principal_id, username, username_key, password_hash
               ) VALUES (%s, %s, %s, %s, 'x')
               ON CONFLICT DO NOTHING""",
            (TENANT, PRINCIPAL, PRINCIPAL, PRINCIPAL),
        )
        conn.execute(
            """INSERT INTO runtime.runs(
                   tenant_id, run_id, principal_id, status, lease_owner, lease_until, fencing_token
               ) VALUES (%s, 'run-1', %s, 'running', 'worker-1', %s, 1)
               ON CONFLICT (tenant_id, run_id) DO UPDATE
                 SET status='running', lease_owner='worker-1',
                     lease_until=EXCLUDED.lease_until, fencing_token=1""",
            (TENANT, PRINCIPAL, datetime.now(UTC) + timedelta(minutes=5)),
        )
        conn.execute(
            """INSERT INTO runtime.approvals(
                   tenant_id, approval_id, run_id, principal_id, tool_name, tool_version,
                   target_resource, canonical_args_hash, operation_id, status, expires_at
               ) VALUES (%s, 'appr-1', 'run-1', %s, 'biz_create_ticket', '1',
                         'ticket:ops', %s, 'op-1', 'approved', %s)
               ON CONFLICT (tenant_id, approval_id) DO UPDATE
                 SET status='approved', expires_at=EXCLUDED.expires_at""",
            (TENANT, PRINCIPAL, HASH, datetime.now(UTC) + timedelta(hours=1)),
        )


@pytest.fixture
def write_db(temp_database_url: str) -> str:
    upgrade_db(temp_database_url)
    _seed(temp_database_url)
    return temp_database_url


class ProtocolOnlyLedger:
    """Delegates only the public OperationLedgerPort methods."""

    def __init__(self, inner: PostgresOperationLedgerRepository) -> None:
        self._inner = inner

    async def get_operation(self, tenant_id: str, operation_id: str) -> OperationRecord | None:
        return await self._inner.get_operation(tenant_id, operation_id)

    async def reserve_once(self, req: ReserveOperationRequest) -> ReserveOperationResult:
        return await self._inner.reserve_once(req)

    async def assert_active_lease(
        self,
        *,
        tenant_id: str,
        run_id: str,
        lease_owner: str,
        fencing_token: int,
    ) -> None:
        await self._inner.assert_active_lease(
            tenant_id=tenant_id,
            run_id=run_id,
            lease_owner=lease_owner,
            fencing_token=fencing_token,
        )

    async def update_status(self, **kwargs) -> OperationRecord:
        return await self._inner.update_status(**kwargs)


class InheritedStubLedger(OperationLedgerPort):
    """Explicitly inherits OperationLedgerPort but does not override assert_active_lease."""

    def __init__(self, inner: PostgresOperationLedgerRepository) -> None:
        self._inner = inner

    async def get_operation(self, tenant_id: str, operation_id: str) -> OperationRecord | None:
        return await self._inner.get_operation(tenant_id, operation_id)

    async def reserve_once(self, req: ReserveOperationRequest) -> ReserveOperationResult:
        return await self._inner.reserve_once(req)

    async def update_status(self, **kwargs) -> OperationRecord:
        return await self._inner.update_status(**kwargs)


class ThreeMethodLedger:
    """Structured adapter that omits assert_active_lease."""

    def __init__(self, inner: PostgresOperationLedgerRepository) -> None:
        self._inner = inner

    async def get_operation(self, tenant_id: str, operation_id: str) -> OperationRecord | None:
        return await self._inner.get_operation(tenant_id, operation_id)

    async def reserve_once(self, req: ReserveOperationRequest) -> ReserveOperationResult:
        return await self._inner.reserve_once(req)

    async def update_status(self, **kwargs) -> OperationRecord:
        return await self._inner.update_status(**kwargs)


class DelayedArrivalConnector:
    """Delays send until released, so lookup can arrive before the connector sees send."""

    is_production = False

    def __init__(self, inner: FaultInjectableTicketConnector) -> None:
        self._inner = inner
        self.entered = threading.Event()
        self.release = threading.Event()

    @property
    def send_count(self) -> int:
        return self._inner.send_count

    @property
    def lookup_count(self) -> int:
        return self._inner.lookup_count

    def configure_operation(self, *args, **kwargs) -> None:
        self._inner.configure_operation(*args, **kwargs)

    async def send(self, ctx, operation_id, target_resource, payload):
        self.entered.set()
        await asyncio.to_thread(self.release.wait, 10)
        return await self._inner.send(ctx, operation_id, target_resource, payload)

    async def lookup(self, ctx, operation_id):
        return await self._inner.lookup(ctx, operation_id)


def _executor(
    url: str,
    connector: FaultInjectableTicketConnector | None = None,
    ledger: OperationLedgerPort | None = None,
):
    registry = ToolRegistry()
    connector = connector or FaultInjectableTicketConnector()
    register_business_write_tools(registry, connector)
    ledger = ledger or PostgresOperationLedgerRepository(url)
    policy = AsyncMock()
    policy.authorize.return_value = True
    executor = ToolExecutor(registry, policy, AuditService(AsyncMock()), operation_ledger=ledger)
    return executor, connector, ledger


async def test_foreign_tenant_lease_does_not_consume_or_send(write_db):
    executor, connector, ledger = _executor(write_db)
    with pytest.raises(StaleLease):
        await executor.execute(
            _security(),
            "biz_create_ticket",
            ARGS,
            target_resource=TARGET,
            write_plan=PLAN,
            approval_id="appr-1",
            lease=_lease(tenant_id="other"),
        )
    assert connector.send_count == 0
    assert await ledger.get_operation(TENANT, "op-1") is None
    with psycopg.connect(write_db) as conn:
        status = conn.execute(
            "SELECT status FROM runtime.approvals WHERE tenant_id=%s AND approval_id='appr-1'",
            (TENANT,),
        ).fetchone()[0]
    assert status == "approved"


async def test_stale_fence_reconcile_does_not_lookup(write_db):
    executor, connector, ledger = _executor(write_db)
    result = await executor.execute(
        _security(),
        "biz_create_ticket",
        ARGS,
        target_resource=TARGET,
        write_plan=PLAN,
        approval_id="appr-1",
        lease=_lease(),
    )
    assert result.status is ToolWriteStatus.EXECUTED
    with psycopg.connect(write_db, autocommit=True) as conn:
        conn.execute(
            "UPDATE runtime.operation_ledger SET status='in_flight' WHERE operation_id='op-1'"
        )
        conn.execute(
            """UPDATE runtime.runs
                  SET fencing_token=2, lease_owner='worker-2'
                WHERE tenant_id=%s AND run_id='run-1'""",
            (TENANT,),
        )
    with pytest.raises(StaleLease):
        await executor.reconcile(_security(), "biz_create_ticket", "op-1", lease=_lease(fence=1))
    assert connector.lookup_count == 0
    row = await ledger.get_operation(TENANT, "op-1")
    assert row is not None and row.status == "in_flight"


async def test_protocol_only_ledger_stale_fence_skips_lookup(write_db):
    inner = PostgresOperationLedgerRepository(write_db)
    executor, connector, ledger = _executor(write_db, ledger=ProtocolOnlyLedger(inner))
    result = await executor.execute(
        _security(),
        "biz_create_ticket",
        ARGS,
        target_resource=TARGET,
        write_plan=PLAN,
        approval_id="appr-1",
        lease=_lease(),
    )
    assert result.status is ToolWriteStatus.EXECUTED
    with psycopg.connect(write_db, autocommit=True) as conn:
        conn.execute(
            "UPDATE runtime.operation_ledger SET status='in_flight' WHERE operation_id='op-1'"
        )
        conn.execute(
            """UPDATE runtime.runs
                  SET fencing_token=2, lease_owner='worker-2'
                WHERE tenant_id=%s AND run_id='run-1'""",
            (TENANT,),
        )
    with pytest.raises(StaleLease):
        await executor.reconcile(_security(), "biz_create_ticket", "op-1", lease=_lease(fence=1))
    assert connector.lookup_count == 0
    row = await ledger.get_operation(TENANT, "op-1")
    assert row is not None and row.status == "in_flight"


async def test_takeover_lookup_does_not_fail_while_prior_send_can_arrive(write_db):
    connector = FaultInjectableTicketConnector()
    entered, release = threading.Event(), threading.Event()

    def pause() -> None:
        entered.set()
        release.wait(timeout=10)

    connector.configure_operation("op-1", "succeed", tenant_id=TENANT, on_before_accept=pause)
    executor, connector, ledger = _executor(write_db, connector)
    send_task = asyncio.create_task(
        executor.execute(
            _security(),
            "biz_create_ticket",
            ARGS,
            target_resource=TARGET,
            write_plan=PLAN,
            approval_id="appr-1",
            lease=_lease(),
        )
    )
    assert await asyncio.to_thread(entered.wait, 5)
    with psycopg.connect(write_db, autocommit=True) as conn:
        conn.execute(
            """UPDATE runtime.runs
                  SET fencing_token=2, lease_owner='worker-2',
                      lease_until=%s
                WHERE tenant_id=%s AND run_id='run-1'""",
            (datetime.now(UTC) + timedelta(minutes=5), TENANT),
        )
    reconciled = await executor.reconcile(
        _security(),
        "biz_create_ticket",
        "op-1",
        lease=_lease(owner="worker-2", fence=2),
    )
    assert reconciled.decision is ReconcileDecision.MANUAL_REVIEW
    row = await ledger.get_operation(TENANT, "op-1")
    assert row is not None and row.status == "manual_review"
    release.set()
    with pytest.raises(StaleLease):
        await send_task
    lookup = await connector.lookup(_security(), "op-1")
    assert lookup.status.value == "succeeded"
    final = await ledger.get_operation(TENANT, "op-1")
    assert final is not None and final.status != "failed"


async def test_in_flight_lookup_override_not_accepted_goes_manual_review(write_db):
    connector = FaultInjectableTicketConnector()
    entered, release = threading.Event(), threading.Event()

    def pause() -> None:
        entered.set()
        release.wait(timeout=10)

    connector.configure_operation(
        "op-1",
        "succeed",
        tenant_id=TENANT,
        lookup_override="definitely_not_accepted",
        on_before_accept=pause,
    )
    executor, connector, ledger = _executor(write_db, connector)
    send_task = asyncio.create_task(
        executor.execute(
            _security(),
            "biz_create_ticket",
            ARGS,
            target_resource=TARGET,
            write_plan=PLAN,
            approval_id="appr-1",
            lease=_lease(),
        )
    )
    assert await asyncio.to_thread(entered.wait, 5)
    with psycopg.connect(write_db, autocommit=True) as conn:
        conn.execute(
            """UPDATE runtime.runs
                  SET fencing_token=2, lease_owner='worker-2',
                      lease_until=%s
                WHERE tenant_id=%s AND run_id='run-1'""",
            (datetime.now(UTC) + timedelta(minutes=5), TENANT),
        )
    reconciled = await executor.reconcile(
        _security(),
        "biz_create_ticket",
        "op-1",
        lease=_lease(owner="worker-2", fence=2),
    )
    assert reconciled.decision is ReconcileDecision.MANUAL_REVIEW
    row = await ledger.get_operation(TENANT, "op-1")
    assert row is not None and row.status == "manual_review"
    release.set()
    with pytest.raises(StaleLease):
        await send_task
    connector.configure_operation("op-1", "succeed", tenant_id=TENANT)
    lookup = await connector.lookup(_security(), "op-1")
    assert lookup.status.value == "succeeded"
    final = await ledger.get_operation(TENANT, "op-1")
    assert final is not None and final.status == "manual_review"


async def test_determinate_failed_lookup_converges_to_failed(write_db):
    connector = FaultInjectableTicketConnector()
    connector.configure_operation("op-1", "failed", tenant_id=TENANT)
    executor, connector, ledger = _executor(write_db, connector)
    result = await executor.execute(
        _security(),
        "biz_create_ticket",
        ARGS,
        target_resource=TARGET,
        write_plan=PLAN,
        approval_id="appr-1",
        lease=_lease(),
    )
    assert result.status is ToolWriteStatus.RECONCILE_REQUIRED
    row = await ledger.get_operation(TENANT, "op-1")
    assert row is not None and row.status == "unknown"
    reconciled = await executor.reconcile(_security(), "biz_create_ticket", "op-1", lease=_lease())
    assert reconciled.decision is ReconcileDecision.FAILED
    assert reconciled.reason == "write_not_accepted"
    final = await ledger.get_operation(TENANT, "op-1")
    assert final is not None and final.status == "failed"
    assert connector.lookup_count == 1


async def test_configure_operation_fault_is_tenant_scoped(write_db):
    connector = FaultInjectableTicketConnector()
    connector.configure_operation("legacy", "failed", tenant_id=TENANT)
    with pytest.raises(RuntimeError):
        await connector.send(_security(), "legacy", TARGET, ARGS)
    tenant_b = _security(tenant_id="other")
    accepted = await connector.send(tenant_b, "legacy", TARGET, ARGS)
    assert accepted["operation_id"] == "legacy"
    lookup_b = await connector.lookup(tenant_b, "legacy")
    assert lookup_b.status.value == "succeeded"
    lookup_a = await connector.lookup(_security(), "legacy")
    assert lookup_a.status.value == "definitely_not_accepted"


async def _seed_in_flight_after_takeover(write_db) -> None:
    executor, _, ledger = _executor(write_db)
    result = await executor.execute(
        _security(),
        "biz_create_ticket",
        ARGS,
        target_resource=TARGET,
        write_plan=PLAN,
        approval_id="appr-1",
        lease=_lease(),
    )
    assert result.status is ToolWriteStatus.EXECUTED
    with psycopg.connect(write_db, autocommit=True) as conn:
        conn.execute(
            "UPDATE runtime.operation_ledger SET status='in_flight' WHERE operation_id='op-1'"
        )
        conn.execute(
            """UPDATE runtime.runs
                  SET fencing_token=2, lease_owner='worker-2'
                WHERE tenant_id=%s AND run_id='run-1'""",
            (TENANT,),
        )
    row = await ledger.get_operation(TENANT, "op-1")
    assert row is not None and row.status == "in_flight"


async def test_inherited_protocol_stub_stale_fence_skips_lookup(write_db):
    inner = PostgresOperationLedgerRepository(write_db)
    await _seed_in_flight_after_takeover(write_db)
    executor, connector, _ = _executor(write_db, ledger=InheritedStubLedger(inner))
    with pytest.raises(ToolExecutionForbiddenError, match="assert_active_lease"):
        await executor.reconcile(_security(), "biz_create_ticket", "op-1", lease=_lease(fence=1))
    assert connector.lookup_count == 0
    row = await inner.get_operation(TENANT, "op-1")
    assert row is not None and row.status == "in_flight"


async def test_structured_ledger_missing_checker_stale_fence_skips_lookup(write_db):
    inner = PostgresOperationLedgerRepository(write_db)
    await _seed_in_flight_after_takeover(write_db)
    executor, connector, _ = _executor(write_db, ledger=ThreeMethodLedger(inner))
    with pytest.raises(StaleLease):
        await executor.reconcile(_security(), "biz_create_ticket", "op-1", lease=_lease(fence=1))
    assert connector.lookup_count == 0
    row = await inner.get_operation(TENANT, "op-1")
    assert row is not None and row.status == "in_flight"


async def test_accepted_then_unknown_paused_after_accept_reconciles_succeeded(write_db):
    connector = FaultInjectableTicketConnector()
    entered, release = threading.Event(), threading.Event()

    def pause() -> None:
        entered.set()
        release.wait(timeout=10)

    connector.configure_operation(
        "op-1",
        "accepted_then_unknown",
        tenant_id=TENANT,
        on_after_accept=pause,
    )
    executor, connector, ledger = _executor(write_db, connector)
    send_task = asyncio.create_task(
        executor.execute(
            _security(),
            "biz_create_ticket",
            ARGS,
            target_resource=TARGET,
            write_plan=PLAN,
            approval_id="appr-1",
            lease=_lease(),
        )
    )
    assert await asyncio.to_thread(entered.wait, 5)
    with psycopg.connect(write_db, autocommit=True) as conn:
        conn.execute(
            """UPDATE runtime.runs
                  SET fencing_token=2, lease_owner='worker-2',
                      lease_until=%s
                WHERE tenant_id=%s AND run_id='run-1'""",
            (datetime.now(UTC) + timedelta(minutes=5), TENANT),
        )
    reconciled = await executor.reconcile(
        _security(),
        "biz_create_ticket",
        "op-1",
        lease=_lease(owner="worker-2", fence=2),
    )
    assert reconciled.decision is ReconcileDecision.SUCCEEDED
    assert reconciled.result_payload is not None
    assert reconciled.result_payload["ticket_id"] == "TKT-op-1"
    row = await ledger.get_operation(TENANT, "op-1")
    assert row is not None and row.status == "succeeded"
    release.set()
    with pytest.raises(StaleLease):
        await send_task
    lookup = await connector.lookup(_security(), "op-1")
    assert lookup.status is WriteLookupStatus.SUCCEEDED


async def test_lookup_override_not_accepted_before_delayed_send_fences_late_write(write_db):
    inner = FaultInjectableTicketConnector()
    delayed = DelayedArrivalConnector(inner)
    delayed.configure_operation(
        "op-1",
        "succeed",
        tenant_id=TENANT,
        lookup_override="definitely_not_accepted",
    )
    executor, _, ledger = _executor(write_db, delayed)
    send_task = asyncio.create_task(
        executor.execute(
            _security(),
            "biz_create_ticket",
            ARGS,
            target_resource=TARGET,
            write_plan=PLAN,
            approval_id="appr-1",
            lease=_lease(),
        )
    )
    assert await asyncio.to_thread(delayed.entered.wait, 5)
    assert inner.send_count == 0
    with psycopg.connect(write_db, autocommit=True) as conn:
        conn.execute(
            """UPDATE runtime.runs
                  SET fencing_token=2, lease_owner='worker-2',
                      lease_until=%s
                WHERE tenant_id=%s AND run_id='run-1'""",
            (datetime.now(UTC) + timedelta(minutes=5), TENANT),
        )
    reconciled = await executor.reconcile(
        _security(),
        "biz_create_ticket",
        "op-1",
        lease=_lease(owner="worker-2", fence=2),
    )
    assert reconciled.decision is ReconcileDecision.FAILED
    assert reconciled.reason == "write_not_accepted"
    row = await ledger.get_operation(TENANT, "op-1")
    assert row is not None and row.status == "failed"
    assert inner.send_count == 0
    delayed.release.set()
    with pytest.raises((StaleLease, RuntimeError)):
        await send_task
    delayed.configure_operation("op-1", "succeed", tenant_id=TENANT)
    lookup = await inner.lookup(_security(), "op-1")
    assert lookup.status is WriteLookupStatus.DEFINITELY_NOT_ACCEPTED
    with pytest.raises(RuntimeError):
        await inner.send(_security(), "op-1", TARGET, ARGS)
    final = await ledger.get_operation(TENANT, "op-1")
    assert final is not None and final.status == "failed"


class DropLeaseOnFailedUpdate:
    """Lets lookup fence a write, then loses the lease before the failed write-back."""

    def __init__(self, inner: PostgresOperationLedgerRepository, url: str) -> None:
        self._inner = inner
        self._url = url
        self.dropped = False

    async def get_operation(self, tenant_id: str, operation_id: str) -> OperationRecord | None:
        return await self._inner.get_operation(tenant_id, operation_id)

    async def reserve_once(self, req: ReserveOperationRequest) -> ReserveOperationResult:
        return await self._inner.reserve_once(req)

    async def assert_active_lease(
        self,
        *,
        tenant_id: str,
        run_id: str,
        lease_owner: str,
        fencing_token: int,
    ) -> None:
        await self._inner.assert_active_lease(
            tenant_id=tenant_id,
            run_id=run_id,
            lease_owner=lease_owner,
            fencing_token=fencing_token,
        )

    async def update_status(self, **kwargs) -> OperationRecord:
        if not self.dropped and kwargs.get("next_status") == "failed":
            self.dropped = True
            with psycopg.connect(self._url, autocommit=True) as conn:
                conn.execute(
                    """UPDATE runtime.runs
                          SET fencing_token=3, lease_owner='worker-3',
                              lease_until=%s
                        WHERE tenant_id=%s AND run_id='run-1'""",
                    (datetime.now(UTC) + timedelta(minutes=5), TENANT),
                )
        return await self._inner.update_status(**kwargs)


async def _fence_then_lose_lease_before_writeback(
    write_db: str,
    *,
    first_lookup_override: str | None,
) -> FaultInjectableTicketConnector:
    inner = FaultInjectableTicketConnector(default_mode="indeterminate")
    delayed = DelayedArrivalConnector(inner)
    delayed.configure_operation(
        "op-1",
        "indeterminate",
        tenant_id=TENANT,
        lookup_override=first_lookup_override,
    )
    ledger = PostgresOperationLedgerRepository(write_db)
    dropping = DropLeaseOnFailedUpdate(ledger, write_db)
    executor, _, _ = _executor(write_db, delayed, dropping)
    send_task = asyncio.create_task(
        executor.execute(
            _security(),
            "biz_create_ticket",
            ARGS,
            target_resource=TARGET,
            write_plan=PLAN,
            approval_id="appr-1",
            lease=_lease(),
        )
    )
    assert await asyncio.to_thread(delayed.entered.wait, 5)
    assert inner.send_count == 0
    with psycopg.connect(write_db, autocommit=True) as conn:
        conn.execute(
            """UPDATE runtime.runs
                  SET fencing_token=2, lease_owner='worker-2',
                      lease_until=%s
                WHERE tenant_id=%s AND run_id='run-1'""",
            (datetime.now(UTC) + timedelta(minutes=5), TENANT),
        )
    with pytest.raises(StaleLease):
        await executor.reconcile(
            _security(),
            "biz_create_ticket",
            "op-1",
            lease=_lease(owner="worker-2", fence=2),
        )
    row = await ledger.get_operation(TENANT, "op-1")
    assert row is not None and row.status == "in_flight"
    assert inner.lookup_count == 1
    delayed.release.set()
    with pytest.raises((StaleLease, RuntimeError)):
        await send_task
    # The late send may be recorded, but the fence must reject acceptance.
    assert inner._accepted == {}
    delayed.configure_operation("op-1", "indeterminate", tenant_id=TENANT)
    lookup = await inner.lookup(_security(), "op-1")
    assert lookup.status is WriteLookupStatus.DEFINITELY_NOT_ACCEPTED

    retry, _, retry_ledger = _executor(write_db, inner, ledger)
    reconciled = await retry.reconcile(
        _security(),
        "biz_create_ticket",
        "op-1",
        lease=_lease(owner="worker-3", fence=3),
    )
    assert reconciled.decision is ReconcileDecision.FAILED
    assert reconciled.reason == "write_not_accepted"
    final = await retry_ledger.get_operation(TENANT, "op-1")
    assert final is not None and final.status == "failed"
    return inner


async def test_default_lookup_after_fence_and_lost_writeback_stays_not_accepted(write_db):
    inner = await _fence_then_lose_lease_before_writeback(write_db, first_lookup_override=None)
    assert inner._rejected


async def test_override_then_default_lookup_after_fence_and_lost_writeback_stays_not_accepted(
    write_db,
):
    inner = await _fence_then_lose_lease_before_writeback(
        write_db, first_lookup_override="definitely_not_accepted"
    )
    assert inner._rejected
