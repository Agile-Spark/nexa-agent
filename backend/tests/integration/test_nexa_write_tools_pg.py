import asyncio
import threading
from datetime import UTC, datetime, timedelta
from unittest.mock import AsyncMock

import psycopg
import pytest

from nexa.contracts.errors import StaleLease
from nexa.contracts.run import LeaseToken, canonical_digest
from nexa.contracts.security import PrincipalKind, SecurityContext
from nexa.contracts.tool import ReconcileDecision, ToolWriteStatus, WritePlan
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


def _executor(url: str, connector: FaultInjectableTicketConnector | None = None):
    registry = ToolRegistry()
    connector = connector or FaultInjectableTicketConnector()
    register_business_write_tools(registry, connector)
    ledger = PostgresOperationLedgerRepository(url)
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
