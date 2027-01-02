import asyncio
import threading
from datetime import UTC, datetime, timedelta

import psycopg
import pytest

from nexa.contracts.errors import ApprovalMismatch, ReplayBlocked, StaleLease, VersionConflict
from nexa.contracts.run import canonical_digest
from nexa.contracts.tool import ReserveDecision, ReserveOperationRequest
from nexa.l6_adapters.db.alembic_runner import upgrade_db
from nexa.l6_adapters.repositories.operation_ledger_repo import PostgresOperationLedgerRepository

pytestmark = pytest.mark.integration

TENANT = "default"
PRINCIPAL = "alice"
ARGS = {"project_key": "ops", "title": "Printer", "priority": "high"}
HASH = canonical_digest(ARGS)


def _request(**overrides) -> ReserveOperationRequest:
    payload = {
        "tenant_id": TENANT,
        "run_id": "run-1",
        "operation_id": "op-1",
        "logical_step": "biz_create_ticket:rev1",
        "tool_name": "biz_create_ticket",
        "tool_version": "1",
        "target_resource": "ticket:ops",
        "canonical_args_hash": HASH,
        "principal_id": PRINCIPAL,
        "lease_owner": "worker-1",
        "fencing_token": 1,
        "require_approval": True,
        "approval_id": "appr-1",
    }
    payload.update(overrides)
    return ReserveOperationRequest(**payload)


def _seed(url: str, *, lease_until: datetime | None = None, fencing_token: int = 1) -> None:
    until = lease_until or (datetime.now(UTC) + timedelta(minutes=5))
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
               ) VALUES (%s, 'run-1', %s, 'running', 'worker-1', %s, %s)
               ON CONFLICT (tenant_id, run_id) DO UPDATE
                 SET status='running', lease_owner='worker-1',
                     lease_until=EXCLUDED.lease_until, fencing_token=EXCLUDED.fencing_token""",
            (TENANT, PRINCIPAL, until, fencing_token),
        )
        conn.execute(
            """INSERT INTO runtime.approvals(
                   tenant_id, approval_id, run_id, principal_id, tool_name, tool_version,
                   target_resource, canonical_args_hash, operation_id, status, expires_at
               ) VALUES (%s, 'appr-1', 'run-1', %s, 'biz_create_ticket', '1',
                         'ticket:ops', %s, 'op-1', 'approved', %s)
               ON CONFLICT (tenant_id, approval_id) DO UPDATE
                 SET status='approved', expires_at=EXCLUDED.expires_at,
                     canonical_args_hash=EXCLUDED.canonical_args_hash,
                     target_resource=EXCLUDED.target_resource,
                     operation_id=EXCLUDED.operation_id,
                     tool_name=EXCLUDED.tool_name,
                     tool_version=EXCLUDED.tool_version,
                     principal_id=EXCLUDED.principal_id,
                     run_id=EXCLUDED.run_id""",
            (TENANT, PRINCIPAL, HASH, datetime.now(UTC) + timedelta(hours=1)),
        )


@pytest.fixture
def ledger_db(temp_database_url: str) -> str:
    upgrade_db(temp_database_url)
    _seed(temp_database_url)
    return temp_database_url


def _approval_status(url: str, approval_id: str = "appr-1") -> str:
    with psycopg.connect(url) as conn:
        return conn.execute(
            "SELECT status FROM runtime.approvals WHERE tenant_id=%s AND approval_id=%s",
            (TENANT, approval_id),
        ).fetchone()[0]


def _ledger_count(url: str) -> int:
    with psycopg.connect(url) as conn:
        return conn.execute("SELECT count(*) FROM runtime.operation_ledger").fetchone()[0]


async def test_reserve_once_inserts_in_flight_and_consumes_approval(ledger_db):
    repo = PostgresOperationLedgerRepository(ledger_db)
    result = await repo.reserve_once(_request())
    assert result.decision is ReserveDecision.NEW
    assert result.operation.status == "in_flight"
    assert result.consumed_approval_id == "appr-1"
    assert _approval_status(ledger_db) == "consumed"
    reused = await repo.reserve_once(_request())
    assert reused.decision is ReserveDecision.RECONCILE


async def test_concurrent_same_operation_id_has_single_winner(ledger_db):
    repo = PostgresOperationLedgerRepository(ledger_db)
    results = await asyncio.gather(
        repo.reserve_once(_request()),
        repo.reserve_once(_request()),
        return_exceptions=True,
    )
    decisions = [item.decision for item in results if not isinstance(item, Exception)]
    assert decisions.count(ReserveDecision.NEW) == 1
    assert all(
        item.decision in {ReserveDecision.NEW, ReserveDecision.RECONCILE, ReserveDecision.REUSE}
        for item in results
        if not isinstance(item, Exception)
    )
    assert not any(isinstance(item, Exception) for item in results)
    assert _ledger_count(ledger_db) == 1
    assert _approval_status(ledger_db) == "consumed"


async def test_concurrent_same_logical_step_conflicts(ledger_db):
    with psycopg.connect(ledger_db, autocommit=True) as conn:
        conn.execute(
            """INSERT INTO runtime.approvals(
                   tenant_id, approval_id, run_id, principal_id, tool_name, tool_version,
                   target_resource, canonical_args_hash, operation_id, status, expires_at
               ) VALUES (%s, 'appr-2', 'run-1', %s, 'biz_create_ticket', '1',
                         'ticket:ops', %s, 'op-2', 'approved', %s)""",
            (TENANT, PRINCIPAL, HASH, datetime.now(UTC) + timedelta(hours=1)),
        )
    repo = PostgresOperationLedgerRepository(ledger_db)
    results = await asyncio.gather(
        repo.reserve_once(_request()),
        repo.reserve_once(_request(operation_id="op-2", approval_id="appr-2")),
        return_exceptions=True,
    )
    winners = [item for item in results if not isinstance(item, Exception)]
    conflicts = [item for item in results if isinstance(item, VersionConflict)]
    assert len(winners) == 1 and winners[0].decision is ReserveDecision.NEW
    assert len(conflicts) == 1
    assert _ledger_count(ledger_db) == 1
    winner_approval = winners[0].consumed_approval_id
    loser_approval = "appr-2" if winner_approval == "appr-1" else "appr-1"
    assert _approval_status(ledger_db, winner_approval) == "consumed"
    assert _approval_status(ledger_db, loser_approval) == "approved"


@pytest.mark.parametrize(
    "mutate",
    [
        {"fencing_token": 99},
        {"lease_owner": "other"},
    ],
)
async def test_stale_lease_or_fencing_rejects_reserve_and_update(ledger_db, mutate):
    repo = PostgresOperationLedgerRepository(ledger_db)
    with pytest.raises(StaleLease):
        await repo.reserve_once(_request(**mutate))
    assert _ledger_count(ledger_db) == 0
    assert _approval_status(ledger_db) == "approved"
    await repo.reserve_once(_request())
    with pytest.raises(StaleLease):
        await repo.update_status(
            tenant_id=TENANT,
            operation_id="op-1",
            lease_owner=mutate.get("lease_owner", "worker-1"),
            fencing_token=mutate.get("fencing_token", 1),
            expected_statuses=("in_flight",),
            next_status="succeeded",
        )
    row = await repo.get_operation(TENANT, "op-1")
    assert row is not None and row.status == "in_flight"


async def test_expired_lease_rejects_reserve(ledger_db):
    _seed(ledger_db, lease_until=datetime.now(UTC) - timedelta(seconds=5))
    repo = PostgresOperationLedgerRepository(ledger_db)
    with pytest.raises(StaleLease):
        await repo.reserve_once(_request())
    assert _ledger_count(ledger_db) == 0


@pytest.mark.parametrize(
    ("field", "value", "reason"),
    [
        ("run_id", "run-other", "run_id_mismatch"),
        ("principal_id", "bob", "principal_mismatch"),
        ("tool_name", "other", "tool_mismatch"),
        ("tool_version", "2", "tool_mismatch"),
        ("target_resource", "ticket:other", "target_resource_mismatch"),
        ("canonical_args_hash", "deadbeef", "args_hash_mismatch"),
        ("operation_id", "op-other", "operation_id_mismatch"),
    ],
)
async def test_approval_binding_mismatch_does_not_consume(ledger_db, field, value, reason):
    if field == "run_id":
        with psycopg.connect(ledger_db, autocommit=True) as conn:
            conn.execute(
                """INSERT INTO runtime.runs(
                       tenant_id, run_id, principal_id, status, lease_owner, lease_until,
                       fencing_token
                   ) VALUES (%s, 'run-other', %s, 'running', 'worker-1', %s, 1)""",
                (TENANT, PRINCIPAL, datetime.now(UTC) + timedelta(minutes=5)),
            )
    repo = PostgresOperationLedgerRepository(ledger_db)
    with pytest.raises(ApprovalMismatch) as exc:
        await repo.reserve_once(_request(**{field: value}))
    assert exc.value.detail["reason"] == reason
    assert _approval_status(ledger_db) == "approved"
    assert _ledger_count(ledger_db) == 0


async def test_expired_and_unapproved_approvals_are_rejected(ledger_db):
    repo = PostgresOperationLedgerRepository(ledger_db)
    with psycopg.connect(ledger_db, autocommit=True) as conn:
        conn.execute(
            """UPDATE runtime.approvals SET expires_at=%s
               WHERE tenant_id=%s AND approval_id='appr-1'""",
            (datetime.now(UTC) - timedelta(seconds=1), TENANT),
        )
    with pytest.raises(ApprovalMismatch) as expired:
        await repo.reserve_once(_request())
    assert expired.value.detail["reason"] == "approval_expired"
    with psycopg.connect(ledger_db, autocommit=True) as conn:
        conn.execute(
            """UPDATE runtime.approvals
                  SET status='pending', expires_at=%s
                WHERE tenant_id=%s AND approval_id='appr-1'""",
            (datetime.now(UTC) + timedelta(hours=1), TENANT),
        )
    with pytest.raises(ApprovalMismatch) as pending:
        await repo.reserve_once(_request())
    assert pending.value.detail["reason"] == "approval_not_approved"
    assert _ledger_count(ledger_db) == 0


async def test_existing_ledger_status_branches(ledger_db):
    repo = PostgresOperationLedgerRepository(ledger_db)
    first = await repo.reserve_once(_request())
    await repo.update_status(
        tenant_id=TENANT,
        operation_id="op-1",
        lease_owner="worker-1",
        fencing_token=1,
        expected_statuses=("in_flight",),
        next_status="succeeded",
        provider_ref="TKT-op-1",
        result_payload={"ticket_id": "TKT-op-1"},
    )
    reused = await repo.reserve_once(_request())
    assert reused.decision is ReserveDecision.REUSE
    with psycopg.connect(ledger_db, autocommit=True) as conn:
        conn.execute(
            "UPDATE runtime.operation_ledger SET status='unknown' WHERE operation_id='op-1'"
        )
    unknown = await repo.reserve_once(_request())
    assert unknown.decision is ReserveDecision.RECONCILE
    with psycopg.connect(ledger_db, autocommit=True) as conn:
        conn.execute(
            "UPDATE runtime.operation_ledger SET status='failed' WHERE operation_id='op-1'"
        )
    with pytest.raises(VersionConflict):
        await repo.reserve_once(_request())
    with pytest.raises(ApprovalMismatch) as conflict:
        await repo.reserve_once(_request(canonical_args_hash="ffff"))
    assert conflict.value.detail["reason"] == "operation_id_payload_conflict"
    assert first.operation.operation_id == "op-1"


async def test_cross_tenant_approval_binding_is_rejected(ledger_db):
    with psycopg.connect(ledger_db, autocommit=True) as conn:
        conn.execute("INSERT INTO control.tenants (tenant_id, name) VALUES ('other', 'Other')")
        conn.execute(
            """INSERT INTO control.principals(
                   tenant_id, principal_id, username, username_key, password_hash
               ) VALUES ('other', %s, %s, %s, 'x')""",
            (PRINCIPAL, PRINCIPAL, PRINCIPAL),
        )
        conn.execute(
            """INSERT INTO runtime.runs(
                   tenant_id, run_id, principal_id, status, lease_owner, lease_until, fencing_token
               ) VALUES ('other', 'run-1', %s, 'running', 'worker-1', %s, 1)""",
            (PRINCIPAL, datetime.now(UTC) + timedelta(minutes=5)),
        )
    repo = PostgresOperationLedgerRepository(ledger_db)
    with pytest.raises(ApprovalMismatch) as exc:
        await repo.reserve_once(_request(tenant_id="other"))
    assert exc.value.detail["reason"] == "approval_not_found"
    assert _approval_status(ledger_db) == "approved"
    assert _ledger_count(ledger_db) == 0


async def test_existing_in_flight_still_requires_live_lease(ledger_db):
    repo = PostgresOperationLedgerRepository(ledger_db)
    reserved = await repo.reserve_once(_request())
    assert reserved.decision is ReserveDecision.NEW
    with pytest.raises(StaleLease):
        await repo.reserve_once(_request(fencing_token=99))
    with pytest.raises(StaleLease):
        await repo.reserve_once(_request(lease_owner="other"))
    row = await repo.get_operation(TENANT, "op-1")
    assert row is not None and row.status == "in_flight"
    assert _approval_status(ledger_db) == "consumed"


def _hold_row(url: str, sql: str, params: tuple, held: threading.Event, release: threading.Event):
    with psycopg.connect(url) as conn:
        conn.execute(sql, params)
        held.set()
        release.wait(timeout=30)
        conn.rollback()


def _waiting_lock_count(url: str) -> int:
    with psycopg.connect(url) as conn:
        return conn.execute(
            """SELECT count(*) FROM pg_stat_activity
               WHERE datname = current_database()
                 AND wait_event_type = 'Lock'
                 AND pid <> pg_backend_pid()"""
        ).fetchone()[0]


async def _wait_for_lock(url: str, timeout: float = 5.0) -> None:
    deadline = asyncio.get_running_loop().time() + timeout
    while asyncio.get_running_loop().time() < deadline:
        if await asyncio.to_thread(_waiting_lock_count, url):
            return
        await asyncio.sleep(0.05)
    raise AssertionError("timed out waiting for a blocked lock")


async def _sleep_until_expired(lease_until: datetime) -> None:
    remaining = (lease_until - datetime.now(UTC)).total_seconds()
    await asyncio.sleep(max(0.1, remaining + 0.2))


async def _wait_until_pg_time(url: str, sql: str, params: tuple, timeout: float = 8.0) -> None:
    deadline = asyncio.get_running_loop().time() + timeout
    while asyncio.get_running_loop().time() < deadline:
        with psycopg.connect(url) as conn:
            if conn.execute(sql, params).fetchone()[0]:
                return
        await asyncio.sleep(0.05)
    raise AssertionError("timed out waiting for PostgreSQL clock")


def _hold_uncommitted_logical_step(
    url: str,
    held: threading.Event,
    release: threading.Event,
    *,
    commit: bool = False,
) -> None:
    conn = psycopg.connect(url)
    try:
        conn.execute(
            """INSERT INTO runtime.operation_ledger(
                   tenant_id, operation_id, run_id, logical_step, tool_name, tool_version,
                   target_resource, canonical_args_hash, approval_id, fencing_token, status
               ) VALUES (%s, 'op-blocker', 'run-1', 'biz_create_ticket:rev1',
                         'biz_create_ticket', '1', 'ticket:ops', %s, NULL, 1, 'in_flight')""",
            (TENANT, HASH),
        )
        held.set()
        release.wait(timeout=30)
        if commit:
            conn.commit()
        else:
            conn.rollback()
    finally:
        conn.close()


def _hold_ledger_share_lock(url: str, held: threading.Event, release: threading.Event) -> None:
    conn = psycopg.connect(url)
    try:
        conn.execute("LOCK TABLE runtime.operation_ledger IN SHARE MODE")
        held.set()
        release.wait(timeout=30)
        conn.rollback()
    finally:
        conn.close()


def _hold_uncommitted_operation(
    url: str,
    held: threading.Event,
    release: threading.Event,
    *,
    operation_id: str,
    commit: bool = False,
) -> None:
    conn = psycopg.connect(url)
    try:
        conn.execute(
            """INSERT INTO runtime.operation_ledger(
                   tenant_id, operation_id, run_id, logical_step, tool_name, tool_version,
                   target_resource, canonical_args_hash, approval_id, fencing_token, status
               ) VALUES (%s, %s, 'run-1', 'biz_create_ticket:rev1',
                         'biz_create_ticket', '1', 'ticket:ops', %s, NULL, 1, 'in_flight')""",
            (TENANT, operation_id, HASH),
        )
        held.set()
        release.wait(timeout=30)
        if commit:
            conn.commit()
        else:
            conn.rollback()
    finally:
        conn.close()


def _hold_ledger_access_exclusive(
    url: str,
    queued: threading.Event,
    acquired: threading.Event,
    release: threading.Event,
) -> None:
    conn = psycopg.connect(url)
    try:
        queued.set()
        conn.execute("LOCK TABLE runtime.operation_ledger IN ACCESS EXCLUSIVE MODE")
        acquired.set()
        release.wait(timeout=30)
        conn.rollback()
    finally:
        conn.close()


def _ledger_lock_count(url: str, mode: str, *, granted: bool) -> int:
    with psycopg.connect(url) as conn:
        return conn.execute(
            """SELECT count(*) FROM pg_locks l
               JOIN pg_class c ON c.oid = l.relation
               JOIN pg_namespace n ON n.oid = c.relnamespace
              WHERE n.nspname = 'runtime'
                AND c.relname = 'operation_ledger'
                AND l.mode = %s
                AND l.granted = %s""",
            (mode, granted),
        ).fetchone()[0]


async def _wait_for_ledger_lock(
    url: str, mode: str, *, granted: bool, timeout: float = 5.0
) -> None:
    deadline = asyncio.get_running_loop().time() + timeout
    while asyncio.get_running_loop().time() < deadline:
        if await asyncio.to_thread(_ledger_lock_count, url, mode, granted=granted):
            return
        await asyncio.sleep(0.05)
    raise AssertionError(f"timed out waiting for {mode} granted={granted}")


async def _lease_still_valid(url: str) -> bool:
    with psycopg.connect(url) as conn:
        return conn.execute(
            """SELECT lease_until > clock_timestamp()
                 FROM runtime.runs
                WHERE tenant_id=%s AND run_id='run-1'""",
            (TENANT,),
        ).fetchone()[0]


async def _unique_wait_then_requery_under_exclusive_lock(
    ledger_db: str,
    *,
    holder_operation_id: str,
    expire_lease: bool,
) -> BaseException | ReserveDecision:
    if expire_lease:
        _seed(ledger_db, lease_until=datetime.now(UTC) + timedelta(seconds=4))
    held, holder_release = threading.Event(), threading.Event()
    holder = threading.Thread(
        target=_hold_uncommitted_operation,
        args=(ledger_db, held, holder_release),
        kwargs={"operation_id": holder_operation_id, "commit": True},
    )
    holder.start()
    assert held.wait(timeout=5)
    repo = PostgresOperationLedgerRepository(ledger_db)
    task = asyncio.create_task(repo.reserve_once(_request()))
    await _wait_for_lock(ledger_db)

    exclusive_queued, exclusive_acquired, exclusive_release = (
        threading.Event(),
        threading.Event(),
        threading.Event(),
    )
    locker = threading.Thread(
        target=_hold_ledger_access_exclusive,
        args=(ledger_db, exclusive_queued, exclusive_acquired, exclusive_release),
    )
    locker.start()
    assert exclusive_queued.wait(timeout=5)
    await _wait_for_ledger_lock(ledger_db, "AccessExclusiveLock", granted=False)
    if expire_lease:
        assert await _lease_still_valid(ledger_db)
    holder_release.set()
    await asyncio.to_thread(holder.join, 5)
    await _wait_for_ledger_lock(ledger_db, "AccessExclusiveLock", granted=True)
    if expire_lease:
        await _wait_until_pg_time(
            ledger_db,
            """SELECT lease_until <= clock_timestamp()
                 FROM runtime.runs
                WHERE tenant_id=%s AND run_id='run-1'""",
            (TENANT,),
        )
    else:
        assert await _lease_still_valid(ledger_db)
    exclusive_release.set()
    await asyncio.to_thread(locker.join, 5)
    try:
        result = await task
    except Exception as exc:
        return exc
    return result.decision


async def test_lease_expiry_while_waiting_on_approval_lock_rejects_reserve(ledger_db):
    lease_until = datetime.now(UTC) + timedelta(seconds=1.5)
    _seed(ledger_db, lease_until=lease_until)
    held, release = threading.Event(), threading.Event()
    holder = threading.Thread(
        target=_hold_row,
        args=(
            ledger_db,
            "SELECT 1 FROM runtime.approvals WHERE tenant_id=%s AND approval_id=%s FOR UPDATE",
            (TENANT, "appr-1"),
            held,
            release,
        ),
    )
    holder.start()
    assert held.wait(timeout=5)
    repo = PostgresOperationLedgerRepository(ledger_db)
    task = asyncio.create_task(repo.reserve_once(_request()))
    await _wait_for_lock(ledger_db)
    await _sleep_until_expired(lease_until)
    release.set()
    holder.join(timeout=5)
    with pytest.raises(StaleLease):
        await task
    assert _approval_status(ledger_db) == "approved"
    assert _ledger_count(ledger_db) == 0


async def test_lease_expiry_while_waiting_on_run_share_lock_rejects_update(ledger_db):
    repo = PostgresOperationLedgerRepository(ledger_db)
    await repo.reserve_once(_request())
    lease_until = datetime.now(UTC) + timedelta(seconds=1.5)
    _seed(ledger_db, lease_until=lease_until)
    held, release = threading.Event(), threading.Event()
    holder = threading.Thread(
        target=_hold_row,
        args=(
            ledger_db,
            "SELECT 1 FROM runtime.runs WHERE tenant_id=%s AND run_id=%s FOR SHARE",
            (TENANT, "run-1"),
            held,
            release,
        ),
    )
    holder.start()
    assert held.wait(timeout=5)
    task = asyncio.create_task(
        repo.update_status(
            tenant_id=TENANT,
            operation_id="op-1",
            lease_owner="worker-1",
            fencing_token=1,
            expected_statuses=("in_flight",),
            next_status="succeeded",
        )
    )
    await _wait_for_lock(ledger_db)
    await _sleep_until_expired(lease_until)
    release.set()
    holder.join(timeout=5)
    with pytest.raises(StaleLease):
        await task
    row = await repo.get_operation(TENANT, "op-1")
    assert row is not None and row.status == "in_flight"


async def test_reserve_recheck_and_update_status_do_not_deadlock(ledger_db):
    held, release = threading.Event(), threading.Event()
    holder = threading.Thread(
        target=_hold_row,
        args=(
            ledger_db,
            "SELECT 1 FROM runtime.approvals WHERE tenant_id=%s AND approval_id=%s FOR UPDATE",
            (TENANT, "appr-1"),
            held,
            release,
        ),
    )
    holder.start()
    assert held.wait(timeout=5)
    repo = PostgresOperationLedgerRepository(ledger_db)
    competitor = asyncio.create_task(repo.reserve_once(_request()))
    await _wait_for_lock(ledger_db)
    winner = await repo.reserve_once(_request(require_approval=False, approval_id=None))
    assert winner.decision is ReserveDecision.NEW
    update_task = asyncio.create_task(
        repo.update_status(
            tenant_id=TENANT,
            operation_id="op-1",
            lease_owner="worker-1",
            fencing_token=1,
            expected_statuses=("in_flight",),
            next_status="succeeded",
            provider_ref="TKT-op-1",
            result_payload={"ticket_id": "TKT-op-1"},
        )
    )
    await asyncio.sleep(0.2)
    release.set()
    holder.join(timeout=5)
    reserved, updated = await asyncio.gather(competitor, update_task)
    assert reserved.decision in {ReserveDecision.RECONCILE, ReserveDecision.REUSE}
    assert updated.status == "succeeded"
    row = await repo.get_operation(TENANT, "op-1")
    assert row is not None and row.status == "succeeded"


async def test_lease_expiry_after_unique_insert_wait_rolls_back_reserve(ledger_db):
    lease_until = datetime.now(UTC) + timedelta(seconds=2)
    _seed(ledger_db, lease_until=lease_until)
    held, release = threading.Event(), threading.Event()
    holder = threading.Thread(
        target=_hold_uncommitted_logical_step,
        args=(ledger_db, held, release),
    )
    holder.start()
    assert held.wait(timeout=5)
    repo = PostgresOperationLedgerRepository(ledger_db)
    task = asyncio.create_task(repo.reserve_once(_request()))
    await _wait_for_lock(ledger_db)
    await _wait_until_pg_time(
        ledger_db,
        """SELECT lease_until <= clock_timestamp()
             FROM runtime.runs
            WHERE tenant_id=%s AND run_id='run-1'""",
        (TENANT,),
    )
    release.set()
    holder.join(timeout=5)
    with pytest.raises(StaleLease):
        await task
    assert _approval_status(ledger_db) == "approved"
    assert _ledger_count(ledger_db) == 0


async def test_unique_logical_step_wait_holder_commit_expired_lease_raises_stale(ledger_db):
    lease_until = datetime.now(UTC) + timedelta(seconds=2)
    _seed(ledger_db, lease_until=lease_until)
    held, release = threading.Event(), threading.Event()
    holder = threading.Thread(
        target=_hold_uncommitted_logical_step,
        args=(ledger_db, held, release),
        kwargs={"commit": True},
    )
    holder.start()
    assert held.wait(timeout=5)
    repo = PostgresOperationLedgerRepository(ledger_db)
    task = asyncio.create_task(repo.reserve_once(_request()))
    await _wait_for_lock(ledger_db)
    await _wait_until_pg_time(
        ledger_db,
        """SELECT lease_until <= clock_timestamp()
             FROM runtime.runs
            WHERE tenant_id=%s AND run_id='run-1'""",
        (TENANT,),
    )
    release.set()
    holder.join(timeout=5)
    with pytest.raises(StaleLease):
        await task
    assert _approval_status(ledger_db) == "approved"
    assert _ledger_count(ledger_db) == 1


async def test_unique_logical_step_wait_holder_commit_live_lease_raises_conflict(ledger_db):
    held, release = threading.Event(), threading.Event()
    holder = threading.Thread(
        target=_hold_uncommitted_logical_step,
        args=(ledger_db, held, release),
        kwargs={"commit": True},
    )
    holder.start()
    assert held.wait(timeout=5)
    repo = PostgresOperationLedgerRepository(ledger_db)
    task = asyncio.create_task(repo.reserve_once(_request()))
    await _wait_for_lock(ledger_db)
    release.set()
    holder.join(timeout=5)
    with pytest.raises(VersionConflict) as exc:
        await task
    assert "logical_step already reserved" in str(exc.value)
    assert _approval_status(ledger_db) == "approved"
    assert _ledger_count(ledger_db) == 1


async def test_lease_expiry_while_update_waits_on_ledger_share_lock_rejects_write(ledger_db):
    repo = PostgresOperationLedgerRepository(ledger_db)
    await repo.reserve_once(_request())
    lease_until = datetime.now(UTC) + timedelta(seconds=2)
    _seed(ledger_db, lease_until=lease_until)
    held, release = threading.Event(), threading.Event()
    holder = threading.Thread(
        target=_hold_ledger_share_lock,
        args=(ledger_db, held, release),
    )
    holder.start()
    assert held.wait(timeout=5)
    task = asyncio.create_task(
        repo.update_status(
            tenant_id=TENANT,
            operation_id="op-1",
            lease_owner="worker-1",
            fencing_token=1,
            expected_statuses=("in_flight",),
            next_status="succeeded",
        )
    )
    await _wait_for_lock(ledger_db)
    await _wait_until_pg_time(
        ledger_db,
        """SELECT lease_until <= clock_timestamp()
             FROM runtime.runs
            WHERE tenant_id=%s AND run_id='run-1'""",
        (TENANT,),
    )
    release.set()
    holder.join(timeout=5)
    with pytest.raises(StaleLease):
        await task
    row = await repo.get_operation(TENANT, "op-1")
    assert row is not None and row.status == "in_flight"


async def test_approval_expiry_while_waiting_on_approval_lock_reports_expired(ledger_db):
    expires_at = datetime.now(UTC) + timedelta(seconds=2)
    with psycopg.connect(ledger_db, autocommit=True) as conn:
        conn.execute(
            """UPDATE runtime.approvals SET expires_at=%s
               WHERE tenant_id=%s AND approval_id='appr-1'""",
            (expires_at, TENANT),
        )
    held, release = threading.Event(), threading.Event()
    holder = threading.Thread(
        target=_hold_row,
        args=(
            ledger_db,
            "SELECT 1 FROM runtime.approvals WHERE tenant_id=%s AND approval_id=%s FOR UPDATE",
            (TENANT, "appr-1"),
            held,
            release,
        ),
    )
    holder.start()
    assert held.wait(timeout=5)
    repo = PostgresOperationLedgerRepository(ledger_db)
    task = asyncio.create_task(repo.reserve_once(_request()))
    await _wait_for_lock(ledger_db)
    await _wait_until_pg_time(
        ledger_db,
        """SELECT expires_at <= clock_timestamp()
             FROM runtime.approvals
            WHERE tenant_id=%s AND approval_id='appr-1'""",
        (TENANT,),
    )
    release.set()
    holder.join(timeout=5)
    with pytest.raises(ApprovalMismatch) as exc:
        await task
    assert exc.value.detail["reason"] == "approval_expired"
    assert _approval_status(ledger_db) == "approved"
    assert _ledger_count(ledger_db) == 0


@pytest.mark.parametrize(
    "holder_operation_id",
    ["op-blocker", "op-1"],
)
async def test_unique_conflict_requery_wait_expired_lease_raises_stale(
    ledger_db, holder_operation_id
):
    outcome = await _unique_wait_then_requery_under_exclusive_lock(
        ledger_db,
        holder_operation_id=holder_operation_id,
        expire_lease=True,
    )
    assert isinstance(outcome, StaleLease)
    assert _approval_status(ledger_db) == "approved"
    assert _ledger_count(ledger_db) == 1


async def test_unique_conflict_requery_wait_live_lease_logical_step_conflicts(ledger_db):
    outcome = await _unique_wait_then_requery_under_exclusive_lock(
        ledger_db,
        holder_operation_id="op-blocker",
        expire_lease=False,
    )
    assert isinstance(outcome, VersionConflict)
    assert "logical_step already reserved" in str(outcome)
    assert _approval_status(ledger_db) == "approved"
    assert _ledger_count(ledger_db) == 1


async def test_unique_conflict_requery_wait_live_lease_same_operation_reconciles(ledger_db):
    outcome = await _unique_wait_then_requery_under_exclusive_lock(
        ledger_db,
        holder_operation_id="op-1",
        expire_lease=False,
    )
    assert outcome is ReserveDecision.RECONCILE
    assert _approval_status(ledger_db) == "approved"
    assert _ledger_count(ledger_db) == 1


def _seed_second_run(
    url: str,
    *,
    lease_until: datetime | None = None,
    operation_id: str = "op-2",
    expires_at: datetime | None = None,
) -> None:
    until = lease_until or (datetime.now(UTC) + timedelta(minutes=5))
    expiry = expires_at or (datetime.now(UTC) + timedelta(hours=1))
    with psycopg.connect(url, autocommit=True) as conn:
        conn.execute(
            """INSERT INTO runtime.runs(
                   tenant_id, run_id, principal_id, status, lease_owner, lease_until, fencing_token
               ) VALUES (%s, 'run-2', %s, 'running', 'worker-2', %s, 1)
               ON CONFLICT (tenant_id, run_id) DO UPDATE
                 SET status='running', lease_owner='worker-2',
                     lease_until=EXCLUDED.lease_until, fencing_token=1""",
            (TENANT, PRINCIPAL, until),
        )
        conn.execute(
            """INSERT INTO runtime.approvals(
                   tenant_id, approval_id, run_id, principal_id, tool_name, tool_version,
                   target_resource, canonical_args_hash, operation_id, status, expires_at
               ) VALUES (%s, 'appr-2', 'run-2', %s, 'biz_create_ticket', '1',
                         'ticket:ops', %s, %s, 'approved', %s)
               ON CONFLICT (tenant_id, approval_id) DO UPDATE
                 SET status='approved', expires_at=EXCLUDED.expires_at,
                     operation_id=EXCLUDED.operation_id, run_id='run-2'""",
            (TENANT, PRINCIPAL, HASH, operation_id, expiry),
        )


async def test_occupied_foreign_operation_id_respects_approval_status(ledger_db):
    repo = PostgresOperationLedgerRepository(ledger_db)
    first = await repo.reserve_once(_request())
    await repo.update_status(
        tenant_id=TENANT,
        operation_id="op-1",
        lease_owner="worker-1",
        fencing_token=1,
        expected_statuses=("in_flight",),
        next_status="succeeded",
        provider_ref="TKT-op-1",
        result_payload={"ticket_id": "TKT-op-1"},
    )
    assert first.operation.status == "in_flight"
    _seed_second_run(ledger_db)
    with pytest.raises(ApprovalMismatch) as before:
        await repo.reserve_once(
            _request(
                run_id="run-2",
                operation_id="op-1",
                approval_id="appr-2",
                lease_owner="worker-2",
            )
        )
    assert before.value.detail["reason"] == "operation_id_mismatch"
    assert _approval_status(ledger_db, "appr-2") == "approved"
    reserved = await repo.reserve_once(
        _request(
            run_id="run-2",
            operation_id="op-2",
            approval_id="appr-2",
            lease_owner="worker-2",
        )
    )
    assert reserved.decision is ReserveDecision.NEW
    assert _approval_status(ledger_db, "appr-2") == "consumed"
    with pytest.raises(ApprovalMismatch) as after:
        await repo.reserve_once(
            _request(
                run_id="run-2",
                operation_id="op-1",
                approval_id="appr-2",
                lease_owner="worker-2",
            )
        )
    assert after.value.detail["reason"] == "approval_not_approved"
    assert _approval_status(ledger_db, "appr-2") == "consumed"
    original = await repo.get_operation(TENANT, "op-2")
    assert original is not None and original.status == "in_flight"
    occupied = await repo.get_operation(TENANT, "op-1")
    assert occupied is not None and occupied.status == "succeeded"


async def test_occupied_foreign_id_concurrent_reserves_do_not_deadlock(ledger_db):
    repo = PostgresOperationLedgerRepository(ledger_db)
    _seed_second_run(ledger_db)
    held, release = threading.Event(), threading.Event()
    holder = threading.Thread(
        target=_hold_row,
        args=(
            ledger_db,
            "SELECT 1 FROM runtime.approvals WHERE tenant_id=%s AND approval_id=%s FOR UPDATE",
            (TENANT, "appr-2"),
            held,
            release,
        ),
    )
    holder.start()
    assert held.wait(timeout=5)
    first = asyncio.create_task(
        repo.reserve_once(
            _request(
                run_id="run-2",
                operation_id="op-1",
                approval_id="appr-2",
                lease_owner="worker-2",
            )
        )
    )
    await _wait_for_lock(ledger_db)
    reserved = await repo.reserve_once(_request())
    assert reserved.decision is ReserveDecision.NEW
    second = asyncio.create_task(
        repo.reserve_once(
            _request(
                run_id="run-2",
                operation_id="op-1",
                approval_id="appr-2",
                lease_owner="worker-2",
            )
        )
    )
    deadline = asyncio.get_running_loop().time() + 5
    while asyncio.get_running_loop().time() < deadline:
        if await asyncio.to_thread(_waiting_lock_count, ledger_db) >= 2:
            break
        await asyncio.sleep(0.05)
    else:
        raise AssertionError("timed out waiting for both run-2 reserves to block")
    release.set()
    holder.join(timeout=5)
    results = await asyncio.gather(first, second, return_exceptions=True)
    assert all(isinstance(item, ApprovalMismatch) for item in results)
    assert {item.detail["reason"] for item in results} == {"operation_id_mismatch"}
    assert _approval_status(ledger_db, "appr-2") == "approved"
    occupied = await repo.get_operation(TENANT, "op-1")
    assert occupied is not None and occupied.run_id == "run-1"


async def test_occupied_foreign_id_approval_expiry_after_ledger_lock_reports_expired(ledger_db):
    repo = PostgresOperationLedgerRepository(ledger_db)
    await repo.reserve_once(_request())
    expires_at = datetime.now(UTC) + timedelta(seconds=2)
    _seed_second_run(ledger_db, expires_at=expires_at)
    held, release = threading.Event(), threading.Event()
    holder = threading.Thread(
        target=_hold_row,
        args=(
            ledger_db,
            """SELECT 1 FROM runtime.operation_ledger
               WHERE tenant_id=%s AND operation_id=%s FOR UPDATE""",
            (TENANT, "op-1"),
            held,
            release,
        ),
    )
    holder.start()
    assert held.wait(timeout=5)
    task = asyncio.create_task(
        repo.reserve_once(
            _request(
                run_id="run-2",
                operation_id="op-1",
                approval_id="appr-2",
                lease_owner="worker-2",
            )
        )
    )
    await _wait_for_lock(ledger_db)
    await _wait_until_pg_time(
        ledger_db,
        """SELECT expires_at <= clock_timestamp()
             FROM runtime.approvals
            WHERE tenant_id=%s AND approval_id='appr-2'""",
        (TENANT,),
    )
    with psycopg.connect(ledger_db) as conn:
        lease_valid = conn.execute(
            """SELECT lease_until > clock_timestamp()
                 FROM runtime.runs
                WHERE tenant_id=%s AND run_id='run-2'""",
            (TENANT,),
        ).fetchone()[0]
    assert lease_valid
    release.set()
    holder.join(timeout=5)
    with pytest.raises(ApprovalMismatch) as exc:
        await task
    assert exc.value.detail["reason"] == "approval_expired"
    assert _approval_status(ledger_db, "appr-2") == "approved"
    occupied = await repo.get_operation(TENANT, "op-1")
    assert occupied is not None and occupied.run_id == "run-1"


def _hold_approvals_access_exclusive(
    url: str,
    queued: threading.Event,
    acquired: threading.Event,
    release: threading.Event,
) -> None:
    conn = psycopg.connect(url)
    try:
        queued.set()
        conn.execute("LOCK TABLE runtime.approvals IN ACCESS EXCLUSIVE MODE")
        acquired.set()
        release.wait(timeout=30)
        conn.rollback()
    finally:
        conn.close()


def _approvals_lock_count(url: str, mode: str, *, granted: bool) -> int:
    with psycopg.connect(url) as conn:
        return conn.execute(
            """SELECT count(*) FROM pg_locks l
               JOIN pg_class c ON c.oid = l.relation
               JOIN pg_namespace n ON n.oid = c.relnamespace
              WHERE n.nspname = 'runtime'
                AND c.relname = 'approvals'
                AND l.mode = %s
                AND l.granted = %s""",
            (mode, granted),
        ).fetchone()[0]


async def _wait_for_approvals_lock(
    url: str, mode: str, *, granted: bool, timeout: float = 5.0
) -> None:
    deadline = asyncio.get_running_loop().time() + timeout
    while asyncio.get_running_loop().time() < deadline:
        if await asyncio.to_thread(_approvals_lock_count, url, mode, granted=granted):
            return
        await asyncio.sleep(0.05)
    raise AssertionError(f"timed out waiting for approvals {mode} granted={granted}")


async def test_unique_conflict_approval_wait_expired_lease_raises_stale(ledger_db):
    lease_until = datetime.now(UTC) + timedelta(seconds=4)
    _seed_second_run(ledger_db, lease_until=lease_until, operation_id="op-1")
    held, holder_release = threading.Event(), threading.Event()
    holder = threading.Thread(
        target=_hold_uncommitted_operation,
        args=(ledger_db, held, holder_release),
        kwargs={"operation_id": "op-1", "commit": True},
    )
    holder.start()
    assert held.wait(timeout=5)
    repo = PostgresOperationLedgerRepository(ledger_db)
    task = asyncio.create_task(
        repo.reserve_once(
            _request(
                run_id="run-2",
                operation_id="op-1",
                approval_id="appr-2",
                lease_owner="worker-2",
            )
        )
    )
    await _wait_for_lock(ledger_db)

    exclusive_queued, exclusive_acquired, exclusive_release = (
        threading.Event(),
        threading.Event(),
        threading.Event(),
    )
    locker = threading.Thread(
        target=_hold_approvals_access_exclusive,
        args=(ledger_db, exclusive_queued, exclusive_acquired, exclusive_release),
    )
    locker.start()
    assert exclusive_queued.wait(timeout=5)
    await _wait_for_approvals_lock(ledger_db, "AccessExclusiveLock", granted=False)
    holder_release.set()
    await asyncio.to_thread(holder.join, 5)
    await _wait_for_approvals_lock(ledger_db, "AccessExclusiveLock", granted=True)
    await _wait_until_pg_time(
        ledger_db,
        """SELECT lease_until <= clock_timestamp()
             FROM runtime.runs
            WHERE tenant_id=%s AND run_id='run-2'""",
        (TENANT,),
    )
    exclusive_release.set()
    await asyncio.to_thread(locker.join, 5)
    with pytest.raises(StaleLease):
        await task
    assert _approval_status(ledger_db, "appr-2") == "approved"
    occupied = await repo.get_operation(TENANT, "op-1")
    assert occupied is not None and occupied.run_id == "run-1"
    assert _ledger_count(ledger_db) == 1


async def test_occupied_foreign_id_lease_expiry_after_approval_wait_is_stale(ledger_db):
    repo = PostgresOperationLedgerRepository(ledger_db)
    await repo.reserve_once(_request())
    lease_until = datetime.now(UTC) + timedelta(seconds=1.5)
    _seed_second_run(ledger_db, lease_until=lease_until)
    held, release = threading.Event(), threading.Event()
    holder = threading.Thread(
        target=_hold_row,
        args=(
            ledger_db,
            "SELECT 1 FROM runtime.approvals WHERE tenant_id=%s AND approval_id=%s FOR UPDATE",
            (TENANT, "appr-2"),
            held,
            release,
        ),
    )
    holder.start()
    assert held.wait(timeout=5)
    task = asyncio.create_task(
        repo.reserve_once(
            _request(
                run_id="run-2",
                operation_id="op-1",
                approval_id="appr-2",
                lease_owner="worker-2",
            )
        )
    )
    await _wait_for_lock(ledger_db)
    await _sleep_until_expired(lease_until)
    release.set()
    holder.join(timeout=5)
    with pytest.raises(StaleLease):
        await task
    assert _approval_status(ledger_db, "appr-2") == "approved"
    occupied = await repo.get_operation(TENANT, "op-1")
    assert occupied is not None and occupied.run_id == "run-1"
    assert occupied.status == "in_flight"


async def test_read_only_blocks_writes(ledger_db):
    writable = PostgresOperationLedgerRepository(ledger_db)
    await writable.reserve_once(_request())
    readonly = PostgresOperationLedgerRepository(ledger_db, read_only=True)
    assert (await readonly.get_operation(TENANT, "op-1")).status == "in_flight"
    with pytest.raises(ReplayBlocked):
        await readonly.reserve_once(_request(operation_id="op-9"))
    with pytest.raises(ReplayBlocked):
        await readonly.update_status(
            tenant_id=TENANT,
            operation_id="op-1",
            lease_owner="worker-1",
            fencing_token=1,
            expected_statuses=("in_flight",),
            next_status="succeeded",
        )
