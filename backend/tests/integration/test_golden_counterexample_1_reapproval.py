import asyncio
import threading
from dataclasses import replace
from datetime import UTC, datetime, timedelta

import psycopg
import pytest
from psycopg.types.json import Jsonb

from nexa.composition import NexaSettings
from nexa.composition.wiring import build_container, wire_worker
from nexa.contracts.run import RunStatus
from nexa.contracts.security import SecurityContext
from nexa.l6_adapters.connectors import FaultInjectableTicketConnector

pytestmark = pytest.mark.integration

TN = "default"
OWNER = "ops-owner"
ARGS = {"project_key": "ops", "title": "Printer", "priority": "high"}


APPROVER = "ops-approver"


def _ctx() -> SecurityContext:
    now = datetime.now(UTC)
    return SecurityContext(
        TN,
        OWNER,
        OWNER,
        frozenset({"employee"}),
        frozenset({"biz:ticket:write", "runs:write"}),
        frozenset(),
        "request-test",
        now,
        now + timedelta(hours=1),
    )


def _approver_ctx() -> SecurityContext:
    now = datetime.now(UTC)
    return SecurityContext(
        TN,
        APPROVER,
        APPROVER,
        frozenset({"admin"}),
        frozenset({"approvals:decide"}),
        frozenset(),
        "request-test",
        now,
        now + timedelta(hours=1),
    )


def _seed(url: str) -> None:
    with psycopg.connect(url) as conn:
        conn.execute(
            """INSERT INTO control.principals
               (tenant_id, principal_id, principal_kind, username, username_key,
                password_hash, scopes)
               VALUES (%s,%s,'user',%s,%s,'unused', ARRAY['biz:ticket:write','runs:write'])
               ON CONFLICT DO NOTHING""",
            (TN, OWNER, OWNER, OWNER),
        )
        rules = conn.execute(
            "SELECT rules_jsonb FROM control.policies WHERE tenant_id=%s AND active", (TN,)
        ).fetchone()[0]
        rules["rules"].append(
            {
                "effect": "allow",
                "roles": ["*"],
                "actions": ["tool:execute:biz_create_ticket"],
                "resources": ["*"],
            }
        )
        conn.execute(
            "UPDATE control.policies SET rules_jsonb=%s WHERE tenant_id=%s AND active",
            (Jsonb(rules), TN),
        )


def _worker(url: str, connector: FaultInjectableTicketConnector):
    return build_container("worker", NexaSettings(database_url=url), biz_write=connector)


async def _interrupt_id(outcome) -> str:
    event = next(item for item in outcome.events if item.event_type == "approval.requested")
    return event.payload["interrupt_id"]


async def _decide(container, run_id, outcome, decision="approved"):
    return await container.run_service.submit_approval_decision(
        _approver_ctx(),
        run_id=run_id,
        approval_id=outcome.approval_id,
        decision=decision,
        expected_state_version=outcome.new_state_version,
        interrupt_id=await _interrupt_id(outcome),
    )


def _start(url: str, connector: FaultInjectableTicketConnector, hook=None):
    worker = _worker(url, connector)
    if hook is not None:
        worker.run_service.scenario_registry["business_ops"]["1"]._replan_hook = hook
    return worker


def _approval_status(url: str, approval_id: str) -> str:
    with psycopg.connect(url) as conn:
        return conn.execute(
            "SELECT status FROM runtime.approvals WHERE tenant_id=%s AND approval_id=%s",
            (TN, approval_id),
        ).fetchone()[0]


def _latest_operation_id(url: str, run_id: str) -> str:
    with psycopg.connect(url) as conn:
        return conn.execute(
            """SELECT operation_id FROM runtime.approvals
               WHERE tenant_id=%s AND run_id=%s ORDER BY created_at DESC LIMIT 1""",
            (TN, run_id),
        ).fetchone()[0]


@pytest.mark.parametrize(
    ("hook", "expire", "old_status"),
    [
        (
            lambda plan, rev: (
                replace(plan, arguments={**plan.arguments, "title": "Changed"})
                if rev == 1
                else plan
            ),
            False,
            "invalidated",
        ),
        (
            lambda plan, rev: (
                replace(
                    plan,
                    target_resource="ticket:other",
                    arguments={**plan.arguments, "project_key": "other"},
                )
                if rev == 1
                else plan
            ),
            False,
            "invalidated",
        ),
        (
            lambda plan, rev: (
                replace(plan, operation_id=f"{plan.operation_id}-replay") if rev == 1 else plan
            ),
            False,
            "invalidated",
        ),
        (None, True, "expired"),
    ],
    ids=["tamper-args", "tamper-target", "swap-operation-id", "expired"],
)
async def test_golden_counterexample_1_reapproval_paths(migrated_temp_db, hook, expire, old_status):
    url = migrated_temp_db
    _seed(url)
    connector = FaultInjectableTicketConnector()
    worker = _start(url, connector, hook)
    async with worker.worker_runtime.open():
        created = await worker.run_service.create_run(
            _ctx(), scene_id="business_ops", input_payload=ARGS
        )
        run_id = created.run.run_id
        waiting = await worker.run_service.advance_run(
            TN, run_id, owner_id="worker-1", expected_state_version=0
        )
        assert waiting.status is RunStatus.WAITING_APPROVAL
        assert connector.send_count == 0
        first_approval = waiting.approval_id
        queued = await _decide(worker, run_id, waiting)
        if expire:
            with psycopg.connect(url) as conn:
                conn.execute(
                    """UPDATE runtime.approvals
                       SET expires_at=clock_timestamp()-interval '1 second'
                       WHERE tenant_id=%s AND approval_id=%s""",
                    (TN, first_approval),
                )
        reapproval = await worker.run_service.advance_run(
            TN, run_id, owner_id="worker-2", expected_state_version=queued.new_state_version
        )
        assert reapproval.status is RunStatus.WAITING_APPROVAL
        assert connector.send_count == 0
        assert _approval_status(url, first_approval) == old_status
        assert _latest_operation_id(url, run_id).endswith(":rev2")
        queued_b = await _decide(worker, run_id, reapproval)
        done = await worker.run_service.advance_run(
            TN, run_id, owner_id="worker-3", expected_state_version=queued_b.new_state_version
        )
        assert done.status is RunStatus.SUCCEEDED
        assert connector.send_count == 1


async def test_occupied_foreign_operation_id_before_consume_reapproves(migrated_temp_db):
    url = migrated_temp_db
    _seed(url)
    connector = FaultInjectableTicketConnector()
    worker = _start(url, connector)
    async with worker.worker_runtime.open():
        created_a = await worker.run_service.create_run(
            _ctx(), scene_id="business_ops", input_payload=ARGS
        )
        run_a = created_a.run.run_id
        waiting_a = await worker.run_service.advance_run(
            TN, run_a, owner_id="worker-a", expected_state_version=0
        )
        queued_a = await _decide(worker, run_a, waiting_a)
        done_a = await worker.run_service.advance_run(
            TN, run_a, owner_id="worker-a", expected_state_version=queued_a.new_state_version
        )
        assert done_a.status is RunStatus.SUCCEEDED
        occupied_id = f"op:{run_a}:biz_create_ticket:rev1"
        assert connector.send_count == 1

        created_b = await worker.run_service.create_run(
            _ctx(), scene_id="business_ops", input_payload=ARGS
        )
        run_b = created_b.run.run_id
        waiting_b = await worker.run_service.advance_run(
            TN, run_b, owner_id="worker-b", expected_state_version=0
        )
        first_approval = waiting_b.approval_id
        queued_b = await _decide(worker, run_b, waiting_b)
        worker.run_service.scenario_registry["business_ops"]["1"]._replan_hook = lambda plan, rev: (
            replace(plan, operation_id=occupied_id) if rev == 1 else plan
        )
        reapproval = await worker.run_service.advance_run(
            TN, run_b, owner_id="worker-b", expected_state_version=queued_b.new_state_version
        )
        assert reapproval.status is RunStatus.WAITING_APPROVAL
        assert connector.send_count == 1
        assert _approval_status(url, first_approval) == "invalidated"
        assert _latest_operation_id(url, run_b).endswith(":rev2")
        with psycopg.connect(url) as conn:
            ledger_b = conn.execute(
                "SELECT count(*) FROM runtime.operation_ledger WHERE tenant_id=%s AND run_id=%s",
                (TN, run_b),
            ).fetchone()[0]
            occupied_status = conn.execute(
                """SELECT status FROM runtime.operation_ledger
                   WHERE tenant_id=%s AND operation_id=%s""",
                (TN, occupied_id),
            ).fetchone()[0]
        assert ledger_b == 0
        assert occupied_status == "succeeded"


def _hold_ledger_row(
    url: str, operation_id: str, held: threading.Event, release: threading.Event
) -> None:
    with psycopg.connect(url) as conn:
        conn.execute(
            """SELECT 1 FROM runtime.operation_ledger
               WHERE tenant_id=%s AND operation_id=%s FOR UPDATE""",
            (TN, operation_id),
        )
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


async def _wait_until_pg_time(url: str, sql: str, params: tuple, timeout: float = 8.0) -> None:
    deadline = asyncio.get_running_loop().time() + timeout
    while asyncio.get_running_loop().time() < deadline:
        with psycopg.connect(url) as conn:
            if conn.execute(sql, params).fetchone()[0]:
                return
        await asyncio.sleep(0.05)
    raise AssertionError("timed out waiting for PostgreSQL clock")


async def test_occupied_foreign_id_ledger_lock_wait_expires_old_approval(migrated_temp_db):
    url = migrated_temp_db
    _seed(url)
    connector = FaultInjectableTicketConnector()
    worker = _start(url, connector)
    async with worker.worker_runtime.open():
        created_a = await worker.run_service.create_run(
            _ctx(), scene_id="business_ops", input_payload=ARGS
        )
        run_a = created_a.run.run_id
        waiting_a = await worker.run_service.advance_run(
            TN, run_a, owner_id="worker-a", expected_state_version=0
        )
        queued_a = await _decide(worker, run_a, waiting_a)
        done_a = await worker.run_service.advance_run(
            TN, run_a, owner_id="worker-a", expected_state_version=queued_a.new_state_version
        )
        assert done_a.status is RunStatus.SUCCEEDED
        occupied_id = f"op:{run_a}:biz_create_ticket:rev1"
        assert connector.send_count == 1

        created_b = await worker.run_service.create_run(
            _ctx(), scene_id="business_ops", input_payload=ARGS
        )
        run_b = created_b.run.run_id
        waiting_b = await worker.run_service.advance_run(
            TN, run_b, owner_id="worker-b", expected_state_version=0
        )
        first_approval = waiting_b.approval_id
        queued_b = await _decide(worker, run_b, waiting_b)
        expires_at = datetime.now(UTC) + timedelta(seconds=2)
        with psycopg.connect(url, autocommit=True) as conn:
            conn.execute(
                """UPDATE runtime.approvals SET expires_at=%s
                   WHERE tenant_id=%s AND approval_id=%s""",
                (expires_at, TN, first_approval),
            )
        worker.run_service.scenario_registry["business_ops"]["1"]._replan_hook = lambda plan, rev: (
            replace(plan, operation_id=occupied_id) if rev == 1 else plan
        )
        held, release = threading.Event(), threading.Event()
        holder = threading.Thread(
            target=_hold_ledger_row,
            args=(url, occupied_id, held, release),
        )
        holder.start()
        assert held.wait(timeout=5)
        task = asyncio.create_task(
            worker.run_service.advance_run(
                TN, run_b, owner_id="worker-b", expected_state_version=queued_b.new_state_version
            )
        )
        await _wait_for_lock(url)
        await _wait_until_pg_time(
            url,
            """SELECT expires_at <= clock_timestamp()
                 FROM runtime.approvals
                WHERE tenant_id=%s AND approval_id=%s""",
            (TN, first_approval),
        )
        with psycopg.connect(url) as conn:
            lease_valid = conn.execute(
                """SELECT lease_until > clock_timestamp()
                     FROM runtime.runs
                    WHERE tenant_id=%s AND run_id=%s""",
                (TN, run_b),
            ).fetchone()[0]
        assert lease_valid
        release.set()
        holder.join(timeout=5)
        reapproval = await task
        assert reapproval.status is RunStatus.WAITING_APPROVAL
        assert connector.send_count == 1
        assert _approval_status(url, first_approval) == "expired"
        assert _latest_operation_id(url, run_b).endswith(":rev2")
        with psycopg.connect(url) as conn:
            events = [
                row[0]
                for row in conn.execute(
                    """SELECT event_type FROM runtime.run_events
                       WHERE tenant_id=%s AND run_id=%s
                         AND event_type IN ('approval.expired', 'approval.invalidated')
                       ORDER BY seq""",
                    (TN, run_b),
                )
            ]
            ledger_b = conn.execute(
                "SELECT count(*) FROM runtime.operation_ledger WHERE tenant_id=%s AND run_id=%s",
                (TN, run_b),
            ).fetchone()[0]
            occupied_status = conn.execute(
                """SELECT status FROM runtime.operation_ledger
                   WHERE tenant_id=%s AND operation_id=%s""",
                (TN, occupied_id),
            ).fetchone()[0]
        assert events == ["approval.expired"]
        assert ledger_b == 0
        assert occupied_status == "succeeded"


async def test_interrupt_mismatch_and_rejection_fail_without_writes(migrated_temp_db):
    url = migrated_temp_db
    _seed(url)
    connector = FaultInjectableTicketConnector()
    worker = _start(url, connector)
    async with worker.worker_runtime.open():
        created = await worker.run_service.create_run(
            _ctx(), scene_id="business_ops", input_payload=ARGS
        )
        run_id = created.run.run_id
        waiting = await worker.run_service.advance_run(
            TN, run_id, owner_id="worker-1", expected_state_version=0
        )
        queued = await _decide(worker, run_id, waiting, decision="rejected")
        rejected = await worker.run_service.advance_run(
            TN, run_id, owner_id="worker-2", expected_state_version=queued.new_state_version
        )
        assert rejected.status is RunStatus.FAILED
        run = await worker.run_store.get_run(TN, run_id)
        assert run is not None
        assert connector.send_count == 0
        with psycopg.connect(url) as conn:
            payload = conn.execute(
                """SELECT payload_jsonb FROM runtime.run_events
                   WHERE tenant_id=%s AND run_id=%s AND event_type='run.failed'""",
                (TN, run_id),
            ).fetchone()[0]
        assert payload["error_code"] == "approval_rejected"

    connector = FaultInjectableTicketConnector()
    worker = _start(url, connector)
    async with worker.worker_runtime.open():
        created = await worker.run_service.create_run(
            _ctx(), scene_id="business_ops", input_payload=ARGS
        )
        run_id = created.run.run_id
        waiting = await worker.run_service.advance_run(
            TN, run_id, owner_id="worker-1", expected_state_version=0
        )
        queued = await _decide(worker, run_id, waiting)
        with psycopg.connect(url) as conn:
            conn.execute(
                """UPDATE runtime.run_signals SET interrupt_id='mismatched'
                   WHERE tenant_id=%s AND run_id=%s AND consumed_at IS NULL""",
                (TN, run_id),
            )
        failed = await worker.run_service.advance_run(
            TN, run_id, owner_id="worker-2", expected_state_version=queued.new_state_version
        )
        assert failed.status is RunStatus.FAILED
        assert connector.send_count == 0
        with psycopg.connect(url) as conn:
            payload = conn.execute(
                """SELECT payload_jsonb FROM runtime.run_events
                   WHERE tenant_id=%s AND run_id=%s AND event_type='run.failed'""",
                (TN, run_id),
            ).fetchone()[0]
        assert payload["error_code"] == "approval_mismatch"


async def test_target_resource_only_tamper_requires_reapproval(migrated_temp_db):
    url = migrated_temp_db
    _seed(url)
    connector = FaultInjectableTicketConnector()
    worker = _start(
        url,
        connector,
        lambda plan, rev: replace(plan, target_resource="ticket:other") if rev == 1 else plan,
    )
    async with worker.worker_runtime.open():
        created = await worker.run_service.create_run(
            _ctx(), scene_id="business_ops", input_payload=ARGS
        )
        run_id = created.run.run_id
        waiting = await worker.run_service.advance_run(
            TN, run_id, owner_id="worker-1", expected_state_version=0
        )
        first_approval = waiting.approval_id
        queued = await _decide(worker, run_id, waiting)
        reapproval = await worker.run_service.advance_run(
            TN, run_id, owner_id="worker-2", expected_state_version=queued.new_state_version
        )
        assert reapproval.status is RunStatus.WAITING_APPROVAL
        assert connector.send_count == 0
        assert _approval_status(url, first_approval) == "invalidated"
        assert _latest_operation_id(url, run_id).endswith(":rev2")
        with psycopg.connect(url) as conn:
            new_approval = conn.execute(
                """SELECT target_resource, operation_id FROM runtime.approvals
                   WHERE tenant_id=%s AND run_id=%s
                   ORDER BY created_at DESC LIMIT 1""",
                (TN, run_id),
            ).fetchone()
            ledger = conn.execute(
                "SELECT count(*) FROM runtime.operation_ledger WHERE tenant_id=%s AND run_id=%s",
                (TN, run_id),
            ).fetchone()[0]
            run_status = conn.execute(
                "SELECT status FROM runtime.runs WHERE tenant_id=%s AND run_id=%s",
                (TN, run_id),
            ).fetchone()[0]
        assert new_approval[0] == "ticket:ops"
        assert new_approval[1].endswith(":rev2")
        assert ledger == 0
        assert run_status == "waiting_approval"
        queued_b = await _decide(worker, run_id, reapproval)
        done = await worker.run_service.advance_run(
            TN, run_id, owner_id="worker-3", expected_state_version=queued_b.new_state_version
        )
        assert done.status is RunStatus.SUCCEEDED
        assert connector.send_count == 1


async def test_approval_target_resource_mismatch_requires_reapproval(migrated_temp_db):
    url = migrated_temp_db
    _seed(url)
    connector = FaultInjectableTicketConnector()
    worker = _start(url, connector)
    async with worker.worker_runtime.open():
        created = await worker.run_service.create_run(
            _ctx(), scene_id="business_ops", input_payload=ARGS
        )
        run_id = created.run.run_id
        waiting = await worker.run_service.advance_run(
            TN, run_id, owner_id="worker-1", expected_state_version=0
        )
        first_approval = waiting.approval_id
        queued = await _decide(worker, run_id, waiting)
        with psycopg.connect(url) as conn:
            conn.execute(
                """UPDATE runtime.approvals SET target_resource=%s
                   WHERE tenant_id=%s AND approval_id=%s""",
                ("ticket:other", TN, first_approval),
            )
        reapproval = await worker.run_service.advance_run(
            TN, run_id, owner_id="worker-2", expected_state_version=queued.new_state_version
        )
        assert reapproval.status is RunStatus.WAITING_APPROVAL
        assert connector.send_count == 0
        assert _approval_status(url, first_approval) == "invalidated"
        with psycopg.connect(url) as conn:
            reasons = [
                row[0]
                for row in conn.execute(
                    """SELECT payload_jsonb->>'reason' FROM control.audit_logs
                       WHERE tenant_id=%s AND result='denied'""",
                    (TN,),
                )
            ]
            new_approval = conn.execute(
                """SELECT target_resource, operation_id FROM runtime.approvals
                   WHERE tenant_id=%s AND run_id=%s
                   ORDER BY created_at DESC LIMIT 1""",
                (TN, run_id),
            ).fetchone()
        assert "target_resource_mismatch" in reasons
        assert new_approval[0] == "ticket:ops"
        assert new_approval[1].endswith(":rev2")
        queued_b = await _decide(worker, run_id, reapproval)
        done = await worker.run_service.advance_run(
            TN, run_id, owner_id="worker-3", expected_state_version=queued_b.new_state_version
        )
        assert done.status is RunStatus.SUCCEEDED
        assert connector.send_count == 1


@pytest.mark.parametrize(
    "payload",
    [
        {**ARGS, "priority": []},
        {**ARGS, "expires_in_seconds": 1_000_000_000_000},
        {**ARGS, "expires_in_seconds": True},
        {**ARGS, "priority": 1},
        {**ARGS, "expires_in_seconds": 0},
    ],
    ids=["priority-list", "expires-overflow", "expires-bool", "priority-int", "expires-zero"],
)
async def test_invalid_business_ops_input_fails_without_writes(migrated_temp_db, payload):
    url = migrated_temp_db
    _seed(url)
    connector = FaultInjectableTicketConnector()
    worker = _start(url, connector)
    async with worker.worker_runtime.open():
        created = await worker.run_service.create_run(
            _ctx(), scene_id="business_ops", input_payload=payload
        )
        run_id = created.run.run_id
        failed = await worker.run_service.advance_run(
            TN, run_id, owner_id="worker-1", expected_state_version=0
        )
        assert failed.status is RunStatus.FAILED
        run = await worker.run_store.get_run(TN, run_id)
        assert run is not None and run.status is RunStatus.FAILED
        assert connector.send_count == 0
        with psycopg.connect(url) as conn:
            error_code = conn.execute(
                """SELECT payload_jsonb->>'error_code' FROM runtime.run_events
                   WHERE tenant_id=%s AND run_id=%s AND event_type='run.failed'""",
                (TN, run_id),
            ).fetchone()[0]
            approvals = conn.execute(
                "SELECT count(*) FROM runtime.approvals WHERE tenant_id=%s AND run_id=%s",
                (TN, run_id),
            ).fetchone()[0]
            ledger = conn.execute(
                "SELECT count(*) FROM runtime.operation_ledger WHERE tenant_id=%s AND run_id=%s",
                (TN, run_id),
            ).fetchone()[0]
        assert error_code == "invalid_scenario_input"
        assert approvals == 0
        assert ledger == 0
        swept = await worker.lease_sweeper.sweep_once()
        assert swept.expired_requeued == 0
        run = await worker.run_store.get_run(TN, run_id)
        assert run is not None and run.status is RunStatus.FAILED


async def test_default_wire_worker_executes_business_ops_write(migrated_temp_db):
    url = migrated_temp_db
    _seed(url)
    worker = wire_worker(NexaSettings(database_url=url))
    assert isinstance(worker.biz_write, FaultInjectableTicketConnector)
    async with worker.worker_runtime.open():
        created = await worker.run_service.create_run(
            _ctx(), scene_id="business_ops", input_payload=ARGS
        )
        run_id = created.run.run_id
        waiting = await worker.run_service.advance_run(
            TN, run_id, owner_id="worker-1", expected_state_version=0
        )
        queued = await _decide(worker, run_id, waiting)
        done = await worker.run_service.advance_run(
            TN, run_id, owner_id="worker-2", expected_state_version=queued.new_state_version
        )
        assert done.status is RunStatus.SUCCEEDED
        run = await worker.run_store.get_run(TN, run_id)
        assert run is not None
        result = run.result_payload or {}
        ticket = result.get("result") or {}
        assert ticket.get("ticket_id")
        assert ticket.get("operation_id") == f"op:{run_id}:biz_create_ticket:rev1"
        assert ticket.get("project_key") == "ops"
        assert ticket.get("status") == "created"
        assert worker.biz_write.send_count == 1


async def test_explicit_expires_in_seconds_keeps_thirty_one_days(migrated_temp_db):
    url = migrated_temp_db
    _seed(url)
    connector = FaultInjectableTicketConnector()
    worker = _start(url, connector)
    payload = {**ARGS, "expires_in_seconds": 2_678_400}
    async with worker.worker_runtime.open():
        created = await worker.run_service.create_run(
            _ctx(), scene_id="business_ops", input_payload=payload
        )
        run_id = created.run.run_id
        waiting = await worker.run_service.advance_run(
            TN, run_id, owner_id="worker-1", expected_state_version=0
        )
        assert waiting.status is RunStatus.WAITING_APPROVAL
        first_approval = waiting.approval_id
        with psycopg.connect(url) as conn:
            first_seconds = conn.execute(
                """SELECT EXTRACT(EPOCH FROM (expires_at - created_at))
                   FROM runtime.approvals
                   WHERE tenant_id=%s AND approval_id=%s""",
                (TN, first_approval),
            ).fetchone()[0]
        assert 2_678_000 <= float(first_seconds) <= 2_679_000
        queued = await _decide(worker, run_id, waiting)
        with psycopg.connect(url) as conn:
            conn.execute(
                """UPDATE runtime.approvals
                   SET expires_at=clock_timestamp()-interval '1 second'
                   WHERE tenant_id=%s AND approval_id=%s""",
                (TN, first_approval),
            )
        reapproval = await worker.run_service.advance_run(
            TN, run_id, owner_id="worker-2", expected_state_version=queued.new_state_version
        )
        assert reapproval.status is RunStatus.WAITING_APPROVAL
        assert _approval_status(url, first_approval) == "expired"
        with psycopg.connect(url) as conn:
            second_seconds = conn.execute(
                """SELECT EXTRACT(EPOCH FROM (expires_at - created_at))
                   FROM runtime.approvals
                   WHERE tenant_id=%s AND approval_id=%s""",
                (TN, reapproval.approval_id),
            ).fetchone()[0]
        assert 2_678_000 <= float(second_seconds) <= 2_679_000
        assert connector.send_count == 0


async def test_expired_single_field_target_drift_marks_approval_expired(migrated_temp_db):
    url = migrated_temp_db
    _seed(url)
    connector = FaultInjectableTicketConnector()
    worker = _start(
        url,
        connector,
        lambda plan, rev: replace(plan, target_resource="ticket:other") if rev == 1 else plan,
    )
    async with worker.worker_runtime.open():
        created = await worker.run_service.create_run(
            _ctx(), scene_id="business_ops", input_payload=ARGS
        )
        run_id = created.run.run_id
        waiting = await worker.run_service.advance_run(
            TN, run_id, owner_id="worker-1", expected_state_version=0
        )
        first_approval = waiting.approval_id
        queued = await _decide(worker, run_id, waiting)
        with psycopg.connect(url) as conn:
            conn.execute(
                """UPDATE runtime.approvals
                   SET expires_at=clock_timestamp()-interval '1 second'
                   WHERE tenant_id=%s AND approval_id=%s""",
                (TN, first_approval),
            )
        reapproval = await worker.run_service.advance_run(
            TN, run_id, owner_id="worker-2", expected_state_version=queued.new_state_version
        )
        assert reapproval.status is RunStatus.WAITING_APPROVAL
        assert connector.send_count == 0
        assert _approval_status(url, first_approval) == "expired"
        assert _latest_operation_id(url, run_id).endswith(":rev2")
        with psycopg.connect(url) as conn:
            events = [
                row[0]
                for row in conn.execute(
                    """SELECT event_type FROM runtime.run_events
                       WHERE tenant_id=%s AND run_id=%s
                         AND event_type IN ('approval.expired', 'approval.invalidated')
                       ORDER BY seq""",
                    (TN, run_id),
                )
            ]
            new_approval = conn.execute(
                """SELECT target_resource, operation_id FROM runtime.approvals
                   WHERE tenant_id=%s AND run_id=%s
                   ORDER BY created_at DESC LIMIT 1""",
                (TN, run_id),
            ).fetchone()
            ledger = conn.execute(
                "SELECT count(*) FROM runtime.operation_ledger WHERE tenant_id=%s AND run_id=%s",
                (TN, run_id),
            ).fetchone()[0]
        assert events == ["approval.expired"]
        assert new_approval[0] == "ticket:ops"
        assert new_approval[1].endswith(":rev2")
        assert ledger == 0
