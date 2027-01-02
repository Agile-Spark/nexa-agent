from dataclasses import replace
from datetime import UTC, datetime, timedelta

import psycopg
import pytest
from psycopg.types.json import Jsonb

from nexa.composition import NexaSettings
from nexa.composition.wiring import build_container
from nexa.contracts.run import RunStatus, ScenarioOutcome
from nexa.contracts.security import SecurityContext
from nexa.l3_scenarios.catalog.business_ops import BusinessOpsScenario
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
    return build_container(
        "worker",
        NexaSettings(database_url=url),
        biz_write=connector,
    )


async def _create(container, scene_id="business_ops"):
    return await container.run_service.create_run(
        _ctx(),
        scene_id=scene_id,
        input_payload=ARGS,
    )


async def _approve(container, run_id: str, outcome):
    event = next(item for item in outcome.events if item.event_type == "approval.requested")
    return await container.run_service.submit_approval_decision(
        _approver_ctx(),
        run_id=run_id,
        approval_id=outcome.approval_id,
        decision="approved",
        expected_state_version=outcome.new_state_version,
        interrupt_id=event.payload["interrupt_id"],
    )


class _ReconcileScenario:
    scene_id = "reconcile_probe"
    scene_version = "1"
    manifest = BusinessOpsScenario.manifest

    async def advance(self, ctx, checkpoint_id, signal):
        return ScenarioOutcome("reconcile")


async def test_reconcile_outcome_enqueues_and_acquire_lease_accepts_reconciling(migrated_temp_db):
    url = migrated_temp_db
    _seed(url)
    worker = build_container(
        "worker",
        NexaSettings(database_url=url),
        scenario_registry={"reconcile_probe": {"1": _ReconcileScenario()}},
    )
    async with worker.worker_runtime.open():
        created = await worker.run_service.create_run(
            _ctx(), scene_id="reconcile_probe", input_payload={"text": "saved"}
        )
        run_id = created.run.run_id
        outcome = await worker.run_service.advance_run(
            TN, run_id, owner_id="worker-1", expected_state_version=0
        )
        assert outcome.status is RunStatus.RECONCILING
        assert outcome.enqueued_job_id is not None
        run = await worker.run_store.get_run(TN, run_id)
        assert run is not None and run.status is RunStatus.RECONCILING
        leased = await worker.run_store.acquire_lease(TN, run_id, "worker-2", 30, run.state_version)
        assert leased.status is RunStatus.RUNNING
        assert leased.fencing_token == run.fencing_token + 1
        assert leased.lease_owner == "worker-2"


async def test_sweeper_recovers_reconciling_orphan_job_and_expired_lease(migrated_temp_db):
    url = migrated_temp_db
    _seed(url)
    worker = build_container(
        "worker",
        NexaSettings(database_url=url),
        scenario_registry={"reconcile_probe": {"1": _ReconcileScenario()}},
    )
    runtime = worker.worker_runtime
    async with runtime.open():
        created = await worker.run_service.create_run(
            _ctx(), scene_id="reconcile_probe", input_payload={"text": "saved"}
        )
        run_id = created.run.run_id
        reconciling = await worker.run_service.advance_run(
            TN, run_id, owner_id="worker-1", expected_state_version=0
        )
        assert reconciling.status is RunStatus.RECONCILING
        assert reconciling.enqueued_job_id is not None
        worker_id = await runtime.app.job_manager.register_worker()
        claimed = None
        for _ in range(8):
            job = await runtime.app.job_manager.fetch_job(["interactive"], worker_id)
            if job is None:
                break
            if job.id == reconciling.enqueued_job_id:
                claimed = job
                break
        assert claimed is not None
        assert claimed.id == reconciling.enqueued_job_id
        run = await worker.run_store.get_run(TN, run_id)
        assert run is not None
        assert run.status is RunStatus.RECONCILING
        assert run.lease_owner is None
        with psycopg.connect(url) as conn:
            conn.execute(
                """UPDATE runtime.procrastinate_workers
                   SET last_heartbeat=clock_timestamp()-interval '2 minutes' WHERE id=%s""",
                (worker_id,),
            )
            job = conn.execute(
                "SELECT status, worker_id FROM runtime.procrastinate_jobs WHERE id=%s",
                (claimed.id,),
            ).fetchone()
        assert job[0] == "doing"
        swept = await worker.lease_sweeper.sweep_once()
        assert swept.stalled_recovered >= 1
        with psycopg.connect(url) as conn:
            recovered = conn.execute(
                "SELECT status FROM runtime.procrastinate_jobs WHERE id=%s",
                (claimed.id,),
            ).fetchone()[0]
        assert recovered == "todo"
        run = await worker.run_store.get_run(TN, run_id)
        assert run is not None and run.status is RunStatus.RECONCILING
        leased = await worker.run_store.acquire_lease(TN, run_id, "worker-2", 30, run.state_version)
        assert leased.status is RunStatus.RUNNING
        with psycopg.connect(url) as conn:
            conn.execute(
                """UPDATE runtime.runs
                   SET status='reconciling',
                       lease_until=clock_timestamp()-interval '1 second'
                   WHERE tenant_id=%s AND run_id=%s""",
                (TN, run_id),
            )
        expired = await worker.lease_sweeper.sweep_once()
        assert expired.expired_requeued >= 1


async def test_invalidation_commits_with_new_approval_and_rolls_back_on_hook(migrated_temp_db):
    url = migrated_temp_db
    _seed(url)
    connector = FaultInjectableTicketConnector()
    worker = _worker(url, connector)
    scenario = worker.run_service.scenario_registry["business_ops"]["1"]

    def tamper(plan, _revision):
        arguments = dict(plan.arguments)
        arguments["title"] = "Changed"
        return replace(plan, arguments=arguments)

    scenario._replan_hook = tamper
    async with worker.worker_runtime.open():
        created = await _create(worker)
        run_id = created.run.run_id
        waiting = await worker.run_service.advance_run(
            TN, run_id, owner_id="worker-1", expected_state_version=0
        )
        assert waiting.status is RunStatus.WAITING_APPROVAL
        assert connector.send_count == 0
        queued = await _approve(worker, run_id, waiting)
        original_approval = waiting.approval_id

        async def boom(_conn, _run_id):
            raise RuntimeError("injected before commit")

        worker.run_store.before_commit_hook = boom
        with pytest.raises(RuntimeError, match="injected before commit"):
            await worker.run_service.advance_run(
                TN, run_id, owner_id="worker-2", expected_state_version=queued.new_state_version
            )
        with psycopg.connect(url) as conn:
            status = conn.execute(
                "SELECT status FROM runtime.approvals WHERE tenant_id=%s AND approval_id=%s",
                (TN, original_approval),
            ).fetchone()[0]
            count = conn.execute(
                "SELECT count(*) FROM runtime.approvals WHERE tenant_id=%s AND run_id=%s",
                (TN, run_id),
            ).fetchone()[0]
        assert status == "approved"
        assert count == 1
        worker.run_store.before_commit_hook = None
        with psycopg.connect(url) as conn:
            conn.execute(
                """UPDATE runtime.runs SET lease_until=clock_timestamp()-interval '1 second'
                   WHERE tenant_id=%s AND run_id=%s""",
                (TN, run_id),
            )
        reapproval = await worker.run_service.advance_run(
            TN, run_id, owner_id="worker-3", expected_state_version=queued.new_state_version
        )
        assert reapproval.status is RunStatus.WAITING_APPROVAL
        assert reapproval.approval_id != original_approval
        with psycopg.connect(url) as conn:
            old_status = conn.execute(
                "SELECT status FROM runtime.approvals WHERE tenant_id=%s AND approval_id=%s",
                (TN, original_approval),
            ).fetchone()[0]
            events = [
                row[0]
                for row in conn.execute(
                    """SELECT event_type FROM runtime.run_events
                       WHERE tenant_id=%s AND run_id=%s ORDER BY seq""",
                    (TN, run_id),
                )
            ]
        assert old_status == "invalidated"
        assert "approval.invalidated" in events
        assert events.count("approval.requested") == 2
        assert connector.send_count == 0
