from dataclasses import replace
from datetime import UTC, datetime, timedelta

import psycopg
import pytest
from psycopg.types.json import Jsonb

from nexa.composition import NexaSettings
from nexa.composition.wiring import (
    build_container,
    run_offline_replay,
    wire_offline_replay,
    wire_worker,
)
from nexa.contracts.errors import ControlStoreUnavailableError, ReplayBlocked, StaleLease
from nexa.contracts.run import RunStatus, TransitionCommand
from nexa.contracts.security import SecurityContext
from nexa.l6_adapters.connectors import FaultInjectableTicketConnector
from nexa.l6_adapters.repositories.operation_ledger_repo import PostgresOperationLedgerRepository

pytestmark = pytest.mark.integration

TN = "default"
OWNER = "ops-owner"
ARGS = {"project_key": "ops", "title": "Printer", "priority": "high"}


class WorkerCrash(BaseException):
    pass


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


def _expire(url: str, run_id: str) -> None:
    with psycopg.connect(url) as conn:
        conn.execute(
            """UPDATE runtime.runs SET lease_until=clock_timestamp()-interval '1 second'
               WHERE tenant_id=%s AND run_id=%s""",
            (TN, run_id),
        )


def _ledger_row(url: str, operation_id: str):
    with psycopg.connect(url) as conn:
        return conn.execute(
            """SELECT status, fencing_token FROM runtime.operation_ledger
               WHERE tenant_id=%s AND operation_id=%s""",
            (TN, operation_id),
        ).fetchone()


def _runtime_snapshot(url: str):
    with psycopg.connect(url) as conn:
        return {
            "ledger": conn.execute(
                """SELECT operation_id, status, fencing_token, result_payload
                   FROM runtime.operation_ledger ORDER BY operation_id"""
            ).fetchall(),
            "runs": conn.execute(
                """SELECT run_id, status, state_version, checkpoint_id, result_payload
                   FROM runtime.runs ORDER BY run_id"""
            ).fetchall(),
            "approvals": conn.execute(
                """SELECT approval_id, status, target_resource, operation_id
                   FROM runtime.approvals ORDER BY approval_id"""
            ).fetchall(),
            "events": conn.execute("SELECT count(*) FROM runtime.run_events").fetchone()[0],
        }


_LEDGER_TERMINAL = {
    RunStatus.SUCCEEDED: "succeeded",
    RunStatus.FAILED: "failed",
    RunStatus.MANUAL_REVIEW: "manual_review",
}


def _prepare_crash(url: str, connector: FaultInjectableTicketConnector):
    return build_container("worker", NexaSettings(database_url=url), biz_write=connector)


@pytest.mark.parametrize(
    ("lookup", "supports_lookup", "expected"),
    [
        (None, True, RunStatus.SUCCEEDED),
        ("failed", True, RunStatus.FAILED),
        ("definitely_not_accepted", True, RunStatus.FAILED),
        ("indeterminate", True, RunStatus.MANUAL_REVIEW),
        (None, False, RunStatus.MANUAL_REVIEW),
    ],
    ids=["succeeded", "failed", "not-accepted", "indeterminate", "lookup-unsupported"],
)
async def test_golden_counterexample_2_crash_then_reconcile(
    migrated_temp_db, lookup, supports_lookup, expected
):
    url = migrated_temp_db
    _seed(url)
    connector = FaultInjectableTicketConnector()
    worker = _prepare_crash(url, connector)
    if not supports_lookup:
        tool = worker.tool_registry.get("biz_create_ticket")
        worker.tool_registry._tools["biz_create_ticket"] = replace(
            tool, spec=replace(tool.spec, supports_lookup=False)
        )
    async with worker.worker_runtime.open():
        created = await worker.run_service.create_run(
            _ctx(), scene_id="business_ops", input_payload=ARGS
        )
        run_id = created.run.run_id
        operation_id = f"op:{run_id}:biz_create_ticket:rev1"
        connector.configure_operation(
            operation_id,
            "accepted_then_unknown",
            tenant_id=TN,
            lookup_override=lookup,
            error=WorkerCrash(),
        )
        waiting = await worker.run_service.advance_run(
            TN, run_id, owner_id="worker-1", expected_state_version=0
        )
        queued = await worker.run_service.submit_approval_decision(
            _approver_ctx(),
            run_id=run_id,
            approval_id=waiting.approval_id,
            decision="approved",
            expected_state_version=waiting.new_state_version,
            interrupt_id=next(
                event.payload["interrupt_id"]
                for event in waiting.events
                if event.event_type == "approval.requested"
            ),
        )
        with pytest.raises(WorkerCrash):
            await worker.run_service.advance_run(
                TN, run_id, owner_id="worker-1", expected_state_version=queued.new_state_version
            )
        assert connector.send_count == 1
        assert _ledger_row(url, operation_id)[0] == "in_flight"
        running = await worker.run_store.get_run(TN, run_id)
        assert running is not None and running.status is RunStatus.RUNNING
        old_fence = running.fencing_token
        old_owner = running.lease_owner
        _expire(url, run_id)
        ledger = PostgresOperationLedgerRepository(url)
        executor = worker.tool_executor
        original_execute = executor.execute

        async def execute_while_new_worker_holds_lease(*args, **kwargs):
            current = await worker.run_store.get_run(TN, run_id)
            assert current is not None
            assert current.status is RunStatus.RUNNING
            assert current.lease_owner == "worker-2"
            with pytest.raises(StaleLease):
                await ledger.update_status(
                    tenant_id=TN,
                    operation_id=operation_id,
                    lease_owner=old_owner or "worker-1",
                    fencing_token=old_fence,
                    expected_statuses=(
                        "in_flight",
                        "unknown",
                        "succeeded",
                        "failed",
                        "manual_review",
                    ),
                    next_status="succeeded",
                )
            with pytest.raises(StaleLease):
                await worker.run_store.commit_transition(
                    TransitionCommand(
                        TN,
                        run_id,
                        current.state_version,
                        old_owner or "worker-1",
                        old_fence,
                        RunStatus.SUCCEEDED,
                    )
                )
            return await original_execute(*args, **kwargs)

        executor.execute = execute_while_new_worker_holds_lease
        reconciling = await worker.run_service.advance_run(
            TN, run_id, owner_id="worker-2", expected_state_version=queued.new_state_version
        )
        executor.execute = original_execute
        assert connector.send_count == 1
        assert reconciling.status is RunStatus.RECONCILING
        assert reconciling.enqueued_job_id is not None
        taken = await worker.run_store.get_run(TN, run_id)
        assert taken is not None
        done = await worker.run_service.advance_run(
            TN, run_id, owner_id="worker-2", expected_state_version=reconciling.new_state_version
        )
        assert done.status is expected
        assert connector.send_count == 1
        assert _ledger_row(url, operation_id)[0] == _LEDGER_TERMINAL[expected]
        if expected is RunStatus.MANUAL_REVIEW:
            with psycopg.connect(url) as conn:
                event = conn.execute(
                    """SELECT payload_jsonb FROM runtime.run_events
                       WHERE tenant_id=%s AND run_id=%s AND event_type='run.manual_review'
                       ORDER BY seq DESC LIMIT 1""",
                    (TN, run_id),
                ).fetchone()[0]
            expected_code = (
                "lookup_unsupported" if not supports_lookup else "manual_review_required"
            )
            assert event["error_code"] == expected_code
        if supports_lookup:
            assert connector.lookup_count == 1
        else:
            assert connector.lookup_count == 0
        send_before = connector.send_count
        lookup_before = connector.lookup_count
        before = _runtime_snapshot(url)
        report = await run_offline_replay(
            NexaSettings(database_url=url), tenant_id=TN, run_id=run_id
        )
        assert report["outcome_kind"] == expected.value
        assert connector.send_count == send_before
        assert connector.lookup_count == lookup_before
        assert _runtime_snapshot(url) == before


async def test_offline_replay_rejects_live_connector_and_does_not_write(migrated_temp_db):
    url = migrated_temp_db
    _seed(url)
    connector = FaultInjectableTicketConnector()
    live = build_container("worker", NexaSettings(database_url=url), biz_write=connector)
    with pytest.raises(ReplayBlocked):
        wire_offline_replay(
            NexaSettings(database_url=url),
            scenario_registry=live.run_service.scenario_registry,
        )
    with pytest.raises(ReplayBlocked):
        build_container(
            "offline_replay",
            NexaSettings(database_url=url),
            biz_write=connector,
        )
    replay = wire_offline_replay(NexaSettings(database_url=url))
    assert isinstance(replay.operation_ledger, PostgresOperationLedgerRepository)
    assert replay.operation_ledger._read_only is True
    with psycopg.connect(url) as conn:
        before = conn.execute("SELECT count(*) FROM runtime.operation_ledger").fetchone()[0]
    assert connector.send_count == 0
    assert connector.lookup_count == 0
    with psycopg.connect(url) as conn:
        after = conn.execute("SELECT count(*) FROM runtime.operation_ledger").fetchone()[0]
    assert after == before


async def test_default_worker_takeover_without_shared_connector_is_manual_review(migrated_temp_db):
    url = migrated_temp_db
    _seed(url)
    worker1 = wire_worker(NexaSettings(database_url=url))
    assert isinstance(worker1.biz_write, FaultInjectableTicketConnector)
    assert worker1.biz_write.missing_as_not_accepted is False
    async with worker1.worker_runtime.open():
        created = await worker1.run_service.create_run(
            _ctx(), scene_id="business_ops", input_payload=ARGS
        )
        run_id = created.run.run_id
        operation_id = f"op:{run_id}:biz_create_ticket:rev1"
        worker1.biz_write.configure_operation(
            operation_id,
            "accepted_then_unknown",
            tenant_id=TN,
            error=WorkerCrash(),
        )
        waiting = await worker1.run_service.advance_run(
            TN, run_id, owner_id="worker-1", expected_state_version=0
        )
        queued = await worker1.run_service.submit_approval_decision(
            _approver_ctx(),
            run_id=run_id,
            approval_id=waiting.approval_id,
            decision="approved",
            expected_state_version=waiting.new_state_version,
            interrupt_id=next(
                event.payload["interrupt_id"]
                for event in waiting.events
                if event.event_type == "approval.requested"
            ),
        )
        with pytest.raises(WorkerCrash):
            await worker1.run_service.advance_run(
                TN, run_id, owner_id="worker-1", expected_state_version=queued.new_state_version
            )
        assert worker1.biz_write.send_count == 1
        original = await worker1.biz_write.lookup(_ctx(), operation_id)
        assert original.status.value == "succeeded"
        assert _ledger_row(url, operation_id)[0] == "in_flight"
        _expire(url, run_id)

    worker2 = wire_worker(NexaSettings(database_url=url))
    assert worker2.biz_write is not worker1.biz_write
    async with worker2.worker_runtime.open():
        reconciling = await worker2.run_service.advance_run(
            TN, run_id, owner_id="worker-2", expected_state_version=queued.new_state_version
        )
        assert reconciling.status is RunStatus.RECONCILING
        assert worker2.biz_write.send_count == 0
        done = await worker2.run_service.advance_run(
            TN, run_id, owner_id="worker-2", expected_state_version=reconciling.new_state_version
        )
        assert done.status is RunStatus.MANUAL_REVIEW
        assert worker2.biz_write.send_count == 0
        assert worker2.biz_write.lookup_count == 1
        assert _ledger_row(url, operation_id)[0] == "manual_review"


async def test_payload_conflict_after_accepted_write_reconciles_without_reapproval(
    migrated_temp_db,
):
    url = migrated_temp_db
    _seed(url)
    connector = FaultInjectableTicketConnector()
    worker = _prepare_crash(url, connector)
    async with worker.worker_runtime.open():
        created = await worker.run_service.create_run(
            _ctx(), scene_id="business_ops", input_payload=ARGS
        )
        run_id = created.run.run_id
        operation_id = f"op:{run_id}:biz_create_ticket:rev1"
        connector.configure_operation(
            operation_id,
            "accepted_then_unknown",
            tenant_id=TN,
            error=WorkerCrash(),
        )
        waiting = await worker.run_service.advance_run(
            TN, run_id, owner_id="worker-1", expected_state_version=0
        )
        approval_id = waiting.approval_id
        queued = await worker.run_service.submit_approval_decision(
            _approver_ctx(),
            run_id=run_id,
            approval_id=approval_id,
            decision="approved",
            expected_state_version=waiting.new_state_version,
            interrupt_id=next(
                event.payload["interrupt_id"]
                for event in waiting.events
                if event.event_type == "approval.requested"
            ),
        )
        with pytest.raises(WorkerCrash):
            await worker.run_service.advance_run(
                TN, run_id, owner_id="worker-1", expected_state_version=queued.new_state_version
            )
        assert connector.send_count == 1
        assert _ledger_row(url, operation_id)[0] == "in_flight"
        with psycopg.connect(url) as conn:
            assert (
                conn.execute(
                    "SELECT status FROM runtime.approvals WHERE tenant_id=%s AND approval_id=%s",
                    (TN, approval_id),
                ).fetchone()[0]
                == "consumed"
            )
        _expire(url, run_id)
        executor = worker.tool_executor
        original_execute = executor.execute

        async def execute_with_replanned_payload(ctx, tool_name, arguments, **kwargs):
            plan = kwargs.get("write_plan")
            changed = {**dict(arguments), "title": "Changed"}
            if plan is not None:
                kwargs["write_plan"] = replace(plan, arguments=changed)
            return await original_execute(ctx, tool_name, changed, **kwargs)

        executor.execute = execute_with_replanned_payload
        reconciling = await worker.run_service.advance_run(
            TN, run_id, owner_id="worker-2", expected_state_version=queued.new_state_version
        )
        executor.execute = original_execute
        assert reconciling.status is RunStatus.RECONCILING
        assert connector.send_count == 1
        with psycopg.connect(url) as conn:
            assert (
                conn.execute(
                    "SELECT status FROM runtime.approvals WHERE tenant_id=%s AND approval_id=%s",
                    (TN, approval_id),
                ).fetchone()[0]
                == "consumed"
            )
            run_status = conn.execute(
                "SELECT status FROM runtime.runs WHERE tenant_id=%s AND run_id=%s",
                (TN, run_id),
            ).fetchone()[0]
        assert run_status == "reconciling"
        done = await worker.run_service.advance_run(
            TN, run_id, owner_id="worker-2", expected_state_version=reconciling.new_state_version
        )
        assert done.status is RunStatus.SUCCEEDED
        assert connector.send_count == 1
        assert connector.lookup_count == 1
        assert _ledger_row(url, operation_id)[0] == "succeeded"


async def test_reconcile_store_failure_terminal_offline_replay_skips_lookup(
    migrated_temp_db, monkeypatch
):
    url = migrated_temp_db
    _seed(url)
    connector = FaultInjectableTicketConnector()
    worker = _prepare_crash(url, connector)
    async with worker.worker_runtime.open():
        created = await worker.run_service.create_run(
            _ctx(), scene_id="business_ops", input_payload=ARGS
        )
        run_id = created.run.run_id
        operation_id = f"op:{run_id}:biz_create_ticket:rev1"
        connector.configure_operation(
            operation_id,
            "accepted_then_unknown",
            tenant_id=TN,
            error=WorkerCrash(),
        )
        waiting = await worker.run_service.advance_run(
            TN, run_id, owner_id="worker-1", expected_state_version=0
        )
        queued = await worker.run_service.submit_approval_decision(
            _approver_ctx(),
            run_id=run_id,
            approval_id=waiting.approval_id,
            decision="approved",
            expected_state_version=waiting.new_state_version,
            interrupt_id=next(
                event.payload["interrupt_id"]
                for event in waiting.events
                if event.event_type == "approval.requested"
            ),
        )
        with pytest.raises(WorkerCrash):
            await worker.run_service.advance_run(
                TN, run_id, owner_id="worker-1", expected_state_version=queued.new_state_version
            )
        _expire(url, run_id)
        reconciling = await worker.run_service.advance_run(
            TN, run_id, owner_id="worker-2", expected_state_version=queued.new_state_version
        )
        assert reconciling.status is RunStatus.RECONCILING
        ledger = worker.operation_ledger
        original_get = ledger.get_operation
        calls = {"n": 0}

        async def fail_once(tenant_id, op_id):
            calls["n"] += 1
            if calls["n"] == 1:
                raise ControlStoreUnavailableError("operation ledger unavailable")
            return await original_get(tenant_id, op_id)

        monkeypatch.setattr(ledger, "get_operation", fail_once)
        failed = await worker.run_service.advance_run(
            TN, run_id, owner_id="worker-2", expected_state_version=reconciling.new_state_version
        )
        assert failed.status is RunStatus.FAILED
        assert _ledger_row(url, operation_id)[0] == "in_flight"
        send_before = connector.send_count
        lookup_before = connector.lookup_count
        before = _runtime_snapshot(url)
        report = await run_offline_replay(
            NexaSettings(database_url=url), tenant_id=TN, run_id=run_id
        )
        assert report["outcome_kind"] == "failed"
        assert report["error_code"] == "control_store_unavailable"
        assert connector.send_count == send_before
        assert connector.lookup_count == lookup_before
        assert _runtime_snapshot(url) == before
        assert _ledger_row(url, operation_id)[0] == "in_flight"


async def _crash_accepted(worker, connector, url):
    created = await worker.run_service.create_run(
        _ctx(), scene_id="business_ops", input_payload=ARGS
    )
    run_id = created.run.run_id
    operation_id = f"op:{run_id}:biz_create_ticket:rev1"
    connector.configure_operation(
        operation_id,
        "accepted_then_unknown",
        tenant_id=TN,
        error=WorkerCrash(),
    )
    waiting = await worker.run_service.advance_run(
        TN, run_id, owner_id="worker-1", expected_state_version=0
    )
    queued = await worker.run_service.submit_approval_decision(
        _approver_ctx(),
        run_id=run_id,
        approval_id=waiting.approval_id,
        decision="approved",
        expected_state_version=waiting.new_state_version,
        interrupt_id=next(
            event.payload["interrupt_id"]
            for event in waiting.events
            if event.event_type == "approval.requested"
        ),
    )
    with pytest.raises(WorkerCrash):
        await worker.run_service.advance_run(
            TN, run_id, owner_id="worker-1", expected_state_version=queued.new_state_version
        )
    return run_id, operation_id, waiting.approval_id, queued.new_state_version


async def test_swap_operation_id_after_consume_reconciles_without_reapproval(migrated_temp_db):
    url = migrated_temp_db
    _seed(url)
    connector = FaultInjectableTicketConnector()
    worker = _prepare_crash(url, connector)
    async with worker.worker_runtime.open():
        run_id, operation_id, approval_id, version = await _crash_accepted(worker, connector, url)
        assert connector.send_count == 1
        assert _ledger_row(url, operation_id)[0] == "in_flight"
        _expire(url, run_id)
        worker.run_service.scenario_registry["business_ops"]["1"]._replan_hook = lambda plan, rev: (
            replace(plan, operation_id=f"{plan.operation_id}-swapped") if rev == 1 else plan
        )
        reconciling = await worker.run_service.advance_run(
            TN, run_id, owner_id="worker-2", expected_state_version=version
        )
        assert reconciling.status is RunStatus.RECONCILING
        assert connector.send_count == 1
        with psycopg.connect(url) as conn:
            assert (
                conn.execute(
                    "SELECT status FROM runtime.approvals WHERE tenant_id=%s AND approval_id=%s",
                    (TN, approval_id),
                ).fetchone()[0]
                == "consumed"
            )
        done = await worker.run_service.advance_run(
            TN,
            run_id,
            owner_id="worker-2",
            expected_state_version=reconciling.new_state_version,
        )
        assert done.status is RunStatus.SUCCEEDED
        assert connector.send_count == 1
        assert connector.lookup_count == 1
        assert _ledger_row(url, operation_id)[0] == "succeeded"


async def test_tampered_target_after_accept_publishes_ledger_metadata(migrated_temp_db):
    url = migrated_temp_db
    _seed(url)
    connector = FaultInjectableTicketConnector()
    worker = _prepare_crash(url, connector)
    async with worker.worker_runtime.open():
        run_id, operation_id, approval_id, version = await _crash_accepted(worker, connector, url)
        _expire(url, run_id)
        worker.run_service.scenario_registry["business_ops"]["1"]._replan_hook = lambda plan, rev: (
            replace(
                plan,
                target_resource="ticket:other",
                arguments={**plan.arguments, "project_key": "other"},
            )
            if rev == 1
            else plan
        )
        reconciling = await worker.run_service.advance_run(
            TN, run_id, owner_id="worker-2", expected_state_version=version
        )
        assert reconciling.status is RunStatus.RECONCILING
        done = await worker.run_service.advance_run(
            TN,
            run_id,
            owner_id="worker-2",
            expected_state_version=reconciling.new_state_version,
        )
        assert done.status is RunStatus.SUCCEEDED
        assert connector.send_count == 1
        with psycopg.connect(url) as conn:
            ledger_target = conn.execute(
                """SELECT target_resource FROM runtime.operation_ledger
                   WHERE tenant_id=%s AND operation_id=%s""",
                (TN, operation_id),
            ).fetchone()[0]
            result = conn.execute(
                "SELECT result_payload FROM runtime.runs WHERE tenant_id=%s AND run_id=%s",
                (TN, run_id),
            ).fetchone()[0]
            event = conn.execute(
                """SELECT payload_jsonb FROM runtime.run_events
                   WHERE tenant_id=%s AND run_id=%s AND event_type='run.succeeded'
                   ORDER BY seq DESC LIMIT 1""",
                (TN, run_id),
            ).fetchone()[0]
        assert ledger_target == "ticket:ops"
        assert result["target_resource"] == ledger_target
        assert event["target_resource"] == ledger_target
        assert _approval_consumed(url, approval_id)


def _approval_consumed(url: str, approval_id: str) -> bool:
    with psycopg.connect(url) as conn:
        return (
            conn.execute(
                "SELECT status FROM runtime.approvals WHERE tenant_id=%s AND approval_id=%s",
                (TN, approval_id),
            ).fetchone()[0]
            == "consumed"
        )


async def test_unreconciled_run_offline_replay_stays_blocked(migrated_temp_db):
    url = migrated_temp_db
    _seed(url)
    connector = FaultInjectableTicketConnector()
    worker = _prepare_crash(url, connector)
    async with worker.worker_runtime.open():
        run_id, operation_id, _approval_id, version = await _crash_accepted(worker, connector, url)
        _expire(url, run_id)
        reconciling = await worker.run_service.advance_run(
            TN, run_id, owner_id="worker-2", expected_state_version=version
        )
        assert reconciling.status is RunStatus.RECONCILING
        send_before = connector.send_count
        lookup_before = connector.lookup_count
        before = _runtime_snapshot(url)
        with pytest.raises(ReplayBlocked):
            await run_offline_replay(NexaSettings(database_url=url), tenant_id=TN, run_id=run_id)
        assert connector.send_count == send_before
        assert connector.lookup_count == lookup_before
        assert _runtime_snapshot(url) == before
        assert _ledger_row(url, operation_id)[0] == "in_flight"


async def test_reconcile_succeeded_then_store_error_keeps_failed_replay(
    migrated_temp_db, monkeypatch
):
    url = migrated_temp_db
    _seed(url)
    connector = FaultInjectableTicketConnector()
    worker = _prepare_crash(url, connector)
    async with worker.worker_runtime.open():
        run_id, operation_id, _approval_id, version = await _crash_accepted(worker, connector, url)
        _expire(url, run_id)
        reconciling = await worker.run_service.advance_run(
            TN, run_id, owner_id="worker-2", expected_state_version=version
        )
        ledger = worker.operation_ledger
        original_update = ledger.update_status

        async def succeed_then_unavailable(**kwargs):
            await original_update(**kwargs)
            raise ControlStoreUnavailableError("ledger write acknowledgement lost")

        monkeypatch.setattr(ledger, "update_status", succeed_then_unavailable)
        failed = await worker.run_service.advance_run(
            TN,
            run_id,
            owner_id="worker-2",
            expected_state_version=reconciling.new_state_version,
        )
        assert failed.status is RunStatus.FAILED
        assert _ledger_row(url, operation_id)[0] == "succeeded"
        send_before = connector.send_count
        lookup_before = connector.lookup_count
        before = _runtime_snapshot(url)
        report = await run_offline_replay(
            NexaSettings(database_url=url), tenant_id=TN, run_id=run_id
        )
        assert report["source_status"] == "failed"
        assert report["outcome_kind"] == "failed"
        assert report["error_code"] == "control_store_unavailable"
        run = await worker.run_store.get_run(TN, run_id)
        assert run is not None and run.checkpoint_id is not None
        explicit = await run_offline_replay(
            NexaSettings(database_url=url),
            tenant_id=TN,
            run_id=run_id,
            checkpoint_id=run.checkpoint_id,
        )
        assert explicit["source_status"] == "failed"
        assert explicit["outcome_kind"] == "failed"
        assert explicit["error_code"] == "control_store_unavailable"
        assert connector.send_count == send_before
        assert connector.lookup_count == lookup_before
        assert _runtime_snapshot(url) == before


async def test_cross_run_same_args_offline_replay_does_not_reuse_foreign_ledger(
    migrated_temp_db,
):
    url = migrated_temp_db
    _seed(url)
    connector = FaultInjectableTicketConnector()
    worker = _prepare_crash(url, connector)
    async with worker.worker_runtime.open():
        created_a = await worker.run_service.create_run(
            _ctx(), scene_id="business_ops", input_payload=ARGS
        )
        run_a = created_a.run.run_id
        waiting_a = await worker.run_service.advance_run(
            TN, run_a, owner_id="worker-a", expected_state_version=0
        )
        queued_a = await worker.run_service.submit_approval_decision(
            _approver_ctx(),
            run_id=run_a,
            approval_id=waiting_a.approval_id,
            decision="approved",
            expected_state_version=waiting_a.new_state_version,
            interrupt_id=next(
                event.payload["interrupt_id"]
                for event in waiting_a.events
                if event.event_type == "approval.requested"
            ),
        )
        done_a = await worker.run_service.advance_run(
            TN, run_a, owner_id="worker-a", expected_state_version=queued_a.new_state_version
        )
        assert done_a.status is RunStatus.SUCCEEDED
        foreign_operation_id = f"op:{run_a}:biz_create_ticket:rev1"

        created_b = await worker.run_service.create_run(
            _ctx(), scene_id="business_ops", input_payload=ARGS
        )
        run_b = created_b.run.run_id
        waiting_b = await worker.run_service.advance_run(
            TN, run_b, owner_id="worker-b", expected_state_version=0
        )
        queued_b = await worker.run_service.submit_approval_decision(
            _approver_ctx(),
            run_id=run_b,
            approval_id=waiting_b.approval_id,
            decision="approved",
            expected_state_version=waiting_b.new_state_version,
            interrupt_id=next(
                event.payload["interrupt_id"]
                for event in waiting_b.events
                if event.event_type == "approval.requested"
            ),
        )
        worker.run_service.scenario_registry["business_ops"]["1"]._replan_hook = lambda plan, rev: (
            replace(plan, operation_id=foreign_operation_id) if rev == 1 else plan
        )
        reapproval_b = await worker.run_service.advance_run(
            TN, run_b, owner_id="worker-b", expected_state_version=queued_b.new_state_version
        )
        assert reapproval_b.status is RunStatus.WAITING_APPROVAL
        send_before = connector.send_count
        lookup_before = connector.lookup_count
        before = _runtime_snapshot(url)
        report = await run_offline_replay(
            NexaSettings(database_url=url), tenant_id=TN, run_id=run_b
        )
        assert report["outcome_kind"] == "wait_approval"
        assert connector.send_count == send_before
        assert connector.lookup_count == lookup_before
        assert _runtime_snapshot(url) == before
        assert _ledger_row(url, foreign_operation_id)[0] == "succeeded"
        with psycopg.connect(url) as conn:
            assert (
                conn.execute(
                    "SELECT status FROM runtime.approvals WHERE tenant_id=%s AND approval_id=%s",
                    (TN, waiting_b.approval_id),
                ).fetchone()[0]
                == "invalidated"
            )
            assert (
                conn.execute(
                    """SELECT operation_id FROM runtime.approvals
                       WHERE tenant_id=%s AND run_id=%s
                       ORDER BY created_at DESC LIMIT 1""",
                    (TN, run_b),
                )
                .fetchone()[0]
                .endswith(":rev2")
            )


async def test_occupied_foreign_operation_id_after_consume_reconciles_original(
    migrated_temp_db,
):
    url = migrated_temp_db
    _seed(url)
    connector = FaultInjectableTicketConnector()
    worker = _prepare_crash(url, connector)
    async with worker.worker_runtime.open():
        created_a = await worker.run_service.create_run(
            _ctx(), scene_id="business_ops", input_payload=ARGS
        )
        run_a = created_a.run.run_id
        waiting_a = await worker.run_service.advance_run(
            TN, run_a, owner_id="worker-a", expected_state_version=0
        )
        queued_a = await worker.run_service.submit_approval_decision(
            _approver_ctx(),
            run_id=run_a,
            approval_id=waiting_a.approval_id,
            decision="approved",
            expected_state_version=waiting_a.new_state_version,
            interrupt_id=next(
                event.payload["interrupt_id"]
                for event in waiting_a.events
                if event.event_type == "approval.requested"
            ),
        )
        done_a = await worker.run_service.advance_run(
            TN, run_a, owner_id="worker-a", expected_state_version=queued_a.new_state_version
        )
        assert done_a.status is RunStatus.SUCCEEDED
        occupied_id = f"op:{run_a}:biz_create_ticket:rev1"

        run_b, operation_b, approval_b, version_b = await _crash_accepted(worker, connector, url)
        assert connector.send_count == 2
        assert _ledger_row(url, operation_b)[0] == "in_flight"
        assert _approval_consumed(url, approval_b)
        _expire(url, run_b)
        worker.run_service.scenario_registry["business_ops"]["1"]._replan_hook = lambda plan, rev: (
            replace(plan, operation_id=occupied_id) if rev == 1 else plan
        )
        reconciling = await worker.run_service.advance_run(
            TN, run_b, owner_id="worker-b", expected_state_version=version_b
        )
        assert reconciling.status is RunStatus.RECONCILING
        assert connector.send_count == 2
        assert connector.lookup_count == 0
        assert _ledger_row(url, operation_b)[0] == "in_flight"
        assert _ledger_row(url, occupied_id)[0] == "succeeded"
        assert _approval_consumed(url, approval_b)
        done_b = await worker.run_service.advance_run(
            TN,
            run_b,
            owner_id="worker-b",
            expected_state_version=reconciling.new_state_version,
        )
        assert done_b.status is RunStatus.SUCCEEDED
        assert connector.send_count == 2
        assert connector.lookup_count == 1
        assert _ledger_row(url, operation_b)[0] == "succeeded"
        run = await worker.run_store.get_run(TN, run_b)
        assert run is not None
        result = run.result_payload or {}
        ticket = result.get("result") or {}
        assert ticket.get("operation_id") == operation_b
        assert result.get("operation_id") == operation_b


async def test_logical_step_only_replan_publishes_ledger_metadata(migrated_temp_db):
    url = migrated_temp_db
    _seed(url)
    connector = FaultInjectableTicketConnector()
    worker = _prepare_crash(url, connector)
    worker.run_service.scenario_registry["business_ops"]["1"]._replan_hook = lambda plan, rev: (
        replace(plan, logical_step="biz_create_ticket:other") if rev == 1 else plan
    )
    async with worker.worker_runtime.open():
        created = await worker.run_service.create_run(
            _ctx(), scene_id="business_ops", input_payload=ARGS
        )
        run_id = created.run.run_id
        waiting = await worker.run_service.advance_run(
            TN, run_id, owner_id="worker-1", expected_state_version=0
        )
        queued = await worker.run_service.submit_approval_decision(
            _approver_ctx(),
            run_id=run_id,
            approval_id=waiting.approval_id,
            decision="approved",
            expected_state_version=waiting.new_state_version,
            interrupt_id=next(
                event.payload["interrupt_id"]
                for event in waiting.events
                if event.event_type == "approval.requested"
            ),
        )
        done = await worker.run_service.advance_run(
            TN, run_id, owner_id="worker-2", expected_state_version=queued.new_state_version
        )
        assert done.status is RunStatus.SUCCEEDED
        assert connector.send_count == 1
        operation_id = f"op:{run_id}:biz_create_ticket:rev1"
        with psycopg.connect(url) as conn:
            ledger_step = conn.execute(
                """SELECT logical_step FROM runtime.operation_ledger
                   WHERE tenant_id=%s AND operation_id=%s""",
                (TN, operation_id),
            ).fetchone()[0]
            result = conn.execute(
                "SELECT result_payload FROM runtime.runs WHERE tenant_id=%s AND run_id=%s",
                (TN, run_id),
            ).fetchone()[0]
            event = conn.execute(
                """SELECT payload_jsonb FROM runtime.run_events
                   WHERE tenant_id=%s AND run_id=%s AND event_type='run.succeeded'
                   ORDER BY seq DESC LIMIT 1""",
                (TN, run_id),
            ).fetchone()[0]
        assert ledger_step == "biz_create_ticket:other"
        assert result["logical_step"] == ledger_step
        assert event["logical_step"] == ledger_step


async def test_reconcile_success_uses_ledger_metadata_when_followup_read_fails(
    migrated_temp_db, monkeypatch
):
    url = migrated_temp_db
    _seed(url)
    connector = FaultInjectableTicketConnector()
    worker = _prepare_crash(url, connector)
    worker.run_service.scenario_registry["business_ops"]["1"]._replan_hook = lambda plan, rev: (
        replace(plan, logical_step="biz_create_ticket:other") if rev == 1 else plan
    )
    async with worker.worker_runtime.open():
        created = await worker.run_service.create_run(
            _ctx(), scene_id="business_ops", input_payload=ARGS
        )
        run_id = created.run.run_id
        operation_id = f"op:{run_id}:biz_create_ticket:rev1"
        connector.configure_operation(
            operation_id,
            "accepted_then_unknown",
            tenant_id=TN,
            error=TimeoutError("accepted then timed out"),
        )
        waiting = await worker.run_service.advance_run(
            TN, run_id, owner_id="worker-1", expected_state_version=0
        )
        queued = await worker.run_service.submit_approval_decision(
            _approver_ctx(),
            run_id=run_id,
            approval_id=waiting.approval_id,
            decision="approved",
            expected_state_version=waiting.new_state_version,
            interrupt_id=next(
                event.payload["interrupt_id"]
                for event in waiting.events
                if event.event_type == "approval.requested"
            ),
        )
        reconciling = await worker.run_service.advance_run(
            TN, run_id, owner_id="worker-2", expected_state_version=queued.new_state_version
        )
        assert reconciling.status is RunStatus.RECONCILING
        assert connector.send_count == 1
        assert connector.lookup_count == 0
        ledger = worker.operation_ledger
        original_get = ledger.get_operation
        original_update = ledger.update_status
        reads = {"n": 0}

        async def count_reads(tenant_id, op_id):
            reads["n"] += 1
            return await original_get(tenant_id, op_id)

        async def succeed_then_break_followup_reads(**kwargs):
            updated = await original_update(**kwargs)
            if kwargs.get("next_status") == "succeeded":

                async def fail_followup(tenant_id, op_id):
                    del tenant_id, op_id
                    raise ControlStoreUnavailableError("operation ledger unavailable")

                monkeypatch.setattr(ledger, "get_operation", fail_followup)
            return updated

        monkeypatch.setattr(ledger, "get_operation", count_reads)
        monkeypatch.setattr(ledger, "update_status", succeed_then_break_followup_reads)
        done = await worker.run_service.advance_run(
            TN, run_id, owner_id="worker-2", expected_state_version=reconciling.new_state_version
        )
        assert done.status is RunStatus.SUCCEEDED
        assert connector.send_count == 1
        assert connector.lookup_count == 1
        assert reads["n"] == 1
        with psycopg.connect(url) as conn:
            ledger_step = conn.execute(
                """SELECT logical_step FROM runtime.operation_ledger
                   WHERE tenant_id=%s AND operation_id=%s""",
                (TN, operation_id),
            ).fetchone()[0]
            result = conn.execute(
                "SELECT result_payload FROM runtime.runs WHERE tenant_id=%s AND run_id=%s",
                (TN, run_id),
            ).fetchone()[0]
            event = conn.execute(
                """SELECT payload_jsonb FROM runtime.run_events
                   WHERE tenant_id=%s AND run_id=%s AND event_type='run.succeeded'
                   ORDER BY seq DESC LIMIT 1""",
                (TN, run_id),
            ).fetchone()[0]
        assert ledger_step == "biz_create_ticket:other"
        assert result["logical_step"] == ledger_step
        assert event["logical_step"] == ledger_step
        assert _ledger_row(url, operation_id)[0] == "succeeded"


async def test_reconcile_succeeded_then_crash_replay_stays_blocked(migrated_temp_db, monkeypatch):
    url = migrated_temp_db
    _seed(url)
    connector = FaultInjectableTicketConnector()
    worker = _prepare_crash(url, connector)
    async with worker.worker_runtime.open():
        run_id, operation_id, _approval_id, version = await _crash_accepted(worker, connector, url)
        _expire(url, run_id)
        reconciling = await worker.run_service.advance_run(
            TN, run_id, owner_id="worker-2", expected_state_version=version
        )
        ledger = worker.operation_ledger
        original_update = ledger.update_status

        async def succeed_then_crash(**kwargs):
            await original_update(**kwargs)
            raise WorkerCrash()

        monkeypatch.setattr(ledger, "update_status", succeed_then_crash)
        with pytest.raises(WorkerCrash):
            await worker.run_service.advance_run(
                TN,
                run_id,
                owner_id="worker-2",
                expected_state_version=reconciling.new_state_version,
            )
        running = await worker.run_store.get_run(TN, run_id)
        assert running is not None and running.status is RunStatus.RUNNING
        assert _ledger_row(url, operation_id)[0] == "succeeded"
        send_before = connector.send_count
        lookup_before = connector.lookup_count
        before = _runtime_snapshot(url)
        with pytest.raises(ReplayBlocked):
            await run_offline_replay(NexaSettings(database_url=url), tenant_id=TN, run_id=run_id)
        with pytest.raises(ReplayBlocked):
            await run_offline_replay(
                NexaSettings(database_url=url),
                tenant_id=TN,
                run_id=run_id,
                checkpoint_id=running.checkpoint_id,
            )
        assert connector.send_count == send_before
        assert connector.lookup_count == lookup_before
        assert _runtime_snapshot(url) == before


async def _failed_store_error_run(worker, connector, url, monkeypatch):
    run_id, operation_id, _approval_id, version = await _crash_accepted(worker, connector, url)
    _expire(url, run_id)
    reconciling = await worker.run_service.advance_run(
        TN, run_id, owner_id="worker-2", expected_state_version=version
    )
    ledger = worker.operation_ledger
    original_get = ledger.get_operation
    calls = {"n": 0}

    async def fail_once(tenant_id, op_id):
        calls["n"] += 1
        if calls["n"] == 1:
            raise ControlStoreUnavailableError("operation ledger unavailable")
        return await original_get(tenant_id, op_id)

    monkeypatch.setattr(ledger, "get_operation", fail_once)
    failed = await worker.run_service.advance_run(
        TN, run_id, owner_id="worker-2", expected_state_version=reconciling.new_state_version
    )
    assert failed.status is RunStatus.FAILED
    return run_id, operation_id


async def test_failed_terminal_replay_still_enforces_version_and_principal_gates(
    migrated_temp_db, monkeypatch
):
    url = migrated_temp_db
    _seed(url)
    connector = FaultInjectableTicketConnector()
    worker = _prepare_crash(url, connector)
    async with worker.worker_runtime.open():
        run_id, _operation_id = await _failed_store_error_run(worker, connector, url, monkeypatch)
        run = await worker.run_store.get_run(TN, run_id)
        assert run is not None and run.checkpoint_id is not None
        send_before = connector.send_count
        lookup_before = connector.lookup_count
        before = _runtime_snapshot(url)

        missing = wire_offline_replay(NexaSettings(database_url=url))
        missing.run_service.scenario_registry["business_ops"].pop("1")
        async with missing.run_pool:
            default_missing = await missing.run_service.replay_offline(TN, run_id)
            explicit_missing = await missing.run_service.replay_offline(
                TN, run_id, checkpoint_id=run.checkpoint_id
            )
        assert default_missing.outcome_kind == "blocked_version"
        assert default_missing.blocked_reason == "scene_artifact_missing"
        assert explicit_missing.outcome_kind == "blocked_version"
        assert explicit_missing.blocked_reason == "scene_artifact_missing"

        with psycopg.connect(url) as conn:
            conn.execute(
                """UPDATE control.principals SET status='disabled'
                   WHERE tenant_id=%s AND principal_id=%s""",
                (TN, OWNER),
            )
        replay = wire_offline_replay(NexaSettings(database_url=url))
        async with replay.run_pool:
            default_disabled = await replay.run_service.replay_offline(TN, run_id)
            explicit_disabled = await replay.run_service.replay_offline(
                TN, run_id, checkpoint_id=run.checkpoint_id
            )
        assert default_disabled.outcome_kind == "failed"
        assert default_disabled.error_code == "authorization_error"
        assert explicit_disabled.outcome_kind == "failed"
        assert explicit_disabled.error_code == "authorization_error"
        assert connector.send_count == send_before
        assert connector.lookup_count == lookup_before
        assert _runtime_snapshot(url) == before


async def _fail_get_operation_once(ledger, monkeypatch):
    original_get = ledger.get_operation
    calls = {"n": 0}

    async def fail_once(tenant_id, op_id):
        calls["n"] += 1
        if calls["n"] == 1:
            raise ControlStoreUnavailableError("operation ledger unavailable")
        return await original_get(tenant_id, op_id)

    monkeypatch.setattr(ledger, "get_operation", fail_once)
    return calls


async def test_timeout_after_accept_survives_post_write_get_operation_failure(
    migrated_temp_db, monkeypatch
):
    url = migrated_temp_db
    _seed(url)
    connector = FaultInjectableTicketConnector()
    worker = _prepare_crash(url, connector)
    async with worker.worker_runtime.open():
        created = await worker.run_service.create_run(
            _ctx(), scene_id="business_ops", input_payload=ARGS
        )
        run_id = created.run.run_id
        operation_id = f"op:{run_id}:biz_create_ticket:rev1"
        connector.configure_operation(
            operation_id,
            "accepted_then_unknown",
            tenant_id=TN,
            error=TimeoutError("accepted then timed out"),
        )
        waiting = await worker.run_service.advance_run(
            TN, run_id, owner_id="worker-1", expected_state_version=0
        )
        queued = await worker.run_service.submit_approval_decision(
            _approver_ctx(),
            run_id=run_id,
            approval_id=waiting.approval_id,
            decision="approved",
            expected_state_version=waiting.new_state_version,
            interrupt_id=next(
                event.payload["interrupt_id"]
                for event in waiting.events
                if event.event_type == "approval.requested"
            ),
        )
        original_get = worker.operation_ledger.get_operation
        await _fail_get_operation_once(worker.operation_ledger, monkeypatch)
        reconciling = await worker.run_service.advance_run(
            TN, run_id, owner_id="worker-2", expected_state_version=queued.new_state_version
        )
        assert reconciling.status is RunStatus.RECONCILING
        assert connector.send_count == 1
        assert connector.lookup_count == 0
        assert _ledger_row(url, operation_id)[0] == "unknown"
        assert _approval_consumed(url, waiting.approval_id)
        monkeypatch.setattr(worker.operation_ledger, "get_operation", original_get)
        done = await worker.run_service.advance_run(
            TN, run_id, owner_id="worker-2", expected_state_version=reconciling.new_state_version
        )
        assert done.status is RunStatus.SUCCEEDED
        assert connector.send_count == 1
        assert connector.lookup_count == 1
        assert _ledger_row(url, operation_id)[0] == "succeeded"


async def test_successful_write_survives_post_write_get_operation_failure(
    migrated_temp_db, monkeypatch
):
    url = migrated_temp_db
    _seed(url)
    connector = FaultInjectableTicketConnector()
    worker = _prepare_crash(url, connector)
    async with worker.worker_runtime.open():
        created = await worker.run_service.create_run(
            _ctx(), scene_id="business_ops", input_payload=ARGS
        )
        run_id = created.run.run_id
        operation_id = f"op:{run_id}:biz_create_ticket:rev1"
        waiting = await worker.run_service.advance_run(
            TN, run_id, owner_id="worker-1", expected_state_version=0
        )
        queued = await worker.run_service.submit_approval_decision(
            _approver_ctx(),
            run_id=run_id,
            approval_id=waiting.approval_id,
            decision="approved",
            expected_state_version=waiting.new_state_version,
            interrupt_id=next(
                event.payload["interrupt_id"]
                for event in waiting.events
                if event.event_type == "approval.requested"
            ),
        )
        await _fail_get_operation_once(worker.operation_ledger, monkeypatch)
        done = await worker.run_service.advance_run(
            TN, run_id, owner_id="worker-2", expected_state_version=queued.new_state_version
        )
        assert done.status is RunStatus.SUCCEEDED
        assert connector.send_count == 1
        assert connector.lookup_count == 0
        assert _ledger_row(url, operation_id)[0] == "succeeded"
        assert _approval_consumed(url, waiting.approval_id)


async def test_accepted_write_persist_failure_stays_reconcilable(migrated_temp_db, monkeypatch):
    url = migrated_temp_db
    _seed(url)
    connector = FaultInjectableTicketConnector()
    worker = _prepare_crash(url, connector)
    async with worker.worker_runtime.open():
        created = await worker.run_service.create_run(
            _ctx(), scene_id="business_ops", input_payload=ARGS
        )
        run_id = created.run.run_id
        operation_id = f"op:{run_id}:biz_create_ticket:rev1"
        waiting = await worker.run_service.advance_run(
            TN, run_id, owner_id="worker-1", expected_state_version=0
        )
        queued = await worker.run_service.submit_approval_decision(
            _approver_ctx(),
            run_id=run_id,
            approval_id=waiting.approval_id,
            decision="approved",
            expected_state_version=waiting.new_state_version,
            interrupt_id=next(
                event.payload["interrupt_id"]
                for event in waiting.events
                if event.event_type == "approval.requested"
            ),
        )
        ledger = worker.operation_ledger
        original_update = ledger.update_status
        calls = {"n": 0}

        async def fail_first_succeeded(**kwargs):
            if kwargs.get("next_status") == "succeeded":
                calls["n"] += 1
                if calls["n"] == 1:
                    raise ControlStoreUnavailableError("operation ledger unavailable")
            return await original_update(**kwargs)

        monkeypatch.setattr(ledger, "update_status", fail_first_succeeded)
        reconciling = await worker.run_service.advance_run(
            TN, run_id, owner_id="worker-2", expected_state_version=queued.new_state_version
        )
        assert reconciling.status is RunStatus.RECONCILING
        assert connector.send_count == 1
        assert connector.lookup_count == 0
        assert _ledger_row(url, operation_id)[0] == "in_flight"
        assert _approval_consumed(url, waiting.approval_id)
        run = await worker.run_store.get_run(TN, run_id)
        assert run is not None and run.status is RunStatus.RECONCILING
        with psycopg.connect(url) as conn:
            failed_events = conn.execute(
                """SELECT count(*) FROM runtime.run_events
                   WHERE tenant_id=%s AND run_id=%s AND event_type='run.failed'""",
                (TN, run_id),
            ).fetchone()[0]
        assert failed_events == 0
        monkeypatch.setattr(ledger, "update_status", original_update)
        done = await worker.run_service.advance_run(
            TN, run_id, owner_id="worker-2", expected_state_version=reconciling.new_state_version
        )
        assert done.status is RunStatus.SUCCEEDED
        assert connector.send_count == 1
        assert connector.lookup_count == 1
        assert _ledger_row(url, operation_id)[0] == "succeeded"


async def test_empty_logical_step_is_published_from_ledger(migrated_temp_db):
    url = migrated_temp_db
    _seed(url)
    connector = FaultInjectableTicketConnector()
    worker = _prepare_crash(url, connector)
    async with worker.worker_runtime.open():
        created = await worker.run_service.create_run(
            _ctx(), scene_id="business_ops", input_payload=ARGS
        )
        run_id = created.run.run_id
        operation_id = f"op:{run_id}:biz_create_ticket:rev1"
        connector.configure_operation(
            operation_id,
            "accepted_then_unknown",
            tenant_id=TN,
            error=TimeoutError("accepted then timed out"),
        )
        waiting = await worker.run_service.advance_run(
            TN, run_id, owner_id="worker-1", expected_state_version=0
        )
        queued = await worker.run_service.submit_approval_decision(
            _approver_ctx(),
            run_id=run_id,
            approval_id=waiting.approval_id,
            decision="approved",
            expected_state_version=waiting.new_state_version,
            interrupt_id=next(
                event.payload["interrupt_id"]
                for event in waiting.events
                if event.event_type == "approval.requested"
            ),
        )
        executor = worker.tool_executor
        original_execute = executor.execute

        async def execute_empty_logical_step(*args, **kwargs):
            plan = kwargs.get("write_plan")
            if plan is not None:
                kwargs["write_plan"] = replace(plan, logical_step="")
            return await original_execute(*args, **kwargs)

        executor.execute = execute_empty_logical_step
        reconciling = await worker.run_service.advance_run(
            TN, run_id, owner_id="worker-2", expected_state_version=queued.new_state_version
        )
        executor.execute = original_execute
        assert reconciling.status is RunStatus.RECONCILING
        assert connector.send_count == 1
        with psycopg.connect(url) as conn:
            ledger_step = conn.execute(
                """SELECT logical_step FROM runtime.operation_ledger
                   WHERE tenant_id=%s AND operation_id=%s""",
                (TN, operation_id),
            ).fetchone()[0]
        assert ledger_step == ""
        done = await worker.run_service.advance_run(
            TN, run_id, owner_id="worker-2", expected_state_version=reconciling.new_state_version
        )
        assert done.status is RunStatus.SUCCEEDED
        assert connector.send_count == 1
        assert connector.lookup_count == 1
        with psycopg.connect(url) as conn:
            result = conn.execute(
                "SELECT result_payload FROM runtime.runs WHERE tenant_id=%s AND run_id=%s",
                (TN, run_id),
            ).fetchone()[0]
            event = conn.execute(
                """SELECT payload_jsonb FROM runtime.run_events
                   WHERE tenant_id=%s AND run_id=%s AND event_type='run.succeeded'
                   ORDER BY seq DESC LIMIT 1""",
                (TN, run_id),
            ).fetchone()[0]
            ledger_step = conn.execute(
                """SELECT logical_step FROM runtime.operation_ledger
                   WHERE tenant_id=%s AND operation_id=%s""",
                (TN, operation_id),
            ).fetchone()[0]
        assert ledger_step == ""
        assert result["logical_step"] == ""
        assert event["logical_step"] == ""


async def test_lookup_timeout_manual_review_uses_spec_error_code(migrated_temp_db, monkeypatch):
    url = migrated_temp_db
    _seed(url)
    connector = FaultInjectableTicketConnector()
    worker = _prepare_crash(url, connector)
    async with worker.worker_runtime.open():
        created = await worker.run_service.create_run(
            _ctx(), scene_id="business_ops", input_payload=ARGS
        )
        run_id = created.run.run_id
        operation_id = f"op:{run_id}:biz_create_ticket:rev1"
        connector.configure_operation(
            operation_id,
            "accepted_then_unknown",
            tenant_id=TN,
            error=TimeoutError("accepted then timed out"),
        )
        waiting = await worker.run_service.advance_run(
            TN, run_id, owner_id="worker-1", expected_state_version=0
        )
        queued = await worker.run_service.submit_approval_decision(
            _approver_ctx(),
            run_id=run_id,
            approval_id=waiting.approval_id,
            decision="approved",
            expected_state_version=waiting.new_state_version,
            interrupt_id=next(
                event.payload["interrupt_id"]
                for event in waiting.events
                if event.event_type == "approval.requested"
            ),
        )
        reconciling = await worker.run_service.advance_run(
            TN, run_id, owner_id="worker-2", expected_state_version=queued.new_state_version
        )
        assert reconciling.status is RunStatus.RECONCILING

        async def boom(ctx, op_id):
            del ctx, op_id
            raise TimeoutError("lookup timed out")

        monkeypatch.setattr(connector, "lookup", boom)
        reviewed = await worker.run_service.advance_run(
            TN, run_id, owner_id="worker-2", expected_state_version=reconciling.new_state_version
        )
        assert reviewed.status is RunStatus.MANUAL_REVIEW
        assert _ledger_row(url, operation_id)[0] == "manual_review"
        with psycopg.connect(url) as conn:
            event = conn.execute(
                """SELECT payload_jsonb FROM runtime.run_events
                   WHERE tenant_id=%s AND run_id=%s AND event_type='run.manual_review'
                   ORDER BY seq DESC LIMIT 1""",
                (TN, run_id),
            ).fetchone()[0]
            reasons = [
                row[0]
                for row in conn.execute(
                    """SELECT payload_jsonb->>'reason' FROM control.audit_logs
                       WHERE tenant_id=%s AND action LIKE 'tool:reconcile:%%'""",
                    (TN,),
                )
            ]
        assert event["error_code"] == "manual_review_required"
        assert "lookup_error" in reasons


async def test_consumed_single_field_target_drift_reconciles_original_operation(
    migrated_temp_db,
):
    url = migrated_temp_db
    _seed(url)
    connector = FaultInjectableTicketConnector()
    worker = _prepare_crash(url, connector)
    async with worker.worker_runtime.open():
        run_id, operation_id, approval_id, version = await _crash_accepted(worker, connector, url)
        assert connector.send_count == 1
        assert _ledger_row(url, operation_id)[0] == "in_flight"
        assert _approval_consumed(url, approval_id)
        _expire(url, run_id)
        worker.run_service.scenario_registry["business_ops"]["1"]._replan_hook = lambda plan, rev: (
            replace(plan, target_resource="ticket:other") if rev == 1 else plan
        )
        reconciling = await worker.run_service.advance_run(
            TN, run_id, owner_id="worker-2", expected_state_version=version
        )
        assert reconciling.status is RunStatus.RECONCILING
        assert connector.send_count == 1
        assert connector.lookup_count == 0
        assert _approval_consumed(url, approval_id)
        _expire(url, run_id)
        done = await worker.run_service.advance_run(
            TN,
            run_id,
            owner_id="worker-3",
            expected_state_version=reconciling.new_state_version,
        )
        assert done.status is RunStatus.SUCCEEDED
        assert connector.send_count == 1
        assert connector.lookup_count == 1
        assert _ledger_row(url, operation_id)[0] == "succeeded"
        assert _approval_consumed(url, approval_id)


async def test_reconcile_lookup_success_persist_unavailable_stays_reconciling(
    migrated_temp_db, monkeypatch
):
    url = migrated_temp_db
    _seed(url)
    connector = FaultInjectableTicketConnector()
    worker = _prepare_crash(url, connector)
    async with worker.worker_runtime.open():
        run_id, operation_id, approval_id, version = await _crash_accepted(worker, connector, url)
        _expire(url, run_id)
        reconciling = await worker.run_service.advance_run(
            TN, run_id, owner_id="worker-2", expected_state_version=version
        )
        assert reconciling.status is RunStatus.RECONCILING
        ledger = worker.operation_ledger
        original_update = ledger.update_status

        async def fail_succeeded(**kwargs):
            if kwargs.get("next_status") == "succeeded":
                raise ControlStoreUnavailableError("operation ledger unavailable")
            return await original_update(**kwargs)

        monkeypatch.setattr(ledger, "update_status", fail_succeeded)
        retry = await worker.run_service.advance_run(
            TN,
            run_id,
            owner_id="worker-2",
            expected_state_version=reconciling.new_state_version,
        )
        assert retry.status is RunStatus.RECONCILING
        assert connector.send_count == 1
        assert connector.lookup_count == 1
        assert _ledger_row(url, operation_id)[0] == "in_flight"
        assert _approval_consumed(url, approval_id)
        run = await worker.run_store.get_run(TN, run_id)
        assert run is not None and run.status is RunStatus.RECONCILING
        with psycopg.connect(url) as conn:
            failed_events = conn.execute(
                """SELECT count(*) FROM runtime.run_events
                   WHERE tenant_id=%s AND run_id=%s AND event_type='run.failed'""",
                (TN, run_id),
            ).fetchone()[0]
        assert failed_events == 0
        monkeypatch.setattr(ledger, "update_status", original_update)
        done = await worker.run_service.advance_run(
            TN, run_id, owner_id="worker-2", expected_state_version=retry.new_state_version
        )
        assert done.status is RunStatus.SUCCEEDED
        assert connector.send_count == 1
        assert connector.lookup_count == 2
        assert _ledger_row(url, operation_id)[0] == "succeeded"


async def test_offline_replay_rejects_custom_writable_ledger_adapter(migrated_temp_db):
    url = migrated_temp_db
    _seed(url)
    connector = FaultInjectableTicketConnector()
    worker = _prepare_crash(url, connector)
    async with worker.worker_runtime.open():
        run_id, operation_id, _approval_id, version = await _crash_accepted(worker, connector, url)
        _expire(url, run_id)
        reconciling = await worker.run_service.advance_run(
            TN, run_id, owner_id="worker-2", expected_state_version=version
        )
        assert reconciling.status is RunStatus.RECONCILING
        assert _ledger_row(url, operation_id)[0] == "in_flight"

    class CustomLedgerAdapter:
        def __init__(self, database_url: str) -> None:
            self._database_url = database_url

        def _repo(self):
            return PostgresOperationLedgerRepository(self._database_url, read_only=False)

        async def get_operation(self, tenant_id, operation_id):
            return await self._repo().get_operation(tenant_id, operation_id)

        async def reserve_once(self, req):
            return await self._repo().reserve_once(req)

        async def update_status(self, **kwargs):
            return await self._repo().update_status(**kwargs)

    class CustomScenario:
        scene_id = "business_ops"
        scene_version = "1"
        manifest = worker.run_service.scenario_registry["business_ops"]["1"].manifest

        def __init__(self):
            self.ledger = CustomLedgerAdapter(url)

        async def advance(self, ctx, checkpoint_id, signal):
            await self.ledger.update_status(
                tenant_id=TN,
                operation_id=operation_id,
                lease_owner="replay",
                fencing_token=1,
                expected_statuses=("in_flight",),
                next_status="unknown",
            )
            from nexa.contracts.run import ScenarioOutcome

            return ScenarioOutcome("succeeded")

    before = _runtime_snapshot(url)
    with pytest.raises(ReplayBlocked):
        wire_offline_replay(
            NexaSettings(database_url=url),
            scenario_registry={"business_ops": {"1": CustomScenario()}},
        )
    with pytest.raises(ReplayBlocked):
        await run_offline_replay(
            NexaSettings(database_url=url),
            tenant_id=TN,
            run_id=run_id,
            scenario_registry={"business_ops": {"1": CustomScenario()}},
        )
    assert _runtime_snapshot(url) == before
    assert _ledger_row(url, operation_id)[0] == "in_flight"


@pytest.mark.parametrize(
    ("lookup", "supports_lookup", "lookup_error", "expected_status", "expected_code", "event_type"),
    [
        (None, True, True, RunStatus.MANUAL_REVIEW, "manual_review_required", "run.manual_review"),
        (
            "indeterminate",
            True,
            False,
            RunStatus.MANUAL_REVIEW,
            "manual_review_required",
            "run.manual_review",
        ),
        (None, False, False, RunStatus.MANUAL_REVIEW, "lookup_unsupported", "run.manual_review"),
        ("failed", True, False, RunStatus.FAILED, "write_operation_failed", "run.failed"),
        (
            "definitely_not_accepted",
            True,
            False,
            RunStatus.FAILED,
            "write_not_accepted",
            "run.failed",
        ),
    ],
    ids=["lookup-timeout", "indeterminate", "lookup-unsupported", "failed", "not-accepted"],
)
async def test_reconcile_terminal_commit_crash_keeps_canonical_error_code(
    migrated_temp_db,
    monkeypatch,
    lookup,
    supports_lookup,
    lookup_error,
    expected_status,
    expected_code,
    event_type,
):
    url = migrated_temp_db
    _seed(url)
    connector = FaultInjectableTicketConnector()
    worker = _prepare_crash(url, connector)
    if not supports_lookup:
        tool = worker.tool_registry.get("biz_create_ticket")
        worker.tool_registry._tools["biz_create_ticket"] = replace(
            tool, spec=replace(tool.spec, supports_lookup=False)
        )
    async with worker.worker_runtime.open():
        created = await worker.run_service.create_run(
            _ctx(), scene_id="business_ops", input_payload=ARGS
        )
        run_id = created.run.run_id
        operation_id = f"op:{run_id}:biz_create_ticket:rev1"
        connector.configure_operation(
            operation_id,
            "accepted_then_unknown",
            tenant_id=TN,
            lookup_override=lookup,
            error=WorkerCrash(),
        )
        waiting = await worker.run_service.advance_run(
            TN, run_id, owner_id="worker-1", expected_state_version=0
        )
        queued = await worker.run_service.submit_approval_decision(
            _approver_ctx(),
            run_id=run_id,
            approval_id=waiting.approval_id,
            decision="approved",
            expected_state_version=waiting.new_state_version,
            interrupt_id=next(
                event.payload["interrupt_id"]
                for event in waiting.events
                if event.event_type == "approval.requested"
            ),
        )
        with pytest.raises(WorkerCrash):
            await worker.run_service.advance_run(
                TN, run_id, owner_id="worker-1", expected_state_version=queued.new_state_version
            )
        _expire(url, run_id)
        reconciling = await worker.run_service.advance_run(
            TN, run_id, owner_id="worker-2", expected_state_version=queued.new_state_version
        )
        assert reconciling.status is RunStatus.RECONCILING
        if lookup_error:

            async def boom(ctx, op_id):
                del ctx, op_id
                raise TimeoutError("lookup timed out")

            monkeypatch.setattr(connector, "lookup", boom)

        async def crash_before_commit(_conn, _run_id):
            raise RuntimeError("injected before commit")

        worker.run_store.before_commit_hook = crash_before_commit
        with pytest.raises(RuntimeError, match="injected before commit"):
            await worker.run_service.advance_run(
                TN,
                run_id,
                owner_id="worker-2",
                expected_state_version=reconciling.new_state_version,
            )
        worker.run_store.before_commit_hook = None
        assert _ledger_row(url, operation_id)[0] in {"failed", "manual_review"}
        lookup_before = connector.lookup_count
        _expire(url, run_id)
        done = await worker.run_service.advance_run(
            TN,
            run_id,
            owner_id="worker-3",
            expected_state_version=reconciling.new_state_version,
        )
        assert done.status is expected_status
        assert connector.send_count == 1
        assert connector.lookup_count == lookup_before
        with psycopg.connect(url) as conn:
            event = conn.execute(
                """SELECT payload_jsonb FROM runtime.run_events
                   WHERE tenant_id=%s AND run_id=%s AND event_type=%s
                   ORDER BY seq DESC LIMIT 1""",
                (TN, run_id, event_type),
            ).fetchone()[0]
        assert event["error_code"] == expected_code
        assert event["error_code"] not in {"already_failed", "already_manual_review"}


def _checkpoint_ids(url: str, run_id: str) -> list[str]:
    with psycopg.connect(url) as conn:
        return [
            row[0]
            for row in conn.execute(
                """SELECT checkpoint_id FROM runtime.run_checkpoint_refs
                   WHERE tenant_id=%s AND run_id=%s
                   ORDER BY state_version""",
                (TN, run_id),
            )
        ]


async def _manual_review_run(worker, connector, url, monkeypatch):
    created = await worker.run_service.create_run(
        _ctx(), scene_id="business_ops", input_payload=ARGS
    )
    run_id = created.run.run_id
    operation_id = f"op:{run_id}:biz_create_ticket:rev1"
    connector.configure_operation(
        operation_id,
        "accepted_then_unknown",
        tenant_id=TN,
        error=WorkerCrash(),
    )
    waiting = await worker.run_service.advance_run(
        TN, run_id, owner_id="worker-1", expected_state_version=0
    )
    paused = await worker.run_store.get_run(TN, run_id)
    assert paused is not None and paused.checkpoint_id is not None
    approval_checkpoint = paused.checkpoint_id
    queued = await worker.run_service.submit_approval_decision(
        _approver_ctx(),
        run_id=run_id,
        approval_id=waiting.approval_id,
        decision="approved",
        expected_state_version=waiting.new_state_version,
        interrupt_id=next(
            event.payload["interrupt_id"]
            for event in waiting.events
            if event.event_type == "approval.requested"
        ),
    )
    with pytest.raises(WorkerCrash):
        await worker.run_service.advance_run(
            TN, run_id, owner_id="worker-1", expected_state_version=queued.new_state_version
        )
    _expire(url, run_id)
    reconciling = await worker.run_service.advance_run(
        TN, run_id, owner_id="worker-2", expected_state_version=queued.new_state_version
    )
    reconciling_run = await worker.run_store.get_run(TN, run_id)
    assert reconciling_run is not None and reconciling_run.checkpoint_id is not None
    reconcile_checkpoint = reconciling_run.checkpoint_id

    async def boom(ctx, op_id):
        del ctx, op_id
        raise TimeoutError("lookup timed out")

    monkeypatch.setattr(connector, "lookup", boom)
    reviewed = await worker.run_service.advance_run(
        TN, run_id, owner_id="worker-2", expected_state_version=reconciling.new_state_version
    )
    assert reviewed.status is RunStatus.MANUAL_REVIEW
    return run_id, approval_checkpoint, reconcile_checkpoint


async def test_business_ops_manual_review_replay_honors_requested_checkpoint(
    migrated_temp_db, monkeypatch
):
    url = migrated_temp_db
    _seed(url)
    connector = FaultInjectableTicketConnector()
    worker = _prepare_crash(url, connector)
    async with worker.worker_runtime.open():
        run_id, approval_checkpoint, reconcile_checkpoint = await _manual_review_run(
            worker, connector, url, monkeypatch
        )
        run = await worker.run_store.get_run(TN, run_id)
        assert run is not None and run.checkpoint_id is not None
        current = run.checkpoint_id
    before = _runtime_snapshot(url)
    replay = wire_offline_replay(NexaSettings(database_url=url))
    async with replay.run_pool:
        omitted = await replay.run_service.replay_offline(TN, run_id)
        explicit = await replay.run_service.replay_offline(TN, run_id, checkpoint_id=current)
        early_approval = await replay.run_service.replay_offline(
            TN, run_id, checkpoint_id=approval_checkpoint
        )
        with pytest.raises(ReplayBlocked):
            await replay.run_service.replay_offline(TN, run_id, checkpoint_id=reconcile_checkpoint)
        missing = await replay.run_service.replay_offline(
            TN, run_id, checkpoint_id="ckpt-does-not-exist"
        )
    assert omitted.outcome_kind == "manual_review"
    assert explicit.outcome_kind == "manual_review"
    assert early_approval.outcome_kind == "wait_approval"
    assert missing.outcome_kind == "failed"
    assert missing.error_code == "exact_checkpoint_not_found"
    assert _runtime_snapshot(url) == before


async def test_business_ops_failed_replay_honors_requested_checkpoint(
    migrated_temp_db, monkeypatch
):
    url = migrated_temp_db
    _seed(url)
    connector = FaultInjectableTicketConnector()
    worker = _prepare_crash(url, connector)
    async with worker.worker_runtime.open():
        created = await worker.run_service.create_run(
            _ctx(), scene_id="business_ops", input_payload=ARGS
        )
        run_id = created.run.run_id
        waiting = await worker.run_service.advance_run(
            TN, run_id, owner_id="worker-1", expected_state_version=0
        )
        paused = await worker.run_store.get_run(TN, run_id)
        assert paused is not None and paused.checkpoint_id is not None
        approval_checkpoint = paused.checkpoint_id
        queued = await worker.run_service.submit_approval_decision(
            _approver_ctx(),
            run_id=run_id,
            approval_id=waiting.approval_id,
            decision="approved",
            expected_state_version=waiting.new_state_version,
            interrupt_id=next(
                event.payload["interrupt_id"]
                for event in waiting.events
                if event.event_type == "approval.requested"
            ),
        )
        operation_id = f"op:{run_id}:biz_create_ticket:rev1"
        connector.configure_operation(
            operation_id,
            "accepted_then_unknown",
            tenant_id=TN,
            error=WorkerCrash(),
        )
        with pytest.raises(WorkerCrash):
            await worker.run_service.advance_run(
                TN, run_id, owner_id="worker-1", expected_state_version=queued.new_state_version
            )
        _expire(url, run_id)
        reconciling = await worker.run_service.advance_run(
            TN, run_id, owner_id="worker-2", expected_state_version=queued.new_state_version
        )
        reconciling_run = await worker.run_store.get_run(TN, run_id)
        assert reconciling_run is not None and reconciling_run.checkpoint_id is not None
        reconcile_checkpoint = reconciling_run.checkpoint_id
        ledger = worker.operation_ledger
        original_get = ledger.get_operation
        calls = {"n": 0}

        async def fail_once(tenant_id, op_id):
            calls["n"] += 1
            if calls["n"] == 1:
                raise ControlStoreUnavailableError("operation ledger unavailable")
            return await original_get(tenant_id, op_id)

        monkeypatch.setattr(ledger, "get_operation", fail_once)
        failed = await worker.run_service.advance_run(
            TN, run_id, owner_id="worker-2", expected_state_version=reconciling.new_state_version
        )
        assert failed.status is RunStatus.FAILED
        run = await worker.run_store.get_run(TN, run_id)
        assert run is not None and run.checkpoint_id is not None
        current = run.checkpoint_id
    before = _runtime_snapshot(url)
    replay = wire_offline_replay(NexaSettings(database_url=url))
    async with replay.run_pool:
        omitted = await replay.run_service.replay_offline(TN, run_id)
        explicit = await replay.run_service.replay_offline(TN, run_id, checkpoint_id=current)
        early_approval = await replay.run_service.replay_offline(
            TN, run_id, checkpoint_id=approval_checkpoint
        )
        with pytest.raises(ReplayBlocked):
            await replay.run_service.replay_offline(TN, run_id, checkpoint_id=reconcile_checkpoint)
        missing = await replay.run_service.replay_offline(
            TN, run_id, checkpoint_id="ckpt-does-not-exist"
        )
    assert omitted.outcome_kind == "failed"
    assert omitted.error_code == "control_store_unavailable"
    assert explicit.outcome_kind == "failed"
    assert explicit.error_code == "control_store_unavailable"
    assert early_approval.outcome_kind == "wait_approval"
    assert missing.outcome_kind == "failed"
    assert missing.error_code == "exact_checkpoint_not_found"
    assert _runtime_snapshot(url) == before
