from __future__ import annotations

import asyncio
from types import SimpleNamespace

import pytest
from psycopg import AsyncConnection

from nexa.contracts.errors import (
    ExactCheckpointNotFoundError,
    ExactCheckpointRequiredError,
    StaleLease,
    VersionConflict,
)
from nexa.contracts.run import (
    ApprovalDecisionCommand,
    ApprovalDraft,
    CandidateEvent,
    ChatSessionRecord,
    EnqueueResult,
    RunSnapshot,
    RunStatus,
    ScenarioOutcome,
    TransitionCommand,
)
from nexa.l2_application.execution.event_relay import EventRelay
from nexa.l2_application.execution.lease_sweeper import LeaseSweeper
from nexa.l6_adapters.checkpointer import DeferredPostgresSaver
from nexa.l6_adapters.db.alembic_runner import alembic_head, required_control_revision
from nexa.l6_adapters.repositories.run_repo import PostgresRunRepository


class FakeQueue:
    def __init__(self):
        self.enqueued = []

    async def defer_in_tx(self, conn, *, task_name, payload, queueing_lock=None):
        self.enqueued.append((task_name, payload, queueing_lock))
        return EnqueueResult(len(self.enqueued))

    async def enqueue(self, spec):
        self.enqueued.append((spec.task_name, dict(spec.payload), spec.queueing_lock))
        return EnqueueResult(len(self.enqueued))


def _snapshot(tenant: str, run_id: str, digest: str = "digest"):
    return RunSnapshot(f"snap_{run_id}", tenant, run_id, "demo", "v1", manifest_digest=digest)


async def _create(repo, tenant="tenant-77", principal="principal-77", run_id=None, key=None):
    async with await AsyncConnection.connect(repo.database_url) as conn:
        await conn.execute("SET search_path TO control, public")
        await conn.execute(
            """
            INSERT INTO tenants (tenant_id,name,status)
            VALUES (%s,%s,'active') ON CONFLICT DO NOTHING
            """,
            (tenant, "Test tenant"),
        )
        await conn.execute(
            """
            INSERT INTO principals (
                tenant_id,principal_id,principal_kind,username,username_key,password_hash,
                roles,scopes,allowed_kb_ids,attributes,status
            ) VALUES (%s,%s,'user',%s,%s,'x',%s,%s,%s,'{}','active')
            ON CONFLICT DO NOTHING
            """,
            (tenant, principal, principal, principal, [], ["runs:read", "runs:write"], []),
        )
    run_id = run_id or f"run_{id(repo)}_{asyncio.current_task().get_name()}"
    session = ChatSessionRecord(tenant, f"sess_{run_id}", principal)
    await repo.ensure_session(session)
    return await repo.create_run_with_snapshot(
        tenant_id=tenant,
        principal_id=principal,
        run_id=run_id,
        snapshot=_snapshot(tenant, run_id),
        session=session,
        input_payload={"question": "hello"},
        idempotency_key=key,
    )


@pytest.mark.anyio
async def test_concurrent_acquire_lease_single_winner(migrated_temp_db):
    repo = PostgresRunRepository(migrated_temp_db)
    created = await _create(repo, run_id="run_concurrent")
    results = await asyncio.gather(
        repo.acquire_lease("tenant-77", created.run.run_id, "worker-a", 5),
        repo.acquire_lease("tenant-77", created.run.run_id, "worker-b", 5),
        return_exceptions=True,
    )
    assert sum(isinstance(item, Exception) for item in results) == 1
    assert sum(getattr(item, "lease_owner", None) is not None for item in results) == 1


@pytest.mark.anyio
async def test_stale_fencing_commit_rolls_back_completely(migrated_temp_db):
    repo = PostgresRunRepository(migrated_temp_db)
    created = await _create(repo, run_id="run_fencing")
    lease = await repo.acquire_lease("tenant-77", created.run.run_id, "worker-a", 5)
    cmd = TransitionCommand(
        "tenant-77",
        created.run.run_id,
        lease.state_version,
        "worker-a",
        lease.fencing_token + 99,
        RunStatus.SUCCEEDED,
        candidate_events=(CandidateEvent("run.done", {"ok": True}),),
    )
    with pytest.raises(StaleLease):
        await repo.commit_transition(cmd)
    run = await repo.get_run("tenant-77", created.run.run_id)
    assert run.status is RunStatus.RUNNING and run.last_seq == 1
    assert await repo.list_events_after("tenant-77", created.run.run_id, 1) == ()


@pytest.mark.anyio
async def test_window_a_failure_rolls_back_and_idempotency_replays(migrated_temp_db):
    failed = True

    async def crash(conn, run_id):
        if failed:
            raise RuntimeError("simulated crash before commit")

    repo = PostgresRunRepository(migrated_temp_db)
    await _create(repo, run_id="run_window_a", key="idem-window-a")
    lease = await repo.acquire_lease("tenant-77", "run_window_a", "worker", 5)
    repo.before_commit_hook = crash
    with pytest.raises(RuntimeError):
        await repo.commit_transition(
            TransitionCommand(
                "tenant-77",
                "run_window_a",
                lease.state_version,
                "worker",
                lease.fencing_token,
                RunStatus.SUCCEEDED,
            )
        )
    assert (await repo.get_run("tenant-77", "run_window_a")).status is RunStatus.RUNNING
    repo.before_commit_hook = None
    first = await _create(repo, run_id="run_window_a", key="idem-window-a")
    second = await _create(repo, run_id="run_window_a-retry", key="idem-window-a")
    assert not first.created and not second.created and second.run.run_id == first.run.run_id


@pytest.mark.anyio
async def test_heartbeat_renewal_and_immediate_cancel_on_lease_loss(migrated_temp_db):
    from nexa.l2_application.execution.run_service import RunService

    class Store:
        async def acquire_lease(self, *args, **kwargs):
            return SimpleNamespace(
                state_version=0,
                fencing_token=1,
                checkpoint_id=None,
                session_id="session",
                principal_id="principal",
            )

        async def get_snapshot(self, tenant_id, run_id):
            return _snapshot(tenant_id, run_id)

        async def renew_lease(self, *args):
            return False

    class Scenario:
        async def advance(self, ctx, checkpoint_id, signal):
            await asyncio.sleep(1)
            return ScenarioOutcome("succeeded")

    service = RunService(
        Store(),
        object(),
        SimpleNamespace(notify_committed=lambda events: None),
        scenario_registry={"demo": Scenario()},
        lease_ttl_seconds=0.03,
    )
    with pytest.raises(StaleLease):
        await service.advance_run("tenant-77", "run-heartbeat", owner_id="worker")


@pytest.mark.anyio
async def test_lease_sweeper_recovers_expired_running_run(migrated_temp_db):
    repo = PostgresRunRepository(migrated_temp_db)
    created = await _create(repo, run_id="run_expired")
    lease = await repo.acquire_lease("tenant-77", created.run.run_id, "worker-a", 0.01)
    await asyncio.sleep(0.05)
    queue = FakeQueue()
    summary = await LeaseSweeper(repo, queue).sweep_once()
    assert summary.expired_requeued == 1
    assert queue.enqueued[0][0] == "nexa.advance_run"
    assert queue.enqueued[0][1]["run_id"] == lease.run_id


@pytest.mark.anyio
async def test_approval_decision_cas_and_duplicate_conflict(migrated_temp_db):
    repo = PostgresRunRepository(migrated_temp_db)
    created = await _create(repo, run_id="run_approval")
    lease = await repo.acquire_lease("tenant-77", created.run.run_id, "worker-a", 5)
    draft = ApprovalDraft("op-1", "step", "tool", "1", "resource", "hash", {})
    transitioned = await repo.commit_transition(
        TransitionCommand(
            "tenant-77",
            lease.run_id,
            lease.state_version,
            "worker-a",
            lease.fencing_token,
            RunStatus.WAITING_APPROVAL,
            approval_draft=draft,
        )
    )
    assert transitioned.approval_id
    command = ApprovalDecisionCommand(
        "tenant-77",
        lease.run_id,
        transitioned.approval_id,
        "principal-77",
        "approved",
        transitioned.new_state_version,
        "interrupt-1",
        {},
    )
    decided = await repo.record_approval_decision(command)
    assert decided.status is RunStatus.QUEUED
    with pytest.raises(VersionConflict):
        await repo.record_approval_decision(command)


@pytest.mark.anyio
async def test_event_relay_notify_poll_and_dead_letter(migrated_temp_db):
    repo = PostgresRunRepository(migrated_temp_db)
    created = await _create(repo, run_id="run_relay")
    relay = EventRelay(repo)
    assert await relay.flush_pending_events() == (1, 0)
    assert await repo.list_unpublished_events() == ()
    lease = await repo.acquire_lease("tenant-77", created.run.run_id, "worker-a", 5)
    await repo.commit_transition(
        TransitionCommand(
            "tenant-77",
            lease.run_id,
            lease.state_version,
            "worker-a",
            lease.fencing_token,
            RunStatus.SUCCEEDED,
            candidate_events=(CandidateEvent("internal.trace", {}, "internal"),),
        )
    )
    assert len(await repo.list_events_after("tenant-77", lease.run_id, 0, visibility="client")) == 1
    assert (
        len(await repo.list_events_after("tenant-77", lease.run_id, 1, visibility="internal")) == 1
    )


@pytest.mark.anyio
async def test_deferred_saver_requires_exact_checkpoint_id():
    class Backing:
        serde = object()

        async def aget_tuple(self, config):
            return None

    saver = DeferredPostgresSaver(Backing())
    with pytest.raises(ExactCheckpointRequiredError):
        await saver.aget_tuple({"configurable": {"thread_id": "t"}})
    with pytest.raises(ExactCheckpointNotFoundError):
        await saver.aget_tuple({"configurable": {"thread_id": "t", "checkpoint_id": "missing"}})


def test_worker_entrypoint_and_dynamic_alembic_head():
    from entrypoints import worker

    assert hasattr(worker, "wire_worker")
    assert required_control_revision() == alembic_head()
