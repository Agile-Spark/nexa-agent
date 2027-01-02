from __future__ import annotations

import asyncio
import os
import sys
from contextlib import aclosing
from dataclasses import asdict, replace
from datetime import UTC, datetime, timedelta
from threading import Lock
from typing import NotRequired, TypedDict

import psycopg
import pytest
from langgraph.checkpoint.base import empty_checkpoint
from langgraph.checkpoint.postgres.aio import AsyncPostgresSaver
from langgraph.graph import END, START, StateGraph
from langgraph.types import Command, Interrupt, interrupt
from psycopg import sql

from nexa.composition import NexaSettings
from nexa.composition.wiring import wire_worker
from nexa.contracts.errors import (
    ControlStoreUnavailableError,
    ExactCheckpointNotFoundError,
    ExactCheckpointRequiredError,
    StaleLease,
    VersionConflict,
)
from nexa.contracts.run import (
    ApprovalDraft,
    CandidateEvent,
    EnqueueSpec,
    RunRecord,
    RunStatus,
    ScenarioManifest,
    ScenarioOutcome,
    ScenarioRunContext,
    TransitionCommand,
)
from nexa.contracts.security import SecurityContext
from nexa.l3_scenarios.langgraph_bridge import LangGraphScenarioBridge
from nexa.l6_adapters.checkpointer import CheckpointBatch, DeferredPostgresSaver
from nexa.l6_adapters.repositories.run_repo import PostgresRunRepository

pytestmark = pytest.mark.asyncio
TN = "default"
OWNER = "runtime-owner"
ACTOR = "runtime-approver"


def _seed(url):
    with psycopg.connect(url) as conn:
        conn.execute(
            """INSERT INTO control.principals
               (tenant_id, principal_id, principal_kind, username, username_key, password_hash)
               VALUES (%s,%s,'user',%s,%s,'unused')""",
            (TN, OWNER, OWNER, OWNER),
        )
    now = datetime.now(UTC)
    return SecurityContext(
        TN,
        OWNER,
        ACTOR,
        frozenset(),
        frozenset(),
        frozenset(),
        "request-test",
        now,
        now + timedelta(hours=1),
    )


def _expire(url, run_id):
    with psycopg.connect(url) as conn:
        conn.execute(
            """UPDATE runtime.runs SET lease_until=clock_timestamp()-interval '1 second'
               WHERE tenant_id=%s AND run_id=%s""",
            (TN, run_id),
        )


def _runtime_counts(url):
    tables = (
        "checkpoints",
        "checkpoint_blobs",
        "checkpoint_writes",
        "run_checkpoint_refs",
        "approvals",
        "run_events",
        "run_signals",
        "procrastinate_jobs",
    )
    with psycopg.connect(url) as conn:
        return tuple(
            conn.execute(
                sql.SQL("SELECT count(*) FROM runtime.{}").format(sql.Identifier(table))
            ).fetchone()[0]
            for table in tables
        )


def _worker(url, scenario=None, *, ttl=30):
    registry = {scenario.scene_id: {scenario.scene_version: scenario}} if scenario else None
    return wire_worker(
        NexaSettings(database_url=url, run_lease_ttl_seconds=ttl), scenario_registry=registry
    )


async def _create(container, ctx, scene_id="runtime_check"):
    return await container.run_service.create_run(
        ctx, scene_id=scene_id, input_payload={"text": "saved"}
    )


def _config(thread, checkpoint_id=None, namespace=""):
    return {
        "configurable": {
            "thread_id": thread,
            "checkpoint_ns": namespace,
            **({"checkpoint_id": checkpoint_id} if checkpoint_id else {}),
        }
    }


async def _batch(saver, thread, parent=None, namespace="", *, interrupt_id=None):
    config = _config(thread, parent, namespace)
    checkpoint = empty_checkpoint()
    checkpoint["channel_values"] = {"value": "stored"}
    checkpoint["channel_versions"] = {"value": "1"}
    written = await saver.aput(config, checkpoint, {"step": 0}, {"value": "1"})
    await saver.aput_writes(written, [("value", "pending")], "completed-task")
    if interrupt_id is not None:
        await saver.aput_writes(
            written, [("__interrupt__", [Interrupt("approve", id=interrupt_id)])], "task-1"
        )
    return saver.take_batch(thread_id=thread, checkpoint_ns=namespace)


def _draft():
    return ApprovalDraft(
        "op-1",
        "step-1",
        "controlled.tool",
        "1",
        "controlled:target",
        "hash",
        {},
        interrupt_id="interrupt-1",
    )


def _command(lease, **kwargs):
    return TransitionCommand(
        TN,
        lease.run_id,
        lease.state_version,
        lease.lease_owner,
        lease.fencing_token,
        **kwargs,
    )


async def _drain(runtime):
    await runtime.app.run_worker_async(
        wait=False, install_signal_handlers=False, listen_notify=False
    )


async def test_concurrent_acquisition_and_stale_fencing_leave_no_writes(migrated_temp_db):
    url = migrated_temp_db
    ctx = _seed(url)
    worker = _worker(url)
    async with worker.worker_runtime.open():
        run_id = (await _create(worker, ctx)).run.run_id
        repo = worker.run_store
        results = await asyncio.gather(
            repo.acquire_lease(TN, run_id, "worker-a", 30, 0),
            repo.acquire_lease(TN, run_id, "worker-b", 30, 0),
            return_exceptions=True,
        )
        (winner,) = [item for item in results if isinstance(item, RunRecord)]
        (loser,) = [item for item in results if isinstance(item, StaleLease)]
        assert winner.fencing_token == 1 and loser
        _expire(url, run_id)
        takeover = await repo.acquire_lease(TN, run_id, "worker-c", 30, 999)
        assert takeover.fencing_token == 2
        before = _runtime_counts(url)
        batch = await _batch(repo.saver, f"{TN}:{run_id}")
        with pytest.raises(StaleLease):
            await repo.commit_transition(
                _command(
                    winner,
                    next_status=RunStatus.WAITING_APPROVAL,
                    checkpoint_batch=batch,
                    approval_draft=_draft(),
                    candidate_events=(CandidateEvent("run.done"),),
                    next_job=EnqueueSpec(
                        "interactive",
                        "nexa.advance_run",
                        {
                            "tenant_id": TN,
                            "run_id": run_id,
                            "expected_state_version": 1,
                        },
                    ),
                )
            )
        assert _runtime_counts(url) == before
        actual = await repo.get_run(TN, run_id)
        assert actual.lease_owner == "worker-c" and actual.state_version == 0
        assert actual.checkpoint_id is None and actual.last_seq == 1


class BlockingScenario:
    scene_id = "blocking"
    scene_version = "1"
    manifest = ScenarioManifest("state/1", "policy/1", "model/1")

    def __init__(self):
        self.started = asyncio.Event()
        self.cleaned = asyncio.Event()

    async def advance(self, ctx, checkpoint_id, signal):
        self.started.set()
        try:
            await asyncio.Future()
        finally:
            self.cleaned.set()


@pytest.mark.parametrize("failure", ["takeover", "renewal_error", "cancel"])
async def test_heartbeat_renews_then_cleans_up_without_transition(migrated_temp_db, failure):
    url = migrated_temp_db
    ctx = _seed(url)
    scenario = BlockingScenario()
    worker = _worker(url, scenario, ttl=3)
    async with worker.worker_runtime.open():
        repo = worker.run_store
        run_id = (await _create(worker, ctx, scenario.scene_id)).run.run_id
        with psycopg.connect(url) as conn:
            conn.execute("""
                CREATE FUNCTION runtime.test_renew() RETURNS trigger LANGUAGE plpgsql AS $$
                BEGIN
                    IF NEW.lease_owner = OLD.lease_owner AND NEW.lease_until > OLD.lease_until THEN
                        IF NEW.cancel_requested THEN
                            RAISE EXCEPTION 'injected renewal failure';
                        END IF;
                        PERFORM pg_notify('test_renewed', NEW.run_id);
                    END IF;
                    RETURN NEW;
                END $$;
                CREATE TRIGGER test_renew BEFORE UPDATE ON runtime.runs
                    FOR EACH ROW EXECUTE FUNCTION runtime.test_renew();
            """)
        async with await psycopg.AsyncConnection.connect(url, autocommit=True) as listener:
            await listener.execute("LISTEN test_renewed")
            task = asyncio.create_task(worker.run_service.advance_run(TN, run_id, owner_id="old"))
            try:
                async with asyncio.timeout(5):
                    await scenario.started.wait()
                    initial = await repo.get_run(TN, run_id)
                    async with aclosing(listener.notifies()) as notifications:
                        assert (await anext(notifications)).payload == run_id
                    renewed = await repo.get_run(TN, run_id)
                    assert renewed.lease_until > initial.lease_until
                    assert 0.5 < (renewed.lease_until - initial.lease_until).total_seconds() < 2.5
                    if failure == "takeover":
                        _expire(url, run_id)
                        taken = await repo.acquire_lease(TN, run_id, "new", 30, 99)
                        assert taken.fencing_token == 2
                    elif failure == "renewal_error":
                        with psycopg.connect(url) as conn:
                            conn.execute(
                                "UPDATE runtime.runs SET cancel_requested=true WHERE run_id=%s",
                                (run_id,),
                            )
                    else:
                        task.cancel()
                    expected = asyncio.CancelledError if failure == "cancel" else StaleLease
                    with pytest.raises(expected) as error:
                        await task
                    if failure == "renewal_error":
                        assert isinstance(error.value.__cause__, ControlStoreUnavailableError)
                    assert scenario.cleaned.is_set()
                    run = await repo.get_run(TN, run_id)
                    assert (
                        run.state_version == 0 and run.last_seq == 1 and run.checkpoint_id is None
                    )
            finally:
                if not task.done():
                    task.cancel()
                await asyncio.gather(task, return_exceptions=True)


async def _wait_for_db_lock(observer, locker_pid, query_fragment):
    async with asyncio.timeout(4):
        while True:
            cursor = await observer.execute(
                """SELECT EXISTS (
                       SELECT FROM pg_stat_activity WHERE datname=current_database()
                         AND %s=ANY(pg_blocking_pids(pid)) AND position(%s in query) > 0
                   )""",
                (locker_pid, query_fragment),
            )
            if (await cursor.fetchone())[0]:
                return
            await asyncio.sleep(0.01)


async def test_lease_covers_snapshot_read_even_if_another_worker_takes_over(migrated_temp_db):
    url = migrated_temp_db
    ctx = _seed(url)
    scenario = BlockingScenario()
    worker = _worker(url, scenario, ttl=2)
    async with (
        worker.worker_runtime.open(),
        await psycopg.AsyncConnection.connect(url) as locker,
        await psycopg.AsyncConnection.connect(url, autocommit=True) as observer,
    ):
        repo = worker.run_store
        run_id = (await _create(worker, ctx, scenario.scene_id)).run.run_id
        await locker.execute("LOCK runtime.run_snapshots IN ACCESS EXCLUSIVE MODE")
        advance = asyncio.create_task(worker.run_service.advance_run(TN, run_id, owner_id="old"))
        try:
            await _wait_for_db_lock(observer, locker.info.backend_pid, "runtime.run_snapshots")
            initial = await repo.get_run(TN, run_id)
            async with asyncio.timeout(3):
                while (await repo.get_run(TN, run_id)).lease_until == initial.lease_until:
                    await asyncio.sleep(0.01)
            _expire(url, run_id)
            other = PostgresRunRepository(url)
            taken = await other.acquire_lease(TN, run_id, "new", 30)
            assert taken.fencing_token == 2
            async with asyncio.timeout(3):
                with pytest.raises(StaleLease):
                    await advance
            await locker.rollback()
            assert not scenario.started.is_set()
            assert await repo.get_run(TN, run_id) == taken
        finally:
            advance.cancel()
            await asyncio.gather(advance, return_exceptions=True)


async def test_blocked_pg_renewal_cancels_execution_before_unlock(migrated_temp_db):
    url = migrated_temp_db
    ctx = _seed(url)
    scenario = BlockingScenario()
    worker = _worker(url, scenario, ttl=1.2)
    async with (
        worker.worker_runtime.open(),
        await psycopg.AsyncConnection.connect(url) as locker,
        await psycopg.AsyncConnection.connect(url, autocommit=True) as observer,
    ):
        run_id = (await _create(worker, ctx, scenario.scene_id)).run.run_id
        advance = asyncio.create_task(worker.run_service.advance_run(TN, run_id, owner_id="old"))
        try:
            async with asyncio.timeout(4):
                await scenario.started.wait()
                await locker.execute(
                    "SELECT 1 FROM runtime.runs WHERE run_id=%s FOR UPDATE", (run_id,)
                )
                await _wait_for_db_lock(observer, locker.info.backend_pid, "SET lease_until=")
                assert not scenario.cleaned.is_set()
                with pytest.raises(StaleLease):
                    await advance
                assert scenario.cleaned.is_set()
                while True:
                    cursor = await observer.execute(
                        """SELECT status,state_version,last_seq,lease_until <= clock_timestamp()
                           FROM runtime.runs WHERE run_id=%s""",
                        (run_id,),
                    )
                    status, version, seq, expired = await cursor.fetchone()
                    assert (status, version, seq) == ("running", 0, 1)
                    if expired:
                        break
                    await asyncio.sleep(0.01)
        finally:
            advance.cancel()
            await asyncio.gather(advance, return_exceptions=True)


async def test_real_sweeper_recovers_expired_running_and_orphaned_doing_jobs(migrated_temp_db):
    url = migrated_temp_db
    ctx = _seed(url)
    worker = _worker(url)
    runtime = worker.worker_runtime
    async with runtime.open():
        running = await _create(worker, ctx)
        queued = await _create(worker, ctx)
        old_id = await runtime.app.job_manager.register_worker()
        first = await runtime.app.job_manager.fetch_job(["interactive"], old_id)
        second = await runtime.app.job_manager.fetch_job(["interactive"], old_id)
        assert {first.id, second.id} == {running.enqueued_job_id, queued.enqueued_job_id}
        lease = await worker.run_store.acquire_lease(TN, running.run.run_id, "lost-worker", 30, 0)
        _expire(url, running.run.run_id)
        with psycopg.connect(url) as conn:
            conn.execute(
                """UPDATE runtime.procrastinate_workers
                   SET last_heartbeat=clock_timestamp()-interval '2 minutes' WHERE id=%s""",
                (old_id,),
            )
        swept = await worker.lease_sweeper.sweep_once()
        assert (swept.expired_requeued, swept.stalled_recovered) == (1, 1)
        with psycopg.connect(url) as conn:
            assert conn.execute(
                "SELECT status, attempts FROM runtime.procrastinate_jobs WHERE id=%s",
                (queued.enqueued_job_id,),
            ).fetchone() == ("todo", 1)
        await _drain(runtime)
        assert (await worker.run_store.get_run(TN, queued.run.run_id)).status is RunStatus.SUCCEEDED
        completed = await worker.run_store.get_run(TN, running.run.run_id)
        assert completed.status is RunStatus.SUCCEEDED
        assert completed.fencing_token == lease.fencing_token + 1


class ApprovalScenario:
    scene_id = "approval"
    scene_version = "2"
    manifest = ScenarioManifest("state/3", "policy/4", "route/2", {"summary": "7"}, {"tool": "4"})

    def __init__(self):
        self.pool = None
        self.restored = None

    async def advance(self, ctx, checkpoint_id, signal):
        saver = DeferredPostgresSaver(AsyncPostgresSaver(self.pool))
        thread = f"{ctx.security.tenant_id}:{ctx.run_id}"
        if checkpoint_id is not None:
            self.restored = await saver.aget_tuple(_config(thread, checkpoint_id))
        if signal is not None:
            assert self.restored is not None
            assert signal.interrupt_id == "interrupt-1"
            assert signal.payload["decision"] == "approved"
            assert signal.payload["approval_id"].startswith("approval_")
            return ScenarioOutcome(
                "succeeded", result_payload={"input": dict(ctx.snapshot.input_payload)}
            )
        return ScenarioOutcome(
            "wait_approval",
            checkpoint_batch=await _batch(saver, thread, checkpoint_id, interrupt_id="interrupt-1"),
            approval_draft=_draft(),
        )


class WindowAFault(RuntimeError):
    pass


class GraphApprovalScenario:
    scene_id = "graph_approval"
    scene_version = "1"
    manifest = ScenarioManifest("state/1", "policy/1", "model/1")

    def __init__(self, nodes):
        self.builder = StateGraph(dict)
        for name, node in nodes.items():
            self.builder.add_node(name, node)
            self.builder.add_edge(START, name)
            self.builder.add_edge(name, END)

    async def invoke(self, run_id, checkpoint_id, value):
        saver = DeferredPostgresSaver(self.pool, require_exact_checkpoint_id=bool(checkpoint_id))
        graph = self.builder.compile(checkpointer=saver)
        result = await graph.ainvoke(value, _config(f"{TN}:{run_id}", checkpoint_id))
        return result, saver.take_batch()

    async def advance(self, ctx, checkpoint_id, signal):
        value = (
            Command(resume={signal.interrupt_id: signal.payload["decision"]})
            if signal is not None
            else dict(ctx.snapshot.input_payload)
        )
        result, batch = await self.invoke(ctx.run_id, checkpoint_id, value)
        if pauses := result.get("__interrupt__"):
            return ScenarioOutcome(
                "wait_approval",
                checkpoint_batch=batch,
                approval_draft=replace(_draft(), interrupt_id=pauses[0].id),
            )
        return ScenarioOutcome("succeeded", checkpoint_batch=batch, result_payload=result)


async def test_parallel_approval_rejects_completed_task_interrupt(migrated_temp_db):
    async def left(_state):
        interrupt("left")

    async def right(_state):
        interrupt("right")

    url = migrated_temp_db
    ctx = _seed(url)
    scenario = GraphApprovalScenario({"left": left, "right": right})
    worker = _worker(url, scenario)
    scenario.pool = worker.run_pool
    async with worker.worker_runtime.open():
        repo = worker.run_store
        run_id = (await _create(worker, ctx, scenario.scene_id)).run.run_id
        lease = await repo.acquire_lease(TN, run_id, "first", 30, 0)
        result, batch = await scenario.invoke(run_id, None, {"text": "saved"})
        answered, pending = result["__interrupt__"]
        staged = await repo.commit_transition(
            _command(lease, next_status=RunStatus.QUEUED, checkpoint_batch=batch)
        )
        lease = await repo.acquire_lease(TN, run_id, "second", 30, staged.new_state_version)
        thread = f"{TN}:{run_id}"
        current_config = _config(thread, staged.checkpoint_id)
        original = await repo.saver.aget_tuple(current_config)
        before = _runtime_counts(url)
        for configs in ((original.parent_config,), (current_config, original.parent_config)):
            for config in configs:
                await repo.saver.aput_writes(config, [("invalid", "write")], "wrong-target")
            invalid = repo.saver.take_batch(thread_id=thread)
            with pytest.raises(ValueError, match="checkpoint"):
                await repo.commit_transition(
                    _command(lease, next_status=RunStatus.QUEUED, checkpoint_batch=invalid)
                )
            assert _runtime_counts(url) == before
            assert await repo.get_run(TN, run_id) == lease

        _, writes = await scenario.invoke(
            run_id, staged.checkpoint_id, Command(resume={answered.id: "approved"})
        )
        assert writes.operation_count > 0 and writes.latest_checkpoint_id is None
        stage_writes = _command(lease, next_status=RunStatus.QUEUED, checkpoint_batch=writes)
        staged = await repo.commit_transition(stage_writes)
        assert staged.checkpoint_id == current_config["configurable"]["checkpoint_id"]
        lease = await repo.acquire_lease(TN, run_id, "third", 30, staged.new_state_version)
        saved = await repo.saver.aget_tuple(current_config)
        completed_task = next(
            task
            for task, channel, values in saved.pending_writes
            if channel == "__interrupt__" and values[0].id == answered.id
        )
        assert any(
            task == completed_task and channel == "__no_writes__"
            for task, channel, _ in saved.pending_writes
        )
        command = _command(
            lease,
            next_status=RunStatus.WAITING_APPROVAL,
            approval_draft=replace(_draft(), interrupt_id=answered.id),
        )
        before = _runtime_counts(url)
        with pytest.raises(ExactCheckpointRequiredError, match="does not match"):
            await repo.commit_transition(command)
        assert _runtime_counts(url) == before
        assert await repo.get_run(TN, run_id) == lease
        paused = await repo.commit_transition(
            replace(command, approval_draft=replace(_draft(), interrupt_id=pending.id))
        )
        assert paused.status is RunStatus.WAITING_APPROVAL
        assert paused.checkpoint_id == staged.checkpoint_id


async def test_run_service_approves_two_interrupts_in_one_node(migrated_temp_db):
    async def ask_twice(_state):
        first = interrupt("first")
        second = interrupt("second")
        return {"decisions": [first, second]}

    url = migrated_temp_db
    ctx = _seed(url)
    scenario = GraphApprovalScenario({"ask_twice": ask_twice})
    worker = _worker(url, scenario)
    scenario.pool = worker.run_pool
    async with worker.worker_runtime.open():
        repo, service = worker.run_store, worker.run_service
        run_id = (await _create(worker, ctx, scenario.scene_id)).run.run_id
        outcome = await service.advance_run(TN, run_id, owner_id="first", expected_state_version=0)
        checkpoint_id = outcome.checkpoint_id
        approvals = []
        for question, decision in (("first", "approved"), ("second", "rejected")):
            assert outcome.status is RunStatus.WAITING_APPROVAL
            assert outcome.checkpoint_id == checkpoint_id
            approvals.append(outcome.approval_id)
            event = next(
                event for event in outcome.events if event.event_type == "approval.requested"
            )
            interrupt_id = event.payload["interrupt_id"]
            saved = await repo.saver.aget_tuple(_config(f"{TN}:{run_id}", checkpoint_id))
            assert any(
                channel == "__interrupt__" and values[0].value == question
                for _, channel, values in saved.pending_writes
            )
            queued = await service.submit_approval_decision(
                replace(ctx, principal_id=ACTOR),
                run_id=run_id,
                approval_id=outcome.approval_id,
                decision=decision,
                expected_state_version=outcome.new_state_version,
                interrupt_id=interrupt_id,
            )
            outcome = await service.advance_run(
                TN, run_id, owner_id=question, expected_state_version=queued.new_state_version
            )
        assert len(set(approvals)) == 2
        assert outcome.status is RunStatus.SUCCEEDED
        assert (await repo.get_run(TN, run_id)).result_payload == {
            "decisions": ["approved", "rejected"]
        }
        assert await repo.list_unconsumed_signals(TN, run_id) == ()


@pytest.mark.parametrize(
    ("status", "draft", "interrupt_id", "error"),
    [
        (RunStatus.WAITING_APPROVAL, _draft(), "other-interrupt", "does not match"),
        (RunStatus.WAITING_APPROVAL, _draft(), None, "does not match"),
        (RunStatus.WAITING_APPROVAL, None, "interrupt-1", "must agree"),
        (RunStatus.QUEUED, _draft(), "interrupt-1", "must agree"),
    ],
    ids=["wrong-interrupt", "no-interrupt", "no-draft", "draft-with-queued"],
)
async def test_invalid_approval_pause_rolls_back_transition(
    migrated_temp_db, status, draft, interrupt_id, error
):
    url = migrated_temp_db
    ctx = _seed(url)
    worker = _worker(url)
    async with worker.worker_runtime.open():
        repo = worker.run_store
        run_id = (await _create(worker, ctx)).run.run_id
        lease = await repo.acquire_lease(TN, run_id, "approval-test", 30, 0)
        thread = f"{TN}:{run_id}"
        batch = await _batch(repo.saver, thread, interrupt_id=interrupt_id)
        with psycopg.connect(url) as conn:
            conn.execute(
                """INSERT INTO runtime.run_signals (tenant_id,run_id,signal_id,kind)
                   VALUES (%s,%s,'test-signal','human_input')""",
                (TN, run_id),
            )
        before = _runtime_counts(url)
        with pytest.raises(ExactCheckpointRequiredError, match=error):
            await repo.commit_transition(
                _command(
                    lease,
                    next_status=status,
                    checkpoint_batch=batch,
                    approval_draft=draft,
                    consumed_signal_ids=("test-signal",),
                    candidate_events=(CandidateEvent("run.interrupted"),),
                )
            )
        assert _runtime_counts(url) == before
        assert await repo.get_run(TN, run_id) == lease
        assert [signal.signal_id for signal in await repo.list_unconsumed_signals(TN, run_id)] == [
            "test-signal"
        ]


async def test_approval_pause_requires_a_persisted_checkpoint_and_reference(migrated_temp_db):
    url = migrated_temp_db
    ctx = _seed(url)
    worker = _worker(url)
    async with worker.worker_runtime.open():
        repo = worker.run_store
        run_id = (await _create(worker, ctx)).run.run_id
        lease = await repo.acquire_lease(TN, run_id, "first", 30, 0)
        before = _runtime_counts(url)
        for transition in (
            {"next_status": RunStatus.WAITING_APPROVAL},
            {"next_status": RunStatus.WAITING_APPROVAL, "approval_draft": _draft()},
            {"next_status": RunStatus.QUEUED, "approval_draft": _draft()},
            {
                "next_status": RunStatus.WAITING_APPROVAL,
                "checkpoint_batch": repo.saver.take_batch(thread_id=f"{TN}:{run_id}"),
                "approval_draft": _draft(),
            },
        ):
            with pytest.raises(ExactCheckpointRequiredError):
                await repo.commit_transition(_command(lease, **transition))
            assert _runtime_counts(url) == before
            assert await repo.get_run(TN, run_id) == lease

        thread = f"{TN}:{run_id}"
        batch = await _batch(repo.saver, thread, interrupt_id="interrupt-1")
        staged = await repo.commit_transition(
            _command(lease, next_status=RunStatus.QUEUED, checkpoint_batch=batch)
        )
        lease = await repo.acquire_lease(TN, run_id, "second", 30, 1)
        with psycopg.connect(url) as conn:
            conn.execute("DELETE FROM runtime.run_checkpoint_refs WHERE run_id=%s", (run_id,))
        before = _runtime_counts(url)
        command = _command(lease, next_status=RunStatus.WAITING_APPROVAL, approval_draft=_draft())
        with pytest.raises(ExactCheckpointRequiredError):
            await repo.commit_transition(command)
        assert _runtime_counts(url) == before
        assert await repo.get_run(TN, run_id) == lease

        with psycopg.connect(url) as conn:
            conn.execute(
                """INSERT INTO runtime.run_checkpoint_refs
                   (tenant_id,run_id,checkpoint_id,state_version,thread_id)
                   VALUES (%s,%s,%s,1,%s)""",
                (TN, run_id, staged.checkpoint_id, thread),
            )
        with pytest.raises(ExactCheckpointRequiredError):
            await repo.commit_transition(replace(command, checkpoint_id="unrelated"))
        before = _runtime_counts(url)
        with pytest.raises(ExactCheckpointRequiredError, match="does not match"):
            await repo.commit_transition(
                replace(command, approval_draft=replace(_draft(), interrupt_id="unrelated"))
            )
        assert _runtime_counts(url) == before
        assert await repo.get_run(TN, run_id) == lease
        paused = await repo.commit_transition(
            replace(command, checkpoint_batch=repo.saver.take_batch(thread_id=thread))
        )
        assert paused.checkpoint_id == staged.checkpoint_id
        assert paused.approval_id


async def test_window_a_rolls_back_then_exact_approval_resume(migrated_temp_db):
    url = migrated_temp_db
    ctx = _seed(url)
    scenario = ApprovalScenario()
    worker = _worker(url, scenario)
    scenario.pool = worker.run_pool
    async with worker.worker_runtime.open():
        repo = worker.run_store
        created = await _create(worker, ctx, scenario.scene_id)
        run_id = created.run.run_id
        thread = f"{TN}:{run_id}"
        assert set((await repo.get_snapshot(TN, run_id)).snapshot_refs) == set(
            created.snapshot.snapshot_refs
        )
        lease = await repo.acquire_lease(TN, run_id, "first", 30, 0)
        first = await _batch(repo.saver, thread)
        await repo.commit_transition(
            _command(lease, next_status=RunStatus.QUEUED, checkpoint_batch=first)
        )
        with pytest.raises(StaleLease):
            await repo.acquire_lease(TN, run_id, "stale-queued-job", 30, 0)
        lease = await repo.acquire_lease(TN, run_id, "old", 30, 1)
        second = await _batch(
            repo.saver, thread, first.latest_checkpoint_id, interrupt_id="interrupt-1"
        )
        before = _runtime_counts(url)

        async def crash(conn, affected_run):
            assert affected_run == run_id
            for table in ("approvals", "run_events", "procrastinate_jobs", "run_checkpoint_refs"):
                rows = await (
                    await conn.execute(
                        sql.SQL("SELECT count(*) AS n FROM runtime.{}").format(
                            sql.Identifier(table)
                        )
                    )
                ).fetchone()
                expected = dict(
                    zip(
                        (
                            "checkpoints",
                            "checkpoint_blobs",
                            "checkpoint_writes",
                            "run_checkpoint_refs",
                            "approvals",
                            "run_events",
                            "run_signals",
                            "procrastinate_jobs",
                        ),
                        before,
                        strict=True,
                    )
                )[table]
                assert rows["n"] > expected
            raise WindowAFault("failure just before commit")

        repo.before_commit_hook = crash
        with pytest.raises(WindowAFault):
            await repo.commit_transition(
                _command(
                    lease,
                    next_status=RunStatus.WAITING_APPROVAL,
                    checkpoint_batch=second,
                    approval_draft=_draft(),
                    candidate_events=(CandidateEvent("run.interrupted"),),
                    next_job=EnqueueSpec(
                        "interactive", "nexa.advance_run", {"tenant_id": TN, "run_id": run_id}
                    ),
                )
            )
        repo.before_commit_hook = None
        assert _runtime_counts(url) == before
        assert (await repo.get_run(TN, run_id)).checkpoint_id == first.latest_checkpoint_id
        with pytest.raises(ExactCheckpointRequiredError):
            await repo.saver.aget_tuple(_config(thread))
        with pytest.raises(ExactCheckpointNotFoundError):
            await repo.saver.aget_tuple(_config(thread, second.latest_checkpoint_id))
        _expire(url, run_id)
        waiting = await worker.run_service.advance_run(
            TN, run_id, owner_id="new", expected_state_version=0
        )
        assert (
            scenario.restored.config["configurable"]["checkpoint_id"] == first.latest_checkpoint_id
        )
        assert waiting.status is RunStatus.WAITING_APPROVAL
        approval = {
            "run_id": run_id,
            "approval_id": waiting.approval_id,
            "decision": "approved",
            "expected_state_version": waiting.new_state_version,
            "interrupt_id": "interrupt-1",
            "payload": {"approval_id": "untrusted", "decision": "rejected"},
        }
        with pytest.raises(VersionConflict, match="interrupt"):
            await worker.run_service.submit_approval_decision(
                replace(ctx, principal_id=ACTOR), **{**approval, "interrupt_id": "other"}
            )
        with psycopg.connect(url) as conn:
            (expires_at,) = conn.execute(
                """UPDATE runtime.approvals SET expires_at=clock_timestamp()-interval '1 second'
                   WHERE approval_id=%s RETURNING expires_at""",
                (waiting.approval_id,),
            ).fetchone()
        with pytest.raises(VersionConflict, match="pending"):
            await worker.run_service.submit_approval_decision(
                replace(ctx, principal_id=ACTOR), **approval
            )
        with psycopg.connect(url) as conn:
            conn.execute(
                "UPDATE runtime.approvals SET expires_at=%s WHERE approval_id=%s",
                (expires_at + timedelta(hours=1), waiting.approval_id),
            )
        decisions = await asyncio.gather(
            *(
                worker.run_service.submit_approval_decision(
                    replace(ctx, principal_id=ACTOR), **approval
                )
                for _ in range(2)
            ),
            return_exceptions=True,
        )
        (conflict,) = [result for result in decisions if isinstance(result, VersionConflict)]
        assert conflict
        (decided,) = [result for result in decisions if not isinstance(result, VersionConflict)]
        assert decided.enqueued_job_id
        await _drain(worker.worker_runtime)
        completed = await repo.get_run(TN, run_id)
        assert completed.status is RunStatus.SUCCEEDED and completed.result_payload == {
            "input": {"text": "saved"}
        }
        assert await repo.list_unconsumed_signals(TN, run_id) == ()
        with psycopg.connect(url) as conn:
            assert conn.execute("SELECT decided_by FROM runtime.approvals").fetchall() == [(ACTOR,)]
            assert conn.execute(
                "SELECT consumed_at IS NOT NULL FROM runtime.run_signals"
            ).fetchall() == [(True,)]
            assert conn.execute(
                "SELECT count(*) FROM runtime.procrastinate_jobs "
                "WHERE args->>'expected_state_version'=%s",
                (str(decided.new_state_version),),
            ).fetchone() == (1,)


async def test_checkpoint_scope_and_missing_queue_fail_closed(migrated_temp_db):
    url = migrated_temp_db
    ctx = _seed(url)
    worker = _worker(url)
    async with worker.worker_runtime.open():
        repo = worker.run_store
        created = await _create(worker, ctx)
        run_id = created.run.run_id
        lease = await repo.acquire_lease(TN, run_id, "w", 30, 0)
        saver = repo.saver
        thread = f"{TN}:{run_id}"
        first = await _batch(saver, "other-thread")
        nested = await _batch(saver, thread, namespace="nested")
        forged = CheckpointBatch(
            thread_id=thread, checkpoint_ns="", operations=first._iter_operations()
        )
        for invalid in (nested, forged):
            with pytest.raises(ValueError, match="checkpoint"):
                await repo.commit_transition(
                    _command(lease, next_status=RunStatus.SUCCEEDED, checkpoint_batch=invalid)
                )
        batch = await _batch(saver, thread)
        separate = PostgresRunRepository(url, saver=saver)
        before = _runtime_counts(url)
        with pytest.raises(ControlStoreUnavailableError, match="queue"):
            await separate.commit_transition(
                _command(
                    lease,
                    next_status=RunStatus.QUEUED,
                    checkpoint_batch=batch,
                    next_job=EnqueueSpec(
                        "interactive", "nexa.advance_run", {"tenant_id": TN, "run_id": run_id}
                    ),
                )
            )
        assert _runtime_counts(url) == before
        done = await repo.commit_transition(
            _command(lease, next_status=RunStatus.SUCCEEDED, checkpoint_batch=batch)
        )
        assert await saver.aget_tuple(_config(thread, done.checkpoint_id))


@pytest.mark.parametrize("existing_checkpoint", [False, True])
async def test_empty_checkpoint_batch_commits_terminal_transition(
    migrated_temp_db, existing_checkpoint
):
    url = migrated_temp_db
    ctx = _seed(url)
    worker = _worker(url)
    async with worker.worker_runtime.open():
        repo = worker.run_store
        run_id = (await _create(worker, ctx)).run.run_id
        thread = f"{TN}:{run_id}"
        lease = await repo.acquire_lease(TN, run_id, "first", 30, 0)
        if existing_checkpoint:
            batch = await _batch(repo.saver, thread)
            await repo.commit_transition(
                _command(lease, next_status=RunStatus.QUEUED, checkpoint_batch=batch)
            )
            lease = await repo.acquire_lease(TN, run_id, "second", 30, 1)

        empty = repo.saver.take_batch(thread_id=thread)
        command = _command(
            lease,
            next_status=RunStatus.SUCCEEDED,
            checkpoint_batch=empty,
            candidate_events=(CandidateEvent("run.succeeded"),),
        )
        before = _runtime_counts(url)
        with pytest.raises(ValueError, match="checkpoint"):
            await repo.commit_transition(replace(command, checkpoint_id="replacement"))
        assert _runtime_counts(url) == before
        assert await repo.get_run(TN, run_id) == lease

        done = await repo.commit_transition(command)
        saved = await repo.get_run(TN, run_id)
        assert saved.status is RunStatus.SUCCEEDED
        assert saved.state_version == lease.state_version + 1
        assert saved.checkpoint_id == done.checkpoint_id == lease.checkpoint_id
        (event,) = await repo.list_events_after(TN, run_id, lease.last_seq)
        assert event.event_type == "run.succeeded"
        assert event.seq == saved.last_seq == lease.last_seq + 1
        assert event.state_version == saved.state_version
        assert _runtime_counts(url)[:4] == before[:4]


async def test_worker_entrypoint_registers_and_runs_periodic_tasks(migrated_temp_db):
    url = migrated_temp_db
    ctx = _seed(url)
    worker = _worker(url)
    task_names = {"nexa.advance_run", "nexa.lease_sweeper", "nexa.event_relay"}
    assert task_names <= worker.worker_runtime.app.tasks.keys()
    async with worker.worker_runtime.open():
        created = await _create(worker, ctx)
    with psycopg.connect(url) as conn:
        conn.execute("""
            CREATE FUNCTION runtime.test_job_done() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN
                IF NEW.status = 'succeeded' THEN
                    PERFORM pg_notify('nexa_test_job_done', NEW.task_name);
                END IF;
                RETURN NEW;
            END $$;
            CREATE TRIGGER test_job_done AFTER UPDATE ON runtime.procrastinate_jobs
                FOR EACH ROW EXECUTE FUNCTION runtime.test_job_done();
        """)
    async with await psycopg.AsyncConnection.connect(url, autocommit=True) as listener:
        await listener.execute("LISTEN nexa_test_job_done")
        process = await asyncio.create_subprocess_exec(
            sys.executable,
            "-m",
            "entrypoints.worker",
            env={
                **os.environ,
                "DATABASE_URL": url,
                "NEXA_LEASE_SWEEPER_INTERVAL_SECONDS": "0.2",
                "NEXA_EVENT_RELAY_INTERVAL_SECONDS": "0.2",
            },
            stdout=asyncio.subprocess.DEVNULL,
            stderr=asyncio.subprocess.PIPE,
        )
        try:
            seen = set()
            async with asyncio.timeout(10), aclosing(listener.notifies()) as notifications:
                while not task_names <= seen:
                    seen.add((await anext(notifications)).payload)
        finally:
            if process.returncode is None:
                process.terminate()
            try:
                _, errors = await asyncio.wait_for(process.communicate(), timeout=5)
            except TimeoutError:
                process.kill()
                await process.communicate()
                raise
        assert process.returncode == 0, errors.decode()
    repo = PostgresRunRepository(url)
    run = await repo.get_run(TN, created.run.run_id)
    assert run.status is RunStatus.SUCCEEDED and run.result_payload == {"text": "saved"}
    assert run.checkpoint_id
    with psycopg.connect(url) as conn:
        assert conn.execute(
            """SELECT thread_id FROM runtime.checkpoints WHERE checkpoint_id=%s""",
            (run.checkpoint_id,),
        ).fetchone() == (f"{TN}:{run.run_id}",)


async def test_final_fence_rolls_back_checkpoint_if_lease_expires_after_flush(migrated_temp_db):
    url = migrated_temp_db
    ctx = _seed(url)
    worker = _worker(url)
    async with worker.worker_runtime.open():
        repo = worker.run_store
        run_id = (await _create(worker, ctx)).run.run_id
        lease = await repo.acquire_lease(TN, run_id, "old", 30, 0)
        batch = await _batch(repo.saver, f"{TN}:{run_id}")
        before = _runtime_counts(url)
        with psycopg.connect(url) as conn:
            conn.execute("""
                CREATE FUNCTION runtime.test_expire_fence() RETURNS trigger LANGUAGE plpgsql AS $$
                BEGIN
                    UPDATE runtime.runs SET lease_until=clock_timestamp()-interval '1 second'
                    WHERE tenant_id=NEW.tenant_id AND run_id=NEW.run_id;
                    RETURN NEW;
                END $$;
                CREATE TRIGGER test_expire_fence AFTER INSERT ON runtime.run_checkpoint_refs
                    FOR EACH ROW EXECUTE FUNCTION runtime.test_expire_fence();
            """)
        with pytest.raises(StaleLease):
            await repo.commit_transition(
                _command(
                    lease,
                    next_status=RunStatus.SUCCEEDED,
                    checkpoint_batch=batch,
                    candidate_events=(CandidateEvent("run.succeeded"),),
                )
            )
        assert _runtime_counts(url) == before
        unchanged = await repo.get_run(TN, run_id)
        assert unchanged.state_version == 0 and unchanged.lease_until == lease.lease_until


async def test_frozen_registry_version_and_event_metadata(migrated_temp_db):
    url = migrated_temp_db
    ctx = _seed(url)

    class VersionedScenario:
        scene_id = "versioned"

        def __init__(self, version):
            self.scene_version = version
            self.manifest = ScenarioManifest(f"state/{version}", "policy/5", "route/6")

        async def advance(self, ctx, checkpoint_id, signal):
            return ScenarioOutcome(
                "succeeded",
                candidate_events=(
                    CandidateEvent(
                        "trace",
                        {"snapshot_version": ctx.snapshot.scene_version},
                        visibility="internal",
                        causality_id="causality-1",
                    ),
                    CandidateEvent(
                        "run.succeeded",
                        {"snapshot_version": ctx.snapshot.scene_version},
                        causality_id="causality-2",
                    ),
                ),
            )

    old = VersionedScenario("1")
    new = VersionedScenario("2")
    registry = {"versioned": {"2": new, "1": old}}
    worker = wire_worker(NexaSettings(database_url=url), scenario_registry=registry)
    async with worker.worker_runtime.open():
        first = await worker.run_service.create_run(
            ctx, scene_id="versioned", scene_version="1", input_payload={}
        )
        second = await worker.run_service.create_run(
            ctx, scene_id="versioned", scene_version="2", input_payload={}
        )
        registry["versioned"].pop("2")
        finished = await worker.run_service.advance_run(TN, first.run.run_id, owner_id="worker")
        assert [
            (event.visibility, event.causality_id, event.payload["snapshot_version"])
            for event in finished.events
        ] == [
            ("internal", "causality-1", "1"),
            ("client", "causality-2", "1"),
        ]
        assert (
            await worker.run_store.list_events_after(
                TN,
                first.run.run_id,
                1,
                visibility="internal",
            )
            == finished.events[:1]
        )
        blocked = await worker.run_service.advance_run(TN, second.run.run_id, owner_id="worker")
        assert blocked.status is RunStatus.BLOCKED_VERSION


@pytest.mark.parametrize(("nested", "pause_again"), [(False, False), (True, False), (True, True)])
async def test_bridge_deferred_retry_rollback_and_exact_approval(
    migrated_temp_db, nested, pause_again
):
    class State(TypedDict):
        text: str
        decision: NotRequired[str]

    def review(state: State):
        decision = interrupt(
            {
                "operation_id": "test-operation",
                "logical_step": "test-approval",
                "tool_name": "test-tool",
                "tool_version": "1",
                "target_resource": "test-target",
                "arguments": {"text": state["text"]},
            }
        )
        return {"decision": decision["decision"]}

    def build(node, *, checkpointer=None):
        builder = StateGraph(State)
        builder.add_node("private_review", node)
        builder.add_edge(START, "private_review")
        if checkpointer and pause_again:
            builder.add_node("review_again", review)
            builder.add_edge("private_review", "review_again")
            builder.add_edge("review_again", END)
        else:
            builder.add_edge("private_review", END)
        return builder.compile(checkpointer=checkpointer)

    class Scene:
        scene_id = "bridge_approval"
        scene_version = "1"
        manifest = ScenarioManifest("bridge/1", "policy/1", "model/1")

        async def advance(self, context, checkpoint_id, signal):
            return await self.bridge.advance(
                graph,
                context,
                checkpoint_id,
                signal,
                initial_input=lambda: dict(context.snapshot.input_payload),
                result_payload=lambda state: {"text": state["text"], "decision": state["decision"]},
            )

    graph = build(build(review, checkpointer=True) if nested else review)
    url = migrated_temp_db
    ctx = _seed(url)
    scene = Scene()
    worker = _worker(url, scene)
    async with worker.worker_runtime.open():
        repo = worker.run_store
        scene.bridge = LangGraphScenarioBridge(repo.saver)
        created = await _create(worker, ctx, scene.scene_id)
        run_id = created.run.run_id
        thread = f"{TN}:{run_id}"
        context = ScenarioRunContext("live", ctx, created.snapshot, run_id, created.run.session_id)
        before = _runtime_counts(url)
        first, retry = await asyncio.gather(*(scene.advance(context, None, None) for _ in range(2)))
        assert first.kind == retry.kind == "wait_approval"
        first_id = first.checkpoint_batch.latest_checkpoint_id
        retry_id = retry.checkpoint_batch.latest_checkpoint_id
        assert first_id and retry_id and first_id != retry_id
        assert _runtime_counts(url) == before

        lease = await repo.acquire_lease(TN, run_id, "worker", 30, 0)

        async def force_rollback(_conn, _):
            raise WindowAFault("rollback bridge checkpoint and approval event")

        repo.before_commit_hook = force_rollback
        with pytest.raises(WindowAFault):
            await repo.commit_transition(
                _command(
                    lease,
                    next_status=RunStatus.WAITING_APPROVAL,
                    checkpoint_batch=first.checkpoint_batch,
                    approval_draft=first.approval_draft,
                    candidate_events=(CandidateEvent("scenario.paused"),),
                )
            )
        repo.before_commit_hook = None
        assert _runtime_counts(url) == before

        paused = await repo.commit_transition(
            _command(
                lease,
                next_status=RunStatus.WAITING_APPROVAL,
                checkpoint_batch=retry.checkpoint_batch,
                approval_draft=retry.approval_draft,
            )
        )
        assert paused.checkpoint_id == retry_id
        assert paused.approval_id
        with pytest.raises(ExactCheckpointNotFoundError):
            await repo.saver.aget_tuple(_config(thread, first_id))
        if nested:
            host = repo.saver.backing
            saved = [item async for item in host.alist({"configurable": {"thread_id": thread}})]
            child = next(item for item in saved if item.config["configurable"]["checkpoint_ns"])
            ns = child.config["configurable"]["checkpoint_ns"]
            assert child.checkpoint["channel_values"]["text"] == "saved"
            assert any(channel == "__interrupt__" for _, channel, _ in child.pending_writes)
            changed = empty_checkpoint()
            changed["channel_versions"] = dict(child.checkpoint["channel_versions"])
            changed["channel_values"] = {**child.checkpoint["channel_values"], "text": "alternate"}
            changed["versions_seen"] = child.checkpoint["versions_seen"]
            changed["channel_versions"]["text"] = host.get_next_version(
                child.checkpoint["channel_versions"]["text"], None
            )
            alternate = await host.aput(
                child.config, changed, child.metadata, {"text": changed["channel_versions"]["text"]}
            )
            for task, channel, value in child.pending_writes:
                if channel == "__interrupt__":
                    await host.aput_writes(alternate, [(channel, value)], task)
            alternate_head = await host.aget_tuple(_config(thread, namespace=ns))
            assert alternate_head.config == alternate
            assert alternate_head.checkpoint["channel_values"]["text"] == "alternate"
            assert any(
                channel == "__interrupt__" and value[0].id == retry.approval_draft.interrupt_id
                for _, channel, value in alternate_head.pending_writes
            )

            session = repo.saver.open_session(thread, retry_id)
            with pytest.raises(ExactCheckpointRequiredError):
                await anext(session.alist(_config("other-thread", namespace=ns)))
            with pytest.raises(ExactCheckpointRequiredError):
                await anext(
                    session.alist(
                        _config(thread, namespace=ns), before=_config("other-thread", retry_id)
                    )
                )
            history = [
                item
                async for item in session.alist(
                    _config(thread, namespace=ns), before=alternate, limit=1
                )
            ]
            assert [item.config for item in history] == [child.config]
            earlier = [
                item
                async for item in session.alist(
                    _config(thread, namespace=ns), before=child.config, limit=1
                )
            ]
            assert [item.config for item in earlier] == [child.parent_config]

            # A no-signal replay must pause again, with a fresh staged root.
            replay = await scene.advance(context, retry_id, None)
            assert replay.kind == "wait_approval"
            assert replay.approval_draft.arguments == {"text": "saved"}
            assert replay.checkpoint_batch.latest_checkpoint_id != retry_id
            assert (await host.aget_tuple(_config(thread, namespace=ns))).config == alternate

        # A newer checkpoint on the same thread must not replace the run's exact pointer.
        other = await _batch(repo.saver, thread)
        async with repo._conn() as conn, conn.transaction():
            await repo.saver.flush(conn, other)
        assert other.latest_checkpoint_id > retry_id
        await worker.run_service.submit_approval_decision(
            replace(ctx, principal_id=ACTOR),
            run_id=run_id,
            approval_id=paused.approval_id,
            decision="approved",
            expected_state_version=paused.new_state_version,
            interrupt_id=retry.approval_draft.interrupt_id,
        )
        await _drain(worker.worker_runtime)
        saved = await repo.get_run(TN, run_id)
        if pause_again:
            assert saved.status is RunStatus.WAITING_APPROVAL
            assert saved.checkpoint_id == retry_id
            events = await repo.list_events_after(TN, run_id, 0)
            second_approval = events[-1].payload
            assert events[-1].event_type == "approval.requested"
            assert second_approval["interrupt_id"] != retry.approval_draft.interrupt_id
            await worker.run_service.submit_approval_decision(
                replace(ctx, principal_id=ACTOR),
                run_id=run_id,
                approval_id=second_approval["approval_id"],
                decision="approved",
                expected_state_version=saved.state_version,
                interrupt_id=second_approval["interrupt_id"],
            )
            await _drain(worker.worker_runtime)
            saved = await repo.get_run(TN, run_id)
        assert saved.status is RunStatus.SUCCEEDED
        assert saved.result_payload == {"text": "saved", "decision": "approved"}
        assert await repo.list_unconsumed_signals(TN, run_id) == ()
        events = await repo.list_events_after(TN, run_id, 0)
        assert [event.event_type for event in events] == [
            "run.queued",
            "approval.requested",
            "approval.decided",
            *(["approval.requested", "approval.decided"] if pause_again else []),
            "run.succeeded",
        ]
        assert "private_review" not in repr(events)


async def test_bridge_reads_persistent_subgraph_writes_within_one_advance(migrated_temp_db):
    class State(TypedDict):
        iterations: int
        observed: NotRequired[int]

    class ChildState(State):
        private_count: NotRequired[int]

    def increment(state: ChildState):
        counter = state.get("private_count", 0) + 1
        return {
            "private_count": counter,
            "observed": counter,
            "iterations": state["iterations"] + 1,
        }

    child = StateGraph(ChildState, input_schema=State, output_schema=State)
    child.add_node("increment", increment)
    child.add_edge(START, "increment")
    child.add_edge("increment", END)
    parent = StateGraph(State)
    parent.add_node("counter", child.compile(checkpointer=True))
    parent.add_edge(START, "counter")
    parent.add_conditional_edges(
        "counter", lambda state: "counter" if state["iterations"] < 2 else END
    )
    graph = parent.compile()

    url = migrated_temp_db
    ctx = _seed(url)
    worker = _worker(url)
    async with worker.worker_runtime.open():
        created = await _create(worker, ctx)
        run_id = created.run.run_id
        context = ScenarioRunContext("live", ctx, created.snapshot, run_id)
        saver = worker.run_store.saver
        before = _runtime_counts(url)
        bridge = LangGraphScenarioBridge(saver)
        first, second = await asyncio.gather(
            *(
                bridge.advance(
                    graph,
                    context,
                    None,
                    None,
                    initial_input=lambda: {"iterations": 0},
                    result_payload=lambda state: {"observed": state["observed"]},
                )
                for _ in range(2)
            )
        )
        assert first.kind == second.kind == "succeeded"
        assert first.result_payload == second.result_payload == {"observed": 2}
        assert (
            first.checkpoint_batch.latest_checkpoint_id
            != second.checkpoint_batch.latest_checkpoint_id
        )
        assert _runtime_counts(url) == before


async def test_bridge_keeps_persistent_subgraph_across_root_approvals(migrated_temp_db):
    class State(TypedDict):
        observed: NotRequired[int]

    class ChildState(State):
        private_count: NotRequired[int]

    def increment(state: ChildState):
        count = state.get("private_count", 0) + 1
        return {"private_count": count, "observed": count}

    def review(_state: State):
        interrupt(_draft())
        return {}

    child = StateGraph(ChildState, input_schema=State, output_schema=State)
    child.add_node("increment", increment)
    child.add_edge(START, "increment")
    child.add_edge("increment", END)
    parent = StateGraph(State)
    parent.add_node("counter", child.compile(checkpointer=True))
    parent.add_node("review_a", review)
    parent.add_node("review_b", review)
    parent.add_edge(START, "counter")
    parent.add_conditional_edges(
        "counter", lambda state: "review_a" if state["observed"] == 1 else END
    )
    parent.add_edge("review_a", "review_b")
    parent.add_edge("review_b", "counter")
    graph = parent.compile()

    class Scene:
        scene_id = "bridge_approval"
        scene_version = "1"
        manifest = ScenarioManifest("bridge/1", "policy/1", "model/1")

        async def advance(self, context, checkpoint_id, signal):
            return await self.bridge.advance(
                graph, context, checkpoint_id, signal, initial_input=dict, result_payload=dict
            )

    url = migrated_temp_db
    ctx = _seed(url)
    scene = Scene()
    worker = _worker(url, scene)
    async with worker.worker_runtime.open():
        repo = worker.run_store
        scene.bridge = LangGraphScenarioBridge(repo.saver)
        run_id = (await _create(worker, ctx, scene.scene_id)).run.run_id
        thread = f"{TN}:{run_id}"
        await _drain(worker.worker_runtime)
        first_heads = None
        root_ids = []
        for _ in range(2):
            saved = await repo.get_run(TN, run_id)
            assert saved.status is RunStatus.WAITING_APPROVAL
            root = await repo.saver.aget_tuple(_config(thread, saved.checkpoint_id))
            heads = root.metadata["nexa_subgraph_heads"]
            assert list(heads) == ["counter"]
            if first_heads is None:
                first_heads = heads
            assert heads == first_heads
            root_ids.append(saved.checkpoint_id)
            events = await repo.list_events_after(TN, run_id, 0)
            assert events[-1].event_type == "approval.requested"
            approval = events[-1].payload
            await worker.run_service.submit_approval_decision(
                replace(ctx, principal_id=ACTOR),
                run_id=run_id,
                approval_id=approval["approval_id"],
                decision="approved",
                expected_state_version=saved.state_version,
                interrupt_id=approval["interrupt_id"],
            )
            await _drain(worker.worker_runtime)

        assert root_ids[0] != root_ids[1]
        saved = await repo.get_run(TN, run_id)
        assert saved.status is RunStatus.SUCCEEDED
        assert saved.result_payload == {"observed": 2}
        root = await repo.saver.aget_tuple(_config(thread, saved.checkpoint_id))
        assert root.metadata["nexa_subgraph_heads"]["counter"] != first_heads["counter"]
        events = await repo.list_events_after(TN, run_id, 0)
        assert [event.event_type for event in events] == [
            "run.queued",
            "approval.requested",
            "approval.decided",
            "approval.requested",
            "approval.decided",
            "run.succeeded",
        ]


@pytest.mark.parametrize(
    "case",
    ["valid", "nul_reason", "surrogate_reason", "large_integer", "unsupported_extra", "uncopyable"],
)
async def test_bridge_approval_validates_storage_and_preserves_expiry(migrated_temp_db, case):
    expires_at = datetime.now(UTC) - timedelta(minutes=1)
    draft = replace(
        _draft(),
        expires_at=expires_at,
        reason={"nul_reason": "invalid\x00reason", "surrogate_reason": "invalid\ud800reason"}.get(
            case, "review"
        ),
        arguments={"amount": 1 << 80} if case == "large_integer" else {},
    )
    if case in ("unsupported_extra", "uncopyable"):
        payload = {**asdict(draft), "extra": Lock() if case == "uncopyable" else object()}
    else:
        payload = draft

    class State(TypedDict):
        text: str

    def review(state: State):
        interrupt(payload)
        return state

    builder = StateGraph(State)
    builder.add_node("review", review)
    builder.add_edge(START, "review")
    builder.add_edge("review", END)
    graph = builder.compile()

    class Scene:
        scene_id = "bridge_approval"
        scene_version = "1"
        manifest = ScenarioManifest("bridge/1", "policy/1", "model/1")

        async def advance(self, context, checkpoint_id, signal):
            return await self.bridge.advance(
                graph,
                context,
                checkpoint_id,
                signal,
                initial_input=lambda: dict(context.snapshot.input_payload),
                result_payload=dict,
            )

    url = migrated_temp_db
    ctx = _seed(url)
    scene = Scene()
    worker = _worker(url, scene)
    async with worker.worker_runtime.open():
        repo = worker.run_store
        scene.bridge = LangGraphScenarioBridge(repo.saver)
        created = await _create(worker, ctx, scene.scene_id)
        run_id = created.run.run_id
        await _drain(worker.worker_runtime)
        saved = await repo.get_run(TN, run_id)
        events = await repo.list_events_after(TN, run_id, 0)
        with psycopg.connect(url) as conn:
            approvals = conn.execute(
                "SELECT expires_at FROM runtime.approvals WHERE tenant_id=%s AND run_id=%s",
                (TN, run_id),
            ).fetchall()
        if case != "valid":
            assert saved.status is RunStatus.FAILED
            assert saved.checkpoint_id is None
            assert approvals == []
            assert [event.event_type for event in events] == ["run.queued", "run.failed"]
            assert events[-1].payload == {"error_code": "approval_mismatch"}
        else:
            assert saved.status is RunStatus.WAITING_APPROVAL
            assert approvals == [(expires_at,)]
            assert events[-1].event_type == "approval.requested"
            assert events[-1].payload["reason"] == "review"


@pytest.mark.parametrize("nested", [False, True], ids=["flat", "nested"])
@pytest.mark.parametrize(
    "case", ["valid", "large_resume_integer", "unencodable_write", "invalid_jsonb"]
)
async def test_bridge_resume_commits_terminal_event(migrated_temp_db, nested, case):
    class State(TypedDict):
        text: str
        observed: NotRequired[int]
        extra: NotRequired[object]

    consumed = []

    def review(_state: State):
        reply = interrupt(_draft())
        consumed.append(reply)
        if case == "unencodable_write":
            return {"extra": object()}
        if case == "invalid_jsonb":
            return {"extra": "invalid\x00text"}
        return {"observed": reply["amount"]}

    builder = StateGraph(State)
    builder.add_node("review", review)
    builder.add_edge(START, "review")
    builder.add_edge("review", END)
    if nested:
        parent = StateGraph(State)
        parent.add_node("child", builder.compile(checkpointer=True))
        parent.add_edge(START, "child")
        parent.add_edge("child", END)
        graph = parent.compile()
    else:
        graph = builder.compile()

    class Scene:
        scene_id = "bridge_approval"
        scene_version = "1"
        manifest = ScenarioManifest("bridge/1", "policy/1", "model/1")

        async def advance(self, context, checkpoint_id, signal):
            return await self.bridge.advance(
                graph,
                context,
                checkpoint_id,
                signal,
                initial_input=lambda: dict(context.snapshot.input_payload),
                result_payload=lambda state: {"observed": state.get("observed")},
            )

    url = migrated_temp_db
    ctx = _seed(url)
    scene = Scene()
    worker = _worker(url, scene)
    async with worker.worker_runtime.open():
        repo = worker.run_store
        scene.bridge = LangGraphScenarioBridge(repo.saver)
        run_id = (await _create(worker, ctx, scene.scene_id)).run.run_id
        await _drain(worker.worker_runtime)
        waiting = await repo.get_run(TN, run_id)
        assert waiting.status is RunStatus.WAITING_APPROVAL
        events = await repo.list_events_after(TN, run_id, 0)
        approval = events[-1].payload
        before = _runtime_counts(url)[:4]
        amount = 1 << 80 if case == "large_resume_integer" else 50
        await worker.run_service.submit_approval_decision(
            replace(ctx, principal_id=ACTOR),
            run_id=run_id,
            approval_id=approval["approval_id"],
            decision="approved",
            expected_state_version=waiting.state_version,
            interrupt_id=approval["interrupt_id"],
            payload={"amount": amount},
        )
        await _drain(worker.worker_runtime)

        saved = await repo.get_run(TN, run_id)
        events = await repo.list_events_after(TN, run_id, 0)
        terminal = "run.succeeded" if case == "valid" else "run.failed"
        assert [event.event_type for event in events] == [
            "run.queued",
            "approval.requested",
            "approval.decided",
            terminal,
        ]
        if case == "valid":
            assert saved.status is RunStatus.SUCCEEDED
            assert saved.result_payload == {"observed": 50}
            assert saved.checkpoint_id != waiting.checkpoint_id
        else:
            assert saved.status is RunStatus.FAILED
            error = "approval_mismatch" if case == "large_resume_integer" else "checkpoint_encoding"
            assert events[-1].payload == {"error_code": error}
            assert saved.checkpoint_id == waiting.checkpoint_id
            assert _runtime_counts(url)[:4] == before
        assert [reply["amount"] for reply in consumed] == (
            [] if case == "large_resume_integer" else [50]
        )
