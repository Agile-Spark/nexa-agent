# ruff: noqa: E501
import asyncio
from copy import deepcopy

import pytest
from langgraph.checkpoint.base.id import uuid6
from langgraph.checkpoint.postgres.aio import AsyncPostgresSaver
from langgraph.graph import END, START, StateGraph
from langgraph.types import Command, interrupt
from procrastinate.job_context import JobContext
from procrastinate.worker import Worker
from tests.integration.spike_helpers import queue_app, spike_schema

from rag_agent.runtime_spike import (
    DeferredPostgresSaver,
    ExactCheckpointNotFoundError,
    ExactCheckpointRequiredError,
    ProcrastinateJobQueue,
    StaleLeaseError,
    acquire_run_lease,
    commit_run_transition,
)

pytestmark = pytest.mark.integration


def checkpoint_config(thread_id: str, checkpoint_id: str) -> dict:
    return {
        "configurable": {
            "thread_id": thread_id,
            "checkpoint_ns": "",
            "checkpoint_id": checkpoint_id,
        }
    }


def checkpoint(checkpoint_id: str) -> dict:
    return {
        "v": 1,
        "id": checkpoint_id,
        "ts": "2026-12-26T00:00:00Z",
        "channel_values": {"value": 1},
        "channel_versions": {"value": 1},
        "versions_seen": {},
        "updated_channels": None,
    }


@pytest.mark.asyncio
async def test_stale_fencing_token_rolls_back_entire_transaction(database_url):
    async with spike_schema(database_url) as (schema, pool):
        async with queue_app(database_url, schema) as app:

            @app.task(name="spike.fenced")
            async def task(run_id: str):
                return run_id

            queue = ProcrastinateJobQueue(app, {"resume": task})
            async with pool.connection() as conn:
                await conn.execute(
                    "INSERT INTO runs (tenant_id, run_id, status, state_version, lease_owner, fencing_token, lease_until) VALUES ('t','r','running',1,'worker-b',2,clock_timestamp()+interval '1 hour')"
                )
                await conn.commit()
                with pytest.raises(StaleLeaseError):
                    await acquire_run_lease(conn, tenant_id="t", run_id="r", owner="worker-a")
                await conn.rollback()
                assert await sweep_expired_leases(conn, queue) == []
                saver = DeferredPostgresSaver(AsyncPostgresSaver(conn))
                config = checkpoint_config("t:r", "cp-zombie")
                await saver.aput(config, checkpoint("cp-zombie"), {}, {"value": 1})
                batch = saver.take_batch()
                with pytest.raises(StaleLeaseError):
                    await commit_run_transition(
                        conn,
                        saver=saver,
                        batch=batch,
                        tenant_id="t",
                        run_id="r",
                        state_version=1,
                        lease_owner="worker-a",
                        fencing_token=1,
                        status="SUCCEEDED",
                        checkpoint_id="cp-zombie",
                        job_queue=queue,
                        task_name="resume",
                        payload={"run_id": "r"},
                    )
                counts = await (
                    await conn.execute(
                        "SELECT (SELECT count(*) FROM checkpoints WHERE checkpoint_id='cp-zombie') AS checkpoints, (SELECT count(*) FROM run_checkpoint_refs WHERE run_id='r') AS refs, (SELECT count(*) FROM procrastinate_jobs) AS jobs"
                    )
                ).fetchone()
                assert counts == {"checkpoints": 0, "refs": 0, "jobs": 0}
                run = await (
                    await conn.execute(
                        "SELECT lease_owner, fencing_token FROM runs WHERE run_id='r'"
                    )
                ).fetchone()
                assert run == {"lease_owner": "worker-b", "fencing_token": 2}


@pytest.mark.asyncio
async def test_lease_expiring_while_waiting_for_run_lock_rolls_back(database_url):
    async with spike_schema(database_url) as (schema, pool), queue_app(database_url, schema) as app:

        @app.task(name="spike.lock_wait")
        async def task(run_id: str):
            return run_id

        queue = ProcrastinateJobQueue(app, {"resume": task})
        async with (
            pool.connection() as locker,
            pool.connection() as writer,
            pool.connection() as observer,
        ):
            await observer.set_autocommit(True)
            await locker.execute(
                "INSERT INTO runs (tenant_id, run_id, status, lease_owner, fencing_token, lease_until) VALUES ('t','r','running','worker',1,clock_timestamp()+interval '0.5 seconds')"
            )
            await locker.commit()
            await locker.execute("BEGIN")
            await locker.execute(
                "SELECT run_id FROM runs WHERE tenant_id='t' AND run_id='r' FOR UPDATE"
            )
            saver = DeferredPostgresSaver(AsyncPostgresSaver(writer))
            await saver.aput(
                checkpoint_config("t:r", "cp-lock-wait"),
                checkpoint("cp-lock-wait"),
                {},
                {"value": 1},
            )
            commit = asyncio.create_task(
                commit_run_transition(
                    writer,
                    saver=saver,
                    batch=saver.take_batch(),
                    tenant_id="t",
                    run_id="r",
                    state_version=0,
                    lease_owner="worker",
                    fencing_token=1,
                    status="SUCCEEDED",
                    checkpoint_id="cp-lock-wait",
                    job_queue=queue,
                    task_name="resume",
                    payload={"run_id": "r"},
                )
            )
            try:
                async with asyncio.timeout(3):
                    while True:
                        blocked = await (
                            await observer.execute(
                                """SELECT %s=ANY(pg_blocking_pids(pid)) AS blocked
                                   FROM pg_stat_activity WHERE pid=%s""",
                                (locker.info.backend_pid, writer.info.backend_pid),
                            )
                        ).fetchone()
                        if blocked["blocked"]:
                            break
                        await asyncio.sleep(0.01)
                await locker.execute(
                    "SELECT pg_sleep(GREATEST(0, EXTRACT(EPOCH FROM lease_until-clock_timestamp()))+0.05) FROM runs WHERE run_id='r'"
                )
            finally:
                await locker.rollback()
                await asyncio.gather(commit, return_exceptions=True)
            with pytest.raises(StaleLeaseError):
                await commit
            counts = await (
                await writer.execute(
                    "SELECT (SELECT count(*) FROM checkpoints WHERE checkpoint_id='cp-lock-wait') AS checkpoints, (SELECT count(*) FROM checkpoint_writes WHERE checkpoint_id='cp-lock-wait') AS writes, (SELECT count(*) FROM run_checkpoint_refs) AS refs, (SELECT count(*) FROM procrastinate_jobs) AS jobs"
                )
            ).fetchone()
            assert counts == {"checkpoints": 0, "writes": 0, "refs": 0, "jobs": 0}
            assert (await run_row(writer))["status"] == "running"


RESULT = {"status": "SUCCEEDED", "decision": {"decision": "yes"}, "source": "paused"}


def approval_graph(resumes):
    async def approval_node(state):
        decision = interrupt({"approval_id": "a1"})
        resumes.append(decision)
        return {"status": "SUCCEEDED", "decision": decision, "source": state["source"]}

    builder = StateGraph(dict)
    builder.add_node("approval", approval_node)
    builder.add_edge(START, "approval")
    builder.add_edge("approval", END)
    return builder


async def run_row(conn):
    return await (
        await conn.execute("SELECT * FROM runs WHERE tenant_id='t' AND run_id='r'")
    ).fetchone()


async def jobs(conn):
    return await (
        await conn.execute(
            "SELECT id, task_name, args, status, queueing_lock FROM procrastinate_jobs ORDER BY id"
        )
    ).fetchall()


async def pause_for_approval(conn, builder):
    backing = AsyncPostgresSaver(conn)
    # A new Run has no checkpoint address until its first transition.
    saver = DeferredPostgresSaver(backing, require_exact_checkpoint_id=False)
    graph = builder.compile(checkpointer=saver)
    async with conn.transaction():
        await conn.execute("INSERT INTO runs (tenant_id, run_id, status) VALUES ('t','r','queued')")
        fence = await acquire_run_lease(conn, tenant_id="t", run_id="r", owner="pauser")
        paused = await graph.ainvoke(
            {"status": "WAITING_APPROVAL", "source": "paused"},
            {"configurable": {"thread_id": "t:r"}},
        )
        assert paused["__interrupt__"][0].value == {"approval_id": "a1"}
        assert await (await conn.execute("SELECT checkpoint_id FROM checkpoints")).fetchall() == []
        batch = saver.take_batch()
        checkpoint_id = batch.latest_checkpoint_id
        assert checkpoint_id and batch.thread_id == "t:r"
        await commit_run_transition(
            conn,
            saver=saver,
            batch=batch,
            tenant_id="t",
            run_id="r",
            state_version=0,
            lease_owner="pauser",
            fencing_token=fence,
            status="WAITING_APPROVAL",
            checkpoint_id=checkpoint_id,
        )
        await conn.execute(
            "INSERT INTO approvals (tenant_id, approval_id, run_id, status) VALUES ('t','a1','r','pending')"
        )
    return checkpoint_id


async def assert_paused_and_add_newer_snapshot(conn, builder, checkpoint_id):
    row = await (
        await conn.execute(
            """
            SELECT r.status, r.state_version, a.status AS approval_status,
                   EXISTS (SELECT 1 FROM checkpoint_writes w
                           WHERE w.thread_id=c.thread_id AND w.checkpoint_ns=c.checkpoint_ns
                             AND w.checkpoint_id=c.checkpoint_id AND w.channel='__interrupt__') AS interrupted
            FROM runs r
            JOIN approvals a USING (tenant_id, run_id)
            JOIN run_checkpoint_refs ref USING (tenant_id, run_id, state_version, checkpoint_id)
            JOIN checkpoints c USING (thread_id, checkpoint_id)
            WHERE r.tenant_id='t' AND r.run_id='r' AND r.checkpoint_id=%s
              AND ref.thread_id=r.tenant_id || ':' || r.run_id
            """,
            (checkpoint_id,),
        )
    ).fetchone()
    assert row == {
        "status": "WAITING_APPROVAL",
        "state_version": 1,
        "approval_status": "pending",
        "interrupted": True,
    }
    backing = AsyncPostgresSaver(conn)
    graph = builder.compile(checkpointer=DeferredPostgresSaver(backing))
    config = checkpoint_config("t:r", checkpoint_id)
    paused = await graph.aget_state(config)
    assert paused.values == {"status": "WAITING_APPROVAL", "source": "paused"}
    saved = await backing.aget_tuple(config)
    newer = deepcopy(saved.checkpoint)
    newer["id"] = str(uuid6())
    root_version = backing.get_next_version(newer["channel_versions"]["__root__"], None)
    newer["channel_versions"]["__root__"] = root_version
    newer["channel_values"]["__root__"] = {"status": "WAITING_APPROVAL", "source": "newer"}
    await backing.aput(config, newer, saved.metadata, {"__root__": root_version})
    latest = await backing.aget_tuple({"configurable": {"thread_id": "t:r"}})
    assert latest.checkpoint["id"] == newer["id"] > checkpoint_id
    assert latest.checkpoint["channel_values"]["__root__"]["source"] == "newer"


async def approve(conn, queue):
    async with conn.transaction():
        approved = await conn.execute(
            "UPDATE approvals SET status='approved', decision='yes' WHERE tenant_id='t' AND approval_id='a1' AND status='pending'"
        )
        if not approved.rowcount:
            return None
        queued = await conn.execute(
            """
            UPDATE runs SET status='queued', state_version=state_version+1,
                            lease_owner=NULL, lease_until=NULL
            WHERE tenant_id='t' AND run_id='r' AND status='WAITING_APPROVAL'
            """
        )
        assert queued.rowcount == 1
        await conn.execute(
            """INSERT INTO run_signals (tenant_id, run_id, signal_key, payload)
               VALUES ('t','r','approval:a1','{"decision":"yes"}')"""
        )
        enqueued = await queue.defer_in_tx(
            conn, task_name="resume", payload={"run_id": "r"}, queueing_lock="approval:a1"
        )
        assert enqueued.job_id is not None
        return enqueued.job_id


async def resume_run(pool, builder, run_id, owner, expected_fence):
    async with pool.connection() as conn:
        async with conn.transaction():
            fence = await acquire_run_lease(conn, tenant_id="t", run_id=run_id, owner=owner)
        assert fence == expected_fence
        run = await run_row(conn)
        signal = await (
            await conn.execute(
                "SELECT payload FROM run_signals WHERE tenant_id='t' AND run_id=%s AND signal_key='approval:a1'",
                (run_id,),
            )
        ).fetchone()
        saver = DeferredPostgresSaver(AsyncPostgresSaver(conn))
        graph = builder.compile(checkpointer=saver)
        command = Command(resume=signal["payload"])
        assert run["checkpoint_id"]
        with pytest.raises(ExactCheckpointRequiredError):
            await graph.ainvoke(command, {"configurable": {"thread_id": "t:r"}})
        result = await graph.ainvoke(command, checkpoint_config("t:r", run["checkpoint_id"]))
        assert result == RESULT
        batch = saver.take_batch()
        assert batch.latest_checkpoint_id != run["checkpoint_id"]
        await commit_run_transition(
            conn,
            saver=saver,
            batch=batch,
            tenant_id="t",
            run_id=run_id,
            state_version=run["state_version"],
            lease_owner=owner,
            fencing_token=fence,
            status="SUCCEEDED",
            checkpoint_id=batch.latest_checkpoint_id,
            result_payload=result,
        )


async def assert_finished(conn, builder, paused_id, owner, fence):
    run = await run_row(conn)
    assert run["status"] == "SUCCEEDED"
    assert run["result_payload"] == RESULT
    assert run["lease_owner"] == owner
    assert run["fencing_token"] == fence
    assert run["state_version"] == 3
    assert run["checkpoint_id"] and run["checkpoint_id"] != paused_id
    ref = await (
        await conn.execute(
            "SELECT checkpoint_id, thread_id FROM run_checkpoint_refs WHERE tenant_id='t' AND run_id='r' AND state_version=%s",
            (run["state_version"],),
        )
    ).fetchone()
    assert ref == {"checkpoint_id": run["checkpoint_id"], "thread_id": "t:r"}
    graph = builder.compile(checkpointer=DeferredPostgresSaver(AsyncPostgresSaver(conn)))
    state = await graph.aget_state(checkpoint_config("t:r", run["checkpoint_id"]))
    assert state.values == RESULT
    assert state.interrupts == ()


@pytest.mark.asyncio
async def test_interrupt_and_idempotent_approval_resume(database_url):
    async with spike_schema(database_url) as (schema, pool), queue_app(database_url, schema) as app:
        resumes = []
        builder = approval_graph(resumes)
        consumed = []

        @app.task(name="spike.approval_resume", pass_context=True)
        async def resume_task(context: JobContext, run_id: str):
            consumed.append(context.job.id)
            await resume_run(pool, builder, run_id, owner="resume-worker", expected_fence=2)

        queue = ProcrastinateJobQueue(app, {"resume": resume_task})
        async with pool.connection() as conn:
            async with pool.connection() as reader:
                async with conn.transaction():
                    paused_id = await pause_for_approval(conn, builder)
                    invisible = await (
                        await reader.execute(
                            """
                            SELECT (SELECT count(*) FROM runs) AS runs,
                                   (SELECT count(*) FROM checkpoints) AS checkpoints,
                                   (SELECT count(*) FROM checkpoint_writes) AS writes,
                                   (SELECT count(*) FROM run_checkpoint_refs) AS refs,
                                   (SELECT count(*) FROM approvals) AS approvals
                            """
                        )
                    ).fetchone()
                    assert invisible == {
                        "runs": 0,
                        "checkpoints": 0,
                        "writes": 0,
                        "refs": 0,
                        "approvals": 0,
                    }
                await assert_paused_and_add_newer_snapshot(reader, builder, paused_id)
                await reader.commit()
                with pytest.raises(RuntimeError, match="approval rollback"):
                    async with conn.transaction():
                        assert await approve(conn, queue) is not None
                        assert await jobs(reader) == []
                        raise RuntimeError("approval rollback")
                unchanged = await run_row(reader)
                assert (unchanged["status"], unchanged["state_version"]) == ("WAITING_APPROVAL", 1)
                assert await jobs(reader) == []
                assert await (
                    await reader.execute("SELECT status, decision FROM approvals")
                ).fetchall() == [{"status": "pending", "decision": None}]
                assert (
                    await (await reader.execute("SELECT payload FROM run_signals")).fetchall() == []
                )
            job_id = await approve(conn, queue)
            assert await approve(conn, queue) is None
            missing_saver = DeferredPostgresSaver(AsyncPostgresSaver(conn))
            with pytest.raises(ExactCheckpointNotFoundError, match="missing"):
                await builder.compile(checkpointer=missing_saver).ainvoke(
                    Command(resume={"decision": "yes"}), checkpoint_config("t:r", "missing")
                )
            assert missing_saver.take_batch().is_empty

        async with pool.connection() as reader:
            run = await run_row(reader)
            assert (run["status"], run["state_version"], run["checkpoint_id"]) == (
                "queued",
                2,
                paused_id,
            )
            approval = await (
                await reader.execute("SELECT status, decision FROM approvals")
            ).fetchall()
            assert approval == [{"status": "approved", "decision": "yes"}]
            signals = await (await reader.execute("SELECT payload FROM run_signals")).fetchall()
            assert signals == [{"payload": {"decision": "yes"}}]
            pending = {
                "id": job_id,
                "task_name": "spike.approval_resume",
                "args": {"run_id": "r"},
                "status": "todo",
                "queueing_lock": "approval:a1",
            }
            assert await jobs(reader) == [pending]
        await Worker(app, wait=False).run()
        assert consumed == [job_id]
        assert resumes == [{"decision": "yes"}]
        async with pool.connection() as reader:
            assert await jobs(reader) == [pending | {"status": "succeeded"}]
            await assert_finished(reader, builder, paused_id, owner="resume-worker", fence=2)


@pytest.mark.asyncio
async def test_checkpoint_conflict_rolls_back_new_batch(database_url):
    async with spike_schema(database_url) as (_, pool):
        async with pool.connection() as conn:
            saver = DeferredPostgresSaver(AsyncPostgresSaver(conn))
            builder = approval_graph([])
            paused_id = await pause_for_approval(conn, builder)
            run = await run_row(conn)
            await saver.aput(
                checkpoint_config("t:r", paused_id),
                checkpoint("cp-conflict"),
                {},
                {"value": 1},
            )
            with pytest.raises(ValueError, match="conflicts"):
                await commit_run_transition(
                    conn,
                    saver=saver,
                    batch=saver.take_batch(),
                    tenant_id="t",
                    run_id="r",
                    state_version=run["state_version"],
                    lease_owner="pauser",
                    fencing_token=run["fencing_token"],
                    status="SUCCEEDED",
                    checkpoint_id=paused_id,
                )
            assert (await run_row(conn))["status"] == "WAITING_APPROVAL"
            assert await (
                await conn.execute(
                    "SELECT (SELECT count(*) FROM checkpoints WHERE checkpoint_id='cp-conflict') AS checkpoints, (SELECT count(*) FROM run_checkpoint_refs) AS refs"
                )
            ).fetchone() == {"checkpoints": 0, "refs": 1}
            await saver.aput(
                checkpoint_config("other:r", paused_id),
                checkpoint("cp-wrong-thread"),
                {},
                {"value": 1},
            )
            with pytest.raises(ValueError, match="thread_id"):
                await commit_run_transition(
                    conn,
                    saver=saver,
                    batch=saver.take_batch(),
                    tenant_id="t",
                    run_id="r",
                    state_version=run["state_version"],
                    lease_owner="pauser",
                    fencing_token=run["fencing_token"],
                    status="SUCCEEDED",
                    checkpoint_id=None,
                )
            assert (await run_row(conn))["status"] == "WAITING_APPROVAL"
            assert await (
                await conn.execute(
                    "SELECT count(*) AS count FROM checkpoints WHERE checkpoint_id='cp-wrong-thread'"
                )
            ).fetchone() == {"count": 0}


async def sweep_expired_leases(conn, queue):
    async with conn.transaction():
        expired = await (
            await conn.execute(
                """
                UPDATE runs SET status='queued', lease_owner=NULL, lease_until=NULL
                WHERE status = 'running' AND lease_until < clock_timestamp()
                RETURNING tenant_id, run_id, fencing_token
                """
            )
        ).fetchall()
        enqueued = []
        for run in expired:
            lock = f"takeover:{run['tenant_id']}:{run['run_id']}:{run['fencing_token']}"
            result = await queue.defer_in_tx(
                conn, task_name="resume", payload={"run_id": run["run_id"]}, queueing_lock=lock
            )
            assert result.job_id is not None
            enqueued.append((result.job_id, lock))
        orphaned = await (
            await conn.execute(
                """
                SELECT r.tenant_id, r.run_id, j.id
                FROM runs r JOIN procrastinate_jobs j ON j.args->>'run_id'=r.run_id
                WHERE r.status='queued' AND r.lease_until IS NULL
                  AND j.status='doing' AND j.worker_id IS NULL
                FOR UPDATE OF r, j
                """
            )
        ).fetchall()
        for run in orphaned:
            await conn.execute(
                "SELECT procrastinate_retry_job_v2(%s, clock_timestamp(), NULL, NULL, NULL)",
                (run["id"],),
            )
            enqueued.append((run["id"], "stalled-retry"))
        return enqueued


@pytest.mark.asyncio
async def test_crash_after_fetch_before_lease_is_retried_without_client(database_url):
    async with spike_schema(database_url) as (schema, pool), queue_app(database_url, schema) as app:
        resumes = []
        builder = approval_graph(resumes)
        consumed = []
        expected_fence = 2

        @app.task(name="spike.fetch_gap", pass_context=True)
        async def resume_task(context: JobContext, run_id: str):
            consumed.append(context.job.id)
            await resume_run(pool, builder, run_id, owner="worker-2", expected_fence=expected_fence)

        queue = ProcrastinateJobQueue(app, {"resume": resume_task})
        async with pool.connection() as conn:
            paused_id = await pause_for_approval(conn, builder)
            first_job = await approve(conn, queue)
            worker_id = await app.job_manager.register_worker()
            claimed = await app.job_manager.fetch_job(["default"], worker_id)
            assert claimed is not None and claimed.id == first_job
            assert (await run_row(conn))["status"] == "queued"
            assert (await run_row(conn))["lease_until"] is None
            async with pool.connection() as admin:
                await admin.execute(
                    "UPDATE procrastinate_workers SET last_heartbeat=clock_timestamp()-interval '1 minute' WHERE id=%s",
                    (worker_id,),
                )
                await admin.commit()
            assert await app.job_manager.prune_stalled_workers(0.01) == [worker_id]
            assert await sweep_expired_leases(conn, queue) == [(first_job, "stalled-retry")]
        await Worker(app, wait=False).run()
        assert consumed == [first_job]
        assert resumes == [{"decision": "yes"}]
        async with pool.connection() as conn:
            run = await run_row(conn)
            assert run["status"] == "SUCCEEDED"
            assert run["fencing_token"] == expected_fence
            assert await jobs(conn) == [
                {
                    "id": first_job,
                    "task_name": "spike.fetch_gap",
                    "args": {"run_id": "r"},
                    "status": "succeeded",
                    "queueing_lock": "approval:a1",
                }
            ]
            assert run["checkpoint_id"] != paused_id


@pytest.mark.asyncio
async def test_worker_crash_lease_expiry_sweeper_takeover_and_zombie_reject(database_url):
    async with spike_schema(database_url) as (schema, pool), queue_app(database_url, schema) as app:
        resumes = []
        builder = approval_graph(resumes)
        consumed = []

        @app.task(name="spike.takeover", pass_context=True)
        async def resume_task(context: JobContext, run_id: str):
            consumed.append(context.job.id)
            await resume_run(pool, builder, run_id, owner="worker-2", expected_fence=fence + 1)

        queue = ProcrastinateJobQueue(app, {"resume": resume_task})
        async with pool.connection() as conn:
            paused_id = await pause_for_approval(conn, builder)
            async with pool.connection() as reader:
                await assert_paused_and_add_newer_snapshot(reader, builder, paused_id)
            first_job = await approve(conn, queue)
            initial = await run_row(conn)
            assert initial["status"] == "queued"
            assert initial["lease_owner"] is initial["lease_until"] is None
            await conn.commit()

            worker_id = await app.job_manager.register_worker()
            claimed = await app.job_manager.fetch_job(["default"], worker_id)
            assert claimed is not None and claimed.id == first_job
            async with conn.transaction():
                fence = await acquire_run_lease(
                    conn,
                    tenant_id="t",
                    run_id=claimed.task_kwargs["run_id"],
                    owner="worker-1",
                    lease_seconds=1,
                )
            assert fence == initial["fencing_token"] + 1
            # Simulate process death by leaving the claimed job unfinished and waiting for the DB lease.
            await conn.execute(
                """
                SELECT pg_sleep(GREATEST(0, EXTRACT(EPOCH FROM lease_until - clock_timestamp())) + 0.01)
                FROM runs WHERE tenant_id='t' AND run_id='r' AND lease_owner='worker-1'
                """
            )
            await conn.commit()
            [(takeover_job, takeover_lock)] = await sweep_expired_leases(conn, queue)
            assert await sweep_expired_leases(conn, queue) == []
            waiting = await run_row(conn)
            assert waiting["status"] == "queued"
            assert waiting["fencing_token"] == fence
            assert waiting["lease_owner"] is waiting["lease_until"] is None
            original_job = {
                "id": first_job,
                "task_name": "spike.takeover",
                "args": {"run_id": "r"},
                "status": "doing",
                "queueing_lock": "approval:a1",
            }
            retry_job = original_job | {
                "id": takeover_job,
                "status": "todo",
                "queueing_lock": takeover_lock,
            }
            assert await jobs(conn) == [original_job, retry_job]

        await Worker(app, wait=False).run()
        assert consumed == [takeover_job]
        assert resumes == [{"decision": "yes"}]

        async with pool.connection() as conn:
            zombie_saver = DeferredPostgresSaver(AsyncPostgresSaver(conn))
            zombie_config = await zombie_saver.aput(
                checkpoint_config("t:r", paused_id), checkpoint("cp-zombie"), {}, {"value": 1}
            )
            await zombie_saver.aput_writes(zombie_config, [("value", 1)], "zombie-task")
            with pytest.raises(StaleLeaseError):
                await commit_run_transition(
                    conn,
                    saver=zombie_saver,
                    batch=zombie_saver.take_batch(),
                    tenant_id="t",
                    run_id="r",
                    state_version=initial["state_version"],
                    lease_owner="worker-1",
                    fencing_token=fence,
                    status="FAILED",
                    checkpoint_id="cp-zombie",
                    job_queue=queue,
                    task_name="resume",
                    payload={"run_id": "r"},
                )
            # Even an expired terminal lease must never be reacquired.
            await conn.execute(
                "UPDATE runs SET lease_until=clock_timestamp()-interval '1 second' WHERE tenant_id='t' AND run_id='r' AND status='SUCCEEDED'"
            )
            await conn.commit()
            with pytest.raises(StaleLeaseError):
                await acquire_run_lease(conn, tenant_id="t", run_id="r", owner="intruder")
            await conn.rollback()

        async with pool.connection() as reader:
            assert await jobs(reader) == [original_job, retry_job | {"status": "succeeded"}]
            counts = await (
                await reader.execute(
                    """
                    SELECT
                        (SELECT count(*) FROM checkpoints WHERE checkpoint_id='cp-zombie') AS checkpoints,
                        (SELECT count(*) FROM checkpoint_writes WHERE checkpoint_id='cp-zombie') AS writes,
                        (SELECT count(*) FROM run_checkpoint_refs WHERE checkpoint_id='cp-zombie') AS refs
                    """
                )
            ).fetchone()
            assert counts == {"checkpoints": 0, "writes": 0, "refs": 0}
            await assert_finished(reader, builder, paused_id, owner="worker-2", fence=fence + 1)
