# ruff: noqa: E501
import asyncio

import pytest
from langgraph.checkpoint.postgres.aio import AsyncPostgresSaver
from langgraph.graph import END, START, StateGraph
from langgraph.types import Command, interrupt
from procrastinate.worker import Worker
from tests.integration.spike_helpers import queue_app, require_spike_database_url, spike_schema

from rag_agent.runtime_spike import (
    DeferredPostgresSaver,
    ProcrastinateJobQueue,
    StaleLeaseError,
    acquire_run_lease,
    commit_run_transition,
)

pytestmark = pytest.mark.integration


@pytest.fixture
def spike_database_url():
    return require_spike_database_url()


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
async def test_stale_fencing_token_rolls_back_entire_transaction(spike_database_url):
    async with spike_schema(spike_database_url) as (schema, pool):
        async with queue_app(spike_database_url, schema) as app:

            @app.task(name="spike.fenced")
            async def task(run_id: str):
                return run_id

            queue = ProcrastinateJobQueue(app, {"resume": task})
            async with pool.connection() as conn:
                await conn.execute(
                    "INSERT INTO runs (tenant_id, run_id, status, state_version, lease_owner, fencing_token, lease_until) VALUES ('t','r','RUNNING',1,'worker-b',2,clock_timestamp()+interval '1 hour')"
                )
                await conn.commit()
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
async def test_interrupt_and_idempotent_approval_resume(spike_database_url):
    async with spike_schema(spike_database_url) as (schema, pool):
        async with queue_app(spike_database_url, schema) as app:
            calls = {"resume": 0}
            processed = asyncio.Event()

            async def approval_node(state):
                decision = interrupt({"approval_id": "a1"})
                calls["resume"] += 1
                return {"decision": decision, "status": "SUCCEEDED"}

            builder = StateGraph(dict)
            builder.add_node("approval", approval_node)
            builder.add_edge(START, "approval")
            builder.add_edge("approval", END)

            @app.task(name="spike.approval_resume")
            async def resume_task(run_id: str):
                async with pool.connection() as worker_conn:
                    run = await (
                        await worker_conn.execute(
                            "SELECT checkpoint_id, state_version, lease_owner, fencing_token FROM runs WHERE tenant_id='t' AND run_id=%s",
                            (run_id,),
                        )
                    ).fetchone()
                    signal = await (
                        await worker_conn.execute(
                            "SELECT payload FROM run_signals WHERE tenant_id='t' AND run_id=%s ORDER BY created_at LIMIT 1",
                            (run_id,),
                        )
                    ).fetchone()
                    assert run["checkpoint_id"]
                    graph_saver = DeferredPostgresSaver(
                        AsyncPostgresSaver(worker_conn), require_exact_checkpoint_id=False
                    )
                    graph = builder.compile(checkpointer=graph_saver)
                    config = checkpoint_config("t:r", run["checkpoint_id"])
                    await graph.ainvoke(Command(resume=signal["payload"]), config)
                    batch = graph_saver.take_batch()
                    await commit_run_transition(
                        worker_conn,
                        saver=graph_saver,
                        batch=batch,
                        tenant_id="t",
                        run_id=run_id,
                        state_version=run["state_version"],
                        lease_owner=run["lease_owner"],
                        fencing_token=run["fencing_token"],
                        status="SUCCEEDED",
                        checkpoint_id=batch.latest_checkpoint_id,
                    )
                    processed.set()

            queue = ProcrastinateJobQueue(app, {"resume": resume_task})
            async with pool.connection() as conn:
                backing = AsyncPostgresSaver(conn)
                initial_graph = builder.compile(checkpointer=backing)
                paused = await initial_graph.ainvoke(
                    {"status": "WAITING_APPROVAL"}, {"configurable": {"thread_id": "t:r"}}
                )
                assert paused["__interrupt__"]
                checkpoint_id = (
                    await initial_graph.aget_state({"configurable": {"thread_id": "t:r"}})
                ).config["configurable"]["checkpoint_id"]
                await conn.execute(
                    "INSERT INTO runs (tenant_id, run_id, status, checkpoint_id, state_version, lease_owner, fencing_token, lease_until) VALUES ('t','r','WAITING_APPROVAL',%s,0,'worker-a',1,clock_timestamp()+interval '1 hour')",
                    (checkpoint_id,),
                )
                await conn.execute(
                    "INSERT INTO approvals (tenant_id, approval_id, run_id, status) VALUES ('t','a1','r','pending')"
                )
                await conn.commit()
                for _ in range(2):
                    async with conn.transaction():
                        approved = await conn.execute(
                            "UPDATE approvals SET status='approved', decision='yes' WHERE tenant_id='t' AND approval_id='a1' AND status='pending'"
                        )
                        if approved.rowcount:
                            await conn.execute(
                                "INSERT INTO run_signals (tenant_id, run_id, signal_key, payload) VALUES ('t','r','approval:a1','{\"decision\":\"yes\"}')"
                            )
                            await queue.defer_in_tx(
                                conn,
                                task_name="resume",
                                payload={"run_id": "r"},
                                queueing_lock="approval:a1",
                            )
                worker = Worker(app, wait=True, fetch_job_polling_interval=0.01, listen_notify=True)
                worker_task = asyncio.create_task(worker.run())
                await asyncio.wait_for(processed.wait(), timeout=5)
                worker.stop()
                await worker_task
                rows = await (
                    await conn.execute(
                        "SELECT (SELECT count(*) FROM run_signals WHERE run_id='r') AS signals, (SELECT count(*) FROM procrastinate_jobs WHERE queueing_lock='approval:a1') AS jobs, (SELECT status FROM procrastinate_jobs WHERE queueing_lock='approval:a1') AS job_status, (SELECT status FROM runs WHERE run_id='r') AS status"
                    )
                ).fetchone()
                assert rows == {
                    "signals": 1,
                    "jobs": 1,
                    "job_status": "succeeded",
                    "status": "SUCCEEDED",
                }
                assert calls["resume"] == 1


@pytest.mark.asyncio
async def test_worker_crash_lease_expiry_sweeper_takeover_and_zombie_reject(spike_database_url):
    async with spike_schema(spike_database_url) as (schema, pool):
        async with queue_app(spike_database_url, schema) as app:
            processed = asyncio.Event()
            calls = {"resume": 0}

            async def node(state):
                decision = interrupt({"approval_id": "a1"})
                calls["resume"] += 1
                return {"decision": decision, "status": "SUCCEEDED"}

            builder = StateGraph(dict)
            builder.add_node("approval", node)
            builder.add_edge(START, "approval")
            builder.add_edge("approval", END)

            @app.task(name="spike.takeover")
            async def task(run_id: str):
                async with pool.connection() as worker_conn:
                    run = await (
                        await worker_conn.execute(
                            "SELECT * FROM runs WHERE tenant_id='t' AND run_id=%s", (run_id,)
                        )
                    ).fetchone()
                    signal = await (
                        await worker_conn.execute(
                            "SELECT payload FROM run_signals WHERE tenant_id='t' AND run_id=%s",
                            (run_id,),
                        )
                    ).fetchone()
                    saver = DeferredPostgresSaver(
                        AsyncPostgresSaver(worker_conn), require_exact_checkpoint_id=False
                    )
                    graph = builder.compile(checkpointer=saver)
                    await graph.ainvoke(
                        Command(resume=signal["payload"]),
                        checkpoint_config("t:r", run["checkpoint_id"]),
                    )
                    batch = saver.take_batch()
                    latest = batch.latest_checkpoint_id
                    await commit_run_transition(
                        worker_conn,
                        saver=saver,
                        batch=batch,
                        tenant_id="t",
                        run_id=run_id,
                        state_version=run["state_version"],
                        lease_owner="worker-2",
                        fencing_token=run["fencing_token"],
                        status="SUCCEEDED",
                        checkpoint_id=latest,
                    )
                    processed.set()

            queue = ProcrastinateJobQueue(app, {"resume": task})
            async with pool.connection() as conn:
                backing = AsyncPostgresSaver(conn)
                graph = builder.compile(checkpointer=backing)
                paused = await graph.ainvoke(
                    {"status": "WAITING_APPROVAL"}, {"configurable": {"thread_id": "t:r"}}
                )
                assert paused["__interrupt__"]
                checkpoint_id = (
                    await graph.aget_state({"configurable": {"thread_id": "t:r"}})
                ).config["configurable"]["checkpoint_id"]
                await conn.execute(
                    "INSERT INTO runs (tenant_id, run_id, status, checkpoint_id, state_version, lease_owner, fencing_token, lease_until) VALUES ('t','r','WAITING_APPROVAL',%s,1,'worker-1',1,clock_timestamp()+interval '1 second')",
                    (checkpoint_id,),
                )
                await conn.execute(
                    "INSERT INTO approvals (tenant_id, approval_id, run_id, status, decision) VALUES ('t','a1','r','approved','yes')"
                )
                await conn.execute(
                    "INSERT INTO run_signals (tenant_id, run_id, signal_key, payload) VALUES ('t','r','approval:a1','{\"decision\":\"yes\"}')"
                )
                await conn.commit()
                async with conn.transaction():
                    await queue.defer_in_tx(
                        conn,
                        task_name="resume",
                        payload={"run_id": "r"},
                        queueing_lock="run:r:state:1",
                    )
                worker1 = await app.job_manager.register_worker()
                claimed = await app.job_manager.fetch_job(["default"], worker1)
                assert claimed is not None
                await conn.execute(
                    "UPDATE procrastinate_workers SET last_heartbeat=clock_timestamp()-interval '1 minute' WHERE id=%s",
                    (worker1,),
                )
                await conn.commit()
                await app.job_manager.prune_stalled_workers(0.01)
                await conn.execute(
                    "UPDATE runs SET status='QUEUED', lease_until=clock_timestamp()-interval '1 second' WHERE tenant_id='t' AND run_id='r'"
                )
                await conn.commit()
                async with conn.transaction():
                    await queue.defer_in_tx(
                        conn,
                        task_name="resume",
                        payload={"run_id": "r"},
                        queueing_lock="run:r:state:2",
                    )
                fencing = await acquire_run_lease(conn, tenant_id="t", run_id="r", owner="worker-2")
                assert fencing == 2
                await conn.commit()
                worker = Worker(app, wait=True, fetch_job_polling_interval=0.01, listen_notify=True)
                worker_task = asyncio.create_task(worker.run())
                await asyncio.wait_for(processed.wait(), timeout=5)
                worker.stop()
                await worker_task
                zombie_saver = DeferredPostgresSaver(AsyncPostgresSaver(conn))
                zombie_config = checkpoint_config("t:r", "cp-zombie")
                await zombie_saver.aput(zombie_config, checkpoint("cp-zombie"), {}, {"value": 1})
                await zombie_saver.aput_writes(zombie_config, [("value", 1)], "zombie-task")
                with pytest.raises(StaleLeaseError):
                    await commit_run_transition(
                        conn,
                        saver=zombie_saver,
                        batch=zombie_saver.take_batch(),
                        tenant_id="t",
                        run_id="r",
                        state_version=2,
                        lease_owner="worker-1",
                        fencing_token=1,
                        status="FAILED",
                        checkpoint_id="cp-zombie",
                        job_queue=queue,
                        task_name="resume",
                        payload={"run_id": "r"},
                    )
                row = await (
                    await conn.execute(
                        "SELECT (SELECT status FROM runs WHERE run_id='r') AS status, (SELECT fencing_token FROM runs WHERE run_id='r') AS fencing_token, (SELECT count(*) FROM checkpoints WHERE checkpoint_id='cp-zombie') AS checkpoints, (SELECT count(*) FROM checkpoint_writes WHERE checkpoint_id='cp-zombie') AS writes, (SELECT count(*) FROM run_checkpoint_refs WHERE checkpoint_id='cp-zombie') AS refs, (SELECT count(*) FROM procrastinate_jobs WHERE queueing_lock='run:r:state:1') AS jobs"
                    )
                ).fetchone()
                assert row == {
                    "status": "SUCCEEDED",
                    "fencing_token": 2,
                    "checkpoints": 0,
                    "writes": 0,
                    "refs": 0,
                    "jobs": 1,
                }
                assert calls["resume"] == 1
