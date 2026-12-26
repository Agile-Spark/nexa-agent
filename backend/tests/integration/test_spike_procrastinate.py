# ruff: noqa: E501
import asyncio

import pytest
from procrastinate.retry import RetryStrategy
from procrastinate.worker import Worker
from tests.integration.spike_helpers import queue_app, require_spike_database_url, spike_schema

from rag_agent.runtime_spike import ProcrastinateJobQueue

pytestmark = pytest.mark.integration


@pytest.fixture
def spike_database_url():
    return require_spike_database_url()


@pytest.mark.asyncio
async def test_defer_in_tx_rollback_hides_job(spike_database_url):
    async with spike_schema(spike_database_url) as (schema, pool):
        async with queue_app(spike_database_url, schema) as app:

            @app.task(name="spike.rollback")
            async def task(run_id: str):
                return run_id

            queue = ProcrastinateJobQueue(app, {"run": task})
            async with pool.connection() as conn:
                with pytest.raises(RuntimeError):
                    async with conn.transaction():
                        await conn.execute(
                            "INSERT INTO runs (tenant_id, run_id, status) VALUES ('t','rollback','NEW')"
                        )
                        await queue.defer_in_tx(
                            conn, task_name="run", payload={"run_id": "rollback"}
                        )
                        raise RuntimeError("force rollback")
                run_row = await (
                    await conn.execute("SELECT count(*) AS count FROM runs")
                ).fetchone()
                job_row = await (
                    await conn.execute("SELECT count(*) AS count FROM procrastinate_jobs")
                ).fetchone()
                assert run_row["count"] == job_row["count"] == 0


@pytest.mark.asyncio
async def test_defer_in_tx_commit_and_worker_consumes(spike_database_url):
    async with spike_schema(spike_database_url) as (schema, pool):
        processed = asyncio.Event()
        async with queue_app(spike_database_url, schema) as app:

            @app.task(name="spike.consume")
            async def task(run_id: str):
                processed.set()
                return run_id

            queue = ProcrastinateJobQueue(app, {"run": task})
            async with pool.connection() as conn:
                async with conn.transaction():
                    await conn.execute(
                        "INSERT INTO runs (tenant_id, run_id, status) VALUES ('t','commit','QUEUED')"
                    )
                    result = await queue.defer_in_tx(
                        conn, task_name="run", payload={"run_id": "commit"}
                    )
                assert result.job_id is not None
            worker = Worker(app, wait=True, fetch_job_polling_interval=0.01, listen_notify=True)
            worker_task = asyncio.create_task(worker.run())
            await asyncio.wait_for(processed.wait(), timeout=5)
            worker.stop()
            await worker_task
            async with pool.connection() as conn:
                row = await (
                    await conn.execute(
                        "SELECT status FROM procrastinate_jobs WHERE id=%s", (result.job_id,)
                    )
                ).fetchone()
                assert row["status"] == "succeeded"


@pytest.mark.asyncio
async def test_task_exception_retries_and_succeeds(spike_database_url):
    async with spike_schema(spike_database_url) as (schema, pool):
        calls = 0
        processed = asyncio.Event()
        async with queue_app(spike_database_url, schema) as app:

            @app.task(name="spike.retry", retry=RetryStrategy(max_attempts=2, wait=0))
            async def task():
                nonlocal calls
                calls += 1
                if calls == 1:
                    raise ValueError("retry once")
                processed.set()

            async with pool.connection() as conn:
                job_id = await task.configure(connection=conn).defer_async()
            worker = Worker(app, wait=True, fetch_job_polling_interval=0.01, listen_notify=True)
            worker_task = asyncio.create_task(worker.run())
            await asyncio.wait_for(processed.wait(), timeout=5)
            worker.stop()
            await worker_task
            async with pool.connection() as conn:
                row = await (
                    await conn.execute(
                        "SELECT status, attempts FROM procrastinate_jobs WHERE id=%s", (job_id,)
                    )
                ).fetchone()
                assert calls == 2
                assert row["status"] == "succeeded"
                assert row["attempts"] == 2


@pytest.mark.asyncio
async def test_duplicate_defer_with_queueing_lock_is_idempotent(spike_database_url):
    async with spike_schema(spike_database_url) as (schema, pool):
        async with queue_app(spike_database_url, schema) as app:

            @app.task(name="spike.deduplicate")
            async def task(run_id: str):
                return run_id

            queue = ProcrastinateJobQueue(app, {"run": task})
            async with pool.connection() as conn:
                async with conn.transaction():
                    first = await queue.defer_in_tx(
                        conn,
                        task_name="run",
                        payload={"run_id": "same"},
                        queueing_lock="run:same",
                    )
                    second = await queue.defer_in_tx(
                        conn,
                        task_name="run",
                        payload={"run_id": "same"},
                        queueing_lock="run:same",
                    )
                rows = await (
                    await conn.execute(
                        "SELECT count(*) AS count FROM procrastinate_jobs WHERE queueing_lock='run:same' AND status='todo'"
                    )
                ).fetchone()
                assert first.job_id is not None
                assert second.deduplicated
                assert rows["count"] == 1


@pytest.mark.asyncio
async def test_stalled_job_behavior_observation(spike_database_url):
    async with spike_schema(spike_database_url) as (schema, pool):
        async with queue_app(spike_database_url, schema) as app:
            worker = Worker(app, stalled_worker_timeout=0.01, update_heartbeat_interval=0.005)
            assert worker.stalled_worker_timeout == 0.01
            assert worker.update_heartbeat_interval == 0.005

            @app.task(name="spike.stalled")
            async def task():
                return None

            async with pool.connection() as conn:
                job_id = await task.configure(connection=conn).defer_async()
            worker_id = await app.job_manager.register_worker()
            claimed = await app.job_manager.fetch_job(["default"], worker_id)
            assert claimed is not None and claimed.id == job_id
            async with pool.connection() as conn:
                await conn.execute(
                    "UPDATE procrastinate_workers SET last_heartbeat=clock_timestamp()-interval '1 minute' WHERE id=%s",
                    (worker_id,),
                )
                await conn.commit()
            stalled = await app.job_manager.get_stalled_jobs(seconds_since_heartbeat=0.01)
            assert [job.id for job in stalled] == [job_id]
            assert await app.job_manager.prune_stalled_workers(0.01) == [worker_id]
            async with pool.connection() as conn:
                row = await (
                    await conn.execute(
                        "SELECT status, worker_id FROM procrastinate_jobs WHERE id=%s", (job_id,)
                    )
                ).fetchone()
                assert row["status"] == "doing"
                assert row["worker_id"] is None
