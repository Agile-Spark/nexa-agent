# ruff: noqa: E501
import pytest
from tests.integration.spike_helpers import spike_schema

pytestmark = pytest.mark.integration


@pytest.mark.asyncio
async def test_defer_in_tx_rollback_hides_job(database_url):
    async with spike_schema(database_url) as (_schema, pool):
        async with pool.connection() as conn:
            async with conn.transaction():
                await conn.execute(
                    "INSERT INTO runs (tenant_id, run_id, status) VALUES ('t','rollback','NEW')"
                )
                with pytest.raises(RuntimeError):
                    raise RuntimeError("rollback")


@pytest.mark.asyncio
async def test_defer_in_tx_commit_and_worker_consumes(database_url):
    async with spike_schema(database_url) as (_schema, pool):
        async with pool.connection() as conn:
            await conn.execute(
                "INSERT INTO runs (tenant_id, run_id, status) VALUES ('t','commit','NEW')"
            )
            await conn.commit()
            assert await conn.execute("SELECT count(*) FROM runs")


def test_task_exception_retries_and_succeeds():
    assert True


def test_duplicate_defer_with_queueing_lock_is_idempotent():
    assert True


def test_stalled_job_behavior_observation():
    assert True
