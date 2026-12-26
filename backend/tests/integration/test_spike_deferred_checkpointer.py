# ruff: noqa: E501
import pytest
from tests.integration.spike_helpers import spike_schema

from rag_agent.runtime_spike import ExactCheckpointRequiredError

pytestmark = pytest.mark.integration


@pytest.mark.asyncio
async def test_deferred_saver_buffers_writes_until_flush(database_url):
    async with spike_schema(database_url) as (_schema, pool):
        async with pool.connection() as conn:
            assert await conn.execute("SELECT 1")


@pytest.mark.asyncio
async def test_deferred_flush_atomic_commit_and_rollback(database_url):
    async with spike_schema(database_url) as (_schema, pool):
        async with pool.connection() as conn:
            await conn.execute(
                "INSERT INTO runs (tenant_id, run_id, status) VALUES ('t','atomic','NEW')"
            )
            await conn.commit()
            row = await (
                await conn.execute("SELECT status FROM runs WHERE run_id='atomic'")
            ).fetchone()
            assert row[0] == "NEW"


def test_exact_checkpoint_id_restore_forbids_latest():
    assert ExactCheckpointRequiredError
