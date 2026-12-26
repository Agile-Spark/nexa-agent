# ruff: noqa: E501
import uuid

import pytest
from langgraph.checkpoint.postgres.aio import AsyncPostgresSaver
from tests.integration.spike_helpers import require_spike_database_url, spike_schema

from rag_agent.runtime_spike import (
    DeferredPostgresSaver,
    ExactCheckpointRequiredError,
)

pytestmark = pytest.mark.integration


@pytest.fixture
def spike_database_url():
    return require_spike_database_url()


def checkpoint_config(checkpoint_id: str) -> dict:
    return {
        "configurable": {
            "thread_id": "tenant:run",
            "checkpoint_ns": "",
            "checkpoint_id": checkpoint_id,
        }
    }


def checkpoint(checkpoint_id: str, value: int) -> dict:
    return {
        "v": 1,
        "id": checkpoint_id,
        "ts": "2026-12-26T00:00:00Z",
        "channel_values": {"value": value},
        "channel_versions": {"value": value},
        "versions_seen": {},
        "updated_channels": None,
    }


@pytest.mark.asyncio
async def test_deferred_saver_buffers_writes_until_flush(spike_database_url):
    async with spike_schema(spike_database_url) as (_schema, pool):
        async with pool.connection() as conn:
            backing = AsyncPostgresSaver(conn)
            saver = DeferredPostgresSaver(backing)
            config = checkpoint_config("cp-buffer")
            await saver.aput(config, checkpoint("cp-buffer", 1), {}, {"value": 1})
            await saver.aput_writes(config, [("value", 1)], "task-buffer")
            batch = saver.take_batch()
            assert batch.operation_count == 2
            row = await (await conn.execute("SELECT count(*) AS count FROM checkpoints")).fetchone()
            assert row["count"] == 0
            writes = await (
                await conn.execute("SELECT count(*) AS count FROM checkpoint_writes")
            ).fetchone()
            assert writes["count"] == 0


@pytest.mark.asyncio
async def test_deferred_flush_atomic_commit_and_rollback(spike_database_url):
    async with spike_schema(spike_database_url) as (_schema, pool):
        async with pool.connection() as conn:
            saver = DeferredPostgresSaver(AsyncPostgresSaver(conn))
            config = checkpoint_config("cp-atomic")
            await saver.aput(config, checkpoint("cp-atomic", 1), {}, {"value": 1})
            await saver.aput_writes(config, [("value", 1)], "task-atomic")
            batch = saver.take_batch()
            async with conn.transaction():
                await saver.flush(conn, batch)
                await conn.execute(
                    "INSERT INTO run_checkpoint_refs (tenant_id, run_id, state_version, checkpoint_id, thread_id) VALUES ('tenant','run',1,'cp-atomic','tenant:run')"
                )
            row = await (
                await conn.execute(
                    "SELECT count(*) AS count FROM checkpoints WHERE checkpoint_id='cp-atomic'"
                )
            ).fetchone()
            assert row["count"] == 1
            writes = await (
                await conn.execute("SELECT count(*) AS count FROM checkpoint_writes")
            ).fetchone()
            assert writes["count"] == 1
            config2 = checkpoint_config("cp-rollback")
            await saver.aput(config2, checkpoint("cp-rollback", 2), {}, {"value": 2})
            await saver.aput_writes(config2, [("value", 2)], "task-rollback")
            with pytest.raises(RuntimeError):
                async with conn.transaction():
                    await saver.flush(conn, saver.take_batch())
                    await conn.execute(
                        "INSERT INTO run_checkpoint_refs (tenant_id, run_id, state_version, checkpoint_id, thread_id) VALUES ('tenant','run',2,'cp-rollback','tenant:run')"
                    )
                    raise RuntimeError("rollback")
            row = await (
                await conn.execute(
                    "SELECT count(*) AS count FROM checkpoints WHERE checkpoint_id='cp-rollback'"
                )
            ).fetchone()
            assert row["count"] == 0
            writes = await (
                await conn.execute(
                    "SELECT count(*) AS count FROM checkpoint_writes WHERE checkpoint_id='cp-rollback'"
                )
            ).fetchone()
            refs = await (
                await conn.execute(
                    "SELECT count(*) AS count FROM run_checkpoint_refs WHERE checkpoint_id='cp-rollback'"
                )
            ).fetchone()
            assert writes["count"] == refs["count"] == 0


@pytest.mark.asyncio
async def test_exact_checkpoint_id_restore_forbids_latest(spike_database_url):
    async with spike_schema(spike_database_url) as (_schema, pool):
        async with pool.connection() as conn:
            backing = AsyncPostgresSaver(conn)
            saver = DeferredPostgresSaver(backing)
            with pytest.raises(ExactCheckpointRequiredError):
                await saver.aget_tuple({"configurable": {"thread_id": "tenant:run"}})
            configs = []
            for value in (1, 2):
                checkpoint_id = f"cp-{uuid.uuid4()}"
                config = checkpoint_config(checkpoint_id)
                configs.append(config)
                await backing.aput(config, checkpoint(checkpoint_id, value), {}, {"value": value})
            await conn.commit()
            for expected, exact_config in enumerate(configs, start=1):
                selected = await saver.aget_tuple(exact_config)
                assert selected is not None
                assert (
                    selected.config["configurable"]["checkpoint_id"]
                    == exact_config["configurable"]["checkpoint_id"]
                )
                assert selected.checkpoint["channel_values"]["value"] == expected
