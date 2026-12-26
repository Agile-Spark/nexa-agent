# ruff: noqa: E501

import pytest
from langgraph.checkpoint.postgres.aio import AsyncPostgresSaver
from tests.integration.spike_helpers import spike_schema

from rag_agent.runtime_spike import (
    DeferredPostgresSaver,
    ExactCheckpointRequiredError,
    commit_run_transition,
)

pytestmark = pytest.mark.integration


def checkpoint_config(checkpoint_id: str, thread_id: str = "tenant:run") -> dict:
    return {
        "configurable": {
            "thread_id": thread_id,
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
async def test_deferred_saver_buffers_writes_until_flush(database_url):
    async with spike_schema(database_url) as (_schema, pool):
        async with pool.connection() as conn:
            saver = DeferredPostgresSaver(AsyncPostgresSaver(conn))
            parent = checkpoint_config("cp-parent")
            config = await saver.aput(parent, checkpoint("cp-buffer", 1), {}, {"value": 1})
            assert parent == checkpoint_config("cp-parent")
            assert config == checkpoint_config("cp-buffer")
            await saver.aput_writes(config, [("value", 1)], "task-buffer")
            batch = saver.take_batch()
            assert batch.operation_count == 2
            assert batch.latest_checkpoint_id == "cp-buffer"
            row = await (await conn.execute("SELECT count(*) AS count FROM checkpoints")).fetchone()
            assert row["count"] == 0
            writes = await (
                await conn.execute("SELECT count(*) AS count FROM checkpoint_writes")
            ).fetchone()
            assert writes["count"] == 0

            assert await saver.flush(conn, batch) == "cp-buffer"
            loaded = await saver.aget_tuple(config)
            assert loaded.parent_config == parent
            assert loaded.pending_writes == [("task-buffer", "value", 1)]


@pytest.mark.asyncio
async def test_deferred_flush_atomic_commit_and_rollback(database_url):
    async with (
        spike_schema(database_url) as (_schema, pool),
        pool.connection() as writer,
        pool.connection() as reader,
    ):
        assert writer.info.backend_pid != reader.info.backend_pid
        saver = DeferredPostgresSaver(AsyncPostgresSaver(writer))
        await writer.execute(
            "INSERT INTO runs (tenant_id, run_id, status, lease_owner, fencing_token, lease_until) VALUES ('tenant','run','running','worker',1,clock_timestamp()+interval '1 hour')"
        )
        await writer.commit()
        config = await saver.aput(
            checkpoint_config("cp-parent"), checkpoint("cp-atomic", 1), {}, {"value": 1}
        )
        await saver.aput_writes(config, [("value", 1)], "task-atomic")
        batch = saver.take_batch()

        async def visibility():
            return await (
                await reader.execute(
                    """
                    SELECT r.status, r.checkpoint_id, r.state_version,
                        (SELECT count(*) FROM checkpoints) AS checkpoints,
                        (SELECT count(*) FROM checkpoint_writes) AS writes,
                        (SELECT count(*) FROM run_checkpoint_refs) AS refs,
                        (SELECT count(*)
                         FROM run_checkpoint_refs ref
                         JOIN checkpoints c USING (thread_id, checkpoint_id)
                         JOIN checkpoint_writes w USING (thread_id, checkpoint_id, checkpoint_ns)
                         WHERE ref.tenant_id=r.tenant_id AND ref.run_id=r.run_id
                           AND ref.thread_id=r.tenant_id || ':' || r.run_id
                           AND ref.checkpoint_id=r.checkpoint_id
                           AND ref.state_version=r.state_version) AS linked
                    FROM runs r WHERE r.tenant_id='tenant' AND r.run_id='run'
                    """
                )
            ).fetchone()

        initial = {
            "status": "running",
            "checkpoint_id": None,
            "state_version": 0,
            "checkpoints": 0,
            "writes": 0,
            "refs": 0,
            "linked": 0,
        }

        async def transition():
            await commit_run_transition(
                writer,
                saver=saver,
                batch=batch,
                tenant_id="tenant",
                run_id="run",
                state_version=0,
                lease_owner="worker",
                fencing_token=1,
                status="SUCCEEDED",
                checkpoint_id=batch.latest_checkpoint_id,
            )

        with pytest.raises(RuntimeError, match="forced rollback"):
            async with writer.transaction():
                await transition()
                assert await visibility() == initial
                raise RuntimeError("forced rollback")
        assert await visibility() == initial

        await transition()
        assert await visibility() == {
            "status": "SUCCEEDED",
            "checkpoint_id": "cp-atomic",
            "state_version": 1,
            "checkpoints": 1,
            "writes": 1,
            "refs": 1,
            "linked": 1,
        }
        selected = await DeferredPostgresSaver(AsyncPostgresSaver(reader)).aget_tuple(config)
        assert selected.checkpoint["channel_values"] == {"value": 1}
        assert selected.pending_writes == [("task-atomic", "value", 1)]


@pytest.mark.asyncio
async def test_exact_checkpoint_id_restore_forbids_latest(database_url):
    async with spike_schema(database_url) as (_schema, pool), pool.connection() as conn:
        backing = AsyncPostgresSaver(conn)
        saver = DeferredPostgresSaver(backing)
        thread_config = {"configurable": {"thread_id": "tenant:run", "checkpoint_ns": ""}}
        with pytest.raises(ExactCheckpointRequiredError):
            await saver.aget_tuple(thread_config)
        await conn.execute(
            "INSERT INTO runs (tenant_id, run_id, status, lease_owner, fencing_token, lease_until) VALUES ('tenant','run','running','worker',1,clock_timestamp()+interval '1 hour')"
        )
        await conn.commit()
        parent = thread_config
        for value in (1, 2):
            parent = await saver.aput(
                parent, checkpoint(f"cp-{value}", value), {}, {"value": value}
            )
            batch = saver.take_batch()
            await commit_run_transition(
                conn,
                saver=saver,
                batch=batch,
                tenant_id="tenant",
                run_id="run",
                state_version=value - 1,
                lease_owner="worker",
                fencing_token=1,
                status="running",
                checkpoint_id=batch.latest_checkpoint_id,
            )
        refs = await (
            await conn.execute(
                "SELECT state_version, thread_id, checkpoint_id FROM run_checkpoint_refs WHERE tenant_id='tenant' AND run_id='run' ORDER BY state_version"
            )
        ).fetchall()
        assert [(ref["state_version"], ref["checkpoint_id"]) for ref in refs] == [
            (1, "cp-1"),
            (2, "cp-2"),
        ]
        history = refs[0]
        selected = await saver.aget_tuple(
            checkpoint_config(history["checkpoint_id"], history["thread_id"])
        )
        assert selected.config == checkpoint_config("cp-1")
        assert selected.checkpoint["channel_values"] == {"value": 1}
        latest = await backing.aget_tuple(thread_config)
        assert latest.config == checkpoint_config("cp-2")
        assert latest.checkpoint["channel_values"] == {"value": 2}
