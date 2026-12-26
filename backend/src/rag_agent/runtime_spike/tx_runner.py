# ruff: noqa: E501
from __future__ import annotations

from typing import Any

from psycopg import AsyncConnection
from psycopg.types.json import Jsonb

from .checkpointer import DeferredPostgresSaver
from .contracts import CheckpointBatch, EnqueueResult, JobQueuePort, StaleLeaseError


async def commit_run_transition(
    conn: AsyncConnection[Any],
    *,
    saver: DeferredPostgresSaver,
    batch: CheckpointBatch,
    tenant_id: str,
    run_id: str,
    state_version: int,
    lease_owner: str,
    fencing_token: int,
    status: str,
    checkpoint_id: str | None,
    result_payload: dict[str, Any] | None = None,
    job_queue: JobQueuePort | None = None,
    task_name: str | None = None,
    payload: dict[str, Any] | None = None,
) -> EnqueueResult | None:
    async with conn.transaction():
        if not batch.is_empty:
            await saver.flush(conn, batch)
        result = None
        if job_queue and task_name:
            result = await job_queue.defer_in_tx(conn, task_name=task_name, payload=payload or {})
        cur = await conn.execute(
            "UPDATE runs SET status=%s, checkpoint_id=%s, state_version=state_version+1, result_payload=COALESCE(%s, result_payload), updated_at=clock_timestamp() WHERE tenant_id=%s AND run_id=%s AND state_version=%s AND lease_owner=%s AND fencing_token=%s AND lease_until > clock_timestamp()",
            (
                status,
                checkpoint_id,
                Jsonb(result_payload) if result_payload is not None else None,
                tenant_id,
                run_id,
                state_version,
                lease_owner,
                fencing_token,
            ),
        )
        if cur.rowcount != 1:
            raise StaleLeaseError(f"stale lease for {tenant_id}/{run_id}")
        if checkpoint_id:
            await conn.execute(
                "INSERT INTO run_checkpoint_refs (tenant_id, run_id, state_version, checkpoint_id, thread_id) VALUES (%s,%s,%s,%s,%s)",
                (tenant_id, run_id, state_version + 1, checkpoint_id, f"{tenant_id}:{run_id}"),
            )
        return result


async def acquire_run_lease(
    conn: AsyncConnection[Any], *, tenant_id: str, run_id: str, owner: str, lease_seconds: int = 60
) -> int:
    cur = await conn.execute(
        """
        UPDATE runs
        SET status='running', lease_owner=%s, fencing_token=fencing_token+1,
            lease_until=clock_timestamp()+make_interval(secs => %s)
        WHERE tenant_id=%s AND run_id=%s
          AND ((status='queued' AND (lease_until IS NULL OR lease_until < clock_timestamp()))
               OR (status='running' AND lease_until < clock_timestamp()))
        RETURNING fencing_token
        """,
        (owner, lease_seconds, tenant_id, run_id),
    )
    row = await cur.fetchone()
    if row is None:
        raise StaleLeaseError(f"run {tenant_id}/{run_id} is unavailable for lease acquisition")
    return row["fencing_token"] if isinstance(row, dict) else row[0]
