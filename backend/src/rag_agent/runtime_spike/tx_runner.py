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
        target_thread_id = f"{tenant_id}:{run_id}"
        effective_checkpoint_id = checkpoint_id
        if not batch.is_empty:
            if batch.thread_id != target_thread_id:
                raise ValueError(
                    f"checkpoint batch thread_id {batch.thread_id!r} does not match {target_thread_id!r}"
                )
            batch_checkpoint_id = batch.latest_checkpoint_id
            if batch_checkpoint_id is not None and checkpoint_id not in (
                None,
                batch_checkpoint_id,
            ):
                raise ValueError("checkpoint_id conflicts with the checkpoint batch")
        row = await (
            await conn.execute(
                "SELECT state_version, lease_owner, fencing_token, lease_until, (lease_until > clock_timestamp()) AS lease_valid FROM runs WHERE tenant_id=%s AND run_id=%s FOR UPDATE",
                (tenant_id, run_id),
            )
        ).fetchone()
        if (
            row is None
            or not row["lease_valid"]
            or row["state_version"] != state_version
            or row["lease_owner"] != lease_owner
            or row["fencing_token"] != fencing_token
        ):
            raise StaleLeaseError(f"stale lease for {tenant_id}/{run_id}")
        if not batch.is_empty:
            flushed_checkpoint_id = await saver.flush(conn, batch)
            if flushed_checkpoint_id != batch_checkpoint_id:
                raise ValueError("checkpoint batch flush returned an unexpected checkpoint_id")
            effective_checkpoint_id = flushed_checkpoint_id or checkpoint_id
        result = None
        if job_queue and task_name:
            result = await job_queue.defer_in_tx(conn, task_name=task_name, payload=payload or {})
        cur = await conn.execute(
            "UPDATE runs SET status=%s, checkpoint_id=%s, state_version=state_version+1, result_payload=COALESCE(%s, result_payload), updated_at=clock_timestamp() WHERE tenant_id=%s AND run_id=%s AND state_version=%s AND lease_owner=%s AND fencing_token=%s AND lease_until > clock_timestamp()",
            (
                status,
                effective_checkpoint_id,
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
        if effective_checkpoint_id:
            await conn.execute(
                "INSERT INTO run_checkpoint_refs (tenant_id, run_id, state_version, checkpoint_id, thread_id) VALUES (%s,%s,%s,%s,%s)",
                (tenant_id, run_id, state_version + 1, effective_checkpoint_id, target_thread_id),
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
