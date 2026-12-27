# ruff: noqa: E501,E701,E702,E401,E402,F401,F403,F405,I001
from __future__ import annotations

import json
from collections.abc import Mapping, Sequence
from contextlib import asynccontextmanager
from datetime import datetime
from typing import Any
from collections.abc import Awaitable, Callable
from uuid import uuid4

from psycopg import AsyncConnection
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb

from nexa.contracts.errors import (
    IdempotencyConflictError,
    ResourceNotFoundError,
    StaleLease,
    VersionConflict,
)
from nexa.contracts.run import (
    ApprovalDecisionCommand,
    ChatSessionRecord,
    CreateRunResult,
    EventNotification,
    EnqueueSpec,
    RunEvent,
    RunRecord,
    RunSnapshot,
    RunStatus,
    StaleRunCandidate,
    TransitionCommand,
    TransitionResult,
)
from nexa.l6_adapters.checkpointer import CheckpointBatch, DeferredPostgresSaver


class PostgresRunRepository:
    def __init__(
        self,
        database_url: str,
        *,
        saver: DeferredPostgresSaver | None = None,
        job_queue: Any | None = None,
        before_commit_hook: Callable[[Any, str], Awaitable[None]] | None = None,
    ):
        self.database_url = database_url
        self.saver = saver
        self.job_queue = job_queue
        self.before_commit_hook = before_commit_hook

    @asynccontextmanager
    async def _conn(self):
        async with await AsyncConnection.connect(self.database_url, row_factory=dict_row) as conn:
            await conn.execute("SET search_path TO runtime, public")
            yield conn

    @staticmethod
    def _snapshot_from_row(row: Mapping[str, Any]) -> RunSnapshot:
        manifest = row.get("manifest_jsonb") or {}
        return RunSnapshot(
            snapshot_id=row["snapshot_id"],
            tenant_id=row["tenant_id"],
            run_id=row["run_id"],
            scene_id=manifest.get("scene_id", ""),
            scene_version=manifest.get("scene_version", ""),
            state_codec_version=manifest.get("state_codec_version", "v1"),
            prompt_versions=manifest.get("prompt_versions", {}),
            tool_versions=manifest.get("tool_versions", {}),
            policy_version=manifest.get("policy_version", "v1"),
            model_route_version=manifest.get("model_route_version", "v1"),
            index_versions=manifest.get("index_versions", {}),
            manifest_digest=row["manifest_digest"],
            created_at=row["created_at"],
        )

    @staticmethod
    def _run_from_row(row: Mapping[str, Any]) -> RunRecord:
        return RunRecord(
            **{
                k: row.get(k)
                for k in (
                    "tenant_id",
                    "run_id",
                    "session_id",
                    "principal_id",
                    "state_version",
                    "snapshot_id",
                    "checkpoint_id",
                    "last_seq",
                    "lease_owner",
                    "lease_until",
                    "fencing_token",
                    "idempotency_key",
                    "result_payload",
                    "created_at",
                    "updated_at",
                )
            },
            status=RunStatus(row["status"]),
        )

    async def ensure_session(self, session: ChatSessionRecord) -> ChatSessionRecord:
        async with self._conn() as conn:
            await conn.execute(
                """INSERT INTO runtime.chat_sessions (tenant_id, session_id, principal_id, title)
                VALUES (%s,%s,%s,%s) ON CONFLICT (tenant_id,session_id) DO NOTHING""",
                (session.tenant_id, session.session_id, session.principal_id, session.title),
            )
            row = await (
                await conn.execute(
                    "SELECT * FROM runtime.chat_sessions WHERE tenant_id=%s AND session_id=%s",
                    (session.tenant_id, session.session_id),
                )
            ).fetchone()
            if not row or row["principal_id"] != session.principal_id:
                raise ResourceNotFoundError("session not found")
            return ChatSessionRecord(**row)

    async def get_session(self, tenant_id: str, session_id: str) -> ChatSessionRecord | None:
        async with self._conn() as conn:
            row = await (
                await conn.execute(
                    "SELECT * FROM runtime.chat_sessions WHERE tenant_id=%s AND session_id=%s",
                    (tenant_id, session_id),
                )
            ).fetchone()
            return ChatSessionRecord(**row) if row else None

    async def create_run_with_snapshot(
        self,
        *,
        tenant_id: str,
        principal_id: str,
        run_id: str,
        snapshot: RunSnapshot,
        session: ChatSessionRecord,
        input_payload: Mapping[str, Any],
        idempotency_key: str | None = None,
        next_job: EnqueueSpec | None = None,
    ) -> CreateRunResult:
        async with self._conn() as conn:
            async with conn.transaction():
                await conn.execute(
                    "INSERT INTO runtime.chat_sessions (tenant_id,session_id,principal_id) VALUES (%s,%s,%s) ON CONFLICT DO NOTHING",
                    (tenant_id, session.session_id, principal_id),
                )
                if idempotency_key:
                    old = await (
                        await conn.execute(
                            "SELECT * FROM runtime.runs WHERE tenant_id=%s AND idempotency_key=%s",
                            (tenant_id, idempotency_key),
                        )
                    ).fetchone()
                    if old:
                        old_snap = await (
                            await conn.execute(
                                "SELECT * FROM runtime.run_snapshots WHERE tenant_id=%s AND snapshot_id=%s",
                                (tenant_id, old["snapshot_id"]),
                            )
                        ).fetchone()
                        if (
                            old_snap
                            and (old_snap["manifest_jsonb"] or {}).get("request_digest")
                            != snapshot.manifest_digest
                        ):
                            raise IdempotencyConflictError("idempotency key conflicts")
                        return CreateRunResult(
                            self._run_from_row(old), self._snapshot_from_row(old_snap), False
                        )
                manifest = {
                    "scene_id": snapshot.scene_id,
                    "scene_version": snapshot.scene_version,
                    "state_codec_version": snapshot.state_codec_version,
                    "prompt_versions": dict(snapshot.prompt_versions),
                    "tool_versions": dict(snapshot.tool_versions),
                    "policy_version": snapshot.policy_version,
                    "model_route_version": snapshot.model_route_version,
                    "index_versions": dict(snapshot.index_versions),
                    "input_payload": dict(input_payload),
                    "request_digest": snapshot.manifest_digest,
                }
                await conn.execute(
                    "INSERT INTO runtime.runs (tenant_id,run_id,session_id,principal_id,status,snapshot_id,idempotency_key) VALUES (%s,%s,%s,%s,'queued',%s,%s)",
                    (
                        tenant_id,
                        run_id,
                        session.session_id,
                        principal_id,
                        snapshot.snapshot_id,
                        idempotency_key,
                    ),
                )
                await conn.execute(
                    "INSERT INTO runtime.run_snapshots (tenant_id,snapshot_id,run_id,manifest_jsonb,manifest_digest) VALUES (%s,%s,%s,%s,%s)",
                    (
                        tenant_id,
                        snapshot.snapshot_id,
                        run_id,
                        Jsonb(manifest),
                        snapshot.manifest_digest,
                    ),
                )
                await conn.execute(
                    "INSERT INTO runtime.run_events (tenant_id,run_id,seq,state_version,event_type,payload_jsonb,visibility) VALUES (%s,%s,1,0,'run.queued',%s,'client')",
                    (tenant_id, run_id, Jsonb({"run_id": run_id})),
                )
                await conn.execute(
                    "UPDATE runtime.runs SET last_seq=1 WHERE tenant_id=%s AND run_id=%s",
                    (tenant_id, run_id),
                )
                job_id = None
                if next_job and self.job_queue:
                    job_id = (
                        await self.job_queue.defer_in_tx(
                            conn,
                            task_name=next_job.task_name,
                            payload=dict(next_job.payload),
                            queueing_lock=next_job.queueing_lock,
                        )
                    ).job_id
            row = await (
                await conn.execute(
                    "SELECT * FROM runtime.runs WHERE tenant_id=%s AND run_id=%s",
                    (tenant_id, run_id),
                )
            ).fetchone()
            event = RunEvent(
                tenant_id, run_id, 1, 0, "run.queued", {"run_id": run_id}, row["created_at"]
            )
            return CreateRunResult(self._run_from_row(row), snapshot, True, (event,), job_id)

    async def get_run(self, tenant_id: str, run_id: str) -> RunRecord | None:
        async with self._conn() as conn:
            row = await (
                await conn.execute(
                    "SELECT * FROM runtime.runs WHERE tenant_id=%s AND run_id=%s",
                    (tenant_id, run_id),
                )
            ).fetchone()
            return self._run_from_row(row) if row else None

    async def get_snapshot(self, tenant_id: str, run_id: str) -> RunSnapshot | None:
        async with self._conn() as conn:
            row = await (
                await conn.execute(
                    "SELECT * FROM runtime.run_snapshots WHERE tenant_id=%s AND run_id=%s",
                    (tenant_id, run_id),
                )
            ).fetchone()
            return self._snapshot_from_row(row) if row else None

    async def acquire_lease(
        self,
        tenant_id: str,
        run_id: str,
        owner_id: str,
        ttl_seconds: float,
        expected_state_version: int | None = None,
    ):
        async with self._conn() as conn:
            async with conn.transaction():
                q = """UPDATE runtime.runs SET status='running', lease_owner=%s, fencing_token=fencing_token+1, lease_until=clock_timestamp()+make_interval(secs => %s), updated_at=clock_timestamp() WHERE tenant_id=%s AND run_id=%s AND ((status='queued' AND (lease_until IS NULL OR lease_until < clock_timestamp())) OR (status='running' AND lease_until < clock_timestamp()))"""
                args = [owner_id, ttl_seconds, tenant_id, run_id]
                if expected_state_version is not None:
                    q += " AND state_version=%s"
                    args.append(expected_state_version)
                q += " RETURNING *"
                row = await (await conn.execute(q, args)).fetchone()
                if not row:
                    raise StaleLease("run unavailable for lease acquisition")
                return self._run_from_row(row)

    async def renew_lease(
        self, tenant_id: str, run_id: str, owner_id: str, fencing_token: int, ttl_seconds: float
    ) -> bool:
        async with self._conn() as conn:
            cur = await conn.execute(
                "UPDATE runtime.runs SET lease_until=clock_timestamp()+make_interval(secs => %s), updated_at=clock_timestamp() WHERE tenant_id=%s AND run_id=%s AND status='running' AND lease_owner=%s AND fencing_token=%s AND lease_until > clock_timestamp()",
                (ttl_seconds, tenant_id, run_id, owner_id, fencing_token),
            )
            return cur.rowcount == 1

    async def commit_transition(self, cmd: TransitionCommand) -> TransitionResult:
        async with self._conn() as conn:
            async with conn.transaction():
                row = await (
                    await conn.execute(
                        "SELECT * FROM runtime.runs WHERE tenant_id=%s AND run_id=%s FOR UPDATE",
                        (cmd.tenant_id, cmd.run_id),
                    )
                ).fetchone()
                if (
                    not row
                    or row["state_version"] != cmd.expected_state_version
                    or row["lease_owner"] != cmd.lease_owner
                    or row["fencing_token"] != cmd.fencing_token
                    or not row["lease_until"]
                    or row["lease_until"] <= datetime.now(row["lease_until"].tzinfo)
                ):
                    raise StaleLease("stale lease")
                effective = cmd.checkpoint_id
                if cmd.checkpoint_batch:
                    if cmd.checkpoint_batch.thread_id != f"{cmd.tenant_id}:{cmd.run_id}":
                        raise ValueError("checkpoint batch thread mismatch")
                    if (
                        cmd.checkpoint_id
                        and cmd.checkpoint_id != cmd.checkpoint_batch.latest_checkpoint_id
                    ):
                        raise ValueError("checkpoint mismatch")
                    if not self.saver:
                        raise RuntimeError("checkpoint saver unavailable")
                    effective = await self.saver.flush(conn, cmd.checkpoint_batch)
                    await conn.execute(
                        "INSERT INTO runtime.run_checkpoint_refs (tenant_id,run_id,checkpoint_id,state_version,thread_id) VALUES (%s,%s,%s,%s,%s)",
                        (
                            cmd.tenant_id,
                            cmd.run_id,
                            effective,
                            cmd.expected_state_version + 1,
                            f"{cmd.tenant_id}:{cmd.run_id}",
                        ),
                    )
                events = []
                for i, candidate in enumerate(cmd.candidate_events, row["last_seq"] + 1):
                    if isinstance(candidate, Mapping):
                        candidate = dict(candidate)
                        event_type = candidate.pop(
                            "event_type", candidate.pop("type", "run.update")
                        )
                        visibility = candidate.pop("visibility", "client")
                        payload = candidate.pop("payload", candidate)
                    else:
                        event_type, visibility, payload = (
                            candidate.event_type,
                            candidate.visibility,
                            dict(candidate.payload),
                        )
                    await conn.execute(
                        "INSERT INTO runtime.run_events (tenant_id,run_id,seq,state_version,event_type,payload_jsonb,visibility) VALUES (%s,%s,%s,%s,%s,%s,%s)",
                        (
                            cmd.tenant_id,
                            cmd.run_id,
                            i,
                            cmd.expected_state_version + 1,
                            event_type,
                            Jsonb(payload),
                            visibility,
                        ),
                    )
                    events.append(
                        RunEvent(
                            cmd.tenant_id,
                            cmd.run_id,
                            i,
                            cmd.expected_state_version + 1,
                            event_type,
                            payload,
                            datetime.now(),
                        )
                    )
                last_seq = row["last_seq"] + len(events)
                cur = await conn.execute(
                    "UPDATE runtime.runs SET status=%s,state_version=state_version+1,checkpoint_id=COALESCE(%s,checkpoint_id),last_seq=%s,result_payload=COALESCE(%s,result_payload),lease_owner=NULL,lease_until=NULL,updated_at=clock_timestamp() WHERE tenant_id=%s AND run_id=%s AND state_version=%s AND lease_owner=%s AND fencing_token=%s AND lease_until > clock_timestamp()",
                    (
                        cmd.next_status.value,
                        effective,
                        last_seq,
                        Jsonb(dict(cmd.result_payload)) if cmd.result_payload is not None else None,
                        cmd.tenant_id,
                        cmd.run_id,
                        cmd.expected_state_version,
                        cmd.lease_owner,
                        cmd.fencing_token,
                    ),
                )
                if cur.rowcount != 1:
                    raise StaleLease("stale lease")
                job = None
                if cmd.next_job and self.job_queue:
                    job = await self.job_queue.defer_in_tx(
                        conn,
                        task_name=cmd.next_job.task_name,
                        payload=dict(cmd.next_job.payload),
                        queueing_lock=cmd.next_job.queueing_lock,
                    )
                if self.before_commit_hook:
                    await self.before_commit_hook(conn, cmd.run_id)
                if cmd.approval_draft:
                    approval_id = f"approval_{uuid4().hex}"
                    await conn.execute(
                        "INSERT INTO runtime.approvals (tenant_id,approval_id,run_id,principal_id,tool_name,tool_version,target_resource,canonical_args_hash,operation_id,status,expires_at) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,'pending',COALESCE(%s,clock_timestamp()+make_interval(hours => 1)))",
                        (
                            cmd.tenant_id,
                            approval_id,
                            cmd.run_id,
                            row["principal_id"],
                            cmd.approval_draft.tool_name,
                            cmd.approval_draft.tool_version,
                            cmd.approval_draft.target_resource,
                            cmd.approval_draft.canonical_args_hash,
                            cmd.approval_draft.operation_id,
                            cmd.approval_draft.expires_at,
                        ),
                    )
                else:
                    approval_id = None
                if cmd.consumed_signal_ids:
                    await conn.execute(
                        "UPDATE runtime.run_signals SET consumed_at=clock_timestamp() WHERE tenant_id=%s AND run_id=%s AND signal_id = ANY(%s) AND consumed_at IS NULL",
                        (cmd.tenant_id, cmd.run_id, list(cmd.consumed_signal_ids)),
                    )
                return TransitionResult(
                    cmd.expected_state_version + 1,
                    cmd.next_status,
                    effective,
                    last_seq,
                    tuple(events),
                    approval_id=approval_id,
                    enqueued_job_id=job.job_id if job else None,
                )

    async def record_approval_decision(self, cmd: ApprovalDecisionCommand) -> TransitionResult:
        async with self._conn() as conn:
            async with conn.transaction():
                row = await (
                    await conn.execute(
                        "SELECT * FROM runtime.runs WHERE tenant_id=%s AND run_id=%s FOR UPDATE",
                        (cmd.tenant_id, cmd.run_id),
                    )
                ).fetchone()
                if (
                    not row
                    or row["status"] != RunStatus.WAITING_APPROVAL.value
                    or row["state_version"] != cmd.expected_state_version
                ):
                    raise VersionConflict("state version mismatch")
                approval = await (
                    await conn.execute(
                        "SELECT * FROM runtime.approvals WHERE tenant_id=%s AND approval_id=%s AND run_id=%s FOR UPDATE",
                        (cmd.tenant_id, cmd.approval_id, cmd.run_id),
                    )
                ).fetchone()
                if (
                    not approval
                    or approval["status"] != "pending"
                    or approval["expires_at"] <= datetime.now(approval["expires_at"].tzinfo)
                ):
                    raise VersionConflict("approval is no longer pending")
                cur = await conn.execute(
                    "UPDATE runtime.approvals SET status=%s,decided_by=%s,decided_at=clock_timestamp(),updated_at=clock_timestamp() WHERE tenant_id=%s AND approval_id=%s AND run_id=%s AND status='pending'",
                    (cmd.decision, cmd.actor_id, cmd.tenant_id, cmd.approval_id, cmd.run_id),
                )
                if cur.rowcount != 1:
                    raise VersionConflict("approval already decided")
                signal_id = f"approval:{cmd.approval_id}:{cmd.decision}"
                await conn.execute(
                    "INSERT INTO runtime.run_signals (tenant_id,run_id,signal_id,interrupt_id,kind,payload_jsonb) VALUES (%s,%s,%s,%s,'approval',%s)",
                    (
                        cmd.tenant_id,
                        cmd.run_id,
                        signal_id,
                        cmd.interrupt_id,
                        Jsonb(dict(cmd.payload)),
                    ),
                )
                next_version = cmd.expected_state_version + 1
                seq = row["last_seq"] + 1
                await conn.execute(
                    "UPDATE runtime.runs SET status='queued',state_version=%s,last_seq=%s,updated_at=clock_timestamp() WHERE tenant_id=%s AND run_id=%s",
                    (next_version, seq, cmd.tenant_id, cmd.run_id),
                )
                event = RunEvent(
                    cmd.tenant_id,
                    cmd.run_id,
                    seq,
                    next_version,
                    "approval.decided",
                    {"approval_id": cmd.approval_id, "decision": cmd.decision},
                    datetime.now(approval["expires_at"].tzinfo),
                )
                await conn.execute(
                    "INSERT INTO runtime.run_events (tenant_id,run_id,seq,state_version,event_type,payload_jsonb,visibility) VALUES (%s,%s,%s,%s,%s,%s,'client')",
                    (
                        cmd.tenant_id,
                        cmd.run_id,
                        seq,
                        next_version,
                        event.event_type,
                        Jsonb(event.payload),
                    ),
                )
                job = None
                if cmd.next_job and self.job_queue:
                    job = await self.job_queue.defer_in_tx(
                        conn,
                        task_name=cmd.next_job.task_name,
                        payload=dict(cmd.next_job.payload),
                        queueing_lock=cmd.next_job.queueing_lock,
                    )
                return TransitionResult(
                    next_version,
                    RunStatus.QUEUED,
                    last_seq=seq,
                    events=(event,),
                    enqueued_job_id=job.job_id if job else None,
                )

    async def list_unconsumed_signals(self, tenant_id: str, run_id: str):
        async with self._conn() as conn:
            return await (
                await conn.execute(
                    "SELECT signal_id,kind,interrupt_id,payload_jsonb AS payload FROM runtime.run_signals WHERE tenant_id=%s AND run_id=%s AND consumed_at IS NULL ORDER BY created_at",
                    (tenant_id, run_id),
                )
            ).fetchall()

    async def list_expired_running_runs(self):
        async with self._conn() as conn:
            rows = await (
                await conn.execute(
                    "SELECT tenant_id,run_id,status,state_version,fencing_token FROM runtime.runs WHERE status='running' AND lease_until < clock_timestamp()"
                )
            ).fetchall()
            return tuple(
                StaleRunCandidate(
                    r["tenant_id"],
                    r["run_id"],
                    RunStatus(r["status"]),
                    r["state_version"],
                    r["fencing_token"],
                )
                for r in rows
            )

    async def recover_stalled_queued_jobs(self, stalled_seconds: float) -> int:
        if self.job_queue and hasattr(self.job_queue, "retry_stalled"):
            return await self.job_queue.retry_stalled(stalled_seconds)
        return 0

    async def list_events_after(
        self,
        tenant_id: str,
        run_id: str,
        after_seq: int,
        *,
        visibility: str = "client",
        limit: int = 100,
    ):
        async with self._conn() as conn:
            rows = await (
                await conn.execute(
                    "SELECT * FROM runtime.run_events WHERE tenant_id=%s AND run_id=%s AND seq>%s AND visibility=%s ORDER BY seq LIMIT %s",
                    (tenant_id, run_id, after_seq, visibility, limit),
                )
            ).fetchall()
            return tuple(
                RunEvent(
                    r["tenant_id"],
                    r["run_id"],
                    r["seq"],
                    r["state_version"],
                    r["event_type"],
                    r["payload_jsonb"],
                    r["created_at"],
                    r["visibility"],
                    r["causality_id"],
                )
                for r in rows
            )

    async def list_unpublished_events(self, limit: int = 100):
        async with self._conn() as conn:
            rows = await (
                await conn.execute(
                    "SELECT * FROM runtime.run_events WHERE published_at IS NULL AND dead_lettered_at IS NULL ORDER BY created_at LIMIT %s",
                    (limit,),
                )
            ).fetchall()
            return tuple(
                RunEvent(
                    r["tenant_id"],
                    r["run_id"],
                    r["seq"],
                    r["state_version"],
                    r["event_type"],
                    r["payload_jsonb"],
                    r["created_at"],
                    r["visibility"],
                    r["causality_id"],
                )
                for r in rows
            )

    async def mark_events_published(self, notifications: Sequence[EventNotification]) -> int:
        async with self._conn() as conn:
            count = 0
            for n in notifications:
                cur = await conn.execute(
                    "UPDATE runtime.run_events SET published_at=clock_timestamp() WHERE tenant_id=%s AND run_id=%s AND seq=%s",
                    (n.tenant_id, n.run_id, n.seq),
                )
                count += cur.rowcount
            return count

    async def record_publish_failure(
        self, notification: EventNotification, *, max_attempts: int = 5
    ) -> bool:
        async with self._conn() as conn:
            await conn.execute(
                "UPDATE runtime.run_events SET attempt=attempt+1, dead_lettered_at=CASE WHEN attempt+1 >= %s THEN clock_timestamp() ELSE dead_lettered_at END WHERE tenant_id=%s AND run_id=%s AND seq=%s",
                (max_attempts, notification.tenant_id, notification.run_id, notification.seq),
            )
            row = await (
                await conn.execute(
                    "SELECT dead_lettered_at IS NOT NULL AS dead FROM runtime.run_events WHERE tenant_id=%s AND run_id=%s AND seq=%s",
                    (notification.tenant_id, notification.run_id, notification.seq),
                )
            ).fetchone()
            return bool(row and row["dead"])

    async def notify_events(self, events: Sequence[RunEvent]) -> None:
        async with self._conn() as conn:
            for e in events:
                await conn.execute(
                    "SELECT pg_notify('nexa_run_events', %s)",
                    (json.dumps({"tenant_id": e.tenant_id, "run_id": e.run_id, "seq": e.seq}),),
                )

    async def listen_run_events(self, tenant_id: str, run_id: str):
        async with await AsyncConnection.connect(self.database_url, autocommit=True) as conn:
            await conn.execute("LISTEN nexa_run_events")
            async for notify in conn.notifies():
                try:
                    payload = json.loads(notify.payload)
                except (TypeError, ValueError):
                    continue
                if payload.get("tenant_id") == tenant_id and payload.get("run_id") == run_id:
                    yield EventNotification(tenant_id, run_id, int(payload["seq"]))


async def _empty_notifications():
    if False:
        yield None
