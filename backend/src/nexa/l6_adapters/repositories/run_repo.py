# ruff: noqa: E501
from __future__ import annotations

import asyncio
import json
from collections.abc import AsyncGenerator, AsyncIterator, Awaitable, Callable, Mapping, Sequence
from contextlib import asynccontextmanager
from dataclasses import replace
from typing import Any
from uuid import uuid4

from psycopg import AsyncConnection
from psycopg import Error as PostgresError
from psycopg.rows import DictRow, dict_row
from psycopg.types.json import Jsonb
from psycopg_pool import AsyncConnectionPool, PoolClosed, PoolTimeout

from nexa.contracts.errors import (
    ControlStoreUnavailableError,
    DomainError,
    ExactCheckpointRequiredError,
    IdempotencyConflictError,
    ResourceNotFoundError,
    StaleLease,
    VersionConflict,
)
from nexa.contracts.run import (
    TERMINAL_RUN_STATUSES,
    ApprovalDecisionCommand,
    CandidateEvent,
    ChatSessionRecord,
    CreateRunResult,
    EnqueueResult,
    EnqueueSpec,
    EventNotification,
    ResumeSignal,
    RunEvent,
    RunRecord,
    RunSnapshot,
    RunStatus,
    StaleRunCandidate,
    TransitionCommand,
    TransitionResult,
    canonical_digest,
    validate_json_input,
    validate_persistable_string,
)
from nexa.contracts.tool import ApprovalRecord, ApprovalView
from nexa.l6_adapters.checkpointer import CheckpointBatch, DeferredPostgresSaver
from nexa.l6_adapters.db.transition_transaction import transition_transaction
from nexa.l6_adapters.queue.procrastinate_queue import ProcrastinateJobQueue

from .chat_compat import PostgresChatCompatibility


class PostgresRunRepository:
    def __init__(
        self,
        database_url: str,
        *,
        saver: DeferredPostgresSaver | None = None,
        job_queue: ProcrastinateJobQueue | None = None,
        pool: AsyncConnectionPool | None = None,
        chat_schema: str | None = None,
        chat_tenant_id: str = "default",
        before_commit_hook: Callable[[AsyncConnection[DictRow], str], Awaitable[None]]
        | None = None,
    ):
        self.database_url = database_url
        self.pool = pool
        self.saver = saver
        self.job_queue = job_queue
        self.before_commit_hook = before_commit_hook
        self.chat_compat = (
            PostgresChatCompatibility(self._conn, chat_schema, chat_tenant_id)
            if chat_schema
            else None
        )

    @asynccontextmanager
    async def _conn(self) -> AsyncIterator[AsyncConnection[DictRow]]:
        try:
            if self.pool is not None:
                async with self.pool.connection() as conn:
                    yield conn
            else:
                async with await AsyncConnection.connect(
                    self.database_url, row_factory=dict_row, options="-c search_path=runtime,public"
                ) as conn:
                    yield conn
        except (PostgresError, PoolTimeout, PoolClosed, OSError) as exc:
            raise ControlStoreUnavailableError("run store unavailable") from exc

    @staticmethod
    async def _snapshot_from_row(
        conn: AsyncConnection[DictRow], row: Mapping[str, Any]
    ) -> RunSnapshot:
        manifest = dict(row["manifest_jsonb"])
        refs = await (
            await conn.execute(
                """SELECT ref_kind, ref_key, ref_version FROM runtime.snapshot_refs
               WHERE tenant_id=%s AND snapshot_id=%s ORDER BY ref_kind, ref_key, ref_version""",
                (row["tenant_id"], row["snapshot_id"]),
            )
        ).fetchall()
        input_payload = manifest.pop("input_payload", {})
        request_digest = manifest.pop("request_digest", "")
        if canonical_digest(manifest) != row["manifest_digest"]:
            raise ControlStoreUnavailableError("invalid run manifest digest")
        snapshot = RunSnapshot(
            snapshot_id=row["snapshot_id"],
            tenant_id=row["tenant_id"],
            run_id=row["run_id"],
            manifest_digest=row["manifest_digest"],
            created_at=row["created_at"],
            input_payload=input_payload,
            request_digest=request_digest,
            snapshot_refs=tuple(
                (ref["ref_kind"], ref["ref_key"], ref["ref_version"]) for ref in refs
            ),
            **manifest,
        )
        if set(snapshot.snapshot_refs) != set(
            snapshot.manifest().references(snapshot.scene_id, snapshot.scene_version)
        ):
            raise ControlStoreUnavailableError("invalid run snapshot references")
        return snapshot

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
                    "mode",
                    "cancel_requested",
                    "created_at",
                    "updated_at",
                )
            },
            status=RunStatus(row["status"]),
        )

    async def get_session(self, tenant_id: str, session_id: str) -> ChatSessionRecord | None:
        async with self._conn() as conn:
            row = await (
                await conn.execute(
                    "SELECT * FROM runtime.chat_sessions WHERE tenant_id=%s AND session_id=%s",
                    (tenant_id, session_id),
                )
            ).fetchone()
            return ChatSessionRecord(**row) if row else None

    async def _replay_run(
        self,
        conn: AsyncConnection[DictRow],
        tenant_id: str,
        principal_id: str,
        key: str | None,
        request_digest: str,
    ) -> CreateRunResult | None:
        old = await (
            await conn.execute(
                "SELECT * FROM runtime.runs WHERE tenant_id=%s AND idempotency_key=%s",
                (tenant_id, key),
            )
        ).fetchone()
        if old is None:
            return None
        if old["principal_id"] != principal_id:
            raise IdempotencyConflictError("idempotency key conflicts")
        row = await (
            await conn.execute(
                "SELECT * FROM runtime.run_snapshots WHERE tenant_id=%s AND snapshot_id=%s",
                (tenant_id, old["snapshot_id"]),
            )
        ).fetchone()
        if row is None:
            raise ControlStoreUnavailableError("run snapshot missing")
        if row["manifest_jsonb"].get("request_digest") != request_digest:
            raise IdempotencyConflictError("idempotency key conflicts")
        return CreateRunResult(
            self._run_from_row(old), await self._snapshot_from_row(conn, row), False
        )

    async def replay_run(
        self, tenant_id: str, principal_id: str, key: str, request_digest: str
    ) -> CreateRunResult | None:
        validate_persistable_string(key)
        async with self._conn() as conn:
            return await self._replay_run(conn, tenant_id, principal_id, key, request_digest)

    async def _defer(self, conn: AsyncConnection[DictRow], spec: EnqueueSpec) -> EnqueueResult:
        if self.job_queue is None:
            raise ControlStoreUnavailableError("run queue unavailable")
        return await self.job_queue.defer_in_tx(
            conn,
            task_name=spec.task_name,
            payload=dict(spec.payload),
            queueing_lock=spec.queueing_lock,
        )

    async def create_run_with_snapshot(
        self,
        *,
        snapshot: RunSnapshot,
        session: ChatSessionRecord,
        create_session: bool,
        idempotency_key: str | None,
        next_job: EnqueueSpec,
        chat_compat: bool = False,
        legacy_chat_history: Callable[[], Awaitable[list[dict[str, Any]] | None]] | None = None,
    ) -> CreateRunResult:
        tenant_id, run_id, principal_id = snapshot.tenant_id, snapshot.run_id, session.principal_id
        manifest = snapshot.manifest().document(snapshot.scene_id, snapshot.scene_version)
        validate_json_input(snapshot.input_payload)
        if idempotency_key is not None:
            validate_persistable_string(idempotency_key)
        if (
            tenant_id != session.tenant_id
            or not snapshot.request_digest
            or canonical_digest(manifest) != snapshot.manifest_digest
            or set(snapshot.snapshot_refs)
            != set(snapshot.manifest().references(snapshot.scene_id, snapshot.scene_version))
        ):
            raise ValueError("invalid run snapshot")
        async with self._conn() as conn, conn.transaction():
            chat = self.chat_compat
            if chat and chat.tenant_id == tenant_id and not create_session:
                await chat.lock_session(conn, session.session_id)
            # Timestamp creation after lock acquisition so chat history follows the enqueue order.
            row = await (
                await conn.execute(
                    """INSERT INTO runtime.runs (tenant_id,run_id,principal_id,status,snapshot_id,idempotency_key,last_seq,created_at,updated_at)
                   VALUES (%s,%s,%s,'queued',%s,%s,1,statement_timestamp(),statement_timestamp())
                   ON CONFLICT (tenant_id,idempotency_key) DO NOTHING RETURNING *""",
                    (tenant_id, run_id, principal_id, snapshot.snapshot_id, idempotency_key),
                )
            ).fetchone()
            if row is None:
                replay = await self._replay_run(
                    conn, tenant_id, principal_id, idempotency_key, snapshot.request_digest
                )
                if replay is None:
                    raise ControlStoreUnavailableError("conflicting run missing")
                return replay
            if not create_session and chat and tenant_id == chat.tenant_id:
                has_legacy = await chat.prepare_create(
                    conn, session, compat=chat_compat, scene_id=snapshot.scene_id
                )
                if chat_compat:
                    legacy = (
                        await legacy_chat_history() if has_legacy and legacy_chat_history else None
                    )
                    history = await chat.history(conn, session, legacy)
                    if history:
                        snapshot = replace(
                            snapshot, input_payload={**snapshot.input_payload, "history": history}
                        )
                        validate_json_input(snapshot.input_payload)
            elif chat_compat and not create_session:
                raise ResourceNotFoundError("会话不存在。")
            if create_session:
                await conn.execute(
                    "INSERT INTO runtime.chat_sessions (tenant_id,session_id,principal_id) VALUES (%s,%s,%s)",
                    (tenant_id, session.session_id, principal_id),
                )
            updated = await conn.execute(
                """UPDATE runtime.chat_sessions SET active_run_id=%s, updated_at=clock_timestamp()
                   WHERE tenant_id=%s AND session_id=%s AND principal_id=%s""",
                (run_id, tenant_id, session.session_id, principal_id),
            )
            if updated.rowcount != 1:
                raise ResourceNotFoundError("session not found")
            await conn.execute(
                "UPDATE runtime.runs SET session_id=%s WHERE tenant_id=%s AND run_id=%s",
                (session.session_id, tenant_id, run_id),
            )
            row["session_id"] = session.session_id
            await conn.execute(
                """INSERT INTO runtime.run_snapshots
                   (tenant_id,snapshot_id,run_id,manifest_jsonb,manifest_digest) VALUES (%s,%s,%s,%s,%s)""",
                (
                    tenant_id,
                    snapshot.snapshot_id,
                    run_id,
                    Jsonb(
                        {
                            **manifest,
                            "input_payload": dict(snapshot.input_payload),
                            "request_digest": snapshot.request_digest,
                        }
                    ),
                    snapshot.manifest_digest,
                ),
            )
            async with conn.cursor() as cur:
                await cur.executemany(
                    """INSERT INTO runtime.snapshot_refs
                       (tenant_id,snapshot_id,ref_kind,ref_key,ref_version) VALUES (%s,%s,%s,%s,%s)""",
                    [(tenant_id, snapshot.snapshot_id, *ref) for ref in snapshot.snapshot_refs],
                )
            events = await self._insert_events(
                conn, tenant_id, run_id, 1, 0, (CandidateEvent("run.queued", {"run_id": run_id}),)
            )
            job = await self._defer(conn, next_job)
            return CreateRunResult(self._run_from_row(row), snapshot, True, events, job.job_id)

    async def count_active_snapshot_refs(
        self,
        tenant_id: str,
        ref_kind: str,
        ref_key: str,
        ref_version: str,
        *,
        alias_ref_keys: Sequence[str] = (),
    ) -> int:
        keys = list(dict.fromkeys((ref_key, *(key for key in alias_ref_keys if key))))
        terminal = [status.value for status in TERMINAL_RUN_STATUSES]
        async with self._conn() as conn:
            row = await (
                await conn.execute(
                    """
                    SELECT count(DISTINCT r.run_id) AS active_count
                    FROM runtime.snapshot_refs sr
                    JOIN runtime.run_snapshots rs
                      ON rs.tenant_id = sr.tenant_id AND rs.snapshot_id = sr.snapshot_id
                    JOIN runtime.runs r
                      ON r.tenant_id = rs.tenant_id
                     AND r.run_id = rs.run_id
                     AND r.snapshot_id = rs.snapshot_id
                    WHERE sr.tenant_id = %s
                      AND sr.ref_kind = %s
                      AND sr.ref_key = ANY(%s)
                      AND sr.ref_version = %s
                      AND r.status <> ALL(%s)
                    """,
                    (tenant_id, ref_kind, keys, ref_version, terminal),
                )
            ).fetchone()
        return int(row["active_count"] if row is not None else 0)

    @staticmethod
    def _approval_view_from_row(row: Mapping[str, Any]) -> ApprovalView:
        return ApprovalView(
            approval=ApprovalRecord(
                tenant_id=row["tenant_id"],
                approval_id=row["approval_id"],
                run_id=row["run_id"],
                principal_id=row["principal_id"],
                tool_name=row["tool_name"],
                tool_version=row["tool_version"],
                target_resource=row["target_resource"],
                canonical_args_hash=row["canonical_args_hash"],
                operation_id=row["operation_id"],
                status=row["status"],
                expires_at=row["expires_at"],
                decided_by=row["decided_by"],
                decided_at=row["decided_at"],
            ),
            interrupt_id=row["interrupt_id"],
            reason=row["reason"],
            run_status=RunStatus(row["run_status"]),
            run_state_version=row["run_state_version"],
            created_at=row["created_at"],
            updated_at=row["updated_at"],
        )

    _APPROVAL_EVENT_LATERAL = """
          LEFT JOIN LATERAL (
            SELECT payload_jsonb->>'interrupt_id' AS interrupt_id,
                   payload_jsonb->>'reason' AS reason
              FROM runtime.run_events e
             WHERE e.tenant_id = a.tenant_id
               AND e.run_id = a.run_id
               AND e.event_type = 'approval.requested'
               AND e.payload_jsonb->>'approval_id' = a.approval_id
             ORDER BY e.seq DESC
             LIMIT 1
          ) ev ON TRUE
    """

    _APPROVAL_SELECT = f"""
        SELECT a.*, r.status AS run_status, r.state_version AS run_state_version,
               ev.interrupt_id, ev.reason
          FROM runtime.approvals a
          JOIN runtime.runs r
            ON r.tenant_id = a.tenant_id AND r.run_id = a.run_id
        {_APPROVAL_EVENT_LATERAL}
    """

    @staticmethod
    def _approval_filters(
        tenant_id: str,
        *,
        run_id: str | None,
        principal_id: str | None,
        status: str | None,
        approval_id: str | None = None,
    ) -> tuple[str, list[Any]]:
        clauses = ["a.tenant_id = %s"]
        params: list[Any] = [tenant_id]
        if approval_id is not None:
            clauses.append("a.approval_id = %s")
            params.append(approval_id)
        if run_id is not None:
            clauses.append("a.run_id = %s")
            params.append(run_id)
        if principal_id is not None:
            clauses.append("a.principal_id = %s")
            params.append(principal_id)
        if status is not None:
            clauses.append("a.status = %s")
            params.append(status)
        return " AND ".join(clauses), params

    @classmethod
    def _approval_page_sql(cls, where: str) -> str:
        return f"""
        WITH page AS (
          SELECT a.tenant_id, a.approval_id
            FROM runtime.approvals a
           WHERE {where}
           ORDER BY a.created_at DESC, a.approval_id DESC
           LIMIT %s OFFSET %s
        )
        SELECT a.*, r.status AS run_status, r.state_version AS run_state_version,
               ev.interrupt_id, ev.reason
          FROM page
          JOIN runtime.approvals a
            ON a.tenant_id = page.tenant_id AND a.approval_id = page.approval_id
          JOIN runtime.runs r
            ON r.tenant_id = a.tenant_id AND r.run_id = a.run_id
        {cls._APPROVAL_EVENT_LATERAL}
         ORDER BY a.created_at DESC, a.approval_id DESC
        """

    async def get_approval(self, tenant_id: str, approval_id: str) -> ApprovalView | None:
        where, params = self._approval_filters(
            tenant_id, run_id=None, principal_id=None, status=None, approval_id=approval_id
        )
        async with self._conn() as conn:
            row = await (
                await conn.execute(f"{self._APPROVAL_SELECT} WHERE {where}", params)
            ).fetchone()
            return self._approval_view_from_row(row) if row else None

    async def list_approvals(
        self,
        tenant_id: str,
        *,
        run_id: str | None = None,
        principal_id: str | None = None,
        status: str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> tuple[tuple[ApprovalView, ...], int]:
        where, params = self._approval_filters(
            tenant_id, run_id=run_id, principal_id=principal_id, status=status
        )
        async with self._conn() as conn:
            async with conn.transaction():
                await conn.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
                total_row = await (
                    await conn.execute(
                        f"SELECT count(*) AS total FROM runtime.approvals a WHERE {where}",
                        params,
                    )
                ).fetchone()
                rows = await (
                    await conn.execute(
                        self._approval_page_sql(where),
                        [*params, limit, offset],
                    )
                ).fetchall()
                return (
                    tuple(self._approval_view_from_row(row) for row in rows),
                    int(total_row["total"] if total_row is not None else 0),
                )

    @classmethod
    def _approval_keys_sql(cls, where: str) -> str:
        return f"""
        SELECT a.approval_id, a.run_id, a.principal_id
          FROM runtime.approvals a
         WHERE {where}
         ORDER BY a.created_at DESC, a.approval_id DESC
        """

    @classmethod
    def _approval_hydrate_sql(cls) -> str:
        return f"""
        SELECT a.*, r.status AS run_status, r.state_version AS run_state_version,
               ev.interrupt_id, ev.reason
          FROM runtime.approvals a
          JOIN runtime.runs r
            ON r.tenant_id = a.tenant_id AND r.run_id = a.run_id
        {cls._APPROVAL_EVENT_LATERAL}
         WHERE a.tenant_id = %s AND a.approval_id = ANY(%s)
         ORDER BY a.created_at DESC, a.approval_id DESC
        """

    async def list_visible_approvals(
        self,
        tenant_id: str,
        *,
        run_id: str | None = None,
        principal_id: str | None = None,
        status: str | None = None,
        limit: int = 50,
        offset: int = 0,
        is_visible: Callable[[str, str, str], bool] | None = None,
    ) -> tuple[tuple[ApprovalView, ...], int]:
        where, params = self._approval_filters(
            tenant_id, run_id=run_id, principal_id=principal_id, status=status
        )
        async with self._conn() as conn:
            async with conn.transaction():
                await conn.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
                key_rows = await (
                    await conn.execute(self._approval_keys_sql(where), params)
                ).fetchall()
                visible_ids: list[str] = []
                for row in key_rows:
                    approval_id = row["approval_id"]
                    if is_visible is None or is_visible(
                        approval_id, row["run_id"], row["principal_id"]
                    ):
                        visible_ids.append(approval_id)
                total = len(visible_ids)
                page_ids = visible_ids[offset : offset + limit]
                if not page_ids:
                    return (), total
                rows = await (
                    await conn.execute(self._approval_hydrate_sql(), (tenant_id, page_ids))
                ).fetchall()
                return tuple(self._approval_view_from_row(row) for row in rows), total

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
                    """SELECT s.* FROM runtime.runs r JOIN runtime.run_snapshots s
                       USING (tenant_id, run_id, snapshot_id)
                       WHERE r.tenant_id=%s AND r.run_id=%s""",
                    (tenant_id, run_id),
                )
            ).fetchone()
            return await self._snapshot_from_row(conn, row) if row else None

    async def acquire_lease(
        self,
        tenant_id: str,
        run_id: str,
        owner_id: str,
        ttl_seconds: float,
        expected_state_version: int | None = None,
    ) -> RunRecord:
        async with self._conn() as conn:
            async with conn.transaction():
                row = await (
                    await conn.execute(
                        """UPDATE runtime.runs
                       SET status='running', lease_owner=%s, fencing_token=fencing_token+1,
                           lease_until=clock_timestamp()+make_interval(secs => %s), updated_at=clock_timestamp()
                       WHERE tenant_id=%s AND run_id=%s
                         AND ((status IN ('queued', 'reconciling')
                               AND (lease_until IS NULL OR lease_until <= clock_timestamp())
                               AND (%s::int IS NULL OR state_version=%s))
                              OR (status='running' AND lease_until <= clock_timestamp()))
                       RETURNING *""",
                        (
                            owner_id,
                            ttl_seconds,
                            tenant_id,
                            run_id,
                            expected_state_version,
                            expected_state_version,
                        ),
                    )
                ).fetchone()
                if not row:
                    raise StaleLease("run unavailable for lease acquisition")
                return self._run_from_row(row)

    async def renew_lease(
        self, tenant_id: str, run_id: str, owner_id: str, fencing_token: int, ttl_seconds: float
    ) -> bool:
        async with self._conn() as conn:
            cur = await conn.execute(
                """WITH locked AS MATERIALIZED (
                       SELECT tenant_id,run_id,lease_until FROM runtime.runs
                       WHERE tenant_id=%s AND run_id=%s AND status='running'
                         AND lease_owner=%s AND fencing_token=%s FOR UPDATE
                   )
                   UPDATE runtime.runs AS r
                   SET lease_until=clock_timestamp()+make_interval(secs => %s),
                       updated_at=clock_timestamp()
                   FROM locked l WHERE r.tenant_id=l.tenant_id AND r.run_id=l.run_id
                     AND l.lease_until > clock_timestamp()""",
                (tenant_id, run_id, owner_id, fencing_token, ttl_seconds),
            )
            return cur.rowcount == 1

    @staticmethod
    async def _insert_events(
        conn: AsyncConnection[DictRow],
        tenant_id: str,
        run_id: str,
        first_seq: int,
        state_version: int,
        candidates: Sequence[CandidateEvent | Mapping[str, Any]],
    ) -> tuple[RunEvent, ...]:
        args = []
        for seq, candidate in enumerate(candidates, first_seq):
            if isinstance(candidate, Mapping):
                data = dict(candidate)
                event_type = data.pop("event_type", data.pop("type", "run.update"))
                visibility = data.pop("visibility", "client")
                causality_id = data.pop("causality_id", None)
                candidate = CandidateEvent(
                    event_type, data.pop("payload", data), visibility, causality_id
                )
            args.append(
                (
                    tenant_id,
                    run_id,
                    seq,
                    state_version,
                    candidate.event_type,
                    Jsonb(dict(candidate.payload)),
                    candidate.visibility,
                    candidate.causality_id,
                )
            )
        if not args:
            return ()
        async with conn.cursor() as cur:
            await cur.executemany(
                """INSERT INTO runtime.run_events
                   (tenant_id,run_id,seq,state_version,event_type,payload_jsonb,visibility,causality_id)
                   VALUES (%s,%s,%s,%s,%s,%s,%s,%s) RETURNING *""",
                args,
                returning=True,
            )
            events = []
            while True:
                events.append(PostgresRunRepository._event_from_row(await cur.fetchone()))
                if not cur.nextset():
                    return tuple(events)

    @staticmethod
    def _event_from_row(row: Mapping[str, Any]) -> RunEvent:
        return RunEvent(
            row["tenant_id"],
            row["run_id"],
            row["seq"],
            row["state_version"],
            row["event_type"],
            row["payload_jsonb"],
            row["created_at"],
            row["visibility"],
            row["causality_id"],
        )

    async def commit_transition(self, cmd: TransitionCommand) -> TransitionResult:
        thread_id = f"{cmd.tenant_id}:{cmd.run_id}"
        batch = cmd.checkpoint_batch
        waiting = cmd.next_status == RunStatus.WAITING_APPROVAL
        draft = cmd.approval_draft
        checkpoint_error = ExactCheckpointRequiredError if waiting else ValueError
        new_checkpoint_id = None
        batch_checkpoint_id = None
        async with self._conn() as conn, conn.transaction():
            if waiting != (draft is not None):
                raise ExactCheckpointRequiredError("waiting approval and approval draft must agree")
            if batch is not None:
                if not isinstance(batch, CheckpointBatch):
                    raise checkpoint_error("invalid checkpoint batch")
                batch.validate_scope(thread_id, "")
                if batch.is_empty:
                    if cmd.checkpoint_id is not None:
                        raise checkpoint_error(
                            "an empty checkpoint batch cannot set a checkpoint ID"
                        )
                    batch = None
            if batch is not None:
                new_checkpoint_id = batch.latest_checkpoint_id
                batch_checkpoint_id = new_checkpoint_id or batch.writes_checkpoint_id
                if not batch_checkpoint_id or (
                    cmd.checkpoint_id is not None and cmd.checkpoint_id != batch_checkpoint_id
                ):
                    raise checkpoint_error("checkpoint batch requires a matching checkpoint ID")
                if self.saver is None:
                    raise ControlStoreUnavailableError("checkpoint saver unavailable")
            elif cmd.checkpoint_id is not None and not waiting:
                raise ValueError("writing a checkpoint pointer requires a checkpoint batch")
            row = await (
                await conn.execute(
                    """WITH locked AS MATERIALIZED (
                       SELECT * FROM runtime.runs WHERE tenant_id=%s AND run_id=%s FOR UPDATE
                   )
                   SELECT *, (lease_until > clock_timestamp()) AS lease_valid FROM locked""",
                    (cmd.tenant_id, cmd.run_id),
                )
            ).fetchone()
            if (
                not row
                or row["status"] != "running"
                or not row["lease_valid"]
                or row["state_version"] != cmd.expected_state_version
                or row["lease_owner"] != cmd.lease_owner
                or row["fencing_token"] != cmd.fencing_token
            ):
                raise StaleLease("stale lease")

            status = cmd.next_status
            candidates = cmd.candidate_events
            result_payload = cmd.result_payload
            if cmd.finalize_success is not None:
                if status != RunStatus.SUCCEEDED:
                    raise ValueError("success finalizer requires a successful candidate transition")
                token = transition_transaction.set((self.database_url, conn))
                try:
                    # A rejected candidate must also roll back effects staged by its finalizer.
                    async with conn.transaction():
                        async with asyncio.timeout(3):
                            completion = await cmd.finalize_success()
                except (ControlStoreUnavailableError, StaleLease):
                    raise
                except TimeoutError as exc:
                    raise ControlStoreUnavailableError("terminal completion timed out") from exc
                except DomainError as exc:
                    status = RunStatus.FAILED
                    candidates = (CandidateEvent("run.failed", {"error_code": exc.code}),)
                    result_payload = None
                else:
                    candidates = (completion.event,)
                    result_payload = completion.result_payload
                finally:
                    transition_transaction.reset(token)

            version = cmd.expected_state_version + 1
            checkpoint_id = row["checkpoint_id"]
            if new_checkpoint_id is None and (batch is not None or waiting):
                reference = None
                if checkpoint_id and (batch_checkpoint_id or cmd.checkpoint_id) in (
                    None,
                    checkpoint_id,
                ):
                    reference = await (
                        await conn.execute(
                            """SELECT 1 FROM runtime.run_checkpoint_refs ref
                               JOIN runtime.checkpoints cp ON cp.thread_id=ref.thread_id
                                 AND cp.checkpoint_ns='' AND cp.checkpoint_id=ref.checkpoint_id
                               WHERE ref.tenant_id=%s AND ref.run_id=%s AND ref.checkpoint_id=%s
                                 AND ref.thread_id=%s FOR KEY SHARE OF ref, cp""",
                            (cmd.tenant_id, cmd.run_id, checkpoint_id, thread_id),
                        )
                    ).fetchone()
                if reference is None:
                    raise checkpoint_error("transition requires the current persisted checkpoint")
            if batch is not None:
                checkpoint_id = await self.saver.flush(conn, batch)
                if checkpoint_id != batch_checkpoint_id:
                    raise checkpoint_error("checkpoint flush returned an unexpected ID")
            if new_checkpoint_id is not None:
                await conn.execute(
                    """INSERT INTO runtime.run_checkpoint_refs
                       (tenant_id,run_id,checkpoint_id,state_version,thread_id) VALUES (%s,%s,%s,%s,%s)""",
                    (cmd.tenant_id, cmd.run_id, checkpoint_id, version, thread_id),
                )

            approval_id = None
            if draft is not None:
                if self.saver is None:
                    raise ControlStoreUnavailableError("checkpoint saver unavailable")
                interrupt_id = draft.interrupt_id
                if (
                    not checkpoint_id
                    or not interrupt_id
                    or not await self.saver.has_pending_interrupt(
                        conn,
                        thread_id=thread_id,
                        checkpoint_ns="",
                        checkpoint_id=checkpoint_id,
                        interrupt_id=interrupt_id,
                    )
                ):
                    raise ExactCheckpointRequiredError(
                        "approval interrupt does not match checkpoint"
                    )
                approval_id = f"approval_{uuid4().hex}"
                if cmd.invalidated_approval_id is not None:
                    if not waiting or cmd.invalidated_approval_status not in (
                        "invalidated",
                        "expired",
                    ):
                        raise ValueError(
                            "invalidated approval requires a waiting approval transition"
                        )
                    invalidated = await conn.execute(
                        """UPDATE runtime.approvals
                           SET status=%s, updated_at=clock_timestamp()
                           WHERE tenant_id=%s AND approval_id=%s AND run_id=%s
                             AND status IN ('pending', 'approved')""",
                        (
                            cmd.invalidated_approval_status,
                            cmd.tenant_id,
                            cmd.invalidated_approval_id,
                            cmd.run_id,
                        ),
                    )
                    if invalidated.rowcount != 1:
                        raise VersionConflict("approval cannot be invalidated")
                    event_type = (
                        "approval.expired"
                        if cmd.invalidated_approval_status == "expired"
                        else "approval.invalidated"
                    )
                    candidates = (
                        *candidates,
                        CandidateEvent(
                            event_type,
                            {
                                "approval_id": cmd.invalidated_approval_id,
                                "status": cmd.invalidated_approval_status,
                                "superseded_by": approval_id,
                            },
                        ),
                    )
                elif cmd.invalidated_approval_status != "invalidated":
                    raise ValueError("invalidated approval status requires an approval id")
                candidates = (
                    *candidates,
                    CandidateEvent(
                        "approval.requested",
                        {
                            "approval_id": approval_id,
                            "interrupt_id": interrupt_id,
                            "tool_name": draft.tool_name,
                            "target_resource": draft.target_resource,
                            "reason": draft.reason,
                        },
                    ),
                )
            elif cmd.invalidated_approval_id is not None:
                raise ValueError("invalidated approval requires a waiting approval transition")
            last_seq = row["last_seq"] + len(candidates)
            cur = await conn.execute(
                """UPDATE runtime.runs
                   SET status=%s,state_version=%s,checkpoint_id=%s,last_seq=%s,
                       result_payload=COALESCE(%s,result_payload),lease_owner=NULL,lease_until=NULL,
                       updated_at=clock_timestamp()
                   WHERE tenant_id=%s AND run_id=%s AND status='running' AND state_version=%s
                     AND lease_owner=%s AND fencing_token=%s AND lease_until > clock_timestamp()""",
                (
                    status.value,
                    version,
                    checkpoint_id,
                    last_seq,
                    Jsonb(dict(result_payload)) if result_payload is not None else None,
                    cmd.tenant_id,
                    cmd.run_id,
                    cmd.expected_state_version,
                    cmd.lease_owner,
                    cmd.fencing_token,
                ),
            )
            if cur.rowcount != 1:
                raise StaleLease("stale lease")
            if draft is not None:
                await conn.execute(
                    """INSERT INTO runtime.approvals
                       (tenant_id,approval_id,run_id,principal_id,tool_name,tool_version,target_resource,
                        canonical_args_hash,operation_id,status,expires_at)
                       VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,'pending',
                               COALESCE(%s,clock_timestamp()+make_interval(hours => 1)))""",
                    (
                        cmd.tenant_id,
                        approval_id,
                        cmd.run_id,
                        row["principal_id"],
                        draft.tool_name,
                        draft.tool_version,
                        draft.target_resource,
                        draft.canonical_args_hash,
                        draft.operation_id,
                        draft.expires_at,
                    ),
                )
            if cmd.consumed_signal_ids:
                changed = await conn.execute(
                    """UPDATE runtime.run_signals SET consumed_at=clock_timestamp()
                       WHERE tenant_id=%s AND run_id=%s AND signal_id=ANY(%s) AND consumed_at IS NULL""",
                    (cmd.tenant_id, cmd.run_id, list(cmd.consumed_signal_ids)),
                )
                if changed.rowcount != len(cmd.consumed_signal_ids):
                    raise VersionConflict("resume signal already consumed")
            events = await self._insert_events(
                conn, cmd.tenant_id, cmd.run_id, row["last_seq"] + 1, version, candidates
            )
            job = await self._defer(conn, cmd.next_job) if cmd.next_job else None
            if self.before_commit_hook:
                await self.before_commit_hook(conn, cmd.run_id)
            return TransitionResult(
                version,
                status,
                checkpoint_id,
                last_seq,
                events,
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
                    type(cmd.expected_state_version) is not int
                    or cmd.expected_state_version < 0
                    or cmd.expected_state_version >= 2**63 - 1
                    or not row
                    or row["status"] != RunStatus.WAITING_APPROVAL.value
                    or row["state_version"] != cmd.expected_state_version
                ):
                    raise VersionConflict("state version mismatch")
                approval = await (
                    await conn.execute(
                        "SELECT *, (expires_at > clock_timestamp()) AS valid FROM runtime.approvals WHERE tenant_id=%s AND approval_id=%s AND run_id=%s FOR UPDATE",
                        (cmd.tenant_id, cmd.approval_id, cmd.run_id),
                    )
                ).fetchone()
                if not approval or approval["status"] != "pending" or not approval["valid"]:
                    raise VersionConflict("approval is no longer pending")
                interrupt = await (
                    await conn.execute(
                        """SELECT payload_jsonb->>'interrupt_id' AS interrupt_id FROM runtime.run_events
                       WHERE tenant_id=%s AND run_id=%s AND state_version=%s
                         AND event_type='approval.requested' AND payload_jsonb->>'approval_id'=%s""",
                        (cmd.tenant_id, cmd.run_id, cmd.expected_state_version, cmd.approval_id),
                    )
                ).fetchone()
                if (
                    interrupt is None
                    or not cmd.interrupt_id
                    or interrupt["interrupt_id"] != cmd.interrupt_id
                ):
                    raise VersionConflict("approval interrupt mismatch")
                cur = await conn.execute(
                    "UPDATE runtime.approvals SET status=%s,decided_by=%s,decided_at=clock_timestamp(),updated_at=clock_timestamp() WHERE tenant_id=%s AND approval_id=%s AND run_id=%s AND status='pending' AND expires_at > clock_timestamp()",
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
                        Jsonb(
                            {
                                **cmd.payload,
                                "approval_id": cmd.approval_id,
                                "decision": cmd.decision,
                            }
                        ),
                    ),
                )
                next_version = cmd.expected_state_version + 1
                seq = row["last_seq"] + 1
                await conn.execute(
                    "UPDATE runtime.runs SET status='queued',state_version=%s,last_seq=%s,updated_at=clock_timestamp() WHERE tenant_id=%s AND run_id=%s",
                    (next_version, seq, cmd.tenant_id, cmd.run_id),
                )
                events = await self._insert_events(
                    conn,
                    cmd.tenant_id,
                    cmd.run_id,
                    seq,
                    next_version,
                    (
                        CandidateEvent(
                            "approval.decided",
                            {"approval_id": cmd.approval_id, "decision": cmd.decision},
                        ),
                    ),
                )
                if cmd.next_job is None:
                    raise ControlStoreUnavailableError("approval resume job missing")
                job = await self._defer(conn, cmd.next_job)
                await self._insert_ok_audit(conn, cmd)
                return TransitionResult(
                    next_version,
                    RunStatus.QUEUED,
                    row["checkpoint_id"],
                    last_seq=seq,
                    events=events,
                    enqueued_job_id=job.job_id,
                )

    async def _insert_ok_audit(
        self, conn: AsyncConnection[DictRow], cmd: ApprovalDecisionCommand
    ) -> None:
        event = cmd.ok_audit
        if event is None:
            return
        await conn.execute(
            """
            INSERT INTO control.audit_logs (
                tenant_id, audit_id, principal_id, actor_id, action, target,
                result, request_id, payload_jsonb
            ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
            """,
            (
                event.get("tenant_id", cmd.tenant_id),
                event["audit_id"],
                event.get("principal_id"),
                event.get("actor_id", cmd.actor_id),
                event.get("action", "approvals:decide"),
                event.get("target", f"approval:{cmd.approval_id}"),
                event.get("result", "ok"),
                event.get("request_id"),
                Jsonb(dict(event.get("payload_jsonb") or {})),
            ),
        )

    async def list_unconsumed_signals(
        self,
        tenant_id: str,
        run_id: str,
        *,
        limit: int = 100,
    ) -> tuple[ResumeSignal, ...]:
        async with self._conn() as conn:
            rows = await (
                await conn.execute(
                    """SELECT signal_id,kind,interrupt_id,payload_jsonb AS payload FROM runtime.run_signals
                   WHERE tenant_id=%s AND run_id=%s AND consumed_at IS NULL
                   ORDER BY created_at, signal_id LIMIT %s""",
                    (tenant_id, run_id, limit),
                )
            ).fetchall()
            return tuple(ResumeSignal(**row) for row in rows)

    async def list_expired_running_runs(self) -> tuple[StaleRunCandidate, ...]:
        async with self._conn() as conn:
            rows = await (
                await conn.execute(
                    "SELECT tenant_id,run_id,status,state_version,fencing_token FROM runtime.runs WHERE status IN ('running', 'reconciling') AND lease_until < clock_timestamp()"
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
        if self.job_queue is None:
            raise ControlStoreUnavailableError("run queue unavailable")
        async with self._conn() as conn, conn.transaction():
            return await self.job_queue.retry_stalled(conn, stalled_seconds)

    async def list_events_after(
        self,
        tenant_id: str,
        run_id: str,
        after_seq: int,
        *,
        visibility: str = "client",
        limit: int = 100,
        through_seq: int | None = None,
    ) -> tuple[RunEvent, ...]:
        async with self._conn() as conn:
            rows = await (
                await conn.execute(
                    "SELECT * FROM runtime.run_events WHERE tenant_id=%s AND run_id=%s AND seq>%s AND visibility=%s AND (%s::int IS NULL OR seq<=%s) ORDER BY seq LIMIT %s",
                    (tenant_id, run_id, after_seq, visibility, through_seq, through_seq, limit),
                )
            ).fetchall()
            return tuple(self._event_from_row(row) for row in rows)

    async def list_unpublished_events(self, limit: int = 100) -> tuple[RunEvent, ...]:
        async with self._conn() as conn:
            rows = await (
                await conn.execute(
                    "SELECT * FROM runtime.run_events WHERE published_at IS NULL AND dead_lettered_at IS NULL ORDER BY created_at, tenant_id, run_id, seq LIMIT %s",
                    (limit,),
                )
            ).fetchall()
            return tuple(self._event_from_row(row) for row in rows)

    async def publish_event(self, notification: EventNotification) -> bool:
        key = (notification.tenant_id, notification.run_id, notification.seq)
        async with self._conn() as conn, conn.transaction():
            row = await (
                await conn.execute(
                    """SELECT 1 FROM runtime.run_events WHERE tenant_id=%s AND run_id=%s AND seq=%s
                       AND published_at IS NULL AND dead_lettered_at IS NULL
                       FOR UPDATE SKIP LOCKED""",
                    key,
                )
            ).fetchone()
            if row is None:
                return False
            payload = dict(zip(("tenant_id", "run_id", "seq"), key, strict=True))
            await conn.execute("SELECT pg_notify('nexa_run_events', %s)", (json.dumps(payload),))
            await conn.execute(
                """UPDATE runtime.run_events SET published_at=clock_timestamp()
                   WHERE tenant_id=%s AND run_id=%s AND seq=%s""",
                key,
            )
            return True

    async def record_publish_failure(
        self, notification: EventNotification, *, max_attempts: int = 5
    ) -> bool:
        async with self._conn() as conn:
            row = await (
                await conn.execute(
                    """UPDATE runtime.run_events SET attempt=attempt+1,
                       dead_lettered_at=CASE WHEN attempt+1 >= %s THEN clock_timestamp() END
                   WHERE tenant_id=%s AND run_id=%s AND seq=%s
                     AND published_at IS NULL AND dead_lettered_at IS NULL
                   RETURNING dead_lettered_at IS NOT NULL AS dead""",
                    (max_attempts, notification.tenant_id, notification.run_id, notification.seq),
                )
            ).fetchone()
            return bool(row and row["dead"])

    @asynccontextmanager
    async def listen_run_events(
        self,
        tenant_id: str,
        run_id: str,
    ) -> AsyncIterator[AsyncGenerator[EventNotification, None]]:
        try:
            async with await AsyncConnection.connect(
                self.database_url,
                autocommit=True,
                application_name="nexa_run_events",
                connect_timeout=3,
            ) as conn:
                await conn.execute("LISTEN nexa_run_events")

                async def notifications():
                    async for notify in conn.notifies():
                        try:
                            payload = json.loads(notify.payload)
                            if payload["tenant_id"] == tenant_id and payload["run_id"] == run_id:
                                yield EventNotification(tenant_id, run_id, int(payload["seq"]))
                        except (KeyError, TypeError, ValueError):
                            continue

                try:
                    yield notifications()
                finally:
                    if not conn.closed:
                        await conn.execute("UNLISTEN nexa_run_events")
        except (PostgresError, OSError) as exc:
            raise ControlStoreUnavailableError("run event listener unavailable") from exc
