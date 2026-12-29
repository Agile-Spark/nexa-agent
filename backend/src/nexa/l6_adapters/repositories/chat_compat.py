from __future__ import annotations

from collections.abc import Awaitable, Callable
from contextlib import AbstractAsyncContextManager
from typing import Any

from psycopg import AsyncConnection, sql
from psycopg.rows import DictRow

from nexa.contracts.errors import ChatSessionBusyError, ResourceNotFoundError
from nexa.contracts.run import TERMINAL_RUN_STATUSES, ChatSessionRecord
from nexa.contracts.security import SecurityContext

_CHAT_SCENES = ["general_chat", "knowledge_qa"]
_TERMINAL = sorted(status.value for status in TERMINAL_RUN_STATUSES)


class PostgresChatCompatibility:
    def __init__(
        self,
        connection: Callable[[], AbstractAsyncContextManager[AsyncConnection[DictRow]]],
        schema: str,
        tenant_id: str,
    ) -> None:
        self._connection = connection
        self._legacy = sql.Identifier(schema, "chat_sessions")
        self.tenant_id = tenant_id

    async def lock_session(self, conn: AsyncConnection[DictRow], session_id: str) -> None:
        await conn.execute(
            "SELECT pg_advisory_xact_lock(hashtextextended(%s, 0))",
            (f"chat-compat:{self.tenant_id}:{session_id}",),
        )

    async def _require_idle(
        self, conn: AsyncConnection[DictRow], session: ChatSessionRecord
    ) -> None:
        active = await (
            await conn.execute(
                """SELECT 1 FROM runtime.runs
                   WHERE tenant_id=%s AND session_id=%s AND status <> ALL(%s) LIMIT 1""",
                (session.tenant_id, session.session_id, _TERMINAL),
            )
        ).fetchone()
        if active:
            raise ChatSessionBusyError("该会话正在生成回答，请稍后再试。")

    async def prepare_create(
        self,
        conn: AsyncConnection[DictRow],
        session: ChatSessionRecord,
        *,
        compat: bool,
        scene_id: str,
    ) -> bool:
        legacy = await (
            await conn.execute(
                sql.SQL("SELECT * FROM {} WHERE session_id=%s FOR UPDATE").format(self._legacy),
                (session.session_id,),
            )
        ).fetchone()
        if legacy:
            if str(legacy["owner_id"]) != session.principal_id or legacy["state"] in {
                "deleted",
                "deleting",
            }:
                raise ResourceNotFoundError("会话不存在。")
            if legacy["state"] == "running":
                raise ChatSessionBusyError("该会话正在生成回答，请稍后再试。")
            if compat:
                await conn.execute(
                    """INSERT INTO runtime.chat_sessions
                       (tenant_id,session_id,principal_id,title,created_at)
                       VALUES (%s,%s,%s,%s,%s) ON CONFLICT DO NOTHING""",
                    (
                        session.tenant_id,
                        session.session_id,
                        session.principal_id,
                        legacy["title"],
                        legacy["created_at"],
                    ),
                )
        if compat:
            owner = await (
                await conn.execute(
                    """SELECT principal_id FROM runtime.chat_sessions
                       WHERE tenant_id=%s AND session_id=%s""",
                    (session.tenant_id, session.session_id),
                )
            ).fetchone()
            if not owner or owner["principal_id"] != session.principal_id:
                raise ResourceNotFoundError("会话不存在。")
        if (
            compat
            or legacy
            or scene_id in _CHAT_SCENES
            or await self._has_chat_turns(conn, session)
        ):
            await self._require_idle(conn, session)
        return legacy is not None

    async def _has_chat_turns(
        self, conn: AsyncConnection[DictRow], session: ChatSessionRecord
    ) -> bool:
        owner = await (
            await conn.execute(
                """SELECT 1 FROM runtime.runs r JOIN runtime.run_snapshots p
                     ON (p.tenant_id,p.snapshot_id)=(r.tenant_id,r.snapshot_id)
                   WHERE (r.tenant_id,r.session_id,r.principal_id)=(%s,%s,%s)
                     AND p.manifest_jsonb->>'scene_id'=ANY(%s) LIMIT 1""",
                (session.tenant_id, session.session_id, session.principal_id, _CHAT_SCENES),
            )
        ).fetchone()
        return owner is not None

    async def list_sessions(self, ctx: SecurityContext, limit: int) -> list[dict[str, Any]]:
        if ctx.tenant_id != self.tenant_id:
            return []
        async with self._connection() as conn:
            return await (
                await conn.execute(
                    sql.SQL(
                        """SELECT s.session_id, newest.updated_at, s.created_at,
                                  COALESCE(NULLIF(s.title, ''), newest.title, '') AS title
                           FROM runtime.chat_sessions s
                           JOIN LATERAL (
                               SELECT max(r.updated_at) AS updated_at,
                                      (array_agg(p.manifest_jsonb #>> '{{input_payload,question}}'
                                          ORDER BY r.created_at, r.run_id))[1] AS title
                               FROM runtime.runs r JOIN runtime.run_snapshots p
                                 ON (p.tenant_id,p.snapshot_id)=(r.tenant_id,r.snapshot_id)
                               WHERE (r.tenant_id,r.session_id,r.principal_id)=
                                     (s.tenant_id,s.session_id,s.principal_id)
                                 AND p.manifest_jsonb->>'scene_id'=ANY(%s)
                           ) newest ON newest.updated_at IS NOT NULL
                           LEFT JOIN {} old USING (session_id)
                           WHERE (s.tenant_id,s.principal_id)=(%s,%s)
                             AND (old.session_id IS NULL OR
                                  (old.owner_id::text=s.principal_id
                                   AND old.state IN ('ready','running')))
                           ORDER BY newest.updated_at DESC,s.session_id DESC LIMIT %s"""
                    ).format(self._legacy),
                    (_CHAT_SCENES, ctx.tenant_id, ctx.principal_id, limit),
                )
            ).fetchall()

    async def turns(
        self, ctx: SecurityContext, session_id: str, *, limit: int | None = None
    ) -> list[dict[str, Any]]:
        if ctx.tenant_id != self.tenant_id:
            return []
        async with self._connection() as conn:
            return await self._turns(
                conn, ChatSessionRecord(ctx.tenant_id, session_id, ctx.principal_id), limit
            )

    async def _turns(
        self,
        conn: AsyncConnection[DictRow],
        session: ChatSessionRecord,
        limit: int | None,
        *,
        successful_only: bool = False,
    ) -> list[dict[str, Any]]:
        rows = await (
            await conn.execute(
                sql.SQL(
                    """SELECT r.run_id,r.status,r.result_payload,
                                  p.manifest_jsonb #>> '{{input_payload,question}}' AS question
                           FROM runtime.runs r JOIN runtime.run_snapshots p
                             ON (p.tenant_id,p.snapshot_id)=(r.tenant_id,r.snapshot_id)
                           LEFT JOIN {} old USING (session_id)
                           WHERE (r.tenant_id,r.session_id,r.principal_id)=(%s,%s,%s)
                             AND p.manifest_jsonb->>'scene_id'=ANY(%s)
                             AND (NOT %s OR
                                  (r.status='succeeded'
                                   AND p.manifest_jsonb #>> '{{input_payload,question}}'
                                       IS NOT NULL))
                             AND (old.session_id IS NULL OR
                                  (old.owner_id::text=r.principal_id
                                   AND old.state IN ('ready','running')))
                           ORDER BY r.created_at DESC,r.run_id DESC LIMIT %s"""
                ).format(self._legacy),
                (
                    session.tenant_id,
                    session.session_id,
                    session.principal_id,
                    _CHAT_SCENES,
                    successful_only,
                    limit,
                ),
            )
        ).fetchall()
        return list(reversed(rows))

    async def history(
        self,
        conn: AsyncConnection[DictRow],
        session: ChatSessionRecord,
        legacy_messages: list[dict[str, Any]] | None,
    ) -> list[dict[str, Any]]:
        messages = list(legacy_messages or ())
        for row in await self._turns(conn, session, 4, successful_only=True):
            messages.extend(
                (
                    {"role": "user", "content": row["question"]},
                    {
                        "role": "assistant",
                        "content": (row["result_payload"] or {}).get("answer", ""),
                    },
                )
            )
        return [
            {"role": message["role"], "content": message["content"]} for message in messages[-8:]
        ]

    async def is_deleted(self, tenant_id: str, session_id: str, principal_id: str) -> bool:
        if tenant_id != self.tenant_id:
            return False
        async with self._connection() as conn:
            tombstone = await (
                await conn.execute(
                    sql.SQL(
                        """SELECT 1 FROM {} WHERE session_id=%s AND owner_id::text=%s
                           AND state IN ('deleting','deleted')"""
                    ).format(self._legacy),
                    (session_id, principal_id),
                )
            ).fetchone()
        return tombstone is not None

    async def begin_delete(
        self,
        ctx: SecurityContext,
        session_id: str,
        begin_legacy: Callable[[], Awaitable[bool]],
    ) -> None:
        if ctx.tenant_id != self.tenant_id:
            raise ResourceNotFoundError("会话不存在。")
        async with self._connection() as conn, conn.transaction():
            await self.lock_session(conn, session_id)
            session = ChatSessionRecord(ctx.tenant_id, session_id, ctx.principal_id)
            owner = await self._has_chat_turns(conn, session)
            if owner:
                await self._require_idle(conn, session)
            if await begin_legacy():
                return
            if not owner:
                raise ResourceNotFoundError("会话不存在。")
            # Runtime Runs retain their session FK. Use the existing legacy tombstone to hide it.
            inserted = await conn.execute(
                sql.SQL(
                    """INSERT INTO {} (session_id,owner_id,state) VALUES (%s,%s,'deleted')
                       ON CONFLICT DO NOTHING"""
                ).format(self._legacy),
                (session_id, ctx.principal_id),
            )
            if inserted.rowcount != 1:
                raise ResourceNotFoundError("会话不存在。")
