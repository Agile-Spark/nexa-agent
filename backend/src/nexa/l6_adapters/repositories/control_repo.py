from __future__ import annotations

import re
from collections.abc import AsyncIterator, Awaitable, Callable, Mapping
from contextlib import asynccontextmanager
from contextvars import ContextVar
from datetime import datetime
from typing import Any

import psycopg
from psycopg import sql
from psycopg.rows import DictRow, dict_row
from psycopg.types.json import Jsonb

from nexa.contracts.control import KBIndexVersionRecord, KBRecord, SceneReleaseRecord
from nexa.contracts.errors import (
    AccountConflictError,
    ControlStoreUnavailableError,
    VersionConflict,
)
from nexa.contracts.ports.control import ControlStorePort
from nexa.contracts.run import jsonb_canonical
from nexa.contracts.security import (
    LEGACY_USER_ID_PATTERN,
    AuthSessionRecord,
    PolicyRecord,
    PrincipalKind,
    PrincipalRecord,
    SecurityContext,
)
from nexa.l6_adapters.db.transition_transaction import transition_connection

control_write_transaction: ContextVar[tuple[str, psycopg.AsyncConnection[DictRow]] | None] = (
    ContextVar("control_write_transaction", default=None)
)


def control_write_connection(database_url: str) -> psycopg.AsyncConnection[DictRow] | None:
    transaction = control_write_transaction.get()
    if transaction is None:
        return None
    url, conn = transaction
    if database_url != url:
        raise ValueError("control write participants must use the same database")
    return conn


def _scene_release(row: DictRow) -> SceneReleaseRecord:
    return SceneReleaseRecord(
        tenant_id=row["tenant_id"],
        scene_id=row["scene_id"],
        scene_version=row["scene_version"],
        manifest=jsonb_canonical(dict(row["manifest_jsonb"] or {})),
        status=row["status"],
        created_at=row["created_at"],
        updated_at=row["updated_at"],
    )


def _kb(row: DictRow) -> KBRecord:
    return KBRecord(
        tenant_id=row["tenant_id"],
        kb_id=row["kb_id"],
        name=row["name"],
        active_index_version=row["active_index_version"],
        created_at=row["created_at"],
        updated_at=row["updated_at"],
    )


def _kb_index(row: DictRow) -> KBIndexVersionRecord:
    return KBIndexVersionRecord(
        tenant_id=row["tenant_id"],
        kb_id=row["kb_id"],
        index_version=row["index_version"],
        embedding_model=row["embedding_model"],
        dim=row["dim"],
        status=row["status"],
        created_at=row["created_at"],
        updated_at=row["updated_at"],
    )


def _principal(row: DictRow) -> PrincipalRecord:
    return PrincipalRecord(
        **{
            **row,
            "principal_kind": PrincipalKind(row["principal_kind"]),
            "roles": frozenset(row["roles"]),
            "scopes": frozenset(row["scopes"]),
            "allowed_kb_ids": frozenset(row["allowed_kb_ids"]),
        }
    )


class PostgresControlRepository:
    def __init__(
        self,
        database_url: str,
        *,
        legacy_schema: str | None = None,
        default_tenant_id: str = "default",
        read_only: bool = False,
    ) -> None:
        self._database_url = database_url
        self._legacy_schema = legacy_schema
        self._default_tenant_id = default_tenant_id
        self._read_only = read_only
        # The audit port shares this connection when a caller holds the account lock.
        self._transaction: ContextVar[psycopg.AsyncConnection[DictRow] | None] = ContextVar(
            "control_transaction", default=None
        )

    def _connect_kwargs(self) -> dict[str, Any]:
        if self._read_only:
            return {"options": "-c default_transaction_read_only=on"}
        return {}

    def _shared_connection(self) -> psycopg.AsyncConnection[DictRow] | None:
        # Read-only replay must never borrow a live control or runtime transaction
        # connection; those sessions are writable and would skip the read-only
        # connect options.
        if self._read_only:
            return None
        return (
            self._transaction.get()
            or control_write_connection(self._database_url)
            or transition_connection(self._database_url)
        )

    @asynccontextmanager
    async def _connection(self) -> AsyncIterator[psycopg.AsyncConnection[DictRow]]:
        try:
            transaction = self._shared_connection()
            if transaction is not None:
                yield transaction
            else:
                async with await psycopg.AsyncConnection.connect(
                    self._database_url, row_factory=dict_row, **self._connect_kwargs()
                ) as conn:
                    yield conn
        except psycopg.errors.UniqueViolation as exc:
            raise AccountConflictError("登录名已存在。") from exc
        except psycopg.Error as exc:
            raise ControlStoreUnavailableError("认证存储不可用。") from exc

    async def _one(self, statement: str, params: tuple) -> DictRow | None:
        async with self._connection() as conn:
            return await (await conn.execute(statement, params)).fetchone()

    async def _write(self, statement: str, params: tuple) -> None:
        async with self._connection() as conn:
            await conn.execute(statement, params)

    def _in_write_transaction(self) -> bool:
        return self._shared_connection() is not None

    def _lock_share(self) -> str:
        return " FOR SHARE" if self._in_write_transaction() and not self._read_only else ""

    def _lock_update(self) -> str:
        return " FOR UPDATE" if self._in_write_transaction() and not self._read_only else ""

    def _lock_share_row(self) -> str:
        return " FOR SHARE" if self._in_write_transaction() and not self._read_only else ""

    async def _advisory_xact_lock(self, key: str) -> None:
        if not self._in_write_transaction():
            return
        async with self._connection() as conn:
            await conn.execute(
                "SELECT pg_advisory_xact_lock(hashtextextended(%s, 0))",
                (key,),
            )

    async def _lock_release_key(self, tenant_id: str, scene_id: str, scene_version: str) -> None:
        await self._advisory_xact_lock(f"nexa:release:{tenant_id}:{scene_id}:{scene_version}")

    async def _lock_kb_key(self, tenant_id: str, kb_id: str) -> None:
        if self._read_only or not self._in_write_transaction():
            return
        await self._advisory_xact_lock(f"nexa:kb:{tenant_id}:{kb_id}")
        async with self._connection() as conn:
            await conn.execute(
                """
                SELECT kb_id FROM control.kbs
                WHERE tenant_id = %s AND kb_id = %s
                FOR UPDATE
                """,
                (tenant_id, kb_id),
            )

    async def _with_kb_write_boundary[T](
        self, tenant_id: str, kb_id: str, fn: Callable[[], Awaitable[T]]
    ) -> T:
        async def body() -> T:
            await self._lock_kb_key(tenant_id, kb_id)
            return await fn()

        if self._in_write_transaction():
            return await body()
        return await self.run_in_control_write(tenant_id, lambda _store: body())

    async def get_tenant(self, tenant_id: str) -> Mapping[str, Any] | None:
        return await self._one("SELECT * FROM control.tenants WHERE tenant_id = %s", (tenant_id,))

    async def count_principals(self, tenant_id: str) -> int:
        row = await self._one(
            "SELECT count(*) AS total FROM control.principals WHERE tenant_id = %s", (tenant_id,)
        )
        return row["total"]

    async def list_active_users(self, tenant_id: str) -> tuple[PrincipalRecord, ...]:
        async with self._connection() as conn:
            rows = await (
                await conn.execute(
                    """
                    SELECT * FROM control.principals
                    WHERE tenant_id = %s AND principal_kind = 'user' AND status = 'active'
                      AND (NOT %s OR principal_id ~ %s)
                    """,
                    (tenant_id, self._legacy_schema is not None, LEGACY_USER_ID_PATTERN),
                )
            ).fetchall()
        return tuple(_principal(row) for row in rows)

    async def get_principal(self, tenant_id: str, principal_id: str) -> PrincipalRecord | None:
        statement = (
            "SELECT * FROM control.principals WHERE tenant_id = %s AND principal_id = %s"
            + self._lock_share()
        )
        row = await self._one(statement, (tenant_id, principal_id))
        return _principal(row) if row is not None else None

    async def get_principal_by_username_key(
        self, tenant_id: str, username_key: str
    ) -> PrincipalRecord | None:
        row = await self._one(
            "SELECT * FROM control.principals WHERE tenant_id = %s AND username_key = %s",
            (tenant_id, username_key),
        )
        return _principal(row) if row is not None else None

    async def list_principals(
        self, tenant_id: str, *, limit: int, offset: int
    ) -> tuple[tuple[PrincipalRecord, ...], int]:
        async with self._connection() as conn:
            # One statement keeps the page and count on the same database snapshot.
            rows = await (
                await conn.execute(
                    """
                WITH candidates AS (
                    SELECT * FROM control.principals WHERE tenant_id = %s
                      AND (NOT %s OR (principal_kind = 'user' AND principal_id ~ %s))
                )
                SELECT counts.total, page.*
                FROM (SELECT count(*) AS total FROM candidates) counts
                LEFT JOIN LATERAL (
                    SELECT * FROM candidates
                    ORDER BY created_at, username_key LIMIT %s OFFSET %s
                ) page ON TRUE
                ORDER BY page.created_at, page.username_key
                """,
                    (
                        tenant_id,
                        self._legacy_schema is not None,
                        LEGACY_USER_ID_PATTERN,
                        limit,
                        offset,
                    ),
                )
            ).fetchall()
        total = rows[0]["total"]
        principals = []
        for row in rows:
            row.pop("total")
            if row["principal_id"] is not None:
                principals.append(_principal(row))
        return tuple(principals), total

    async def prepare_legacy_identity(self, schema: str) -> None:
        """Reconcile cutover after the legacy API is stopped and old tables exist."""

        async def reconcile(_store: ControlStorePort) -> None:
            async with self._connection() as conn:
                await conn.execute(
                    sql.SQL("""
                        UPDATE control.auth_sessions AS current
                        SET revoked_at = legacy.revoked_at
                        FROM {} AS legacy
                        WHERE current.tenant_id = %s
                          AND current.token_digest = legacy.token_digest
                          AND current.principal_id = legacy.user_id::text
                          AND current.revoked_at IS NULL AND legacy.revoked_at IS NOT NULL
                        """).format(sql.Identifier(schema, "auth_sessions")),
                    (self._default_tenant_id,),
                )
                await conn.execute(
                    sql.SQL("""
                        INSERT INTO {} (
                            id, username, username_key, password_hash, role, enabled,
                            created_at, updated_at
                        )
                        SELECT principal_id::uuid, username, username_key, password_hash,
                               CASE WHEN 'admin' = ANY(roles) THEN 'admin' ELSE 'employee' END,
                               status = 'active', created_at, updated_at
                        FROM control.principals
                        WHERE tenant_id = %s AND principal_kind = 'user' AND principal_id ~ %s
                        ON CONFLICT (id) DO NOTHING
                        """).format(sql.Identifier(schema, "users")),
                    (self._default_tenant_id, LEGACY_USER_ID_PATTERN),
                )

        await self.run_in_account_lock(self._default_tenant_id, reconcile)

    async def _mirror(
        self, conn: psycopg.AsyncConnection[DictRow], record: PrincipalRecord
    ) -> None:
        if (
            self._legacy_schema is None
            or record.tenant_id != self._default_tenant_id
            or record.principal_kind is not PrincipalKind.USER
            or not re.fullmatch(LEGACY_USER_ID_PATTERN, record.principal_id)
        ):
            return
        users = sql.Identifier(self._legacy_schema, "users")
        existing = await (
            await conn.execute("SELECT to_regclass(%s) AS users", (users.as_string(),))
        ).fetchone()
        if existing["users"] is None:
            return
        await conn.execute(
            sql.SQL("""
                INSERT INTO {} (
                    id, username, username_key, password_hash, role, enabled, created_at, updated_at
                )
                VALUES (%s::uuid, %s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (id) DO UPDATE SET
                    username = excluded.username, username_key = excluded.username_key,
                    password_hash = excluded.password_hash, role = excluded.role,
                    enabled = excluded.enabled, updated_at = excluded.updated_at
                """).format(users),
            (
                record.principal_id,
                record.username,
                record.username_key,
                record.password_hash,
                "admin" if "admin" in record.roles else "employee",
                record.status == "active",
                record.created_at,
                record.updated_at,
            ),
        )

    async def create_principal(self, record: PrincipalRecord) -> PrincipalRecord:
        async with self._connection() as conn:
            await conn.execute(
                """
                INSERT INTO control.principals (
                    tenant_id, principal_id, principal_kind, username, username_key, password_hash,
                    roles, scopes, allowed_kb_ids, attributes, status, created_at, updated_at
                ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                """,
                (
                    record.tenant_id,
                    record.principal_id,
                    record.principal_kind.value,
                    record.username,
                    record.username_key,
                    record.password_hash,
                    sorted(record.roles),
                    sorted(record.scopes),
                    sorted(record.allowed_kb_ids),
                    Jsonb(dict(record.attributes)),
                    record.status,
                    record.created_at,
                    record.updated_at,
                ),
            )
            await self._mirror(conn, record)
        return record

    async def update_principal(
        self,
        tenant_id: str,
        principal_id: str,
        *,
        status: str | None = None,
        roles: frozenset[str] | None = None,
        scopes: frozenset[str] | None = None,
        password_hash: str | None = None,
        updated_at: datetime,
    ) -> PrincipalRecord | None:
        async with self._connection() as conn:
            row = await (
                await conn.execute(
                    """
                UPDATE control.principals
                SET status = coalesce(%s, status), roles = coalesce(%s, roles),
                    scopes = coalesce(%s, scopes), password_hash = coalesce(%s, password_hash),
                    updated_at = %s
                WHERE tenant_id = %s AND principal_id = %s RETURNING *
                """,
                    (
                        status,
                        None if roles is None else sorted(roles),
                        None if scopes is None else sorted(scopes),
                        password_hash,
                        updated_at,
                        tenant_id,
                        principal_id,
                    ),
                )
            ).fetchone()
            if row is None:
                return None
            record = _principal(row)
            await self._mirror(conn, record)
            return record

    async def create_auth_session(self, session: AuthSessionRecord) -> None:
        await self._write(
            """
            INSERT INTO control.auth_sessions (
                tenant_id, token_digest, principal_id, csrf_token, created_at, last_seen_at,
                expires_at, revoked_at
            ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
            """,
            (
                session.tenant_id,
                session.token_digest,
                session.principal_id,
                session.csrf_token,
                session.created_at,
                session.last_seen_at,
                session.expires_at,
                session.revoked_at,
            ),
        )

    async def get_auth_session_by_digest(self, token_digest: str) -> AuthSessionRecord | None:
        async with self._connection() as conn:
            rows = await (
                await conn.execute(
                    """
                SELECT s.*, t.status AS tenant_status, p.principal_kind, p.username,
                       p.username_key, p.password_hash,
                       p.roles, p.scopes, p.allowed_kb_ids, p.attributes, p.status,
                       p.created_at AS principal_created_at, p.updated_at AS principal_updated_at
                FROM control.auth_sessions s
                JOIN control.principals p USING (tenant_id, principal_id)
                JOIN control.tenants t USING (tenant_id)
                WHERE s.token_digest = %s
                LIMIT 2
                """,
                    (token_digest,),
                )
            ).fetchall()
        # A digest shared across tenants cannot identify a single session.
        if len(rows) != 1:
            return None
        row = rows[0]
        if row.pop("tenant_status") != "active":
            return None
        principal = _principal(
            {
                "tenant_id": row["tenant_id"],
                "principal_id": row["principal_id"],
                **{
                    name: row.pop(name)
                    for name in (
                        "principal_kind",
                        "username",
                        "username_key",
                        "password_hash",
                        "roles",
                        "scopes",
                        "allowed_kb_ids",
                        "attributes",
                        "status",
                    )
                },
                "created_at": row.pop("principal_created_at"),
                "updated_at": row.pop("principal_updated_at"),
            }
        )
        return AuthSessionRecord(**row, principal=principal)

    async def touch_auth_session(
        self, tenant_id: str, token_digest: str, last_seen_at: datetime
    ) -> None:
        await self._write(
            """
            UPDATE control.auth_sessions
            SET last_seen_at = greatest(last_seen_at, %s)
            WHERE tenant_id = %s AND token_digest = %s AND revoked_at IS NULL
              AND %s < least(expires_at, created_at + interval '8 hours',
                             last_seen_at + interval '30 minutes')
            """,
            (last_seen_at, tenant_id, token_digest, last_seen_at),
        )

    async def revoke_auth_session(
        self, tenant_id: str, token_digest: str, revoked_at: datetime
    ) -> None:
        await self._write(
            """
            UPDATE control.auth_sessions SET revoked_at = %s
            WHERE tenant_id = %s AND token_digest = %s AND revoked_at IS NULL
            """,
            (revoked_at, tenant_id, token_digest),
        )

    async def revoke_principal_sessions(
        self, tenant_id: str, principal_id: str, revoked_at: datetime
    ) -> None:
        await self._write(
            """
            UPDATE control.auth_sessions SET revoked_at = %s
            WHERE tenant_id = %s AND principal_id = %s AND revoked_at IS NULL
            """,
            (revoked_at, tenant_id, principal_id),
        )

    async def get_scene_release(
        self, tenant_id: str, scene_id: str, scene_version: str
    ) -> SceneReleaseRecord | None:
        await self._lock_release_key(tenant_id, scene_id, scene_version)
        row = await self._one(
            """
            SELECT * FROM control.scene_releases
            WHERE tenant_id = %s AND scene_id = %s AND scene_version = %s
            """
            + self._lock_update(),
            (tenant_id, scene_id, scene_version),
        )
        return _scene_release(row) if row is not None else None

    async def list_scene_releases(
        self,
        tenant_id: str,
        scene_id: str | None = None,
        *,
        status: str | None = None,
    ) -> tuple[SceneReleaseRecord, ...]:
        async with self._connection() as conn:
            rows = await (
                await conn.execute(
                    """
                    SELECT * FROM control.scene_releases
                    WHERE tenant_id = %s
                      AND (%s::text IS NULL OR scene_id = %s)
                      AND (%s::text IS NULL OR status = %s)
                    ORDER BY updated_at DESC, created_at DESC, scene_version DESC
                    """,
                    (tenant_id, scene_id, scene_id, status, status),
                )
            ).fetchall()
        return tuple(_scene_release(row) for row in rows)

    async def upsert_scene_release(self, record: SceneReleaseRecord) -> SceneReleaseRecord:
        await self._lock_release_key(record.tenant_id, record.scene_id, record.scene_version)
        manifest = jsonb_canonical(dict(record.manifest))
        created_at = record.created_at
        updated_at = record.updated_at if record.updated_at >= created_at else created_at
        async with self._connection() as conn:
            row = await (
                await conn.execute(
                    """
                    INSERT INTO control.scene_releases (
                        tenant_id, scene_id, scene_version, manifest_jsonb, status,
                        created_at, updated_at
                    ) VALUES (%s, %s, %s, %s, %s, %s, %s)
                    ON CONFLICT (tenant_id, scene_id, scene_version) DO UPDATE SET
                        manifest_jsonb = excluded.manifest_jsonb,
                        status = excluded.status,
                        updated_at = GREATEST(
                            excluded.updated_at,
                            control.scene_releases.created_at,
                            control.scene_releases.updated_at
                        )
                    WHERE control.scene_releases.status = 'draft'
                       OR (
                            control.scene_releases.status IN ('active', 'retiring')
                            AND control.scene_releases.manifest_jsonb = excluded.manifest_jsonb
                            AND excluded.status <> 'draft'
                            AND NOT (
                                control.scene_releases.status = 'retiring'
                                AND excluded.status = 'draft'
                            )
                       )
                    RETURNING *
                    """,
                    (
                        record.tenant_id,
                        record.scene_id,
                        record.scene_version,
                        Jsonb(manifest),
                        record.status,
                        created_at,
                        updated_at,
                    ),
                )
            ).fetchone()
        if row is None:
            raise VersionConflict("scene release write rejected by current status or manifest")
        return _scene_release(row)

    async def update_scene_release_status(
        self,
        tenant_id: str,
        scene_id: str,
        scene_version: str,
        status: str,
        *,
        updated_at: datetime,
    ) -> SceneReleaseRecord | None:
        await self._lock_release_key(tenant_id, scene_id, scene_version)
        async with self._connection() as conn:
            row = await (
                await conn.execute(
                    """
                    UPDATE control.scene_releases
                    SET status = %s, updated_at = GREATEST(%s, created_at, updated_at)
                    WHERE tenant_id = %s AND scene_id = %s AND scene_version = %s
                      AND (
                        (%s = 'active' AND status IN ('draft', 'active', 'retiring'))
                        OR (%s = 'retiring' AND status IN ('draft', 'active', 'retiring'))
                        OR (%s = 'retired' AND status IN ('draft', 'active', 'retiring', 'retired'))
                        OR (%s = 'draft' AND status = 'draft')
                      )
                    RETURNING *
                    """,
                    (
                        status,
                        updated_at,
                        tenant_id,
                        scene_id,
                        scene_version,
                        status,
                        status,
                        status,
                        status,
                    ),
                )
            ).fetchone()
        return _scene_release(row) if row is not None else None

    async def get_kb(self, tenant_id: str, kb_id: str) -> KBRecord | None:
        await self._lock_kb_key(tenant_id, kb_id)
        row = await self._one(
            "SELECT * FROM control.kbs WHERE tenant_id = %s AND kb_id = %s" + self._lock_update(),
            (tenant_id, kb_id),
        )
        return _kb(row) if row is not None else None

    async def upsert_kb(self, record: KBRecord) -> KBRecord:
        async def write() -> KBRecord:
            created_at = record.created_at
            updated_at = record.updated_at if record.updated_at >= created_at else created_at
            async with self._connection() as conn:
                row = await (
                    await conn.execute(
                        """
                        INSERT INTO control.kbs (
                            tenant_id, kb_id, name, active_index_version, created_at, updated_at
                        )
                        SELECT %s, %s, %s, %s, %s, %s
                        WHERE %s::text IS NULL
                           OR EXISTS (
                                SELECT 1 FROM control.kb_index_versions AS version
                                WHERE version.tenant_id = %s
                                  AND version.kb_id = %s
                                  AND version.index_version = %s
                                  AND version.status = 'active'
                           )
                        ON CONFLICT (tenant_id, kb_id) DO UPDATE SET
                            name = excluded.name,
                            active_index_version = CASE
                                WHEN excluded.active_index_version IS NULL
                                THEN control.kbs.active_index_version
                                ELSE excluded.active_index_version
                            END,
                            updated_at = GREATEST(
                                excluded.updated_at,
                                control.kbs.created_at,
                                control.kbs.updated_at
                            )
                        WHERE excluded.active_index_version IS NULL
                           OR EXISTS (
                                SELECT 1 FROM control.kb_index_versions AS version
                                WHERE version.tenant_id = excluded.tenant_id
                                  AND version.kb_id = excluded.kb_id
                                  AND version.index_version = excluded.active_index_version
                                  AND version.status = 'active'
                           )
                        RETURNING *
                        """,
                        (
                            record.tenant_id,
                            record.kb_id,
                            record.name,
                            record.active_index_version,
                            created_at,
                            updated_at,
                            record.active_index_version,
                            record.tenant_id,
                            record.kb_id,
                            record.active_index_version,
                        ),
                    )
                ).fetchone()
            if row is None:
                raise VersionConflict("kb pointer write rejected by current index status")
            return _kb(row)

        return await self._with_kb_write_boundary(record.tenant_id, record.kb_id, write)

    async def set_kb_active_index_version(
        self,
        tenant_id: str,
        kb_id: str,
        active_index_version: str | None,
        *,
        updated_at: datetime,
    ) -> KBRecord | None:
        async def write() -> KBRecord | None:
            async with self._connection() as conn:
                row = await (
                    await conn.execute(
                        """
                        UPDATE control.kbs
                        SET active_index_version = %s,
                            updated_at = GREATEST(%s, created_at, updated_at)
                        WHERE tenant_id = %s AND kb_id = %s
                          AND (
                            %s::text IS NULL
                            OR EXISTS (
                                SELECT 1 FROM control.kb_index_versions AS version
                                WHERE version.tenant_id = control.kbs.tenant_id
                                  AND version.kb_id = control.kbs.kb_id
                                  AND version.index_version = %s
                                  AND version.status = 'active'
                            )
                          )
                        RETURNING *
                        """,
                        (
                            active_index_version,
                            updated_at,
                            tenant_id,
                            kb_id,
                            active_index_version,
                            active_index_version,
                        ),
                    )
                ).fetchone()
            return _kb(row) if row is not None else None

        return await self._with_kb_write_boundary(tenant_id, kb_id, write)

    async def get_kb_index_version(
        self, tenant_id: str, kb_id: str, index_version: str
    ) -> KBIndexVersionRecord | None:
        await self._lock_kb_key(tenant_id, kb_id)
        row = await self._one(
            """
            SELECT * FROM control.kb_index_versions
            WHERE tenant_id = %s AND kb_id = %s AND index_version = %s
            """
            + self._lock_update(),
            (tenant_id, kb_id, index_version),
        )
        return _kb_index(row) if row is not None else None

    async def list_kb_index_versions(
        self,
        tenant_id: str,
        kb_id: str,
        *,
        status: str | None = None,
    ) -> tuple[KBIndexVersionRecord, ...]:
        async with self._connection() as conn:
            rows = await (
                await conn.execute(
                    """
                    SELECT * FROM control.kb_index_versions
                    WHERE tenant_id = %s AND kb_id = %s
                      AND (%s::text IS NULL OR status = %s)
                    ORDER BY created_at DESC, index_version DESC
                    """,
                    (tenant_id, kb_id, status, status),
                )
            ).fetchall()
        return tuple(_kb_index(row) for row in rows)

    async def upsert_kb_index_version(self, record: KBIndexVersionRecord) -> KBIndexVersionRecord:
        async def write() -> KBIndexVersionRecord:
            created_at = record.created_at
            updated_at = record.updated_at if record.updated_at >= created_at else created_at
            async with self._connection() as conn:
                row = await (
                    await conn.execute(
                        """
                        INSERT INTO control.kb_index_versions (
                            tenant_id, kb_id, index_version, embedding_model, dim, status,
                            created_at, updated_at
                        ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
                        ON CONFLICT (tenant_id, kb_id, index_version) DO UPDATE SET
                            embedding_model = excluded.embedding_model,
                            dim = excluded.dim,
                            status = excluded.status,
                            updated_at = GREATEST(
                                excluded.updated_at,
                                control.kb_index_versions.created_at,
                                control.kb_index_versions.updated_at
                            )
                        WHERE control.kb_index_versions.status = 'building'
                           OR (
                                control.kb_index_versions.status = 'active'
                                AND excluded.status = 'active'
                                AND control.kb_index_versions.embedding_model
                                    = excluded.embedding_model
                                AND control.kb_index_versions.dim = excluded.dim
                           )
                        RETURNING *
                        """,
                        (
                            record.tenant_id,
                            record.kb_id,
                            record.index_version,
                            record.embedding_model,
                            record.dim,
                            record.status,
                            created_at,
                            updated_at,
                        ),
                    )
                ).fetchone()
            if row is None:
                raise VersionConflict("kb index version write rejected by current status")
            return _kb_index(row)

        return await self._with_kb_write_boundary(record.tenant_id, record.kb_id, write)

    async def update_kb_index_version_status(
        self,
        tenant_id: str,
        kb_id: str,
        index_version: str,
        status: str,
        *,
        updated_at: datetime,
    ) -> KBIndexVersionRecord | None:
        async def write() -> KBIndexVersionRecord | None:
            async with self._connection() as conn:
                row = await (
                    await conn.execute(
                        """
                        UPDATE control.kb_index_versions AS version
                        SET status = %s,
                            updated_at = GREATEST(%s, version.created_at, version.updated_at)
                        WHERE version.tenant_id = %s
                          AND version.kb_id = %s
                          AND version.index_version = %s
                          AND (
                            (%s = 'active' AND version.status IN ('building', 'active'))
                            OR (
                                %s IN ('retiring', 'retired')
                                AND version.status IN ('building', 'active', 'retiring', 'retired')
                                AND NOT EXISTS (
                                    SELECT 1 FROM control.kbs AS kb
                                    WHERE kb.tenant_id = version.tenant_id
                                      AND kb.kb_id = version.kb_id
                                      AND kb.active_index_version = version.index_version
                                )
                            )
                            OR (%s = 'building' AND version.status = 'building')
                          )
                        RETURNING *
                        """,
                        (
                            status,
                            updated_at,
                            tenant_id,
                            kb_id,
                            index_version,
                            status,
                            status,
                            status,
                        ),
                    )
                ).fetchone()
            return _kb_index(row) if row is not None else None

        return await self._with_kb_write_boundary(tenant_id, kb_id, write)

    async def get_active_policy(self, tenant_id: str) -> PolicyRecord | None:
        row = await self._one(
            """
            SELECT tenant_id, policy_version, rules_jsonb AS rules, active, created_at, updated_at
            FROM control.policies WHERE tenant_id = %s AND active
            """
            + self._lock_share_row(),
            (tenant_id,),
        )
        return PolicyRecord(**row) if row is not None else None

    def _publish_write_connection(
        self, conn: psycopg.AsyncConnection[DictRow]
    ) -> tuple[object, object | None]:
        own = self._transaction.set(conn)
        published = None
        if control_write_transaction.get() is None:
            published = control_write_transaction.set((self._database_url, conn))
        return own, published

    def _reset_write_connection(self, own: object, published: object | None) -> None:
        if published is not None:
            control_write_transaction.reset(published)
        self._transaction.reset(own)

    async def run_in_account_lock[T](
        self, tenant_id: str, fn: Callable[[ControlStorePort], Awaitable[T]]
    ) -> T:
        # Read-only replay must not take the live account write lock.
        if self._read_only:
            return await fn(self)
        async with self._connection() as conn:
            await conn.execute(
                "SELECT pg_advisory_xact_lock(hashtextextended('nexa:accounts:' || %s, 0))",
                (tenant_id,),
            )
            own, published = self._publish_write_connection(conn)
            try:
                return await fn(self)
            finally:
                self._reset_write_connection(own, published)

    async def run_in_control_write[T](
        self, tenant_id: str, fn: Callable[[ControlStorePort], Awaitable[T]]
    ) -> T:
        del tenant_id
        # Read-only replay must keep SELECT without FOR UPDATE / write-txn locks.
        if self._read_only or self._shared_connection() is not None:
            return await fn(self)
        async with self._connection() as conn:
            own, published = self._publish_write_connection(conn)
            try:
                return await fn(self)
            finally:
                self._reset_write_connection(own, published)

    def _audit_params(
        self, ctx: SecurityContext | None, event: Mapping[str, Any]
    ) -> tuple[Any, ...]:
        tenant_id = ctx.tenant_id if ctx is not None else event["tenant_id"]
        return (
            tenant_id,
            event["audit_id"],
            event.get("principal_id"),
            event.get("actor_id"),
            event["action"],
            event["target"],
            event["result"],
            event.get("request_id"),
            Jsonb(event.get("payload_jsonb", {})),
        )

    async def append(self, ctx: SecurityContext | None, event: Mapping[str, Any]) -> None:
        await self._write(
            """
            INSERT INTO control.audit_logs (
                tenant_id, audit_id, principal_id, actor_id, action, target,
                result, request_id, payload_jsonb
            ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
            """,
            self._audit_params(ctx, event),
        )

    async def persist(self, ctx: SecurityContext | None, event: Mapping[str, Any]) -> None:
        await self.persist_audit(ctx, event)

    async def append_audit(self, ctx: SecurityContext | None, event: Mapping[str, Any]) -> None:
        await self.append(ctx, event)

    async def persist_audit(self, ctx: SecurityContext | None, event: Mapping[str, Any]) -> None:
        try:
            async with await psycopg.AsyncConnection.connect(
                self._database_url, row_factory=dict_row, **self._connect_kwargs()
            ) as conn:
                await conn.execute(
                    """
                    INSERT INTO control.audit_logs (
                        tenant_id, audit_id, principal_id, actor_id, action, target,
                        result, request_id, payload_jsonb
                    ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
                    """,
                    self._audit_params(ctx, event),
                )
        except psycopg.Error as exc:
            raise ControlStoreUnavailableError("认证存储不可用。") from exc
