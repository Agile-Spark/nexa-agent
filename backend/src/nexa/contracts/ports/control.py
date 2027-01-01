from __future__ import annotations

from collections.abc import Awaitable, Callable, Mapping
from datetime import datetime
from typing import Any, Protocol

from ..control import (
    KBIndexStatus,
    KBIndexVersionRecord,
    KBRecord,
    SceneReleaseRecord,
    SceneReleaseStatus,
)
from ..security import AuthSessionRecord, PolicyRecord, PrincipalRecord, SecurityContext


class ControlStorePort(Protocol):
    async def get_tenant(self, tenant_id: str) -> Mapping[str, Any] | None: ...

    async def count_principals(self, tenant_id: str) -> int: ...

    async def list_active_users(self, tenant_id: str) -> tuple[PrincipalRecord, ...]: ...

    async def get_principal(self, tenant_id: str, principal_id: str) -> PrincipalRecord | None: ...

    async def get_principal_by_username_key(
        self, tenant_id: str, username_key: str
    ) -> PrincipalRecord | None: ...

    async def list_principals(
        self, tenant_id: str, *, limit: int, offset: int
    ) -> tuple[tuple[PrincipalRecord, ...], int]: ...

    async def create_principal(self, record: PrincipalRecord) -> PrincipalRecord: ...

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
    ) -> PrincipalRecord | None: ...

    async def create_auth_session(self, session: AuthSessionRecord) -> None: ...

    async def get_auth_session_by_digest(self, token_digest: str) -> AuthSessionRecord | None: ...

    async def touch_auth_session(
        self, tenant_id: str, token_digest: str, last_seen_at: datetime
    ) -> None: ...

    async def revoke_auth_session(
        self, tenant_id: str, token_digest: str, revoked_at: datetime
    ) -> None: ...

    async def revoke_principal_sessions(
        self, tenant_id: str, principal_id: str, revoked_at: datetime
    ) -> None: ...

    async def get_active_policy(self, tenant_id: str) -> PolicyRecord | None: ...

    async def run_in_account_lock[T](
        self, tenant_id: str, fn: Callable[[ControlStorePort], Awaitable[T]]
    ) -> T: ...

    async def run_in_control_write[T](
        self, tenant_id: str, fn: Callable[[ControlStorePort], Awaitable[T]]
    ) -> T: ...

    async def append_audit(self, ctx: SecurityContext | None, event: Mapping[str, Any]) -> None: ...

    async def persist_audit(
        self, ctx: SecurityContext | None, event: Mapping[str, Any]
    ) -> None: ...

    async def get_scene_release(
        self, tenant_id: str, scene_id: str, scene_version: str
    ) -> SceneReleaseRecord | None: ...

    async def list_scene_releases(
        self,
        tenant_id: str,
        scene_id: str | None = None,
        *,
        status: SceneReleaseStatus | None = None,
    ) -> tuple[SceneReleaseRecord, ...]: ...

    async def upsert_scene_release(self, record: SceneReleaseRecord) -> SceneReleaseRecord: ...

    async def update_scene_release_status(
        self,
        tenant_id: str,
        scene_id: str,
        scene_version: str,
        status: SceneReleaseStatus,
        *,
        updated_at: datetime,
    ) -> SceneReleaseRecord | None: ...

    async def get_kb(self, tenant_id: str, kb_id: str) -> KBRecord | None: ...

    async def upsert_kb(self, record: KBRecord) -> KBRecord: ...

    async def set_kb_active_index_version(
        self,
        tenant_id: str,
        kb_id: str,
        active_index_version: str | None,
        *,
        updated_at: datetime,
    ) -> KBRecord | None: ...

    async def get_kb_index_version(
        self, tenant_id: str, kb_id: str, index_version: str
    ) -> KBIndexVersionRecord | None: ...

    async def list_kb_index_versions(
        self,
        tenant_id: str,
        kb_id: str,
        *,
        status: KBIndexStatus | None = None,
    ) -> tuple[KBIndexVersionRecord, ...]: ...

    async def upsert_kb_index_version(
        self, record: KBIndexVersionRecord
    ) -> KBIndexVersionRecord: ...

    async def update_kb_index_version_status(
        self,
        tenant_id: str,
        kb_id: str,
        index_version: str,
        status: KBIndexStatus,
        *,
        updated_at: datetime,
    ) -> KBIndexVersionRecord | None: ...


class PolicyEnginePort(Protocol):
    async def authorize(
        self,
        ctx: SecurityContext,
        action: str,
        resource: str,
        attrs: Mapping[str, Any] | None = None,
    ) -> bool: ...


class AuditLogPort(Protocol):
    async def append(self, ctx: SecurityContext | None, event: Mapping[str, Any]) -> None: ...

    async def persist(self, ctx: SecurityContext | None, event: Mapping[str, Any]) -> None: ...
