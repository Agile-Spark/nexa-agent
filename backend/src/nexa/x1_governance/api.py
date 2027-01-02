from __future__ import annotations

import asyncio
import hashlib
import hmac
import re
import secrets
from collections.abc import Mapping
from dataclasses import replace
from datetime import datetime, timedelta
from typing import Any, Literal, overload
from uuid import uuid4

from nexa.contracts.errors import (
    AccountConflictError,
    AuthenticationError,
    AuthorizationError,
    LastAdminProtectedError,
    ResourceNotFoundError,
)
from nexa.contracts.ports.control import AuditLogPort, ControlStorePort, PolicyEnginePort
from nexa.contracts.security import (
    LEGACY_USER_ID_PATTERN,
    AuthSessionRecord,
    IssuedAuthSession,
    PrincipalKind,
    PrincipalRecord,
    SecurityContext,
)
from nexa.x1_governance.audit.service import AuditService
from nexa.x1_governance.identity.clock import Clock, SystemClock
from nexa.x1_governance.identity.names import UsernameError, normalize_username
from nexa.x1_governance.identity.passwords import (
    PasswordError,
    hash_password,
    verify_dummy,
    verify_password,
)
from nexa.x1_governance.identity.roles import DEFAULT_ROLE_SCOPES
from nexa.x1_governance.policy.engine import BoundPolicyAuthorizer, PolicyEngine

IDLE_TIMEOUT = timedelta(minutes=30)
ABSOLUTE_TIMEOUT = timedelta(hours=8)
TOKEN_BYTES = 32


def token_digest(token: str) -> str:
    return hashlib.sha256(token.encode("utf-8")).hexdigest()


def _context(
    principal: PrincipalRecord,
    now: datetime,
    expires_at: datetime,
    request_id: str | None,
) -> SecurityContext:
    return SecurityContext(
        tenant_id=principal.tenant_id,
        principal_id=principal.principal_id,
        actor_id=principal.principal_id,
        roles=principal.roles,
        scopes=principal.scopes,
        allowed_kb_ids=principal.allowed_kb_ids,
        request_id=request_id or uuid4().hex,
        issued_at=now,
        expires_at=expires_at,
        principal_kind=principal.principal_kind,
    )


class X1GovernanceFacade:
    def __init__(
        self,
        store: ControlStorePort,
        policy: PolicyEnginePort,
        audit_log: AuditLogPort,
        *,
        default_tenant_id: str = "default",
        legacy_user_ids: bool = False,
        clock: Clock | None = None,
    ) -> None:
        self._store = store
        self._policy = policy
        self._audit = AuditService(audit_log)
        self._clock = clock or SystemClock()
        self.default_tenant_id = default_tenant_id
        self._legacy_user_ids = legacy_user_ids

    def _supports_user(self, principal: PrincipalRecord) -> bool:
        return principal.principal_kind is PrincipalKind.USER and (
            not self._legacy_user_ids
            or re.fullmatch(LEGACY_USER_ID_PATTERN, principal.principal_id) is not None
        )

    async def authenticate(
        self, tenant_id: str, username: str, password: str, *, request_id: str | None = None
    ) -> IssuedAuthSession:
        tenant = await self._store.get_tenant(tenant_id)
        try:
            _, key = normalize_username(username)
        except UsernameError:
            key = ""
        principal = (
            await self._store.get_principal_by_username_key(tenant_id, key)
            if tenant and tenant["status"] == "active" and key
            else None
        )
        if principal is None:
            await asyncio.to_thread(verify_dummy, password)
        elif await asyncio.to_thread(verify_password, principal.password_hash, password):

            async def issue(store: ControlStorePort) -> IssuedAuthSession | None:
                tenant = await store.get_tenant(tenant_id)
                fresh = await store.get_principal(tenant_id, principal.principal_id)
                if (
                    tenant is None
                    or tenant["status"] != "active"
                    or fresh is None
                    or fresh.status != "active"
                    or not self._supports_user(fresh)
                    or fresh.password_hash != principal.password_hash
                ):
                    return None
                now = self._clock.now()
                token = secrets.token_urlsafe(TOKEN_BYTES)
                csrf_token = secrets.token_urlsafe(TOKEN_BYTES)
                session = AuthSessionRecord(
                    tenant_id,
                    token_digest(token),
                    fresh.principal_id,
                    csrf_token,
                    now,
                    now,
                    now + ABSOLUTE_TIMEOUT,
                )
                context = _context(fresh, now, now + IDLE_TIMEOUT, request_id)
                await store.create_auth_session(session)
                await self.audit(context, "login", fresh.principal_id, "ok")
                return IssuedAuthSession(
                    token, csrf_token, session.token_digest, context, fresh.username
                )

            issued = await self._store.run_in_account_lock(tenant_id, issue)
            if issued is not None:
                return issued

        if tenant is not None:
            await self._audit.append(
                None, "login", "auth:login", "denied", tenant_id=tenant_id, request_id=request_id
            )
        raise AuthenticationError("用户名或密码不正确。")

    @overload
    async def issue_context(
        self,
        token: str,
        *,
        request_id: str | None = None,
        touch: bool = False,
        with_session: Literal[False] = False,
    ) -> SecurityContext: ...

    @overload
    async def issue_context(
        self,
        token: str,
        *,
        request_id: str | None = None,
        touch: bool = False,
        with_session: Literal[True],
    ) -> IssuedAuthSession: ...

    async def issue_context(
        self,
        token: str,
        *,
        request_id: str | None = None,
        touch: bool = False,
        with_session: bool = False,
    ) -> SecurityContext | IssuedAuthSession:
        session = (
            await self._store.get_auth_session_by_digest(token_digest(token)) if token else None
        )
        now = self._clock.now()
        if (
            session is None
            or session.revoked_at is not None
            or session.principal is None
            or session.principal.status != "active"
            or (self._legacy_user_ids and not self._supports_user(session.principal))
        ):
            raise AuthenticationError("未登录或登录已失效。")
        absolute_end = min(session.expires_at, session.created_at + ABSOLUTE_TIMEOUT)
        expires_at = min(absolute_end, session.last_seen_at + IDLE_TIMEOUT)
        if now >= expires_at:
            raise AuthenticationError("登录已过期。")
        if touch:
            await self._store.touch_auth_session(session.tenant_id, session.token_digest, now)
            expires_at = min(absolute_end, max(now, session.last_seen_at) + IDLE_TIMEOUT)
        context = _context(session.principal, now, expires_at, request_id)
        if with_session:
            return IssuedAuthSession(
                token,
                session.csrf_token,
                session.token_digest,
                context,
                session.principal.username,
            )
        return context

    async def touch_session(self, ctx: SecurityContext, digest: str) -> None:
        await self.touch_session_by_digest(ctx.tenant_id, digest)

    async def touch_session_by_digest(self, tenant_id: str, digest: str) -> None:
        await self._store.touch_auth_session(tenant_id, digest, self._clock.now())

    async def revoke_principal_sessions(self, tenant_id: str, principal_id: str) -> None:
        await self._store.run_in_account_lock(
            tenant_id,
            lambda store: store.revoke_principal_sessions(
                tenant_id, principal_id, self._clock.now()
            ),
        )

    async def logout(
        self, token: str, *, request_id: str | None = None, tenant_id: str | None = None
    ) -> None:
        ctx = await self.issue_context(token, request_id=request_id)
        if tenant_id is not None and ctx.tenant_id != tenant_id:
            raise AuthenticationError("未登录或登录已失效。")

        async def revoke(store: ControlStorePort) -> None:
            await store.revoke_auth_session(ctx.tenant_id, token_digest(token), self._clock.now())
            await self.audit(ctx, "logout", ctx.principal_id, "ok")

        await self._store.run_in_account_lock(ctx.tenant_id, revoke)

    @staticmethod
    def csrf_matches(expected: str, presented: str | None) -> bool:
        return bool(presented) and hmac.compare_digest(expected.encode(), presented.encode())

    async def authorize(
        self,
        ctx: SecurityContext,
        action: str,
        resource: str,
        attrs: Mapping[str, Any] | None = None,
    ) -> bool:
        return await self._policy.authorize(ctx, action, resource, attrs)

    async def snapshot_authorizer(self, ctx: SecurityContext) -> BoundPolicyAuthorizer:
        if not isinstance(self._policy, PolicyEngine):
            raise TypeError("policy engine cannot snapshot authorization")
        return await self._policy.snapshot_authorizer(ctx)

    async def audit(
        self,
        ctx: SecurityContext,
        action: str,
        target: str,
        result: str,
        payload: Mapping[str, Any] | None = None,
    ) -> None:
        await self._audit.append(ctx, action, target, result, payload)

    async def _new_user(
        self, tenant_id: str, username: str, password: str, role: str
    ) -> PrincipalRecord:
        if role not in DEFAULT_ROLE_SCOPES:
            raise AccountConflictError("角色只能是 employee 或 admin。")
        try:
            display, key = normalize_username(username)
            password_hash = await asyncio.to_thread(hash_password, password)
        except (UsernameError, PasswordError) as exc:
            raise AccountConflictError(str(exc)) from exc
        now = self._clock.now()
        return PrincipalRecord(
            tenant_id,
            str(uuid4()),
            PrincipalKind.USER,
            display,
            key,
            password_hash,
            frozenset({role}),
            DEFAULT_ROLE_SCOPES[role],
            frozenset(),
            {},
            "active",
            now,
            now,
        )

    async def bootstrap_admin(self, *, username: str, password: str) -> str:
        tenant_id = self.default_tenant_id
        record = await self._new_user(tenant_id, username, password, "admin")

        async def bootstrap(store: ControlStorePort) -> str:
            if await store.count_principals(tenant_id):
                raise AccountConflictError("系统已初始化，不能重复创建首位管理员。")
            await store.create_principal(record)
            context = _context(record, record.created_at, record.created_at, None)
            await self.audit(context, "bootstrap_admin", record.principal_id, "ok")
            return record.principal_id

        return await self._store.run_in_account_lock(tenant_id, bootstrap)

    async def list_principals(
        self, tenant_id: str, *, limit: int, offset: int
    ) -> tuple[tuple[PrincipalRecord, ...], int]:
        return await self._store.list_principals(tenant_id, limit=limit, offset=offset)

    async def _require_admin(self, store: ControlStorePort, ctx: SecurityContext) -> None:
        fresh = await store.get_principal(ctx.tenant_id, ctx.principal_id)
        if fresh is not None and fresh.status == "active":
            current = replace(
                ctx, roles=fresh.roles, scopes=fresh.scopes, allowed_kb_ids=fresh.allowed_kb_ids
            )
            if await self.authorize(current, "admin:access", "api:admin"):
                return
        raise AuthorizationError("需要系统管理员权限。")

    async def create_principal(
        self, ctx: SecurityContext, *, username: str, role: str, password: str
    ) -> PrincipalRecord:
        record = await self._new_user(ctx.tenant_id, username, password, role)

        async def create(store: ControlStorePort) -> PrincipalRecord:
            await self._require_admin(store, ctx)
            created = await store.create_principal(record)
            await self.audit(ctx, "create_user", record.principal_id, "ok")
            return created

        return await self._store.run_in_account_lock(ctx.tenant_id, create)

    async def patch_principal(
        self,
        ctx: SecurityContext,
        principal_id: str,
        *,
        enabled: bool | None = None,
        role: str | None = None,
    ) -> PrincipalRecord:
        if enabled is None and role is None:
            raise AccountConflictError("至少提供 enabled 或 role。")
        if role is not None and role not in DEFAULT_ROLE_SCOPES:
            raise AccountConflictError("角色只能是 employee 或 admin。")

        async def patch(store: ControlStorePort) -> PrincipalRecord | None:
            await self._require_admin(store, ctx)
            target = await store.get_principal(ctx.tenant_id, principal_id)
            if target is None or not self._supports_user(target):
                raise ResourceNotFoundError("账号不存在。")
            status = target.status if enabled is None else ("active" if enabled else "disabled")
            was_admin = "admin" in target.roles
            is_admin = was_admin if role is None else role == "admin"
            now = self._clock.now()
            roles = scopes = None
            if role is not None:
                # The legacy UI edits the built-in role, leaving custom grants in place.
                roles = (target.roles - DEFAULT_ROLE_SCOPES.keys()) | {role}
                legacy_scopes = set().union(
                    *(DEFAULT_ROLE_SCOPES.get(old_role, ()) for old_role in target.roles)
                )
                scopes = (target.scopes - legacy_scopes) | DEFAULT_ROLE_SCOPES[role]
            proposed = replace(
                target,
                status=status,
                roles=target.roles if roles is None else roles,
                scopes=target.scopes if scopes is None else scopes,
            )

            async def can_manage(user: PrincipalRecord) -> bool:
                if user.status != "active":
                    return False
                return await self.authorize(
                    _context(user, now, now + IDLE_TIMEOUT, ctx.request_id),
                    "admin:access",
                    "api:admin",
                )

            if not await can_manage(proposed):
                for user in await store.list_active_users(ctx.tenant_id):
                    if user.principal_id != principal_id and await can_manage(user):
                        break
                else:
                    await self.audit(ctx, "patch_user", principal_id, "last_admin")
                    return None

            updated = await store.update_principal(
                ctx.tenant_id,
                principal_id,
                status=status,
                roles=roles,
                scopes=scopes,
                updated_at=now,
            )
            if updated is None:
                raise ResourceNotFoundError("账号不存在。")
            if enabled is False or (is_admin and not was_admin):
                await store.revoke_principal_sessions(ctx.tenant_id, principal_id, now)
            await self.audit(ctx, "patch_user", principal_id, "ok")
            return updated

        updated = await self._store.run_in_account_lock(ctx.tenant_id, patch)
        if updated is None:
            raise LastAdminProtectedError("不能停用或降级最后一个可用管理员。")
        return updated

    async def reset_password(
        self, ctx: SecurityContext, principal_id: str, *, new_password: str
    ) -> None:
        try:
            password_hash = await asyncio.to_thread(hash_password, new_password)
        except PasswordError as exc:
            raise AccountConflictError(str(exc)) from exc

        async def reset(store: ControlStorePort) -> None:
            await self._require_admin(store, ctx)
            target = await store.get_principal(ctx.tenant_id, principal_id)
            if target is None or not self._supports_user(target):
                raise ResourceNotFoundError("账号不存在。")
            now = self._clock.now()
            if (
                await store.update_principal(
                    ctx.tenant_id, principal_id, password_hash=password_hash, updated_at=now
                )
                is None
            ):
                raise ResourceNotFoundError("账号不存在。")
            await store.revoke_principal_sessions(ctx.tenant_id, principal_id, now)
            await self.audit(ctx, "reset_password", principal_id, "ok")

        await self._store.run_in_account_lock(ctx.tenant_id, reset)
