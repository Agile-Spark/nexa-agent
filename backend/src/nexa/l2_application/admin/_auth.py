from __future__ import annotations

from collections.abc import Awaitable, Callable, Mapping
from dataclasses import replace
from datetime import UTC, datetime
from typing import Any
from uuid import uuid4

from nexa.contracts.errors import (
    ActiveReferencesError,
    AuthorizationError,
    ResourceNotFoundError,
    VersionConflict,
)
from nexa.contracts.ports.control import AuditLogPort, ControlStorePort, PolicyEnginePort
from nexa.contracts.run import validate_persistable_string
from nexa.contracts.security import SecurityContext

_DENIAL_ERRORS = (
    AuthorizationError,
    VersionConflict,
    ActiveReferencesError,
    ResourceNotFoundError,
)


def utc_now() -> datetime:
    return datetime.now(UTC)


def require_id(value: str, name: str) -> str:
    validate_persistable_string(value)
    if not value.strip():
        raise ValueError(f"{name} must be non-empty")
    return value


async def write_audit(
    audit_log: AuditLogPort,
    ctx: SecurityContext,
    *,
    action: str,
    target: str,
    result: str,
    payload: Mapping[str, Any] | None = None,
) -> None:
    await audit_log.append(
        ctx,
        {
            "audit_id": uuid4().hex,
            "tenant_id": ctx.tenant_id,
            "principal_id": ctx.principal_id,
            "actor_id": ctx.actor_id,
            "action": action,
            "target": target,
            "result": result,
            "request_id": ctx.request_id,
            "payload_jsonb": dict(payload or {}),
        },
    )


async def authorize_admin(
    control_store: ControlStorePort,
    policy_engine: PolicyEnginePort,
    audit_log: AuditLogPort,
    ctx: SecurityContext,
    *,
    action: str,
    resource: str,
    attrs: Mapping[str, Any],
    audit_action: str,
    target: str,
) -> SecurityContext:
    principal = await control_store.get_principal(ctx.tenant_id, ctx.principal_id)
    reason = None
    effective = ctx
    if principal is None or principal.status != "active":
        reason = "principal_inactive"
    else:
        effective = replace(
            ctx,
            roles=principal.roles,
            scopes=principal.scopes,
            allowed_kb_ids=principal.allowed_kb_ids,
            principal_kind=principal.principal_kind,
        )
        if not await policy_engine.authorize(effective, action, resource, attrs):
            reason = "authorization_denied"
    if reason is not None:
        await write_audit(
            audit_log,
            ctx,
            action=audit_action,
            target=target,
            result="denied",
            payload={"reason": reason, **dict(attrs)},
        )
        raise AuthorizationError("authorization denied")
    return effective


async def run_admin_write[T](
    control_store: ControlStorePort,
    tenant_id: str,
    fn: Callable[[], Awaitable[T]],
) -> T:
    denied: list[Exception] = []

    async def body(_store: ControlStorePort) -> T | None:
        try:
            return await fn()
        except _DENIAL_ERRORS as exc:
            denied.append(exc)
            return None

    result = await control_store.run_in_control_write(tenant_id, body)
    if denied:
        raise denied[0]
    return result  # type: ignore[return-value]
