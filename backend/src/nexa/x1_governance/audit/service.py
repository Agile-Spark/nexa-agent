from collections.abc import Mapping
from typing import Any
from uuid import uuid4

from nexa.contracts.ports.control import AuditLogPort
from nexa.contracts.security import SecurityContext


class AuditService:
    def __init__(self, log: AuditLogPort) -> None:
        self._log = log

    async def append(
        self,
        ctx: SecurityContext | None,
        action: str,
        target: str,
        result: str,
        payload: Mapping[str, Any] | None = None,
        *,
        tenant_id: str | None = None,
        request_id: str | None = None,
    ) -> None:
        if ctx is None and not tenant_id:
            raise ValueError("Audit events without a context require a tenant ID.")
        await self._log.append(
            ctx,
            {
                "audit_id": uuid4().hex,
                "tenant_id": ctx.tenant_id if ctx else tenant_id,
                "principal_id": ctx.principal_id if ctx else None,
                "actor_id": ctx.actor_id if ctx else None,
                "action": action,
                "target": target,
                "result": result,
                "request_id": ctx.request_id if ctx else request_id,
                "payload_jsonb": dict(payload or {}),
            },
        )
