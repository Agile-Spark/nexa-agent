from __future__ import annotations

from collections.abc import Mapping
from typing import Any, Protocol

from ..security import SecurityContext


class ControlStorePort(Protocol):
    async def get_tenant(self, tenant_id: str) -> Mapping[str, Any]: ...


class PolicyEnginePort(Protocol):
    async def authorize(
        self,
        ctx: SecurityContext,
        action: str,
        resource: str,
        attrs: Mapping[str, Any] | None = None,
    ) -> bool: ...


class AuditLogPort(Protocol):
    async def append(self, ctx: SecurityContext, event: Mapping[str, Any]) -> None: ...
