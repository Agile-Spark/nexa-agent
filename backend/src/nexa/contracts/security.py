from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from enum import StrEnum


class PrincipalKind(StrEnum):
    USER = "user"
    SERVICE = "service"
    SYSTEM = "system"


@dataclass(frozen=True, slots=True)
class DataScope:
    tenant_id: str
    kb_ids: frozenset[str] = frozenset()
    resource_ids: frozenset[str] = frozenset()


@dataclass(frozen=True, slots=True)
class SecurityContext:
    tenant_id: str
    principal_id: str
    actor_id: str
    roles: frozenset[str]
    scopes: frozenset[str]
    allowed_kb_ids: frozenset[str]
    request_id: str
    issued_at: datetime
    expires_at: datetime
    principal_kind: PrincipalKind = PrincipalKind.USER
