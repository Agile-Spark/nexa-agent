from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass, field
from datetime import datetime
from enum import StrEnum
from typing import Any

# Canonical UUID text round-trips through the legacy API's UUID path parameters.
LEGACY_USER_ID_PATTERN = r"^[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}$"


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


@dataclass(frozen=True, slots=True)
class TenantRecord:
    tenant_id: str
    name: str
    status: str
    created_at: datetime
    updated_at: datetime


@dataclass(frozen=True, slots=True)
class PrincipalRecord:
    tenant_id: str
    principal_id: str
    principal_kind: PrincipalKind
    username: str
    username_key: str
    password_hash: str = field(repr=False)
    roles: frozenset[str]
    scopes: frozenset[str]
    allowed_kb_ids: frozenset[str]
    attributes: Mapping[str, Any]
    status: str
    created_at: datetime
    updated_at: datetime


@dataclass(frozen=True, slots=True)
class AuthSessionRecord:
    tenant_id: str
    token_digest: str = field(repr=False)
    principal_id: str
    csrf_token: str = field(repr=False)
    created_at: datetime
    last_seen_at: datetime
    expires_at: datetime
    revoked_at: datetime | None = None
    principal: PrincipalRecord | None = None


@dataclass(frozen=True, slots=True)
class PolicyRecord:
    tenant_id: str
    policy_version: str
    rules: Mapping[str, Any]
    active: bool
    created_at: datetime
    updated_at: datetime


@dataclass(frozen=True, slots=True)
class IssuedAuthSession:
    token: str = field(repr=False)
    csrf_token: str = field(repr=False)
    token_digest: str = field(repr=False)
    security_context: SecurityContext
    username: str
