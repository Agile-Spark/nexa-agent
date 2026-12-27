"""兼容需要同步调用的存量账号管理入口。"""

from __future__ import annotations

from datetime import timedelta
from typing import Any
from uuid import UUID, uuid4

from nexa.composition.wiring import build_legacy_governance
from nexa.contracts.security import PrincipalRecord, SecurityContext
from rag_agent.identity.clock import Clock, SystemClock
from rag_agent.identity.compat import run_identity
from rag_agent.identity.principal import Principal

ROLES = ("employee", "admin")


def public_user(record: PrincipalRecord) -> dict[str, Any]:
    return {
        "id": record.principal_id,
        "username": record.username,
        "role": "admin" if "admin" in record.roles else "employee",
        "enabled": record.status == "active",
    }


class AccountService:
    def __init__(self, database_url: str, schema: str, *, clock: Clock | None = None) -> None:
        self._clock = clock or SystemClock()
        self._x1 = build_legacy_governance(database_url, schema, clock=self._clock)

    def _actor(self, actor: Principal, request_id: str | None) -> SecurityContext:
        now = self._clock.now()
        return SecurityContext(
            tenant_id=self._x1.default_tenant_id,
            principal_id=str(actor.user_id),
            actor_id=str(actor.user_id),
            roles=frozenset({actor.role}),
            scopes=frozenset(),
            allowed_kb_ids=frozenset(),
            request_id=request_id or uuid4().hex,
            issued_at=now,
            expires_at=now + timedelta(minutes=30),
        )

    def list_users(self, *, page: int = 1, page_size: int = 50) -> dict[str, Any]:
        page = max(page, 1)
        page_size = min(max(page_size, 1), 200)
        items, total = run_identity(
            self._x1.list_principals(
                self._x1.default_tenant_id,
                limit=page_size,
                offset=(page - 1) * page_size,
            )
        )
        return {
            "items": [public_user(item) for item in items],
            "total": total,
            "page": page,
            "page_size": page_size,
        }

    def create_user(
        self,
        actor: Principal,
        *,
        username: str,
        role: str,
        password: str,
        request_id: str | None = None,
    ) -> dict[str, Any]:
        return public_user(
            run_identity(
                self._x1.create_principal(
                    self._actor(actor, request_id), username=username, role=role, password=password
                )
            )
        )

    def patch_user(
        self,
        actor: Principal,
        user_id: UUID,
        *,
        enabled: bool | None = None,
        role: str | None = None,
        request_id: str | None = None,
    ) -> dict[str, Any]:
        return public_user(
            run_identity(
                self._x1.patch_principal(
                    self._actor(actor, request_id), str(user_id), enabled=enabled, role=role
                )
            )
        )

    def reset_password(
        self,
        actor: Principal,
        user_id: UUID,
        *,
        new_password: str,
        request_id: str | None = None,
    ) -> None:
        run_identity(
            self._x1.reset_password(
                self._actor(actor, request_id), str(user_id), new_password=new_password
            )
        )
