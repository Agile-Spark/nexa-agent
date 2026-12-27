"""兼容需要同步调用的存量会话入口。"""

from __future__ import annotations

from dataclasses import dataclass
from uuid import UUID

from nexa.composition.wiring import build_legacy_governance
from nexa.contracts.security import IssuedAuthSession
from nexa.x1_governance.api import ABSOLUTE_TIMEOUT as ABSOLUTE_TIMEOUT
from nexa.x1_governance.api import IDLE_TIMEOUT as IDLE_TIMEOUT
from nexa.x1_governance.api import TOKEN_BYTES as TOKEN_BYTES
from nexa.x1_governance.api import token_digest as token_digest
from rag_agent.identity.clock import Clock, SystemClock
from rag_agent.identity.compat import run_identity
from rag_agent.identity.errors import UnauthorizedError
from rag_agent.identity.principal import Principal


@dataclass(frozen=True, slots=True)
class IssuedSession:
    token: str
    csrf_token: str
    principal: Principal


def compatibility_principal(issued: IssuedAuthSession) -> Principal:
    ctx = issued.security_context
    return Principal(
        user_id=UUID(ctx.principal_id),
        username=issued.username,
        role="admin" if "admin" in ctx.roles else "employee",
        csrf_token=issued.csrf_token,
        token_digest=issued.token_digest,
    )


class AuthSessionService:
    def __init__(self, database_url: str, schema: str, *, clock: Clock | None = None) -> None:
        self._clock = clock or SystemClock()
        self._x1 = build_legacy_governance(database_url, schema, clock=self._clock)

    def login(self, username_key: str, password: str) -> IssuedSession:
        issued = run_identity(
            self._x1.authenticate(self._x1.default_tenant_id, username_key, password)
        )
        return IssuedSession(issued.token, issued.csrf_token, compatibility_principal(issued))

    def resolve(self, token: str, *, touch: bool) -> Principal:
        issued = run_identity(self._x1.issue_context(token, touch=touch, with_session=True))
        if issued.security_context.tenant_id != self._x1.default_tenant_id:
            raise UnauthorizedError("未登录或登录已失效。")
        return compatibility_principal(issued)

    def touch(self, token_digest: str) -> None:
        run_identity(self._x1.touch_session_by_digest(self._x1.default_tenant_id, token_digest))

    def csrf_matches(self, principal: Principal, presented: str | None) -> bool:
        return self._x1.csrf_matches(principal.csrf_token, presented)

    def logout(self, token: str) -> None:
        try:
            run_identity(self._x1.logout(token, tenant_id=self._x1.default_tenant_id))
        except UnauthorizedError:
            return

    def revoke_user(self, user_id: UUID) -> None:
        run_identity(self._x1.revoke_principal_sessions(self._x1.default_tenant_id, str(user_id)))
