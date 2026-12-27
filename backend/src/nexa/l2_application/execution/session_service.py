from uuid import uuid4

from nexa.contracts.errors import ResourceNotFoundError
from nexa.contracts.ports.runstore import RunStorePort
from nexa.contracts.run import ChatSessionRecord
from nexa.contracts.security import SecurityContext


class SessionService:
    def __init__(self, run_store: RunStorePort):
        self.run_store = run_store

    async def ensure_session(
        self, ctx: SecurityContext, session_id: str | None = None
    ) -> ChatSessionRecord:
        if session_id is None:
            return ChatSessionRecord(ctx.tenant_id, f"sess_{uuid4().hex[:24]}", ctx.principal_id)
        session = await self.run_store.get_session(ctx.tenant_id, session_id)
        if session is None or session.principal_id != ctx.principal_id:
            raise ResourceNotFoundError("session not found")
        return session
