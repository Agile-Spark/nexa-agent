# ruff: noqa: E501,E701,E702,E401,E402,F401,F403,F405,I001
from __future__ import annotations
from uuid import uuid4
from nexa.contracts.errors import ResourceNotFoundError
from nexa.contracts.ports.runstore import RunStorePort
from nexa.contracts.run import ChatSessionRecord


class SessionService:
    def __init__(self, run_store: RunStorePort):
        self.run_store = run_store

    async def ensure_session(self, ctx, session_id: str | None = None) -> ChatSessionRecord:
        session_id = session_id or f"sess_{uuid4().hex[:24]}"
        existing = await self.run_store.get_session(ctx.tenant_id, session_id)
        if existing and existing.principal_id != ctx.principal_id:
            raise ResourceNotFoundError("session not found")
        return existing or await self.run_store.ensure_session(
            ChatSessionRecord(ctx.tenant_id, session_id, ctx.principal_id)
        )
