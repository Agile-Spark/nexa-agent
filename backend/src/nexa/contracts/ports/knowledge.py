from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import Any, Protocol

from ..security import SecurityContext


class KnowledgeIndexPort(Protocol):
    async def search(
        self,
        ctx: SecurityContext,
        kb_ids: tuple[str, ...],
        query: str,
        index_versions: Mapping[str, str] | None = None,
        top_k: int = 10,
    ) -> Sequence[Mapping[str, Any]]: ...


class KnowledgeAdminPort(Protocol):
    async def list_kbs(self, ctx: SecurityContext) -> Sequence[Mapping[str, Any]]: ...
    async def get_active_index_version(self, ctx: SecurityContext, kb_id: str) -> str: ...
