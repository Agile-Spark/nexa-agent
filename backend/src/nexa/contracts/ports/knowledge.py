from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import Any, Literal, Protocol

from ..model import Usage
from ..security import SecurityContext

SearchMode = Literal["hybrid", "dense", "sparse"]


class KnowledgeModelBudget(Protocol):
    def model_call(self) -> None: ...
    def record_usage(self, usage: Usage) -> None: ...


class KnowledgeIndexPort(Protocol):
    async def search(
        self,
        ctx: SecurityContext,
        kb_ids: tuple[str, ...],
        query: str,
        index_versions: Mapping[str, str] | None = None,
        top_k: int = 10,
        *,
        mode: SearchMode = "hybrid",
        category: str = "",
        doc_ids: Sequence[str] | None = None,
        run_id: str | None = None,
        model_budget: KnowledgeModelBudget | None = None,
    ) -> Sequence[Mapping[str, Any]]: ...

    async def recheck_evidence(
        self,
        ctx: SecurityContext,
        kb_ids: tuple[str, ...],
        hits: Sequence[Mapping[str, Any]],
        *,
        index_versions: Mapping[str, str] | None = None,
    ) -> Sequence[Mapping[str, Any]]:
        """Refresh hits that still match an original query scope."""
        ...

    async def confirm_delivery(
        self,
        ctx: SecurityContext,
        kb_ids: tuple[str, ...],
        hits: Sequence[Mapping[str, Any]],
        *,
        index_versions: Mapping[str, str],
        run_id: str,
        cited_chunk_ids: Sequence[str],
    ) -> Sequence[Mapping[str, Any]]:
        """Lock and refresh deliverable evidence, auditing it in the terminal transaction."""
        ...

    async def list_documents(
        self,
        ctx: SecurityContext,
        kb_ids: tuple[str, ...],
        *,
        index_versions: Mapping[str, str] | None = None,
        category: str = "",
        doc_ids: Sequence[str] | None = None,
        title_keywords: Sequence[str] = (),
        run_id: str | None = None,
    ) -> Sequence[Mapping[str, Any]]: ...

    async def resolve_titles(
        self,
        ctx: SecurityContext,
        kb_ids: tuple[str, ...],
        titles: Sequence[str],
        *,
        index_versions: Mapping[str, str] | None = None,
        category: str = "",
        run_id: str | None = None,
    ) -> Sequence[str]: ...


class KnowledgeReadPort(Protocol):
    """Read a single physical index bound by composition to a tenant and KB."""

    async def retrieve(
        self,
        query: str,
        top_k: int,
        *,
        mode: SearchMode,
        embedding: Sequence[float] | None,
        category: str,
        doc_ids: Sequence[str] | None,
    ) -> list[dict[str, Any]]: ...

    async def documents(
        self, *, category: str, doc_ids: Sequence[str] | None
    ) -> list[dict[str, Any]]: ...

    async def lock_documents(self, doc_ids: Sequence[str]) -> list[dict[str, Any]]:
        """Hold current indexed documents through the terminal transaction."""
        ...

    async def lock_chunks(self, chunk_ids: Sequence[str]) -> list[dict[str, Any]]:
        """Hold current vector passages through the terminal transaction."""
        ...


class KnowledgeAdminPort(Protocol):
    async def list_kbs(self, ctx: SecurityContext) -> Sequence[Mapping[str, Any]]: ...
    async def get_active_index_version(self, ctx: SecurityContext, kb_id: str) -> str: ...
