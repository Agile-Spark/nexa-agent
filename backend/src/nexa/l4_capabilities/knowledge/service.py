from __future__ import annotations

from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import replace
from typing import Any

from nexa.contracts.errors import AuthorizationError, ModelGatewayError, ModelUnavailableError
from nexa.contracts.model import EmbedRequest, EmbedResponse, RerankRequest, RerankResponse, Usage
from nexa.contracts.ports.control import ControlStorePort, PolicyEnginePort
from nexa.contracts.ports.knowledge import KnowledgeModelBudget, KnowledgeReadPort, SearchMode
from nexa.contracts.ports.model_gateway import ModelGatewayPort, observe_model_attempts
from nexa.contracts.security import SecurityContext
from nexa.x1_governance.audit.service import AuditService


async def _model_call[
    Request: (EmbedRequest, RerankRequest),
    Response: (EmbedResponse, RerankResponse),
](
    invoke: Callable[[Request], Awaitable[Response]],
    request: Request,
    budget: KnowledgeModelBudget | None,
) -> Response:
    if budget is None:
        return await invoke(request)

    budget.model_call()
    observed = False

    def record(usage: Usage) -> None:
        nonlocal observed
        observed = True
        budget.record_usage(usage)

    def on_attempt() -> None:
        # The first attempt was reserved before invoking the gateway.
        if observed:
            budget.model_call()

    with observe_model_attempts(request, record, on_attempt=on_attempt):
        response = await invoke(request)
    if not observed:
        budget.record_usage(response.usage)
    return response


def _refresh_hit(hit: Mapping[str, Any], doc: Mapping[str, Any]) -> dict[str, Any]:
    title, category = doc["title"], doc["category"]
    return {
        **hit,
        "title": title,
        "category": category,
        "metadata": {**hit.get("metadata", {}), "title": title, "category": category},
    }


def _scope_matches(scope: Mapping[str, Any], doc: Mapping[str, Any]) -> bool:
    category, doc_ids = scope["category"], scope.get("doc_ids")
    return (
        (not category or category == doc["category"])
        and (doc_ids is None or doc["doc_id"] in doc_ids)
        and all(word in doc["title"] for word in scope.get("title_keywords", ()))
    )


def _vector_chunk_id(hit: Mapping[str, Any]) -> str | None:
    chunk_id = hit.get("chunk_id")
    if not isinstance(chunk_id, str) or chunk_id.endswith(":meta"):
        return None
    return chunk_id


def _hit_page(hit: Mapping[str, Any]) -> Any:
    metadata = hit.get("metadata") or {}
    return metadata.get("page", hit.get("page"))


def _chunks_match(hits: Sequence[Mapping[str, Any]], chunks: Sequence[Mapping[str, Any]]) -> bool:
    current: dict[str, Mapping[str, Any]] = {}
    for chunk in chunks:
        chunk_id = chunk["chunk_id"]
        if chunk_id in current:
            return False
        current[chunk_id] = chunk
    for hit in hits:
        chunk_id = _vector_chunk_id(hit)
        if chunk_id is None:
            continue
        chunk = current.get(chunk_id)
        if (
            chunk is None
            or chunk.get("doc_id") != hit["doc_id"]
            or chunk.get("text") != hit["text"]
            or chunk.get("page") != _hit_page(hit)
            or (
                hit.get("chunk_index") is not None
                and chunk.get("chunk_index") != hit.get("chunk_index")
            )
        ):
            return False
    return True


def _refresh_evidence(
    hits: Sequence[Mapping[str, Any]], documents: Sequence[Mapping[str, Any]]
) -> list[dict[str, Any]]:
    current = {doc["doc_id"]: doc for doc in documents}
    valid = []
    for hit in hits:
        doc = current.get(hit["doc_id"])
        scopes = hit.get("evidence_scopes") or (hit.get("evidence_scope"),)
        if doc is None or not any(scope and _scope_matches(scope, doc) for scope in scopes):
            continue
        refreshed = _refresh_hit(hit, doc)
        if any(scope and "title_keywords" in scope for scope in scopes):
            refreshed["text"] = f"文档标题：{doc['title']}；类别：{doc['category']}"
        valid.append(refreshed)
    return valid


class KnowledgeService:
    def __init__(
        self,
        reader: KnowledgeReadPort,
        policy: PolicyEnginePort,
        model_gateway: ModelGatewayPort | None,
        *,
        tenant_id: str,
        kb_id: str,
        embedding_model: str,
        embedding_dim: int = 1024,
        rerank_model: str | None = None,
        audit: AuditService | None = None,
        control_store: ControlStorePort | None = None,
    ) -> None:
        self._reader = reader
        self._policy = policy
        self._model_gateway = model_gateway
        self._tenant_id = tenant_id
        self._kb_id = kb_id
        self._embedding_model = embedding_model
        self._embedding_dim = embedding_dim
        self._rerank_model = rerank_model
        self._audit = audit
        self._control_store = control_store

    async def _delivery_context(self, ctx: SecurityContext) -> SecurityContext:
        if self._control_store is None:
            return ctx
        principal = await self._control_store.get_principal(ctx.tenant_id, ctx.principal_id)
        if principal is None or principal.status != "active":
            raise AuthorizationError("knowledge index is not accessible")
        return replace(
            ctx,
            principal_kind=principal.principal_kind,
            roles=principal.roles,
            scopes=principal.scopes,
            allowed_kb_ids=principal.allowed_kb_ids,
        )

    async def _authorize(
        self,
        ctx: SecurityContext,
        kb_ids: tuple[str, ...],
        index_versions: Mapping[str, str] | None,
    ) -> None:
        kb_id = self._kb_id
        if (
            ctx.tenant_id != self._tenant_id
            or kb_id not in ctx.allowed_kb_ids
            or any(requested != kb_id for requested in kb_ids)
            or any(
                key not in {kb_id, "default"} or version != "v1"
                for key, version in (index_versions or {}).items()
            )
            or not await self._policy.authorize(ctx, "kb:read", f"kb:{kb_id}", {"kb_id": kb_id})
        ):
            raise AuthorizationError("knowledge index is not accessible")

    async def _record_evidence(
        self,
        ctx: SecurityContext,
        run_id: str | None,
        operation: str,
        rows: Sequence[Mapping[str, Any]],
        *,
        degraded: bool = False,
    ) -> None:
        if self._audit is not None:
            await self._audit.append(
                ctx,
                "kb:read",
                f"kb:{self._kb_id}",
                "degraded" if degraded else "allowed",
                {
                    "run_id": run_id,
                    "operation": operation,
                    "index_version": "v1",
                    "document_ids": list(dict.fromkeys(row["doc_id"] for row in rows)),
                    "chunk_ids": [row["chunk_id"] for row in rows if "chunk_id" in row],
                },
            )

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
    ) -> list[dict[str, Any]]:
        await self._authorize(ctx, kb_ids, index_versions)
        if mode not in ("hybrid", "dense", "sparse") or top_k < 1:
            raise ValueError("invalid search mode or top_k")
        if doc_ids is not None and not doc_ids:
            return []
        gateway = self._model_gateway
        embedding = None
        if mode != "sparse":
            if gateway is None:
                raise ModelUnavailableError("knowledge embedding is not configured")
            response = await _model_call(
                gateway.aembed, EmbedRequest(self._embedding_model, (query,), run_id), model_budget
            )
            vectors = response.vectors
            if len(vectors) != 1 or len(vectors[0]) != self._embedding_dim:
                raise ModelUnavailableError("invalid knowledge embedding dimensions")
            embedding = vectors[0]
        rerank = self._rerank_model is not None
        hits = await self._reader.retrieve(
            query,
            max(top_k, 20) if rerank else top_k,
            mode=mode,
            embedding=embedding,
            category=category,
            doc_ids=doc_ids,
        )
        degraded = False
        if self._rerank_model and hits:
            try:
                if gateway is None:
                    raise ModelUnavailableError("knowledge reranking is not configured")
                response = await _model_call(
                    gateway.arerank,
                    RerankRequest(
                        self._rerank_model,
                        query,
                        tuple(f"{hit['title']}\n{hit['text']}" for hit in hits),
                        top_k,
                        run_id,
                    ),
                    model_budget,
                )
                if not response.hits or any(
                    not 0 <= hit.index < len(hits) for hit in response.hits
                ):
                    raise ModelUnavailableError("invalid knowledge rerank result")
                hits = [{**hits[item.index], "rerank_score": item.score} for item in response.hits]
            except ModelGatewayError:
                degraded = True
                hits = [{**hit, "rerank_degraded": True} for hit in hits[:top_k]]
        hits = hits[:top_k]
        if rerank and hits:
            documents = await self._reader.documents(
                category=category, doc_ids=list(dict.fromkeys(hit["doc_id"] for hit in hits))
            )
            current = {doc["doc_id"]: doc for doc in documents}
            hits = [
                _refresh_hit(hit, doc)
                for hit in hits
                if (doc := current.get(hit["doc_id"])) is not None
            ]
        await self._record_evidence(ctx, run_id, mode, hits, degraded=degraded)
        return hits

    async def recheck_evidence(
        self,
        ctx: SecurityContext,
        kb_ids: tuple[str, ...],
        hits: Sequence[Mapping[str, Any]],
        *,
        index_versions: Mapping[str, str] | None = None,
    ) -> list[dict[str, Any]]:
        await self._authorize(ctx, kb_ids, index_versions)
        documents = await self._reader.documents(
            category="", doc_ids=list(dict.fromkeys(hit["doc_id"] for hit in hits))
        )
        return _refresh_evidence(hits, documents)

    async def confirm_delivery(
        self,
        ctx: SecurityContext,
        kb_ids: tuple[str, ...],
        hits: Sequence[Mapping[str, Any]],
        *,
        index_versions: Mapping[str, str],
        run_id: str,
        cited_chunk_ids: Sequence[str],
    ) -> list[dict[str, Any]]:
        ctx = await self._delivery_context(ctx)
        await self._authorize(ctx, kb_ids, index_versions)
        documents = await self._reader.lock_documents(
            list(dict.fromkeys(hit["doc_id"] for hit in hits))
        )
        chunks = await self._reader.lock_chunks(
            list(dict.fromkeys(chunk_id for hit in hits if (chunk_id := _vector_chunk_id(hit))))
        )
        if not _chunks_match(hits, chunks):
            return []
        valid = _refresh_evidence(hits, documents)
        # The generated answer can depend on any passage or title in the prompt.
        if len(valid) != len(hits) or any(
            (old["title"], old["text"], _hit_page(old))
            != (new["title"], new["text"], _hit_page(new))
            for old, new in zip(hits, valid, strict=True)
        ):
            return []
        if cited_chunk_ids:
            await self._record_evidence(
                ctx, run_id, "deliver", [hit for hit in valid if hit["chunk_id"] in cited_chunk_ids]
            )
        return valid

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
    ) -> list[dict[str, Any]]:
        await self._authorize(ctx, kb_ids, index_versions)
        documents = [
            doc
            for doc in await self._reader.documents(category=category, doc_ids=doc_ids)
            if all(keyword in doc["title"] for keyword in title_keywords)
        ]
        await self._record_evidence(ctx, run_id, "list_documents", documents)
        return documents

    async def resolve_titles(
        self,
        ctx: SecurityContext,
        kb_ids: tuple[str, ...],
        titles: Sequence[str],
        *,
        index_versions: Mapping[str, str] | None = None,
        category: str = "",
        run_id: str | None = None,
    ) -> list[str]:
        await self._authorize(ctx, kb_ids, index_versions)
        documents = await self._reader.documents(category=category, doc_ids=None) if titles else []
        resolved = {}
        for title in titles:
            title = title.strip()
            if title:
                match = next((doc for doc in documents if doc["title"] == title), None)
                if match is None:
                    match = next(
                        (
                            doc
                            for doc in documents
                            if doc["title"] and (title in doc["title"] or doc["title"] in title)
                        ),
                        None,
                    )
                if match is not None:
                    resolved[match["doc_id"]] = match
        await self._record_evidence(ctx, run_id, "resolve_titles", list(resolved.values()))
        return list(resolved)
