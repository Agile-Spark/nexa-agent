from __future__ import annotations

import asyncio
from collections.abc import Callable, Iterator, Sequence
from contextlib import contextmanager
from functools import cached_property
from threading import Lock
from typing import Any

import psycopg
from llama_index.core.embeddings import MockEmbedding
from llama_index.core.schema import QueryBundle
from llama_index.core.vector_stores.types import FilterOperator, MetadataFilter
from llama_index.vector_stores.postgres import PGVectorStore
from sqlalchemy import bindparam, create_engine, text
from sqlalchemy.engine import make_url
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import create_async_engine
from sqlalchemy.pool import NullPool

from nexa.contracts.errors import KnowledgeStoreUnavailableError
from nexa.contracts.ports.knowledge import SearchMode
from rag_agent.infrastructure.schema_bind import assert_schema_binding
from rag_agent.knowledge.documents import DocumentStore
from rag_agent.rag.retrieval.search import SearchService, candidate_count, fuse_hits
from rag_agent.rag.retrieval.tokenizer import DEFAULT_TOKENIZER


class _KnowledgeVectorStore(PGVectorStore):
    def _build_filter_clause(self, filter_: MetadataFilter) -> Any:
        if filter_.key != "doc_id" or filter_.operator != FilterOperator.IN:
            raise ValueError("only document ID filters are supported")
        return text("metadata_->>'doc_id' IN :doc_ids").bindparams(
            bindparam("doc_ids", value=filter_.value, expanding=True)
        )


class LegacyKnowledgeReader:
    def __init__(self, database_url: str, schema: str, *, model_name: str, dim: int) -> None:
        assert_schema_binding(schema, model_name, dim)
        self._database_url = database_url
        self._schema = schema
        self._model_name = model_name
        self._dim = dim
        self._initialize = Lock()

    @contextmanager
    def _document_store(self) -> Iterator[DocumentStore]:
        with psycopg.connect(
            self._database_url, options="-c default_transaction_read_only=on"
        ) as conn:
            yield DocumentStore(conn, self._schema, model_name=self._model_name, dim=self._dim)

    @cached_property
    def _search(self) -> SearchService:
        url = make_url(self._database_url)
        store = _KnowledgeVectorStore(
            engine=create_engine(
                url.set(drivername="postgresql+psycopg2"),
                poolclass=NullPool,
                connect_args={"options": "-c default_transaction_read_only=on"},
            ),
            async_engine=create_async_engine(
                url.set(drivername="postgresql+asyncpg"), poolclass=NullPool
            ),
            schema_name=self._schema,
            table_name="chunks",
            embed_dim=self._dim,
            use_jsonb=True,
            # ANN indexes can discard nonmatching rows before delivering top-k.
            # Order the filtered candidates exactly, including for very narrow filters.
            customize_query_fn=lambda statement, _table, **_: statement.order_by(None).order_by(
                statement.selected_columns.distance + 0
            ),
            perform_setup=False,
            initialization_fail_on_error=True,
        )
        store.get_nodes(node_ids=["__init_probe__"])
        # The vector query carries the embedding already computed by L5.
        return SearchService(
            store,
            self._document_store,
            lambda: MockEmbedding(embed_dim=self._dim),
            DEFAULT_TOKENIZER,
        )

    async def _read[T](self, operation: Callable[[], T]) -> T:
        try:
            return await asyncio.to_thread(operation)
        except (psycopg.Error, SQLAlchemyError, OSError, TimeoutError) as exc:
            raise KnowledgeStoreUnavailableError("knowledge read failed") from exc

    def _documents(self, category: str, doc_ids: Sequence[str] | None) -> list[dict[str, Any]]:
        if doc_ids is not None and not doc_ids:
            return []
        with self._document_store() as store:
            items = (
                store.list_indexed_documents()
                if doc_ids is None
                else store.get_documents_by_ids(list(doc_ids)).values()
            )
            return [
                {"doc_id": doc["doc_id"], "title": doc["title"], "category": doc["category"]}
                for doc in items
                if doc["status"] == "ok"
                and doc["chunk_count"] > 0
                and (not category or doc["category"] == category)
            ]

    async def documents(
        self, *, category: str, doc_ids: Sequence[str] | None
    ) -> list[dict[str, Any]]:
        return await self._read(lambda: self._documents(category, doc_ids))

    async def retrieve(
        self,
        query: str,
        top_k: int,
        *,
        mode: SearchMode,
        embedding: Sequence[float] | None,
        category: str,
        doc_ids: Sequence[str] | None,
    ) -> list[dict[str, Any]]:
        def retrieve() -> list[dict[str, Any]]:
            # Also exclude vector rows that no longer belong to an indexed document.
            candidates = frozenset(doc["doc_id"] for doc in self._documents(category, doc_ids))
            if not candidates:
                return []
            with self._initialize:
                search = self._search
            if mode == "sparse":
                return search.sparse(query, top_k, doc_ids=candidates)
            assert embedding is not None
            bundle = QueryBundle(query_str=query, embedding=list(embedding))
            if mode == "dense":
                return search.dense(bundle, top_k, doc_ids=candidates)
            count = max(top_k, candidate_count(top_k))
            return fuse_hits(
                search.dense(bundle, count, doc_ids=candidates),
                search.sparse(query, count, doc_ids=candidates),
                top_k,
            )

        return await self._read(retrieve)
