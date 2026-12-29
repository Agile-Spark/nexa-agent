from __future__ import annotations

import asyncio
from collections.abc import Callable, Iterator, Sequence
from contextlib import contextmanager, suppress
from contextvars import ContextVar
from functools import cached_property
from threading import Lock
from typing import Any

import psycopg
from llama_index.core.embeddings import MockEmbedding
from llama_index.core.schema import QueryBundle
from llama_index.core.vector_stores.types import FilterOperator, MetadataFilter
from llama_index.vector_stores.postgres import PGVectorStore
from psycopg import sql
from sqlalchemy import bindparam, create_engine, text
from sqlalchemy.engine import make_url
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import create_async_engine
from sqlalchemy.pool import NullPool

from nexa.contracts.errors import KnowledgeStoreUnavailableError
from nexa.contracts.ports.knowledge import SearchMode
from nexa.l6_adapters.db.transition_transaction import transition_connection
from rag_agent.infrastructure.schema_bind import assert_schema_binding
from rag_agent.knowledge.documents import DocumentStore
from rag_agent.rag.retrieval.search import SearchService, candidate_count, fuse_hits
from rag_agent.rag.retrieval.tokenizer import DEFAULT_TOKENIZER

_READ_OPTIONS = (
    "-c default_transaction_read_only=on -c statement_timeout=3000 "
    "-c lock_timeout=2000 -c application_name=nexa_knowledge_read"
)


class _Read:
    def __init__(self) -> None:
        self._lock = Lock()
        self._cancelled = False
        self._connections: list[psycopg.Connection] = []

    def check(self) -> None:
        with self._lock:
            if self._cancelled:
                raise KnowledgeStoreUnavailableError("knowledge read cancelled")

    def connect(self, url: str) -> psycopg.Connection:
        self.check()
        conn = psycopg.connect(url, connect_timeout=3, options=_READ_OPTIONS)
        with self._lock:
            if self._cancelled:
                conn.close()
                raise KnowledgeStoreUnavailableError("knowledge read cancelled")
            self._connections = [active for active in self._connections if not active.closed]
            self._connections.append(conn)
        return conn

    def stop(self) -> tuple[psycopg.Connection, ...]:
        with self._lock:
            self._cancelled = True
            return tuple(self._connections)


_active_read: ContextVar[_Read] = ContextVar("legacy_knowledge_read")


def _cancel_connections(connections: tuple[psycopg.Connection, ...]) -> None:
    for conn in connections:
        if not conn.closed:
            # A connection can close or finish its statement before cancellation arrives.
            with suppress(psycopg.Error):
                conn.cancel_safe(timeout=0.5)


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
        with self._connect() as conn:
            yield DocumentStore(conn, self._schema, model_name=self._model_name, dim=self._dim)

    def _connect(self) -> psycopg.Connection:
        return _active_read.get().connect(self._database_url)

    @cached_property
    def _search(self) -> SearchService:
        url = make_url(self._database_url)
        store = _KnowledgeVectorStore(
            engine=create_engine(
                url.set(drivername="postgresql+psycopg"),
                poolclass=NullPool,
                creator=self._connect,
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
        # With setup disabled this initializes the session factories without opening a connection.
        store._initialize()
        # The vector query carries the embedding already computed by L5.
        return SearchService(
            store,
            self._document_store,
            lambda: MockEmbedding(embed_dim=self._dim),
            DEFAULT_TOKENIZER,
        )

    async def _read[T](self, operation: Callable[[], T]) -> T:
        read = _Read()
        token = _active_read.set(read)
        try:
            worker = asyncio.create_task(asyncio.to_thread(operation))
        finally:
            _active_read.reset(token)
        try:
            return await asyncio.shield(worker)
        except asyncio.CancelledError:
            connections = read.stop()
            if connections:
                await asyncio.to_thread(_cancel_connections, connections)
            # Wait for the synchronous context managers to release their connections.
            await asyncio.gather(worker, return_exceptions=True)
            raise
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

    async def lock_documents(self, doc_ids: Sequence[str]) -> list[dict[str, Any]]:
        conn = transition_connection(self._database_url)
        if conn is None:
            raise RuntimeError("delivery requires an active transition transaction")
        cursor = await conn.execute(
            sql.SQL(
                "SELECT doc_id, title, category FROM {}.documents "
                "WHERE doc_id = ANY(%s) AND status = 'ok' AND chunk_count > 0 "
                "ORDER BY doc_id FOR SHARE"
            ).format(sql.Identifier(self._schema)),
            (list(doc_ids),),
        )
        return await cursor.fetchall()

    async def lock_chunks(self, chunk_ids: Sequence[str]) -> list[dict[str, Any]]:
        if not chunk_ids:
            return []
        conn = transition_connection(self._database_url)
        if conn is None:
            raise RuntimeError("delivery requires an active transition transaction")
        cursor = await conn.execute(
            sql.SQL(
                "SELECT node_id, text, metadata_ FROM {}.data_chunks "
                "WHERE node_id = ANY(%s) ORDER BY node_id, id FOR SHARE"
            ).format(sql.Identifier(self._schema)),
            (list(chunk_ids),),
        )
        rows = []
        for row in await cursor.fetchall():
            metadata = row["metadata_"] or {}
            rows.append(
                {
                    "chunk_id": row["node_id"],
                    "doc_id": metadata.get("doc_id"),
                    "text": row["text"],
                    "page": metadata.get("page"),
                    "chunk_index": metadata.get("chunk_index"),
                }
            )
        return rows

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
                hits = search.sparse(query, top_k, doc_ids=candidates)
            else:
                assert embedding is not None
                bundle = QueryBundle(query_str=query, embedding=list(embedding))
                if mode == "dense":
                    hits = search.dense(bundle, top_k, doc_ids=candidates)
                else:
                    count = max(top_k, candidate_count(top_k))
                    hits = fuse_hits(
                        search.dense(bundle, count, doc_ids=candidates),
                        search.sparse(query, count, doc_ids=candidates),
                        top_k,
                    )
            # Retrieval opens independent connections. Recheck eligibility against a fresh
            # document view and use that same view for the returned category and title.
            current = {
                doc["doc_id"]: doc
                for doc in self._documents(category, list({hit["doc_id"] for hit in hits}))
            }
            return [
                {
                    **hit,
                    "title": doc["title"],
                    "category": doc["category"],
                    "metadata": {
                        **hit["metadata"],
                        "title": doc["title"],
                        "category": doc["category"],
                    },
                }
                for hit in hits
                if (doc := current.get(hit["doc_id"])) is not None
            ]

        return await self._read(retrieve)
