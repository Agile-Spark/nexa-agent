import asyncio
import json
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from hashlib import sha256
from threading import Event

import httpx
import litellm
import psycopg
import pytest
from litellm.types.rerank import RerankResponse as SDKRerankResponse
from llama_index.core.schema import NodeRelationship, RelatedNodeInfo, TextNode
from psycopg import sql
from psycopg.types.json import Jsonb
from tests.integration.conftest import ADMIN_PASSWORD, ADMIN_USER, AsyncBrowserClient
from tests.integration.test_runs_api_and_sse import TENANT, _browsers, _next_frame
from tests.support.fake_embedder import FakeEmbedder

from nexa.composition import NexaSettings, wiring
from nexa.contracts.errors import (
    AuthorizationError,
    KnowledgeStoreUnavailableError,
    ModelUnavailableError,
)
from nexa.contracts.model import (
    ChatRequest,
    ChatResponse,
    EmbedRequest,
    EmbedResponse,
    RerankHit,
    RerankRequest,
    RerankResponse,
    Usage,
)
from nexa.contracts.security import SecurityContext
from nexa.l3_scenarios.catalog.knowledge_qa.graphs.rag_qa import build_rag_graph
from nexa.l3_scenarios.catalog.knowledge_qa.prompts import NO_EVIDENCE_REPLY, OUT_OF_SCOPE_REPLY
from nexa.l3_scenarios.kernel.budget import BudgetLimits
from nexa.l4_capabilities.knowledge.service import KnowledgeService
from nexa.l6_adapters.knowledge.legacy import LegacyKnowledgeReader
from nexa.l6_adapters.model_runtime import LiteLLMModelProvider
from rag_agent.infrastructure.db.migrate import migrate
from rag_agent.knowledge.documents import DocumentStore
from rag_agent.rag.adapters.vector_store import build_vector_store, close_vector_store

KB = "policies"
TITLE = "差旅报销制度"
QUESTION = "差旅报销凭证要求是什么？"
PASSAGE = "差旅报销应提供有效发票和出差审批单。"
ANSWER = "差旅报销应提供有效发票和出差审批单[1]。"
DOC = "allowed'doc"


class OfflineProvider:
    def __init__(
        self, path, *, degraded=False, embedding_tokens=0, rerank_tokens=0, chat_retry=False
    ):
        self.path = path
        self.degraded = degraded
        self.requests = []
        self.agent_calls = 0
        self.embedding_tokens = embedding_tokens
        self.rerank_tokens = rerank_tokens
        self.chat_retry = chat_retry

    async def acomplete(self, request, *, deployment):
        self.requests.append(request)
        if self.chat_retry and len(self.requests) == 1:
            raise ModelUnavailableError("offline chat failure")
        prompt = request.messages[0]["content"]
        if "快路由" in prompt:
            result = {
                "intent": "out_of_scope" if self.path == "outside" else "knowledge_qa",
                "needs_plan": self.path in {"adaptive", "agentic", "malformed"},
            }
        elif "查询规划器" in prompt:
            result = {
                "mode": "adaptive" if self.path == "malformed" else self.path,
                "rewritten_query": QUESTION,
                "signals": {"needs_iteration": self.path == "agentic"},
                "actions": [{"type": "search_in_docs", "query": QUESTION, "titles": [TITLE]}],
            }
            if self.path == "malformed":
                result["actions"] = 1
        elif "收集证据" in prompt:
            self.agent_calls += 1
            result = (
                {"action": "tool", "name": "search_in_docs", "query": QUESTION, "titles": [TITLE]}
                if self.agent_calls == 1
                else {"action": "finish"}
            )
        elif "语义裁判" in prompt:
            result = {"verdict": "supported"}
        else:
            return ChatResponse(content=ANSWER, usage=Usage(total_tokens=4))
        return ChatResponse(content=json.dumps(result), usage=Usage(total_tokens=4))

    async def aembed(self, request, *, deployment):
        self.requests.append(request)
        return EmbedResponse(
            tuple(tuple(vector) for vector in FakeEmbedder().embed(list(request.texts))),
            "fake",
            usage=Usage(total_tokens=self.embedding_tokens),
        )

    async def arerank(self, request, *, deployment):
        self.requests.append(request)
        if self.degraded:
            raise ModelUnavailableError("offline rerank failure")
        return RerankResponse(
            tuple(RerankHit(i, 1.0) for i in range(len(request.documents))),
            "rank",
            usage=Usage(total_tokens=self.rerank_tokens),
        )


@pytest.fixture
def offline_models(monkeypatch, tmp_path):
    config = tmp_path / "models.yaml"
    config.write_text(
        """
model_list:
  - model_name: chat-default
    litellm_params: {model: openai/gpt-4o-mini, api_key: offline}
  - model_name: bge-m3
    litellm_params: {model: openai/bge-m3, api_key: offline}
    model_info: {mode: embedding}
  - model_name: rerank
    litellm_params: {model: cohere/rerank-v3.5, api_key: offline}
    model_info: {mode: rerank}
router_settings: {num_retries: 1}
""",
        encoding="utf-8",
    )
    monkeypatch.setenv("RAG_MODEL_CONFIG", str(config))
    monkeypatch.setenv("RAG_EMBEDDING_PROVIDER", "litellm")

    def install(provider, *, use_sdk_rerank=False):
        def offline(method):
            async def invoke(self, request, *, deployment):
                return await method(request, deployment=deployment)

            return invoke

        for method in ("acomplete", "aembed", "arerank"):
            if method == "arerank" and use_sdk_rerank:
                continue
            monkeypatch.setattr(LiteLLMModelProvider, method, offline(getattr(provider, method)))
        return provider

    return install


def _seed_docs(settings, rows):
    url, schema = settings.database_url, settings.schema
    vector_store = build_vector_store(url, schema, model_name="fake", dim=1024)
    try:
        with psycopg.connect(url) as conn:
            migrate(conn, schema)
            store = DocumentStore(conn, schema, model_name="fake", dim=1024)
            for doc_id, title, category, passage, copies in rows:
                store.create_document(
                    {
                        "doc_id": doc_id,
                        "title": title,
                        "category": category,
                        "original_name": f"{title}.txt",
                        "storage_key": doc_id,
                        "size": len(passage),
                        "content_sha256": sha256(doc_id.encode()).hexdigest(),
                    }
                )
                vector = FakeEmbedder().embed([QUESTION if category != "travel" else PASSAGE])[0]
                vector_store.add(
                    [
                        TextNode(
                            id_=f"{doc_id}:{i}",
                            text=passage,
                            embedding=vector,
                            metadata={
                                "doc_id": doc_id,
                                "chunk_index": i,
                                "article_no": "1",
                                "page": 2,
                            },
                            relationships={
                                NodeRelationship.SOURCE: RelatedNodeInfo(node_id=doc_id)
                            },
                        )
                        for i in range(copies)
                    ]
                )
                store.mark_processed(
                    doc_id,
                    chunk_count=copies,
                    ocr_needed=False,
                    embedding_model="fake",
                    embedding_dim=1024,
                    splitter="test",
                )
    finally:
        close_vector_store(vector_store)


def _update_policy(url, effect):
    with psycopg.connect(url) as conn:
        rules, version = conn.execute(
            "SELECT rules_jsonb, policy_version FROM control.policies "
            "WHERE tenant_id=%s AND active",
            (TENANT,),
        ).fetchone()
        rules["rules"].append(
            {
                "effect": effect,
                "roles": ["*"],
                "actions": ["kb:read"],
                "resources": [f"kb:{KB}"],
                "scopes": ["knowledge:test"] if effect == "allow" else [],
                "conditions": {"kb_in_allowed_kbs": True},
            }
        )
        conn.execute(
            "UPDATE control.policies SET rules_jsonb=%s WHERE tenant_id=%s AND policy_version=%s",
            (Jsonb(rules), TENANT, version),
        )


def _grant(url):
    _update_policy(url, "allow")
    with psycopg.connect(url) as conn:
        conn.execute(
            "INSERT INTO control.kbs (tenant_id,kb_id,name,active_index_version) "
            "VALUES (%s,%s,%s,'v1')",
            (TENANT, KB, "Test policies"),
        )
        conn.execute(
            """
            INSERT INTO control.kb_index_versions
                (tenant_id,kb_id,index_version,embedding_model,dim,status)
            VALUES (%s,%s,'v1','fake',1024,'active')
            """,
            (TENANT, KB),
        )
        conn.execute(
            """
            UPDATE control.principals SET allowed_kb_ids=%s, scopes=%s
            WHERE tenant_id=%s AND username_key='employee-one'
            """,
            ([KB], ["knowledge:test"], TENANT),
        )


@pytest.fixture
def configured(kb_settings, monkeypatch):
    monkeypatch.setenv("NEXA_KNOWLEDGE_TENANT_ID", TENANT)
    monkeypatch.setenv("NEXA_KNOWLEDGE_KB_ID", KB)
    monkeypatch.setenv("NEXA_KNOWLEDGE_SCHEMA", kb_settings.schema)
    monkeypatch.setenv("NEXA_KNOWLEDGE_RERANK_MODEL", "rerank")
    monkeypatch.setenv("NEXA_SSE_POLL_INTERVAL_SECONDS", "60")
    return kb_settings


@pytest.mark.parametrize(
    "case",
    [
        "standard",
        "adaptive",
        "agentic",
        "malformed",
        "outside",
        "insufficient",
        "disabled",
        "scope",
        "kb",
        "policy",
        "route_calls",
        "route_retry_calls",
        "embed_calls",
        "embed_tokens",
        "rank_tokens",
        "rank_retry_calls",
        "rank_meta_tokens",
        "rank_invalid_tokens",
        "rank_invalid_billing_tokens",
        "rank_pending",
        "rank_category",
        "rank_refresh",
    ],
)
async def test_knowledge_qa_real_worker_and_sse(configured, monkeypatch, offline_models, case):
    url = configured.database_url
    mode = case if case in {"standard", "adaptive", "agentic", "outside"} else "standard"
    if case == "policy":
        mode = "adaptive"
    sdk_cases = ("rank_meta_tokens", "rank_invalid_tokens", "rank_invalid_billing_tokens")
    sdk_calls = []

    async def sdk_rerank(**kwargs):
        sdk_calls.append(kwargs)
        assert kwargs["documents"] == [f"{TITLE}\n{PASSAGE}"]
        if case == "rank_meta_tokens":
            return SDKRerankResponse(
                results=[{"index": 0, "relevance_score": 1.0}],
                meta={
                    "tokens": {"input_tokens": 991, "output_tokens": 9},
                    "billed_units": {"search_units": 2},
                },
            )
        if case == "rank_invalid_billing_tokens":
            return SDKRerankResponse(
                results=[{"index": 1, "relevance_score": 1.0}],
                meta={
                    "tokens": {"input_tokens": 991, "output_tokens": 9},
                    "billed_units": {"search_units": -1},
                },
            )
        return SDKRerankResponse(
            results=[{"index": 1, "relevance_score": 1.0}], usage={"total_tokens": 1000}
        )

    if case in sdk_cases:
        monkeypatch.setattr(litellm, "arerank", sdk_rerank)
    provider = offline_models(
        OfflineProvider(
            {"route_retry_calls": "outside", "malformed": "malformed"}.get(case, mode),
            degraded=case in {"standard", "rank_retry_calls"},
            embedding_tokens=1000 if case == "embed_tokens" else 2,
            rerank_tokens=1000 if case == "rank_tokens" else 3,
            chat_retry=case == "route_retry_calls",
        ),
        use_sdk_rerank=case in sdk_cases,
    )
    await asyncio.to_thread(_seed_docs, configured, [(DOC, TITLE, "travel", PASSAGE, 1)])
    if case in {"rank_pending", "rank_category", "rank_refresh"}:
        rerank = LiteLLMModelProvider.arerank

        async def change_during_rerank(self, request, *, deployment):
            assert request.documents == (f"{TITLE}\n{PASSAGE}",)
            async with await psycopg.AsyncConnection.connect(url) as conn:
                await conn.execute(
                    sql.SQL(
                        "UPDATE {}.documents SET status=%s, category=%s, title=%s WHERE doc_id=%s"
                    ).format(sql.Identifier(configured.schema)),
                    (
                        "pending" if case == "rank_pending" else "ok",
                        "travel" if case == "rank_pending" else "updated",
                        "最新制度",
                        DOC,
                    ),
                )
            return await rerank(self, request, deployment=deployment)

        monkeypatch.setattr(LiteLLMModelProvider, "arerank", change_during_rerank)
    reads = []
    original = LegacyKnowledgeReader._documents

    def observe(self, *args):
        reads.append(args)
        rows = original(self, *args)
        if case == "policy" and len(reads) == 1:
            _update_policy(url, "deny")
        return rows

    monkeypatch.setattr(LegacyKnowledgeReader, "_documents", observe)
    async with _browsers(configured, live=True) as (app, employee, _):
        _grant(url)
        worker = wiring.wire_worker(replace(NexaSettings.from_env(), database_url=url))
        server_scene = app.state.run_service.scenario_registry["knowledge_qa"]["1"]
        worker_scenario = worker.run_service.scenario_registry["knowledge_qa"]["1"]
        assert server_scene.manifest == worker_scenario.manifest
        budget_requests = {
            "route_calls": [ChatRequest],
            "route_retry_calls": [ChatRequest],
            "embed_calls": [ChatRequest, EmbedRequest],
            "embed_tokens": [ChatRequest, EmbedRequest],
            "rank_tokens": [ChatRequest, EmbedRequest, RerankRequest],
            "rank_retry_calls": [ChatRequest, EmbedRequest, RerankRequest],
            "rank_meta_tokens": [ChatRequest, EmbedRequest],
            "rank_invalid_tokens": [ChatRequest, EmbedRequest],
            "rank_invalid_billing_tokens": [ChatRequest, EmbedRequest],
        }
        if case in budget_requests:
            worker_scenario._budget = BudgetLimits(
                max_model_calls={
                    "route_calls": 1,
                    "route_retry_calls": 1,
                    "embed_calls": 2,
                    "rank_retry_calls": 3,
                }.get(case, 12),
                max_total_tokens=50 if case == "rank_invalid_billing_tokens" else 10,
            )
        if case == "standard":
            worker_scenario._graph = build_rag_graph(route_node="route_question_v2")
            assert "fast_route" not in worker_scenario._graph.nodes
        assert reads == []
        created = await employee.post(
            "/runs",
            json={
                "scene_id": "knowledge_qa",
                "input": {
                    "question": QUESTION,
                    "category": {"insufficient": "missing", "rank_refresh": ""}.get(case, "travel"),
                },
            },
        )
        assert created.status_code == 202, created.text
        run_id = created.json()["run_id"]
        async with worker.worker_runtime.open(), asyncio.timeout(15):
            async with employee.inner.stream("GET", f"/runs/{run_id}/events") as response:
                assert response.status_code == 200
                lines = response.aiter_lines()
                assert (await _next_frame(lines))[1] == "event: run.queued"
                if case in {"disabled", "scope", "kb", "policy"}:
                    with psycopg.connect(url) as conn:
                        conn.execute(
                            """
                            UPDATE control.principals SET status=%s, scopes=%s, allowed_kb_ids=%s
                            WHERE tenant_id=%s AND username_key='employee-one'
                            """,
                            (
                                "disabled" if case == "disabled" else "active",
                                [] if case == "scope" else ["knowledge:test"],
                                [] if case == "kb" else [KB],
                                TENANT,
                            ),
                        )

                await worker.worker_runtime.app.run_worker_async(
                    wait=False, install_signal_handlers=False, listen_notify=False
                )
                frame = await _next_frame(lines)
                public = json.loads(frame[2].removeprefix("data: "))
                assert [line async for line in lines] == []
        with psycopg.connect(url) as conn:
            status, checkpoint, saved = conn.execute(
                "SELECT status, checkpoint_id, result_payload FROM runtime.runs WHERE run_id=%s",
                (run_id,),
            ).fetchone()
            terminal, event = conn.execute(
                "SELECT event_type, payload_jsonb FROM runtime.run_events "
                "WHERE run_id=%s ORDER BY seq DESC LIMIT 1",
                (run_id,),
            ).fetchone()
            attempts = conn.execute(
                """
                SELECT tenant_id, result, payload_jsonb FROM control.audit_logs
                WHERE action='model:attempt' AND target=%s ORDER BY created_at
                """,
                (run_id,),
            ).fetchall()
            assert len(sdk_calls) == int(case in sdk_cases)
            assert len(attempts) == len(provider.requests) + len(sdk_calls)
            assert all(
                tenant == TENANT and payload["run_id"] == request.run_id == run_id
                for (tenant, _, payload), request in zip(
                    attempts[: len(provider.requests)], provider.requests, strict=True
                )
            )
            by_call = {}
            for _, result, payload in attempts:
                by_call.setdefault(payload["call_id"], []).append((payload["attempt"], result))
                assert payload["provider"] and payload["model"]
            unsuccessful = [entries for entries in by_call.values() if entries != [(1, "success")]]
            assert unsuccessful == {
                "standard": [[(1, "error"), (2, "error")]],
                "route_retry_calls": [[(1, "error")]],
                "rank_retry_calls": [[(1, "error")]],
                "rank_invalid_tokens": [[(1, "error")]],
                "rank_invalid_billing_tokens": [[(1, "error")]],
            }.get(case, [])
            if case in budget_requests:
                assert (status, terminal, saved) == ("failed", "run.failed", None)
                assert public == event == {"error_code": "budget_exceeded"}
                assert [type(request) for request in provider.requests] == budget_requests[case]
                if case.endswith("_tokens"):
                    assert attempts[-1][2]["usage"]["total_tokens"] == 1000
                if case in sdk_cases:
                    tenant, outcome, payload = attempts[-1]
                    assert (tenant, payload["run_id"], payload["attempt"]) == (TENANT, run_id, 1)
                    assert outcome == ("success" if case == "rank_meta_tokens" else "error")
                    assert payload["usage"] == (
                        {
                            "prompt_tokens": 991,
                            "completion_tokens": 9,
                            "total_tokens": 1000,
                            "search_units": 2,
                        }
                        if case == "rank_meta_tokens"
                        else {
                            "prompt_tokens": 991 if case == "rank_invalid_billing_tokens" else 0,
                            "completion_tokens": 9 if case == "rank_invalid_billing_tokens" else 0,
                            "total_tokens": 1000,
                        }
                    )
                return

            if case in {"disabled", "scope", "kb", "policy"}:
                assert (status, terminal, saved) == ("failed", "run.failed", None)
                assert event == {"error_code": "authorization_error"}
                assert reads == ([("travel", None)] if case == "policy" else [])
                if case == "disabled":
                    assert provider.requests == []
                assert public == event
                return

            assert (status, terminal, public) == ("succeeded", "run.succeeded", event)
            assert set(public) == {"scene_id", "answer", "citations", "partial"}
            assert saved == {
                **public,
                "mode": mode if mode != "outside" else "standard",
                "intent": "out_of_scope" if case == "outside" else "knowledge_qa",
            }
            assert checkpoint
            assert conn.execute(
                "SELECT checkpoint_id FROM runtime.checkpoints "
                "WHERE thread_id=%s AND checkpoint_id=%s AND checkpoint_ns=''",
                (f"{TENANT}:{run_id}", checkpoint),
            ).fetchone() == (checkpoint,)
            if case == "malformed":
                assert any(
                    isinstance(request, ChatRequest)
                    and "查询规划器" in request.messages[0]["content"]
                    for request in provider.requests
                )
            if case == "outside":
                assert public["answer"] == OUT_OF_SCOPE_REPLY
                assert public["citations"] == [] and reads == []
            elif case in {"insufficient", "rank_pending", "rank_category"}:
                assert public["answer"] == NO_EVIDENCE_REPLY
                assert public["citations"] == [] and reads
                evidence = conn.execute(
                    "SELECT payload_jsonb->'document_ids', payload_jsonb->'chunk_ids' "
                    "FROM control.audit_logs "
                    "WHERE action='kb:read' AND payload_jsonb->>'run_id'=%s",
                    (run_id,),
                ).fetchall()
                assert evidence and all(row == ([], []) for row in evidence)
            else:
                assert public["answer"] == ANSWER
                assert public["citations"] == [
                    {
                        "index": 1,
                        "title": "最新制度" if case == "rank_refresh" else TITLE,
                        "category": "updated" if case == "rank_refresh" else "travel",
                        "article_no": "1",
                        "page": 2,
                        "text": PASSAGE,
                    }
                ]
                assert reads
                results = conn.execute(
                    "SELECT result FROM control.audit_logs "
                    "WHERE action='kb:read' AND payload_jsonb->>'run_id'=%s",
                    (run_id,),
                ).fetchall()
                assert (("degraded",) if case == "standard" else ("allowed",)) in results
        if case == "standard":
            api_gateway = app.state.nexa_container.model_gateway
            assert api_gateway is not None and api_gateway is not worker.model_gateway
            await api_gateway.acomplete(
                ChatRequest("chat-default", ({"role": "user", "content": QUESTION},), run_id=run_id)
            )
            with psycopg.connect(url) as conn:
                rows = conn.execute(
                    """
                    SELECT result, payload_jsonb FROM control.audit_logs
                    WHERE action='model:attempt' AND target=%s ORDER BY created_at
                    """,
                    (run_id,),
                ).fetchall()
            assert rows[:-1] == [(result, payload) for _, result, payload in attempts]
            result, payload = rows[-1]
            assert (result, payload["run_id"], payload["attempt"]) == ("success", run_id, 1)
            assert payload["call_id"] not in by_call


async def test_real_filtered_search_document_reads_versions_and_tenant_isolation(
    configured, offline_models
):
    url = configured.database_url
    other = replace(configured, schema=f"{configured.schema}_other")
    foreign_id, foreign_title = "other-tenant-doc", "另一租户保密制度"
    with psycopg.connect(url) as conn:
        migrate(conn, other.schema)
        conn.execute("INSERT INTO control.tenants (tenant_id,name) VALUES ('other','Other')")
    await asyncio.to_thread(
        _seed_docs,
        configured,
        [
            (DOC, TITLE, "travel", PASSAGE, 1),
            ("outside-category", "差旅报销凭证要求", "other", QUESTION * 2, 80),
        ],
    )
    await asyncio.to_thread(_seed_docs, other, [(foreign_id, foreign_title, "travel", QUESTION, 1)])
    offline_models(OfflineProvider("standard"))
    worker = wiring.wire_worker(
        replace(NexaSettings.from_env(), database_url=url, knowledge_rerank_model=None)
    )
    reader = worker.knowledge
    _update_policy(url, "allow")
    now = datetime.now(UTC)
    ctx = SecurityContext(
        TENANT,
        "test",
        "test",
        frozenset(),
        frozenset({"knowledge:test"}),
        frozenset({KB}),
        "test-knowledge",
        now,
        now + timedelta(minutes=5),
    )

    # The allowed document is behind more than the legacy candidate window in the dense route.
    unfiltered = await reader.search(ctx, (), QUESTION, top_k=1, mode="dense")
    assert unfiltered[0]["doc_id"] == "outside-category"
    for mode in ("dense", "sparse", "hybrid"):
        (hit,) = await reader.search(
            ctx,
            (),
            QUESTION,
            {"default": "v1"},
            1,
            mode=mode,
            category="travel",
            doc_ids=(DOC, foreign_id),
        )
        assert hit["doc_id"] == DOC
        assert (hit["vector_rank"] == 1) is (mode != "sparse")
        assert (hit["bm25_rank"] == 1) is (mode != "dense")
        if mode == "hybrid":
            assert hit["score"] == pytest.approx(2 / 61)

    assert await reader.list_documents(ctx, (), doc_ids=[DOC, foreign_id]) == [
        {"doc_id": DOC, "title": TITLE, "category": "travel"}
    ]
    assert await reader.resolve_titles(ctx, (), [foreign_title, TITLE], category="travel") == [DOC]
    assert await reader.search(ctx, (), QUESTION, doc_ids=[foreign_id]) == []
    with pytest.raises(AuthorizationError):
        await reader.search(ctx, (), QUESTION, {"default": "v0"})
    with pytest.raises(AuthorizationError):
        await reader.list_documents(replace(ctx, tenant_id="other"), (KB,), doc_ids=[DOC])
    with psycopg.connect(url) as conn:
        audit = conn.execute(
            "SELECT tenant_id, payload_jsonb FROM control.audit_logs WHERE request_id=%s",
            (ctx.request_id,),
        ).fetchall()
        assert len(audit) == 7
        assert {tenant for tenant, _ in audit} == {TENANT}
        assert all(foreign_id not in json.dumps(payload) for _, payload in audit)
        assert all(payload["index_version"] == "v1" for _, payload in audit)


@pytest.mark.parametrize(
    ("release_lock", "lock_lease"), [(True, False), (False, False), (True, True)]
)
async def test_real_worker_model_ledger_survives_wall_deadline(
    configured, offline_models, release_lock, lock_lease
):
    url = configured.database_url
    provider = offline_models(OfflineProvider("outside"))
    clock = asyncio.get_running_loop().time
    async with _browsers(configured) as (_, employee, _):
        _grant(url)
        worker = wiring.wire_worker(
            replace(
                NexaSettings.from_env(),
                database_url=url,
                run_lease_ttl_seconds=1.4 if lock_lease else 30,
            )
        )
        scenario = worker.run_service.scenario_registry["knowledge_qa"]["1"]
        scenario._budget = BudgetLimits(max_wall_seconds=0.8 if lock_lease else 1.5)
        created = await employee.post(
            "/runs", json={"scene_id": "knowledge_qa", "input": {"question": QUESTION}}
        )
        assert created.status_code == 202, created.text
        run_id = created.json()["run_id"]
        async with (
            worker.worker_runtime.open(),
            await psycopg.AsyncConnection.connect(url) as locker,
            await psycopg.AsyncConnection.connect(url, autocommit=True) as monitor,
            asyncio.timeout(8),
        ):
            await locker.execute("LOCK TABLE control.audit_logs IN ACCESS EXCLUSIVE MODE")
            started = clock()
            task = asyncio.create_task(
                worker.worker_runtime.app.run_worker_async(
                    wait=False, install_signal_handlers=False, listen_notify=False
                )
            )
            activity = """
                SELECT wait_event_type FROM pg_stat_activity
                WHERE datname=current_database() AND pid<>pg_backend_pid()
                    AND state='active' AND query LIKE '%INSERT INTO control.audit_logs%'
            """
            try:
                async with asyncio.timeout(2):
                    while ("Lock",) not in await (await monitor.execute(activity)).fetchall():
                        await asyncio.sleep(0.01)
                locked = clock()
                assert [type(request) for request in provider.requests] == [ChatRequest]
                if lock_lease:
                    await locker.execute(
                        "SELECT run_id FROM runtime.runs WHERE run_id=%s FOR UPDATE", (run_id,)
                    )
                    renewal = activity.replace(
                        "INSERT INTO control.audit_logs", "SET lease_until=clock_timestamp"
                    )
                    async with asyncio.timeout(1):
                        while ("Lock",) not in await (await monitor.execute(renewal)).fetchall():
                            await asyncio.sleep(0.01)
                    await asyncio.sleep(max(0, locked + 1.6 - clock()))
                    assert ("Lock",) not in await (await monitor.execute(renewal)).fetchall()
                    assert not task.done()
                    assert ("Lock",) in await (await monitor.execute(activity)).fetchall()
                    await locker.rollback()
                elif release_lock:
                    # The insert stays blocked after the scenario deadline has elapsed.
                    await asyncio.sleep(1.6)
                    await locker.rollback()
                await task
                assert 1.5 <= clock() - started < 5
                if not release_lock:
                    assert 2.5 <= clock() - locked < 4.5
            finally:
                await locker.rollback()
                if not task.done():
                    task.cancel()
                await asyncio.gather(task, return_exceptions=True)

            assert await (await monitor.execute(activity)).fetchall() == []
            terminal = await monitor.execute(
                "SELECT event_type, payload_jsonb FROM runtime.run_events "
                "WHERE run_id=%s ORDER BY seq DESC LIMIT 1",
                (run_id,),
            )
            if lock_lease:
                cursor = await monitor.execute(
                    "SELECT status, result_payload, checkpoint_id FROM runtime.runs "
                    "WHERE run_id=%s",
                    (run_id,),
                )
                assert await cursor.fetchone() == ("running", None, None)
                assert (await terminal.fetchone())[0] == "run.queued"
            else:
                assert await terminal.fetchone() == (
                    "run.failed",
                    {"error_code": "budget_exceeded"},
                )
            attempts = await monitor.execute(
                "SELECT result, payload_jsonb FROM control.audit_logs "
                "WHERE action='model:attempt' AND target=%s",
                (run_id,),
            )
            rows = await attempts.fetchall()
            if release_lock:
                ((outcome, payload),) = rows
                assert (outcome, payload["run_id"], payload["attempt"]) == ("success", run_id, 1)
                assert payload["call_id"] and payload["provider"] and payload["model"]
                assert payload["usage"]["total_tokens"] == 4
            else:
                assert rows == []


def _legacy_reader(settings):
    return LegacyKnowledgeReader(
        settings.database_url, settings.schema, model_name="fake", dim=1024
    )


@pytest.mark.parametrize("mode", ["dense", "sparse", "hybrid"])
@pytest.mark.parametrize(("column", "value"), [("category", "other"), ("status", "pending")])
async def test_real_search_rechecks_documents_changed_after_candidate_read(
    configured, monkeypatch, mode, column, value
):
    await asyncio.to_thread(_seed_docs, configured, [(DOC, TITLE, "travel", PASSAGE, 1)])
    reader = _legacy_reader(configured)
    embedding = FakeEmbedder().embed([QUESTION])[0]
    search_args = {
        "mode": mode,
        "embedding": embedding,
        "category": "travel",
        "doc_ids": None,
    }
    assert [hit["doc_id"] for hit in await reader.retrieve(QUESTION, 1, **search_args)] == [DOC]
    original = reader._documents
    candidate_read = asyncio.Event()
    change_committed = Event()
    loop = asyncio.get_running_loop()

    def pause_after_candidates(category, doc_ids):
        docs = original(category, doc_ids)
        if doc_ids is None:
            assert [doc["doc_id"] for doc in docs] == [DOC]
            loop.call_soon_threadsafe(candidate_read.set)
            assert change_committed.wait(4)
        return docs

    monkeypatch.setattr(reader, "_documents", pause_after_candidates)
    task = asyncio.create_task(reader.retrieve(QUESTION, 1, **search_args))
    try:
        await asyncio.wait_for(candidate_read.wait(), 4)
        async with await psycopg.AsyncConnection.connect(configured.database_url) as conn:
            await conn.execute(
                sql.SQL("UPDATE {}.documents SET {}=%s WHERE doc_id=%s").format(
                    sql.Identifier(configured.schema), sql.Identifier(column)
                ),
                (value, DOC),
            )
    finally:
        change_committed.set()
        hits = await asyncio.wait_for(task, 4)
    assert hits == []


@pytest.mark.parametrize("table", ["documents", "data_chunks"])
@pytest.mark.parametrize("cancel", [False, True])
async def test_real_locked_knowledge_read_releases_thread_and_connection(
    configured, monkeypatch, table, cancel
):
    await asyncio.to_thread(_seed_docs, configured, [(DOC, TITLE, "travel", PASSAGE, 1)])
    reader = _legacy_reader(configured)
    exited = Event()
    original = reader._read

    async def track_sync_exit(operation):
        def tracked():
            try:
                return operation()
            finally:
                exited.set()

        return await original(tracked)

    monkeypatch.setattr(reader, "_read", track_sync_exit)
    activity = """
        SELECT pid, wait_event_type FROM pg_stat_activity
        WHERE datname=current_database() AND application_name='nexa_knowledge_read'
    """
    async with (
        await psycopg.AsyncConnection.connect(configured.database_url) as locker,
        await psycopg.AsyncConnection.connect(configured.database_url, autocommit=True) as monitor,
    ):
        await locker.execute(
            sql.SQL("LOCK TABLE {}.{} IN ACCESS EXCLUSIVE MODE").format(
                sql.Identifier(configured.schema), sql.Identifier(table)
            )
        )
        task = asyncio.create_task(
            reader.retrieve(
                QUESTION,
                1,
                mode="dense",
                embedding=FakeEmbedder().embed([QUESTION])[0],
                category="travel",
                doc_ids=None,
            )
        )
        try:
            async with asyncio.timeout(1.5):
                while not any(
                    wait == "Lock" for _, wait in await (await monitor.execute(activity)).fetchall()
                ):
                    await asyncio.sleep(0.01)
            if cancel:
                started = asyncio.get_running_loop().time()
                with pytest.raises(TimeoutError):
                    await asyncio.wait_for(task, 0.05)
                assert task.cancelled()
                assert asyncio.get_running_loop().time() - started < 1.5
            else:
                with pytest.raises(KnowledgeStoreUnavailableError) as error:
                    await asyncio.wait_for(task, 3.5)
                cause = error.value.__cause__
                assert isinstance(getattr(cause, "orig", cause), psycopg.errors.LockNotAvailable)
            assert exited.is_set()
            async with asyncio.timeout(0.75):
                while await (await monitor.execute(activity)).fetchall():
                    await asyncio.sleep(0.01)
        finally:
            if not task.done():
                task.cancel()
            await asyncio.gather(task, return_exceptions=True)


@pytest.mark.parametrize(
    ("mode", "change"),
    [
        ("adaptive", "pending"),
        ("adaptive", "category"),
        ("adaptive", "refresh"),
        ("agentic", "pending"),
        ("agentic", "after_generation"),
    ],
)
async def test_real_worker_rechecks_combined_evidence(configured, offline_models, mode, change):
    url = configured.database_url
    other = "other-doc"
    other_title = "差旅报销凭证细则"
    other_passage = "差旅报销必须提供有效发票。"
    first_passage = "差旅报销应提供出差审批单。"
    await asyncio.to_thread(
        _seed_docs,
        configured,
        [
            (DOC, TITLE, "travel", first_passage, 1),
            (other, other_title, "travel", other_passage, 1),
        ],
    )
    actions = [
        {"type": "search_in_docs", "query": QUESTION, "category": "travel", "doc_ids": [doc]}
        for doc in (DOC, other)
    ]

    async def change_first():
        status, category = {
            "pending": ("pending", "travel"),
            "category": ("ok", "other"),
            "refresh": ("ok", "travel"),
            "after_generation": ("pending", "travel"),
        }[change]
        async with await psycopg.AsyncConnection.connect(url) as conn:
            await conn.execute(
                sql.SQL(
                    "UPDATE {}.documents SET status=%s, category=%s, title=%s WHERE doc_id=%s"
                ).format(sql.Identifier(configured.schema)),
                (status, category, "最新差旅报销制度", DOC),
            )

    class Provider(OfflineProvider):
        async def acomplete(self, request, *, deployment):
            prompt = request.messages[0]["content"]
            if "查询规划器" in prompt:
                content = {
                    "mode": mode,
                    "rewritten_query": QUESTION,
                    "signals": {"needs_iteration": mode == "agentic"},
                    "actions": actions,
                }
                return ChatResponse(content=json.dumps(content))
            if "收集证据" in prompt:
                self.agent_calls += 1
                if self.agent_calls > len(actions):
                    content = {"action": "finish"}
                else:
                    action = actions[self.agent_calls - 1]
                    content = {**action, "action": "tool", "name": action["type"]}
                return ChatResponse(content=json.dumps(content))
            if "快路由" in prompt or "语义裁判" in prompt:
                return await super().acomplete(request, deployment=deployment)
            messages = "\n".join(message["content"] for message in request.messages)
            generated.append(messages)
            if change == "after_generation":
                await change_first()
                return ChatResponse(content="差旅报销应提供出差审批单[1]。")
            if change == "refresh":
                return ChatResponse(content="差旅报销应提供出差审批单[1]。")
            return ChatResponse(content="差旅报销必须提供有效发票[1]。")

        async def arerank(self, request, *, deployment):
            if request.documents == (f"{other_title}\n{other_passage}",):
                async with await psycopg.AsyncConnection.connect(url, autocommit=True) as conn:
                    async with asyncio.timeout(4):
                        while True:
                            cursor = await conn.execute(
                                "SELECT 1 FROM control.audit_logs WHERE action='kb:read' "
                                "AND payload_jsonb->>'operation'='hybrid' "
                                "AND payload_jsonb->>'run_id'=%s "
                                "AND payload_jsonb->'document_ids'=%s",
                                (request.run_id, Jsonb([DOC])),
                            )
                            if await cursor.fetchone():
                                break
                            await asyncio.sleep(0.01)
                if change != "after_generation":
                    await change_first()
            return await super().arerank(request, deployment=deployment)

    generated = []
    offline_models(Provider(mode))
    async with _browsers(configured, live=True) as (_, employee, _):
        _grant(url)
        worker = wiring.wire_worker(replace(NexaSettings.from_env(), database_url=url))
        created = await employee.post(
            "/runs", json={"scene_id": "knowledge_qa", "input": {"question": QUESTION}}
        )
        assert created.status_code == 202, created.text
        run_id = created.json()["run_id"]
        async with worker.worker_runtime.open(), asyncio.timeout(15):
            await worker.worker_runtime.app.run_worker_async(
                wait=False, install_signal_handlers=False, listen_notify=False
            )
        async with await psycopg.AsyncConnection.connect(url) as conn:
            cursor = await conn.execute(
                "SELECT status, result_payload FROM runtime.runs WHERE run_id=%s", (run_id,)
            )
            status, result = await cursor.fetchone()
            cursor = await conn.execute(
                "SELECT event_type, payload_jsonb FROM runtime.run_events "
                "WHERE run_id=%s ORDER BY seq DESC LIMIT 1",
                (run_id,),
            )
            terminal, public = await cursor.fetchone()
            cursor = await conn.execute(
                "SELECT payload_jsonb->'document_ids', payload_jsonb->'chunk_ids' "
                "FROM control.audit_logs WHERE action='kb:read' AND target=%s "
                "AND payload_jsonb->>'run_id'=%s AND payload_jsonb->>'operation'='deliver'",
                (f"kb:{KB}", run_id),
            )
            delivered = await cursor.fetchall()

        assert (status, terminal, result["mode"]) == ("succeeded", "run.succeeded", mode)
        assert public == {
            key: result[key] for key in ("scene_id", "answer", "citations", "partial")
        }
        (prompt,) = generated
        assert other_passage in prompt
        if change == "after_generation":
            assert first_passage in prompt
            assert public["answer"] == NO_EVIDENCE_REPLY
            assert public["citations"] == []
            assert delivered == []
        elif change == "refresh":
            assert first_passage in prompt and "最新差旅报销制度" in prompt
            assert public["answer"] == "差旅报销应提供出差审批单[1]。"
            (citation,) = public["citations"]
            assert (citation["title"], citation["category"], citation["text"]) == (
                "最新差旅报销制度",
                "travel",
                first_passage,
            )
            assert delivered == [([DOC], [f"{DOC}:0"])]
        else:
            assert first_passage not in prompt
            assert public["answer"] == "差旅报销必须提供有效发票[1]。"
            assert [(c["category"], c["text"]) for c in public["citations"]] == [
                ("travel", other_passage)
            ]
            assert delivered == [([other], [f"{other}:0"])]


async def _evidence_audit(conn, run_id, operation):
    cursor = await conn.execute(
        "SELECT payload_jsonb->'document_ids', payload_jsonb->'chunk_ids' "
        "FROM control.audit_logs WHERE action='kb:read' AND target=%s "
        "AND payload_jsonb->>'run_id'=%s AND payload_jsonb->>'operation'=%s",
        (f"kb:{KB}", run_id, operation),
    )
    return await cursor.fetchall()


async def _wait_for_blocked_query(monitor, locker, fragment):
    async with asyncio.timeout(2):
        while True:
            cursor = await monitor.execute(
                "SELECT 1 FROM pg_stat_activity WHERE datname=current_database() "
                "AND %s = ANY(pg_blocking_pids(pid)) AND strpos(query, %s) > 0",
                (locker.info.backend_pid, fragment),
            )
            if await cursor.fetchone():
                return
            await asyncio.sleep(0.01)


async def _last_run_event(conn, run_id):
    cursor = await conn.execute(
        "SELECT event_type, payload_jsonb FROM runtime.run_events "
        "WHERE run_id=%s ORDER BY seq DESC LIMIT 1",
        (run_id,),
    )
    return await cursor.fetchone()


@pytest.mark.parametrize(
    "case", ["success", "pending", "category", "oversized", "fenced", "expired"]
)
async def test_real_worker_confirms_evidence_in_terminal_transaction(
    configured, offline_models, monkeypatch, case
):
    url = configured.database_url
    await asyncio.to_thread(_seed_docs, configured, [(DOC, TITLE, "travel", PASSAGE, 1)])
    judging = asyncio.Event()
    finish_judging = asyncio.Event()
    audit_staged = asyncio.Event()
    finish_delivery = asyncio.Event()

    class Provider(OfflineProvider):
        async def acomplete(self, request, *, deployment):
            prompt = request.messages[0]["content"]
            if "语义裁判" in prompt:
                judging.set()
                await finish_judging.wait()
            elif case == "oversized" and "快路由" not in prompt:
                return ChatResponse(content=ANSWER + "好" * 16_000, usage=Usage(total_tokens=4))
            return await super().acomplete(request, deployment=deployment)

    offline_models(Provider("standard"))
    if case == "expired":
        original_confirm = KnowledgeService.confirm_delivery

        async def wait_after_audit(self, *args, **kwargs):
            evidence = await original_confirm(self, *args, **kwargs)
            assert evidence
            audit_staged.set()
            await finish_delivery.wait()
            return evidence

        monkeypatch.setattr(KnowledgeService, "confirm_delivery", wait_after_audit)
    async with _browsers(configured, live=True) as (_, employee, _):
        _grant(url)
        worker = wiring.wire_worker(replace(NexaSettings.from_env(), database_url=url))
        created = await employee.post(
            "/runs",
            json={
                "scene_id": "knowledge_qa",
                "input": {"question": QUESTION, "category": "travel"},
            },
        )
        assert created.status_code == 202, created.text
        run_id = created.json()["run_id"]
        async with (
            worker.worker_runtime.open(),
            await psycopg.AsyncConnection.connect(url) as locker,
            await psycopg.AsyncConnection.connect(url, autocommit=True) as monitor,
            asyncio.timeout(15),
        ):
            task = asyncio.create_task(
                worker.worker_runtime.app.run_worker_async(
                    wait=False, install_signal_handlers=False, listen_notify=False
                )
            )
            try:
                await asyncio.wait_for(judging.wait(), 5)
                if case == "expired":
                    await monitor.execute(
                        "UPDATE runtime.runs SET lease_until=clock_timestamp()"
                        "+interval '1.5 seconds' WHERE run_id=%s",
                        (run_id,),
                    )
                    finish_judging.set()
                    await asyncio.wait_for(audit_staged.wait(), 1.5)
                    assert await _evidence_audit(monitor, run_id, "deliver") == []
                    async with asyncio.timeout(2):
                        while True:
                            cursor = await monitor.execute(
                                "SELECT lease_until <= clock_timestamp() "
                                "FROM runtime.runs WHERE run_id=%s",
                                (run_id,),
                            )
                            if await cursor.fetchone() == (True,):
                                break
                            await asyncio.sleep(0.01)
                    finish_delivery.set()
                else:
                    await locker.execute(
                        "SELECT run_id FROM runtime.runs WHERE run_id=%s FOR UPDATE", (run_id,)
                    )
                    finish_judging.set()
                    await _wait_for_blocked_query(
                        monitor, locker, "FROM runtime.runs WHERE tenant_id"
                    )
                    assert await _evidence_audit(monitor, run_id, "deliver") == []
                    if case in ("pending", "category"):
                        column, value = (
                            ("status", "pending") if case == "pending" else ("category", "other")
                        )
                        await monitor.execute(
                            sql.SQL("UPDATE {}.documents SET {}=%s WHERE doc_id=%s").format(
                                sql.Identifier(configured.schema), sql.Identifier(column)
                            ),
                            (value, DOC),
                        )
                    elif case == "fenced":
                        await locker.execute(
                            "UPDATE runtime.runs SET fencing_token=fencing_token+1 WHERE run_id=%s",
                            (run_id,),
                        )
                    await locker.commit()
                await task
            finally:
                await locker.rollback()
                if not task.done():
                    task.cancel()
                await asyncio.gather(task, return_exceptions=True)

            cursor = await monitor.execute(
                "SELECT status, result_payload, checkpoint_id FROM runtime.runs WHERE run_id=%s",
                (run_id,),
            )
            status, result, checkpoint_id = await cursor.fetchone()
            terminal, public = await _last_run_event(monitor, run_id)
            delivered = await _evidence_audit(monitor, run_id, "deliver")
            if case == "oversized":
                assert (status, result, terminal, public) == (
                    "failed",
                    None,
                    "run.failed",
                    {"error_code": "invalid_answer"},
                )
                assert delivered == []
            elif case in ("fenced", "expired"):
                assert (status, result, checkpoint_id, terminal) == (
                    "running",
                    None,
                    None,
                    "run.queued",
                )
                assert delivered == []
            else:
                assert (status, terminal) == ("succeeded", "run.succeeded")
                assert public == {
                    key: result[key] for key in ("scene_id", "answer", "citations", "partial")
                }
                if case == "success":
                    assert public["answer"] == ANSWER
                    assert [item["category"] for item in public["citations"]] == ["travel"]
                    assert delivered == [([DOC], [f"{DOC}:0"])]
                else:
                    assert (public["answer"], public["citations"], public["partial"]) == (
                        NO_EVIDENCE_REPLY,
                        [],
                        False,
                    )
                    assert delivered == []


@pytest.mark.parametrize("mode", ["adaptive", "agentic"])
@pytest.mark.parametrize("categories", [("travel", ""), ("", "travel"), ("travel", "travel")])
async def test_real_worker_preserves_all_scopes_for_duplicate_evidence(
    configured, offline_models, monkeypatch, mode, categories
):
    url = configured.database_url
    await asyncio.to_thread(_seed_docs, configured, [(DOC, TITLE, "travel", PASSAGE, 1)])
    actions = [
        {"type": "search_passages", "query": query, "category": category}
        for query, category in zip((QUESTION, f"{QUESTION}报销凭证"), categories, strict=True)
    ]

    class Provider(OfflineProvider):
        async def acomplete(self, request, *, deployment):
            prompt = request.messages[0]["content"]
            if "查询规划器" in prompt:
                return ChatResponse(
                    content=json.dumps(
                        {
                            "mode": mode,
                            "rewritten_query": QUESTION,
                            "signals": {"needs_iteration": mode == "agentic"},
                            "actions": actions,
                        }
                    )
                )
            if "收集证据" in prompt:
                index = self.agent_calls
                self.agent_calls += 1
                decision = (
                    {**actions[index], "action": "tool", "name": "search_passages"}
                    if index < len(actions)
                    else {"action": "finish"}
                )
                return ChatResponse(content=json.dumps(decision))
            return await super().acomplete(request, deployment=deployment)

    original_recheck = KnowledgeService.recheck_evidence
    changed = False

    async def recheck_after_category_change(self, ctx, kb_ids, hits, **kwargs):
        nonlocal changed
        if not changed:
            async with await psycopg.AsyncConnection.connect(url) as conn:
                run_id = ctx.request_id.removeprefix("run:")
                assert await _evidence_audit(conn, run_id, "hybrid") == [([DOC], [f"{DOC}:0"])] * 2
                await conn.execute(
                    sql.SQL("UPDATE {}.documents SET category='other' WHERE doc_id=%s").format(
                        sql.Identifier(configured.schema)
                    ),
                    (DOC,),
                )
            changed = True
        return await original_recheck(self, ctx, kb_ids, hits, **kwargs)

    monkeypatch.setattr(KnowledgeService, "recheck_evidence", recheck_after_category_change)
    offline_models(Provider(mode))
    async with _browsers(configured, live=True) as (_, employee, _):
        _grant(url)
        worker = wiring.wire_worker(replace(NexaSettings.from_env(), database_url=url))
        created = await employee.post(
            "/runs", json={"scene_id": "knowledge_qa", "input": {"question": QUESTION}}
        )
        assert created.status_code == 202, created.text
        run_id = created.json()["run_id"]
        async with worker.worker_runtime.open(), asyncio.timeout(15):
            await worker.worker_runtime.app.run_worker_async(
                wait=False, install_signal_handlers=False, listen_notify=False
            )
        async with await psycopg.AsyncConnection.connect(url) as conn:
            terminal, public = await _last_run_event(conn, run_id)
            delivered = await _evidence_audit(conn, run_id, "deliver")
        assert changed
        assert terminal == "run.succeeded"
        if "" in categories:
            assert public["answer"] == ANSWER
            assert [(item["category"], item["text"]) for item in public["citations"]] == [
                ("other", PASSAGE)
            ]
            assert delivered == [([DOC], [f"{DOC}:0"])]
        else:
            assert (public["answer"], public["citations"], delivered) == (NO_EVIDENCE_REPLY, [], [])


async def _create_knowledge_run(configured, employee):
    url = configured.database_url
    worker = wiring.wire_worker(replace(NexaSettings.from_env(), database_url=url))
    created = await employee.post(
        "/runs",
        json={
            "scene_id": "knowledge_qa",
            "input": {"question": QUESTION, "category": "travel"},
        },
    )
    assert created.status_code == 202, created.text
    return worker, created.json()["run_id"]


@pytest.mark.parametrize("case", ["delete_chunks", "rebuild_chunks"])
async def test_real_worker_rejects_changed_chunks_in_terminal_transaction(
    configured, offline_models, monkeypatch, case
):
    url = configured.database_url
    await asyncio.to_thread(_seed_docs, configured, [(DOC, TITLE, "travel", PASSAGE, 1)])
    judging = asyncio.Event()
    finish_judging = asyncio.Event()
    vectors_deleted = Event()
    resume_delete = Event()

    class Provider(OfflineProvider):
        async def acomplete(self, request, *, deployment):
            if "语义裁判" in request.messages[0]["content"]:
                judging.set()
                await finish_judging.wait()
            return await super().acomplete(request, deployment=deployment)

    offline_models(Provider("standard"))
    original_delete = DocumentStore.delete_document

    def pause_after_vectors(self, doc_id):
        vectors_deleted.set()
        assert resume_delete.wait(10)
        return original_delete(self, doc_id)

    if case == "delete_chunks":
        monkeypatch.setattr(DocumentStore, "delete_document", pause_after_vectors)

    async with _browsers(configured, live=True) as (app, employee, _):
        _grant(url)
        worker, run_id = await _create_knowledge_run(configured, employee)
        async with (
            worker.worker_runtime.open(),
            await psycopg.AsyncConnection.connect(url) as locker,
            await psycopg.AsyncConnection.connect(url, autocommit=True) as monitor,
            httpx.AsyncClient(base_url=str(employee.inner.base_url)) as admin_http,
            asyncio.timeout(20),
        ):
            admin = AsyncBrowserClient(admin_http, app)
            assert (await admin.login(ADMIN_USER, ADMIN_PASSWORD)).status_code == 200
            task = asyncio.create_task(
                worker.worker_runtime.app.run_worker_async(
                    wait=False, install_signal_handlers=False, listen_notify=False
                )
            )
            delete_task = None
            try:
                await asyncio.wait_for(judging.wait(), 5)
                await locker.execute(
                    "SELECT run_id FROM runtime.runs WHERE run_id=%s FOR UPDATE", (run_id,)
                )
                finish_judging.set()
                await _wait_for_blocked_query(monitor, locker, "FROM runtime.runs WHERE tenant_id")
                assert await _evidence_audit(monitor, run_id, "deliver") == []
                if case == "delete_chunks":
                    delete_task = asyncio.create_task(admin.delete(f"/documents/{DOC}"))
                    await asyncio.to_thread(vectors_deleted.wait, 5)
                    remaining = await monitor.execute(
                        sql.SQL("SELECT 1 FROM {}.data_chunks WHERE node_id=%s").format(
                            sql.Identifier(configured.schema)
                        ),
                        (f"{DOC}:0",),
                    )
                    assert await remaining.fetchone() is None
                    document = await monitor.execute(
                        sql.SQL("SELECT status FROM {}.documents WHERE doc_id=%s").format(
                            sql.Identifier(configured.schema)
                        ),
                        (DOC,),
                    )
                    assert await document.fetchone() == ("ok",)
                else:
                    for status in ("queued", "processing"):
                        await monitor.execute(
                            sql.SQL("UPDATE {}.documents SET status=%s WHERE doc_id=%s").format(
                                sql.Identifier(configured.schema)
                            ),
                            (status, DOC),
                        )
                    await monitor.execute(
                        sql.SQL(
                            "UPDATE {}.data_chunks SET text=%s, "
                            "metadata_=jsonb_set(metadata_, '{{page}}', %s) WHERE node_id=%s"
                        ).format(sql.Identifier(configured.schema)),
                        ("重建后的差旅报销条款。", Jsonb(9), f"{DOC}:0"),
                    )
                    await monitor.execute(
                        sql.SQL("UPDATE {}.documents SET status='ok' WHERE doc_id=%s").format(
                            sql.Identifier(configured.schema)
                        ),
                        (DOC,),
                    )
                await locker.commit()
                await task
            finally:
                resume_delete.set()
                await locker.rollback()
                if not task.done():
                    task.cancel()
                await asyncio.gather(task, return_exceptions=True)
                if delete_task is not None:
                    response = await delete_task
                    assert response.status_code == 204

            terminal, public = await _last_run_event(monitor, run_id)
            delivered = await _evidence_audit(monitor, run_id, "deliver")
            assert (terminal, public["answer"], public["citations"], delivered) == (
                "run.succeeded",
                NO_EVIDENCE_REPLY,
                [],
                [],
            )


@pytest.mark.parametrize("case", ["allowed_kb_ids", "disabled"])
async def test_real_worker_reloads_principal_in_terminal_transaction(
    configured, offline_models, case
):
    url = configured.database_url
    await asyncio.to_thread(_seed_docs, configured, [(DOC, TITLE, "travel", PASSAGE, 1)])
    judging = asyncio.Event()
    finish_judging = asyncio.Event()

    class Provider(OfflineProvider):
        async def acomplete(self, request, *, deployment):
            if "语义裁判" in request.messages[0]["content"]:
                judging.set()
                await finish_judging.wait()
            return await super().acomplete(request, deployment=deployment)

    offline_models(Provider("standard"))
    async with _browsers(configured, live=True) as (_, employee, _):
        _grant(url)
        worker, run_id = await _create_knowledge_run(configured, employee)
        async with (
            worker.worker_runtime.open(),
            await psycopg.AsyncConnection.connect(url) as locker,
            await psycopg.AsyncConnection.connect(url, autocommit=True) as monitor,
            asyncio.timeout(15),
        ):
            task = asyncio.create_task(
                worker.worker_runtime.app.run_worker_async(
                    wait=False, install_signal_handlers=False, listen_notify=False
                )
            )
            try:
                await asyncio.wait_for(judging.wait(), 5)
                await locker.execute(
                    "SELECT run_id FROM runtime.runs WHERE run_id=%s FOR UPDATE", (run_id,)
                )
                finish_judging.set()
                await _wait_for_blocked_query(monitor, locker, "FROM runtime.runs WHERE tenant_id")
                await monitor.execute(
                    """
                    UPDATE control.principals SET status=%s, allowed_kb_ids=%s
                    WHERE tenant_id=%s AND username_key='employee-one'
                    """,
                    (
                        "disabled" if case == "disabled" else "active",
                        [] if case == "allowed_kb_ids" else [KB],
                        TENANT,
                    ),
                )
                await locker.commit()
                await task
            finally:
                await locker.rollback()
                if not task.done():
                    task.cancel()
                await asyncio.gather(task, return_exceptions=True)

            cursor = await monitor.execute(
                "SELECT status, result_payload FROM runtime.runs WHERE run_id=%s", (run_id,)
            )
            status, result = await cursor.fetchone()
            terminal, public = await _last_run_event(monitor, run_id)
            delivered = await _evidence_audit(monitor, run_id, "deliver")
            assert (status, result, terminal, public, delivered) == (
                "failed",
                None,
                "run.failed",
                {"error_code": "authorization_error"},
                [],
            )


@pytest.mark.parametrize("categories", [("", "travel"), ("travel", "")])
async def test_real_worker_preserves_scopes_for_duplicate_adaptive_action_ids(
    configured, offline_models, monkeypatch, categories
):
    url = configured.database_url
    await asyncio.to_thread(_seed_docs, configured, [(DOC, TITLE, "travel", PASSAGE, 1)])
    actions = [
        {"id": "a1", "type": "search_passages", "query": query, "category": category}
        for query, category in zip((QUESTION, f"{QUESTION}报销凭证"), categories, strict=True)
    ]

    class Provider(OfflineProvider):
        async def acomplete(self, request, *, deployment):
            prompt = request.messages[0]["content"]
            if "查询规划器" in prompt:
                return ChatResponse(
                    content=json.dumps(
                        {
                            "mode": "adaptive",
                            "rewritten_query": QUESTION,
                            "actions": actions,
                        }
                    )
                )
            return await super().acomplete(request, deployment=deployment)

    original_recheck = KnowledgeService.recheck_evidence
    changed = False

    async def recheck_after_category_change(self, ctx, kb_ids, hits, **kwargs):
        nonlocal changed
        if not changed:
            async with await psycopg.AsyncConnection.connect(url) as conn:
                run_id = ctx.request_id.removeprefix("run:")
                assert await _evidence_audit(conn, run_id, "hybrid") == [([DOC], [f"{DOC}:0"])] * 2
                await conn.execute(
                    sql.SQL("UPDATE {}.documents SET category='other' WHERE doc_id=%s").format(
                        sql.Identifier(configured.schema)
                    ),
                    (DOC,),
                )
            changed = True
        return await original_recheck(self, ctx, kb_ids, hits, **kwargs)

    monkeypatch.setattr(KnowledgeService, "recheck_evidence", recheck_after_category_change)
    offline_models(Provider("adaptive"))
    async with _browsers(configured, live=True) as (_, employee, _):
        _grant(url)
        worker = wiring.wire_worker(replace(NexaSettings.from_env(), database_url=url))
        created = await employee.post(
            "/runs", json={"scene_id": "knowledge_qa", "input": {"question": QUESTION}}
        )
        assert created.status_code == 202, created.text
        run_id = created.json()["run_id"]
        async with worker.worker_runtime.open(), asyncio.timeout(15):
            await worker.worker_runtime.app.run_worker_async(
                wait=False, install_signal_handlers=False, listen_notify=False
            )
        async with await psycopg.AsyncConnection.connect(url) as conn:
            terminal, public = await _last_run_event(conn, run_id)
            delivered = await _evidence_audit(conn, run_id, "deliver")
        assert changed
        assert terminal == "run.succeeded"
        assert public["answer"] == ANSWER
        assert [(item["category"], item["text"]) for item in public["citations"]] == [
            ("other", PASSAGE)
        ]
        assert delivered == [([DOC], [f"{DOC}:0"])]


async def test_knowledge_qa_finalizer_budget_keeps_checkpoint(
    configured, monkeypatch, offline_models
):
    url = configured.database_url
    offline_models(OfflineProvider("standard"))
    await asyncio.to_thread(_seed_docs, configured, [(DOC, TITLE, "travel", PASSAGE, 1)])
    async with _browsers(configured, live=True) as (_, employee, _):
        _grant(url)
        worker = wiring.wire_worker(replace(NexaSettings.from_env(), database_url=url))
        worker_scenario = worker.run_service.scenario_registry["knowledge_qa"]["1"]
        worker_scenario._budget = BudgetLimits(max_steps=8)
        created = await employee.post(
            "/runs", json={"scene_id": "knowledge_qa", "input": {"question": QUESTION}}
        )
        assert created.status_code == 202, created.text
        run_id = created.json()["run_id"]
        async with worker.worker_runtime.open(), asyncio.timeout(15):
            await worker.worker_runtime.app.run_worker_async(
                wait=False, install_signal_handlers=False, listen_notify=False
            )
        with psycopg.connect(url) as conn:
            status, checkpoint_id, saved = conn.execute(
                "SELECT status, checkpoint_id, result_payload FROM runtime.runs WHERE run_id=%s",
                (run_id,),
            ).fetchone()
            refs = conn.execute(
                "SELECT count(*) FROM runtime.run_checkpoint_refs WHERE run_id=%s",
                (run_id,),
            ).fetchone()[0]
            stored = conn.execute(
                "SELECT checkpoint_id FROM runtime.checkpoints "
                "WHERE thread_id=%s AND checkpoint_id=%s AND checkpoint_ns=''",
                (f"{TENANT}:{run_id}", checkpoint_id),
            ).fetchone()
            error = conn.execute(
                "SELECT payload_jsonb FROM runtime.run_events "
                "WHERE run_id=%s ORDER BY seq DESC LIMIT 1",
                (run_id,),
            ).fetchone()[0]
        assert (status, saved) == ("failed", None)
        assert error == {"error_code": "budget_exceeded"}
        assert checkpoint_id
        assert refs >= 1
        assert stored == (checkpoint_id,)
