import asyncio
import json
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from hashlib import sha256

import psycopg
import pytest
from llama_index.core.schema import NodeRelationship, RelatedNodeInfo, TextNode
from psycopg.types.json import Jsonb
from tests.integration.test_runs_api_and_sse import TENANT, _browsers, _next_frame
from tests.support.fake_embedder import FakeEmbedder

from nexa.composition import NexaSettings, wiring
from nexa.contracts.errors import AuthorizationError, ModelUnavailableError
from nexa.contracts.model import (
    ChatResponse,
    EmbedResponse,
    ModelDeploymentSpec,
    ModelRouterConfig,
    RerankHit,
    RerankResponse,
    Usage,
)
from nexa.contracts.security import SecurityContext
from nexa.l3_scenarios.catalog.knowledge_qa.graphs.rag_qa import build_rag_graph
from nexa.l3_scenarios.catalog.knowledge_qa.prompts import NO_EVIDENCE_REPLY, OUT_OF_SCOPE_REPLY
from nexa.l5_model_gateway import ModelGateway, ModelRouter
from nexa.l6_adapters.knowledge.legacy import LegacyKnowledgeReader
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
    def __init__(self, path, *, degraded=False):
        self.path = path
        self.degraded = degraded
        self.requests = []
        self.agent_calls = 0

    async def acomplete(self, request, *, deployment):
        self.requests.append(request)
        prompt = request.messages[0]["content"]
        if "快路由" in prompt:
            result = {
                "intent": "out_of_scope" if self.path == "outside" else "knowledge_qa",
                "needs_plan": self.path in {"adaptive", "agentic"},
            }
        elif "查询规划器" in prompt:
            result = {
                "mode": self.path,
                "rewritten_query": QUESTION,
                "signals": {"needs_iteration": self.path == "agentic"},
                "actions": [{"type": "search_in_docs", "query": QUESTION, "titles": [TITLE]}],
            }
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
            tuple(tuple(vector) for vector in FakeEmbedder().embed(list(request.texts))), "fake"
        )

    async def arerank(self, request, *, deployment):
        self.requests.append(request)
        if self.degraded:
            raise ModelUnavailableError("offline rerank failure")
        return RerankResponse(
            tuple(RerankHit(i, 1.0) for i in range(len(request.documents))), "rank"
        )


class Ledger:
    def __init__(self):
        self.attempts = []

    async def record(self, run_id, call_id, attempt, provider, model, usage, outcome):
        self.attempts.append((run_id, call_id, attempt, model, outcome))


def _gateway(provider):
    config = ModelRouterConfig(
        (
            ModelDeploymentSpec("chat", "chat-default", "fake", "chat", "chat"),
            ModelDeploymentSpec("embed", "bge-m3", "fake", "embed", "embedding"),
            ModelDeploymentSpec("rank", "rerank", "fake", "rank", "rerank"),
        )
    )
    ledger = Ledger()
    return ModelGateway(provider, ModelRouter(config), ledger_hook=ledger), ledger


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
        "outside",
        "insufficient",
        "disabled",
        "scope",
        "kb",
        "policy",
    ],
)
async def test_knowledge_qa_real_worker_and_sse(configured, monkeypatch, case):
    url = configured.database_url
    mode = case if case in {"standard", "adaptive", "agentic", "outside"} else "standard"
    if case == "policy":
        mode = "adaptive"
    provider = OfflineProvider(mode, degraded=case == "standard")
    gateway, ledger = _gateway(provider)
    monkeypatch.setattr(wiring, "build_model_gateway", lambda _: gateway)
    await asyncio.to_thread(_seed_docs, configured, [(DOC, TITLE, "travel", PASSAGE, 1)])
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
                    "category": "missing" if case == "insufficient" else "travel",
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
            assert all(request.run_id == run_id for request in provider.requests)
            assert len(ledger.attempts) == len(provider.requests)
            assert all(entry[0] == run_id for entry in ledger.attempts)
            if case == "outside":
                assert public["answer"] == OUT_OF_SCOPE_REPLY
                assert public["citations"] == [] and reads == []
            elif case == "insufficient":
                assert public["answer"] == NO_EVIDENCE_REPLY
                assert public["citations"] == [] and reads
            else:
                assert public["answer"] == ANSWER
                assert public["citations"] == [
                    {
                        "index": 1,
                        "title": TITLE,
                        "category": "travel",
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


async def test_real_filtered_search_document_reads_versions_and_tenant_isolation(
    configured, monkeypatch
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
    provider = OfflineProvider("standard")
    gateway, _ = _gateway(provider)
    monkeypatch.setattr(wiring, "build_model_gateway", lambda _: gateway)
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
