from datetime import UTC, datetime, timedelta
from unittest.mock import AsyncMock

import pytest
from langgraph.checkpoint.memory import InMemorySaver

from nexa.contracts.model import ChatResponse
from nexa.contracts.run import RunSnapshot, ScenarioRunContext
from nexa.contracts.security import SecurityContext
from nexa.l3_scenarios.catalog.knowledge_qa import KnowledgeQAScenario
from nexa.l3_scenarios.catalog.knowledge_qa.nodes.adaptive import adaptive_merge
from nexa.l3_scenarios.catalog.knowledge_qa.planning.validate import validate_plan
from nexa.l3_scenarios.catalog.knowledge_qa.prompts import FALLBACK_HEADER
from nexa.l3_scenarios.kernel.budget import BudgetLimits

QUESTION = "差旅报销上限是多少？"
PASSAGE = "差旅报销上限为500元。"
HIT = {
    "chunk_id": "chunk",
    "doc_id": "doc",
    "title": "差旅报销",
    "category": "travel",
    "text": PASSAGE,
    "score": 0.9,
    "vector_score": 0.9,
    "metadata": {"article_no": "第1条", "page": 2},
}


@pytest.mark.parametrize(
    "broken",
    [
        {"actions": 1},
        {"actions": "search"},
        {"actions": {}},
        {"actions": [False]},
        {"actions": [{"type": "search_in_docs", "titles": [False]}]},
        {"actions": [{"type": "search_passages", "query": {"x": "y"}}]},
        {"targets": "差旅报销"},
        {"scope": {"category": []}},
        {"signals": {"needs_iteration": "false"}},
        {"constraints": [1]},
        {"rewritten_query": "\x00"},
        {"rewritten_query": ["差旅"]},
    ],
)
def test_malformed_plan_uses_original_standard_query_and_category(broken):
    draft = {
        "mode": "adaptive",
        "rewritten_query": "改写",
        "targets": ["差旅报销"],
        "actions": [{"type": "search_in_docs", "titles": ["差旅报销"]}],
        **broken,
    }
    plan = validate_plan(draft, question=QUESTION, category="travel", retry=1)
    assert plan["mode"] == "standard"
    assert plan["rewritten_query"] == plan["retrieval_config"]["query"] == QUESTION
    assert plan["retrieval_config"]["retry"] == 1
    assert plan["need"]["scope"]["category"] == "travel"
    assert plan["actions"] == [
        {"id": "a1", "type": "search_passages", "query": QUESTION, "titles": []}
    ]


def test_validate_plan_rewrites_duplicate_action_ids():
    plan = validate_plan(
        {
            "mode": "adaptive",
            "rewritten_query": QUESTION,
            "actions": [
                {"id": "a1", "type": "search_passages", "query": QUESTION, "category": ""},
                {
                    "id": "a1",
                    "type": "search_passages",
                    "query": f"{QUESTION}报销凭证",
                    "category": "travel",
                },
            ],
        },
        question=QUESTION,
        category="",
    )
    assert [action["id"] for action in plan["actions"]] == ["a1", "a2"]
    assert [action["category"] for action in plan["actions"]] == ["", "travel"]


async def test_adaptive_merge_keeps_each_duplicate_id_lane_scope():
    class Runtime:
        context = type(
            "Ctx",
            (),
            {"budget": type("Budget", (), {"step": staticmethod(lambda: None)})()},
        )()

    hits = []
    for category in ("", "travel"):
        hits.append(
            {
                **HIT,
                "evidence_scope": {"category": category, "doc_ids": None},
            }
        )
    merged = await adaptive_merge(
        {
            "actions": [
                {"id": "a1", "type": "search_passages", "query": QUESTION, "category": ""},
                {
                    "id": "a1",
                    "type": "search_passages",
                    "query": f"{QUESTION}报销凭证",
                    "category": "travel",
                },
            ],
            "round_lanes": [
                {"order": 0, "id": "a1", "hits": [hits[0]]},
                {"order": 1, "id": "a1", "hits": [hits[1]]},
            ],
        },
        Runtime(),
    )
    assert merged["reranked_results"][0]["evidence_scopes"] == [
        {"category": "", "doc_ids": None},
        {"category": "travel", "doc_ids": None},
    ]


class Checkpoints:
    def open_session(self, thread_id, checkpoint_id):
        self.saver = InMemorySaver()
        return self

    def take_batch(self, *, thread_id):
        return self.saver.get_tuple({"configurable": {"thread_id": thread_id}})


def _unchanged_evidence(ctx, kb_ids, hits, **kwargs):
    return hits


def _context(**input_payload):
    now = datetime.now(UTC)
    security = SecurityContext(
        "tenant",
        "one",
        "one",
        frozenset(),
        frozenset(),
        frozenset({"kb"}),
        "req",
        now,
        now + timedelta(minutes=1),
    )
    snapshot = RunSnapshot(
        "snapshot",
        "tenant",
        "run",
        "knowledge_qa",
        "1",
        index_versions={"default": "v1"},
        input_payload={"question": QUESTION, **input_payload},
    )
    return ScenarioRunContext("live", security, snapshot, "run")


@pytest.mark.parametrize(
    ("candidate", "verdict", "expected_call_count", "accepted"),
    [
        ("差旅报销上限为500元[1]。", "supported", 3, True),
        ("差旅报销上限为500元[1]。", "contradicted", 5, False),
        ("差旅报销上限为800元[1]。", None, 3, False),
        ("差旅报销上限为500元[9]。", None, 3, False),
    ],
)
async def test_high_risk_grounding_and_judge_use_the_correct_citation(
    candidate, verdict, expected_call_count, accepted
):
    model, knowledge = AsyncMock(), AsyncMock()
    knowledge.search.return_value = [HIT]
    knowledge.recheck_evidence.side_effect = _unchanged_evidence

    async def reply(request):
        system = request.messages[0]["content"]
        if "快路由" in system:
            return ChatResponse(content='{"intent":"knowledge_qa","needs_plan":false}')
        if "语义裁判" in system:
            assert f"[1] {PASSAGE}" in request.messages[-1]["content"]
            return ChatResponse(content=f'{{"verdict":"{verdict}"}}')
        return ChatResponse(content=candidate)

    model.acomplete.side_effect = reply
    scene = KnowledgeQAScenario(knowledge, model, Checkpoints(), high_risk_keywords=("上限",))
    ctx = _context(kb_ids=["kb"], category="travel")
    result = await scene.advance(ctx, None, None)
    assert result.kind == "succeeded"
    assert result.checkpoint_batch
    assert model.acomplete.await_count == expected_call_count
    assert all(call.args[0].run_id == "run" for call in model.acomplete.await_args_list)
    public = result.candidate_events[0].payload
    assert set(public) == {"scene_id", "answer", "citations", "partial"}
    assert public["citations"] == [
        {
            "index": 1,
            "title": "差旅报销",
            "category": "travel",
            "article_no": "第1条",
            "page": 2,
            "text": PASSAGE,
        }
    ]
    if accepted:
        assert public["answer"] == candidate
    else:
        assert public["answer"].startswith(FALLBACK_HEADER)
        assert f"{PASSAGE} [1]" in public["answer"]
    assert result.result_payload == {**public, "intent": "knowledge_qa", "mode": "standard"}


async def test_budget_prevents_model_and_index_calls():
    model, knowledge = AsyncMock(), AsyncMock()
    scene = KnowledgeQAScenario(knowledge, model, Checkpoints(), budget=BudgetLimits(max_steps=0))
    result = await scene.advance(_context(), None, None)
    assert result.candidate_events[0].payload == {"error_code": "budget_exceeded"}
    model.acomplete.assert_not_awaited()
    knowledge.search.assert_not_awaited()


async def test_adaptive_document_enumeration_can_cite_document_metadata():
    model, knowledge = AsyncMock(), AsyncMock()
    knowledge.recheck_evidence.side_effect = _unchanged_evidence
    knowledge.list_documents.return_value = [
        {"doc_id": "doc", "title": "差旅报销制度", "category": "travel"}
    ]
    model.acomplete.side_effect = [
        ChatResponse(content='{"intent":"knowledge_qa","needs_plan":true}'),
        ChatResponse(
            content='{"task":"enumerate","evidence_kind":"documents","mode":"adaptive",'
            '"actions":[{"type":"list_documents","title_keywords":["差旅报销"]}]}'
        ),
        ChatResponse(content="《差旅报销制度》[1]。"),
        ChatResponse(content='{"verdict":"supported"}'),
    ]
    ctx = _context(question="有哪些差旅报销制度？", category="travel")
    result = await KnowledgeQAScenario(knowledge, model, Checkpoints()).advance(ctx, None, None)

    assert result.kind == "succeeded"
    assert result.result_payload["mode"] == "adaptive"
    assert result.result_payload["answer"] == "《差旅报销制度》[1]。"
    (citation,) = result.result_payload["citations"]
    assert (citation["index"], citation["title"]) == (1, "差旅报销制度")
    knowledge.list_documents.assert_awaited_once_with(
        ctx.security,
        (),
        category="travel",
        title_keywords=["差旅报销"],
        index_versions={"default": "v1"},
        run_id="run",
    )
    knowledge.search.assert_not_awaited()
