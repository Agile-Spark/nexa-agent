from collections.abc import Mapping
from typing import Any

from nexa.contracts.errors import AuthorizationError, DomainError
from nexa.contracts.ports.knowledge import KnowledgeIndexPort
from nexa.contracts.ports.model_gateway import ModelGatewayPort
from nexa.contracts.run import (
    CandidateEvent,
    FinalizeSuccess,
    ResumeSignal,
    ScenarioCheckpointPort,
    ScenarioCompletion,
    ScenarioManifest,
    ScenarioOutcome,
    ScenarioRunContext,
    validate_persistable_string,
)
from nexa.l3_scenarios.catalog.knowledge_qa.risk import DEFAULT_HIGH_RISK_KEYWORDS
from nexa.l3_scenarios.kernel.budget import BudgetLimits, BudgetTracker
from nexa.l3_scenarios.kernel.memory import MemoryAssembler
from nexa.l3_scenarios.kernel.validation import ValidationOutcome, ValidationPipeline
from nexa.l3_scenarios.langgraph_bridge import LangGraphScenarioBridge

from .deps import KnowledgeQAExecution
from .graphs.rag_qa import build_rag_graph
from .prompts import NO_EVIDENCE_REPLY
from .state import KnowledgeQAState

_CLIENT_FIELDS = ("scene_id", "answer", "citations", "partial")
_CITATION_FIELDS = ("index", "title", "category", "article_no", "page", "text")
_DEFAULT_BUDGET = BudgetLimits(max_steps=48, max_model_calls=12, max_tool_calls=24)


def _validate_answer(answer: str) -> ValidationOutcome:
    try:
        validate_persistable_string(answer)
    except ValueError:
        return ValidationOutcome(False, ("invalid_answer_text",))
    if not answer or len(answer) > 16_000:
        return ValidationOutcome(False, ("invalid_answer",))
    return ValidationOutcome(True)


class KnowledgeQAScenario:
    scene_id = "knowledge_qa"
    scene_version = "1"
    manifest = ScenarioManifest(
        state_codec_version="knowledge-qa/1",
        policy_version="read-only/1",
        model_route_version="chat-default/1",
        prompt_versions={
            "fast_route": "kqa-route/1",
            "plan": "kqa-plan/1",
            "answer": "kqa-answer/1",
        },
        tool_versions={"kb_search_passages": "1", "kb_list_documents": "1"},
        index_versions={"default": "v1"},
    )

    def __init__(
        self,
        knowledge: KnowledgeIndexPort | None,
        model_gateway: ModelGatewayPort | None,
        checkpoints: ScenarioCheckpointPort,
        *,
        budget: BudgetLimits = _DEFAULT_BUDGET,
        model: str = "chat-default",
        evidence_threshold: float = 0.6,
        judge_timeout_seconds: float = 20,
        high_risk_keywords: tuple[str, ...] = DEFAULT_HIGH_RISK_KEYWORDS,
    ) -> None:
        self._knowledge = knowledge
        self._model_gateway = model_gateway
        self._budget = budget
        self._model = model
        self._evidence_threshold = evidence_threshold
        self._judge_timeout_seconds = judge_timeout_seconds
        self._high_risk_keywords = high_risk_keywords
        self._memory = MemoryAssembler()
        self._validation = ValidationPipeline((_validate_answer,))
        self._bridge = LangGraphScenarioBridge(checkpoints)
        self._graph = build_rag_graph()

    def _initial_state(self, payload: Mapping[str, Any]) -> KnowledgeQAState:
        question = payload.get("question")
        category = payload.get("category", "")
        history = payload.get("history", ())
        if (
            not isinstance(question, str)
            or not question.strip()
            or len(question) > 2000
            or not isinstance(category, str)
            or not isinstance(history, (list, tuple))
        ):
            raise DomainError("invalid knowledge QA input", code="invalid_scenario_input")
        return {
            "question": question.strip(),
            "category": category.strip(),
            "history": self._memory.assemble(history),
        }

    def _result_payload(self, state: KnowledgeQAState) -> dict[str, Any]:
        answer = state.get("answer", "")
        result = self._validation.validate(answer)
        if not result.passed:
            raise DomainError("invalid knowledge QA answer", code=result.issues[0])
        cited = set(state.get("validation_result", {}).get("cited", []))
        citations = [
            {key: citation.get(key) for key in _CITATION_FIELDS}
            for citation in state.get("citations", ())
            if citation["index"] in cited
        ]
        return {
            "scene_id": self.scene_id,
            "answer": answer,
            "citations": citations,
            "partial": bool(state.get("partial")),
            "intent": state.get("intent", "knowledge_qa"),
            "mode": state.get("mode", "standard"),
        }

    def _finalize_success(
        self,
        execution: KnowledgeQAExecution,
        state: KnowledgeQAState,
        payload: Mapping[str, Any],
    ) -> FinalizeSuccess | None:
        if state.get("fixed_reply"):
            return None
        execution.budget.step()
        hits = state.get("context_evidence", [])
        cited = set(state.get("validation_result", {}).get("cited", []))
        chunk_ids = [
            item["chunk_id"] for item in state.get("citations", ()) if item["index"] in cited
        ]

        async def finalize() -> ScenarioCompletion:
            reader = execution.knowledge
            ctx = execution.ctx
            if reader is None:
                raise AuthorizationError("knowledge index is not accessible")
            current = await execution.budget.wait(
                lambda: reader.confirm_delivery(
                    ctx.security,
                    execution.kb_ids,
                    hits,
                    index_versions=ctx.snapshot.index_versions,
                    run_id=ctx.run_id,
                    cited_chunk_ids=chunk_ids,
                )
            )
            if current:
                categories = {hit["chunk_id"]: hit["category"] for hit in current}
                result = {
                    **payload,
                    "citations": [
                        {**citation, "category": categories[chunk_id]}
                        for citation, chunk_id in zip(payload["citations"], chunk_ids, strict=True)
                    ],
                }
            else:
                result = {**payload, "answer": NO_EVIDENCE_REPLY, "citations": [], "partial": False}
            return ScenarioCompletion(
                CandidateEvent("run.succeeded", {key: result[key] for key in _CLIENT_FIELDS}),
                result,
            )

        return finalize

    async def advance(
        self, ctx: ScenarioRunContext, checkpoint_id: str | None, signal: ResumeSignal | None
    ) -> ScenarioOutcome:
        kb_ids = ctx.snapshot.input_payload.get("kb_ids", ())
        if not isinstance(kb_ids, (tuple, list)) or not all(
            isinstance(kb, str) and kb.strip() for kb in kb_ids
        ):
            code = "invalid_scenario_input"
            return ScenarioOutcome(
                "failed",
                candidate_events=(CandidateEvent("run.failed", {"error_code": code}),),
                error_code=code,
            )
        execution = KnowledgeQAExecution(
            ctx,
            self._knowledge,
            self._model_gateway,
            BudgetTracker(self._budget),
            tuple(kb_ids),
            self._model,
            self._evidence_threshold,
            self._judge_timeout_seconds,
            self._high_risk_keywords,
        )
        return await self._bridge.advance(
            self._graph,
            ctx,
            checkpoint_id,
            signal,
            initial_input=lambda: self._initial_state(ctx.snapshot.input_payload),
            result_payload=self._result_payload,
            client_payload=lambda payload: {key: payload[key] for key in _CLIENT_FIELDS},
            graph_context=execution,
            finalize_success=lambda state, payload: self._finalize_success(
                execution, state, payload
            ),
        )
