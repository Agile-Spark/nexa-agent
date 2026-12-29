from typing import Any, TypedDict

from nexa.l3_scenarios.catalog.knowledge_qa.messages import PromptMessage
from nexa.l3_scenarios.kernel.memory import ChatMessage


class KnowledgeQAState(TypedDict, total=False):
    # initialize
    question: str
    history: tuple[ChatMessage, ...]
    category: str
    # fast_route
    intent: str
    need_retrieval: bool
    needs_plan: bool
    # plan
    rewritten_query: str
    mode: str
    need: dict[str, Any]
    actions: list[dict[str, Any]]
    retrieval_config: dict[str, Any]
    coverage_gaps: list[str]
    partial: bool
    fixed_reply: str
    # 检索
    reranked_results: list[dict[str, Any]]
    evidence_score: float
    evidence_sufficient: bool
    evidence_audit: dict[str, Any]
    # 生成
    context_evidence: list[dict[str, Any]]
    context: str
    citations: list[dict[str, Any]]
    answer: str
    high_risk: bool
    validation_result: dict[str, Any]
    retry_count: int
    retrieval_retry: int
    next_action: str


def history_of(state: KnowledgeQAState) -> list[PromptMessage]:
    return [
        PromptMessage(message["role"], message["content"]) for message in state.get("history", ())
    ]
