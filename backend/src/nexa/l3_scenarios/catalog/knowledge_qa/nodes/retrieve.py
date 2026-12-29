from typing import Any

from langgraph.runtime import Runtime

from nexa.l3_scenarios.catalog.knowledge_qa.deps import KnowledgeQAExecution
from nexa.l3_scenarios.catalog.knowledge_qa.evidence_audit import (
    audit_evidence,
    documents_mode,
    key_conditions,
)
from nexa.l3_scenarios.catalog.knowledge_qa.planning.types import MAX_STANDARD_RETRIES
from nexa.l3_scenarios.catalog.knowledge_qa.state import KnowledgeQAState


async def retrieve(
    state: KnowledgeQAState, runtime: Runtime[KnowledgeQAExecution]
) -> dict[str, Any]:
    runtime.context.budget.step()
    config = state["retrieval_config"]
    hits = await runtime.context.search(
        config["query"], top_k=config["top_k"], category=state.get("category", "")
    )
    return {"reranked_results": hits}


async def evaluate_retrieval(
    state: KnowledgeQAState, runtime: Runtime[KnowledgeQAExecution]
) -> dict[str, Any]:
    runtime.context.budget.step()
    deps = runtime.context
    hits = state.get("reranked_results", [])
    query = str((state.get("retrieval_config") or {}).get("query", "") or state.get("question", ""))
    need = state.get("need") or {}
    audit = audit_evidence(
        state.get("question", "") or query,
        hits,
        query=query,
        threshold=deps.evidence_threshold,
        conditions=key_conditions(need),
        attempts=state.get("retrieval_retry", 0) + 1,
        max_attempts=MAX_STANDARD_RETRIES + 1,
        underspecified=bool((need.get("signals") or {}).get("underspecified")),
        documents=documents_mode(need),
    )
    action = audit["next_action"]
    update: dict[str, Any] = {
        "evidence_score": audit["relevance"],
        "evidence_sufficient": audit["verdict"] in ("sufficient", "partial"),
        "evidence_audit": audit,
        "coverage_gaps": audit["gaps"],
        "partial": audit["verdict"] == "partial",
        "next_action": "continue",
    }
    if action == "retry":
        update["retrieval_retry"] = state.get("retrieval_retry", 0) + 1
        update["next_action"] = "retry_retrieval"
    elif action in ("refuse", "clarify"):
        update["fixed_reply"] = "no_evidence" if action == "refuse" else "clarify"
        update["next_action"] = action
    return update
