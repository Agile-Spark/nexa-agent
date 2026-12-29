"""旁路回复：寒暄、超范围、证据不足。不进入引用强校验。"""

from __future__ import annotations

from typing import Any

from langgraph.runtime import Runtime

from nexa.l3_scenarios.catalog.knowledge_qa.deps import KnowledgeQAExecution
from nexa.l3_scenarios.catalog.knowledge_qa.evidence_audit import clarify_reply
from nexa.l3_scenarios.catalog.knowledge_qa.prompts import (
    NO_EVIDENCE_REPLY,
    OUT_OF_SCOPE_REPLY,
    TOOL_UNAVAILABLE_REPLY,
)
from nexa.l3_scenarios.catalog.knowledge_qa.state import KnowledgeQAState


def _validation() -> dict[str, Any]:
    return {"passed": True, "issues": [], "warnings": [], "cited": []}


async def reply_fixed(
    state: KnowledgeQAState, runtime: Runtime[KnowledgeQAExecution]
) -> dict[str, Any]:
    runtime.context.budget.step()
    reason = state.get("fixed_reply") or (
        "out_of_scope" if state.get("intent") == "out_of_scope" else "no_evidence"
    )
    if reason == "clarify":
        # 冲突 / 条件缺失时明确列出缺口并反问，不给确定答案。
        text = clarify_reply(state.get("evidence_audit") or {})
    else:
        text = (
            OUT_OF_SCOPE_REPLY
            if reason == "out_of_scope"
            else TOOL_UNAVAILABLE_REPLY
            if reason == "tool_unavailable"
            else NO_EVIDENCE_REPLY
        )
    return {
        "answer": text,
        "citations": [],
        "context": "",
        "evidence_sufficient": False,
        "validation_result": _validation(),
        "fixed_reply": reason,
    }
