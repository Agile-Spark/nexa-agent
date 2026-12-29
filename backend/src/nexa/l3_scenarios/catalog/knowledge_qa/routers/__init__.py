"""条件边：按状态把请求送到对应分支，分支之间不互相调用。"""

from __future__ import annotations

from nexa.l3_scenarios.catalog.knowledge_qa.state import KnowledgeQAState


def after_route(state: KnowledgeQAState) -> str:
    intent = state.get("intent")
    if intent == "out_of_scope":
        return "reply_fixed"
    return "plan_request" if state.get("needs_plan") else "prepare_standard"


def after_plan(state: KnowledgeQAState) -> str:
    mode = state.get("mode") or "standard"
    if mode == "adaptive":
        return "execute_adaptive"
    if mode == "agentic":
        return "execute_agentic"
    return "retrieve"


def after_standard(state: KnowledgeQAState) -> str:
    action = state.get("next_action")
    if action == "retry_retrieval":
        return "prepare_standard"
    if action == "refuse":
        return "reply_fixed"
    return "assemble_context"


def after_adaptive(state: KnowledgeQAState) -> str:
    action = state.get("next_action")
    if action == "refuse":
        return "reply_fixed"
    return "assemble_context"


def after_agentic(state: KnowledgeQAState) -> str:
    action = state.get("next_action")
    return "reply_fixed" if action in ("refuse", "tool_unavailable") else "assemble_context"


def after_gate(state: KnowledgeQAState) -> str:
    return "assemble_context" if state.get("next_action") == "regenerate" else "confirm_delivery"


def after_context(state: KnowledgeQAState) -> str:
    return "reply_fixed" if state.get("fixed_reply") else "generate_answer"


def after_delivery(state: KnowledgeQAState) -> str:
    return "reply_fixed" if state.get("fixed_reply") else "__end__"
