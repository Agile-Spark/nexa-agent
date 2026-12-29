from typing import Any

from langgraph.runtime import Runtime

from nexa.contracts.errors import ModelGatewayError

from ..deps import KnowledgeQAExecution
from ..planning.parse import parse_plan_draft
from ..planning.prompts import build_plan_messages
from ..planning.types import AUX_MAX_TOKENS
from ..planning.validate import default_standard_plan, validate_plan
from ..state import KnowledgeQAState, history_of


def _plan_update(plan: dict[str, Any]) -> dict[str, Any]:
    return {
        "mode": plan["mode"],
        "need": plan["need"],
        "rewritten_query": plan["rewritten_query"],
        "retrieval_config": plan["retrieval_config"],
        "actions": plan["actions"],
    }


async def prepare_standard(
    state: KnowledgeQAState, runtime: Runtime[KnowledgeQAExecution]
) -> dict[str, Any]:
    runtime.context.budget.step()
    retry = state.get("retrieval_retry", 0)
    question = state["question"]
    rewritten = state.get("rewritten_query") or question
    plan = default_standard_plan(question if retry else rewritten, retry=retry)
    plan["need"] = state.get("need") or plan["need"]
    return _plan_update(plan)


async def plan_request(
    state: KnowledgeQAState, runtime: Runtime[KnowledgeQAExecution]
) -> dict[str, Any]:
    runtime.context.budget.step()
    question = state["question"]
    try:
        result = await runtime.context.complete(
            build_plan_messages(question, history_of(state)),
            temperature=0,
            max_tokens=AUX_MAX_TOKENS,
        )
        draft = parse_plan_draft(result.content or "")
    except ModelGatewayError:
        draft = None
    rewritten = str(draft.get("rewritten_query") or "").strip() if draft else ""
    plan = validate_plan(
        draft,
        question=question,
        rewritten=rewritten or question,
        category=state.get("category", ""),
        retry=state.get("retrieval_retry", 0),
    )
    return _plan_update(plan)
