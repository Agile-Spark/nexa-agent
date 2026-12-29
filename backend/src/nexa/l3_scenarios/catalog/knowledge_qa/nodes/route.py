from langgraph.runtime import Runtime

from nexa.contracts.errors import ModelGatewayError, ModelUnavailableError

from ..deps import KnowledgeQAExecution
from ..planning.parse import parse_fast_route
from ..planning.prompts import build_fast_route_messages
from ..planning.types import AUX_MAX_TOKENS
from ..state import KnowledgeQAState, history_of


async def fast_route(state: KnowledgeQAState, runtime: Runtime[KnowledgeQAExecution]) -> dict:
    runtime.context.budget.step()
    history = history_of(state)
    try:
        result = await runtime.context.complete(
            build_fast_route_messages(state["question"], history),
            temperature=0,
            max_tokens=AUX_MAX_TOKENS,
        )
    except ModelUnavailableError:
        if runtime.context.model_gateway is None:
            raise
        parsed = None
    except ModelGatewayError:
        parsed = None
    else:
        parsed = parse_fast_route(result.content or "")
    intent = parsed["intent"] if parsed else "knowledge_qa"
    return {
        "intent": intent,
        "need_retrieval": intent == "knowledge_qa",
        "needs_plan": intent == "knowledge_qa"
        and (bool(history) or bool(parsed and parsed["needs_plan"])),
    }
