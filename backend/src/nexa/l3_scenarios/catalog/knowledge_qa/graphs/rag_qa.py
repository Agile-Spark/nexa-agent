"""知识问答主图，三条检索路径共用生成与校验。"""

from langgraph.graph import END, START, StateGraph
from langgraph.graph.state import CompiledStateGraph

from ..deps import KnowledgeQAExecution
from ..nodes.answer import (
    assemble_context,
    confirm_delivery,
    generate_answer,
    quality_gate,
    validate_answer,
)
from ..nodes.bypass import reply_fixed
from ..nodes.plan import plan_request, prepare_standard
from ..nodes.retrieve import evaluate_retrieval, retrieve
from ..nodes.route import fast_route
from ..routers import (
    after_adaptive,
    after_agentic,
    after_context,
    after_delivery,
    after_gate,
    after_plan,
    after_route,
    after_standard,
)
from ..state import KnowledgeQAState
from .adaptive import build_adaptive_graph
from .agentic import build_agentic_graph


def build_rag_graph(*, route_node: str = "fast_route") -> CompiledStateGraph:
    builder = StateGraph(KnowledgeQAState, context_schema=KnowledgeQAExecution)
    builder.add_node(route_node, fast_route)
    builder.add_node(plan_request)
    builder.add_node(prepare_standard)
    builder.add_node(retrieve)
    builder.add_node(evaluate_retrieval)
    builder.add_node(reply_fixed)
    builder.add_node(assemble_context)
    builder.add_node(generate_answer)
    builder.add_node(validate_answer)
    builder.add_node(quality_gate)
    builder.add_node(confirm_delivery)
    builder.add_node("execute_adaptive", build_adaptive_graph())
    builder.add_node("execute_agentic", build_agentic_graph())

    builder.add_edge(START, route_node)
    builder.add_conditional_edges(
        route_node, after_route, ["reply_fixed", "plan_request", "prepare_standard"]
    )
    for node in ("plan_request", "prepare_standard"):
        builder.add_conditional_edges(
            node, after_plan, ["retrieve", "execute_adaptive", "execute_agentic"]
        )
    builder.add_edge("retrieve", "evaluate_retrieval")
    builder.add_conditional_edges(
        "evaluate_retrieval",
        after_standard,
        ["prepare_standard", "reply_fixed", "assemble_context"],
    )
    builder.add_conditional_edges(
        "execute_adaptive", after_adaptive, ["reply_fixed", "assemble_context"]
    )
    builder.add_conditional_edges(
        "execute_agentic", after_agentic, ["reply_fixed", "assemble_context"]
    )
    builder.add_conditional_edges(
        "assemble_context", after_context, ["reply_fixed", "generate_answer"]
    )
    builder.add_edge("generate_answer", "validate_answer")
    builder.add_edge("validate_answer", "quality_gate")
    builder.add_conditional_edges(
        "quality_gate",
        after_gate,
        ["assemble_context", "confirm_delivery"],
    )
    builder.add_conditional_edges("confirm_delivery", after_delivery, ["reply_fixed", END])
    builder.add_edge("reply_fixed", END)
    return builder.compile()
