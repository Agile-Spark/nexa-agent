"""Adaptive：按计划并行执行各路动作（隔离子图的四个叶子节点），只重试缺失路。

并发由 LangGraph 的 Send 与 max_concurrency 配置驱动，单路异常降级为固定形态的失败 lane，
不打断其他并行路或整个子图。
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

from langgraph.runtime import Runtime
from langgraph.types import Overwrite

from nexa.l3_scenarios.catalog.knowledge_qa.actions import aexecute_action
from nexa.l3_scenarios.catalog.knowledge_qa.deps import KnowledgeQAExecution
from nexa.l3_scenarios.catalog.knowledge_qa.evidence_audit import (
    audit_evidence,
    documents_mode,
    key_conditions,
)
from nexa.l3_scenarios.catalog.knowledge_qa.planning.types import MAX_ADAPTIVE_RETRIES, TOP_K
from nexa.l4_capabilities.knowledge.evidence import score_hits

if TYPE_CHECKING:
    from nexa.l3_scenarios.catalog.knowledge_qa.graphs.adaptive import AdaptiveState


def _lane_ok(lane: dict[str, Any], *, query: str, threshold: float) -> bool:
    if lane.get("type") == "list_documents":
        return bool(lane.get("hits"))
    _, sufficient = score_hits(lane.get("hits") or [], query=query, threshold=threshold)
    return sufficient


async def adaptive_prepare(
    state: AdaptiveState, runtime: Runtime[KnowledgeQAExecution]
) -> dict[str, Any]:
    runtime.context.budget.step()
    actions = list(state.get("actions") or [])
    retry_ids = set(state.get("retry_lane_ids") or [])
    pending = [
        {"order": index, "action": action}
        for index, action in enumerate(actions)
        if not retry_ids or action.get("id") in retry_ids
    ]
    return {"pending_tasks": pending, "round_lanes": Overwrite([])}


async def adaptive_run_action(
    state: dict[str, Any], runtime: Runtime[KnowledgeQAExecution]
) -> dict[str, Any]:
    runtime.context.budget.step()
    deps = runtime.context
    task = dict(state.get("task") or {})
    action = dict(task.get("action") or {})
    order = int(task.get("order", 0))
    category = str(state.get("category") or "")
    lane: dict[str, Any] = {
        "order": order,
        "id": action.get("id", ""),
        "type": action.get("type", ""),
        "query": action.get("query", ""),
        "ok": False,
        "hits": [],
    }
    result = await aexecute_action(deps, action, category=category, top_k=TOP_K)
    if result.get("error_code"):
        lane["error"] = result["error_code"]
        return {"round_lanes": [lane]}
    lane["ok"] = bool(result.get("ok"))
    lane["hits"] = list(result.get("hits") or [])
    return {"round_lanes": [lane]}


async def adaptive_merge(
    state: AdaptiveState, runtime: Runtime[KnowledgeQAExecution]
) -> dict[str, Any]:
    runtime.context.budget.step()
    actions = list(state.get("actions") or [])
    merged: dict[str, dict[str, Any]] = {lane["id"]: lane for lane in state.get("lanes") or []}
    for lane in state.get("round_lanes") or []:
        merged[lane["id"]] = lane
    lanes: list[dict[str, Any]] = []
    for index, action in enumerate(actions):
        lane = merged.get(action["id"])
        if lane is None:
            lane = {
                "order": index,
                "id": action["id"],
                "type": action.get("type", ""),
                "query": action.get("query", ""),
                "ok": False,
                "hits": [],
            }
        else:
            # 同 ID 的最新 lane 覆盖该 ID 的所有动作，但每个位置保留原动作下标，避免重排。
            lane = {**lane, "order": index}
        lanes.append(lane)
    hits: list[dict[str, Any]] = []
    seen: set[str] = set()
    for lane in lanes:
        for hit in lane.get("hits") or []:
            chunk_id = str(hit.get("chunk_id"))
            if chunk_id not in seen:
                seen.add(chunk_id)
                hits.append(hit)
    return {"lanes": lanes, "reranked_results": hits, "pending_tasks": []}


async def adaptive_evaluate(
    state: AdaptiveState, runtime: Runtime[KnowledgeQAExecution]
) -> dict[str, Any]:
    runtime.context.budget.step()
    deps = runtime.context
    query = state.get("rewritten_query") or state.get("question", "")
    threshold = deps.evidence_threshold
    lanes = list(state.get("lanes") or [])
    missing = [
        lane["id"]
        for lane in lanes
        if not _lane_ok(lane, query=str(lane.get("query") or query), threshold=threshold)
    ]
    hits = state.get("reranked_results") or []
    need = state.get("need") or {}
    audit = audit_evidence(
        state.get("question", "") or query,
        hits,
        query=query,
        threshold=threshold,
        conditions=key_conditions(need),
        attempts=state.get("adaptive_retry", 0) + 1,
        max_attempts=MAX_ADAPTIVE_RETRIES + 1,
        underspecified=bool((need.get("signals") or {}).get("underspecified")),
        documents=documents_mode(need),
    )
    verdict = audit["verdict"]
    # 某一路取证没拿到证据时，也要把这个缺口记录下来（旧行为保留 partial）。
    lane_gaps = [str(lane.get("query") or query) for lane in lanes if lane["id"] in missing]
    gaps = list(dict.fromkeys([*audit["gaps"], *lane_gaps]))
    audit = {**audit, "gaps": gaps}
    update: dict[str, Any] = {
        "evidence_score": audit["relevance"],
        "evidence_sufficient": verdict in ("sufficient", "partial"),
        "evidence_audit": audit,
        "coverage_gaps": gaps,
        "partial": verdict == "partial" or bool(lane_gaps),
        "retry_lane_ids": [],
        "next_action": "continue",
    }
    wants_retry = audit["next_action"] == "retry" or (bool(missing) and audit["budget_left"])
    if wants_retry:
        update["retry_lane_ids"] = missing or [lane["id"] for lane in lanes]
        update["adaptive_retry"] = state.get("adaptive_retry", 0) + 1
        update["next_action"] = "retry_missing"
        update["coverage_gaps"] = gaps or missing
        update["evidence_sufficient"] = False
        update["partial"] = False
        return update
    if audit["next_action"] in ("refuse", "clarify"):
        update["fixed_reply"] = "no_evidence" if audit["next_action"] == "refuse" else "clarify"
        update["next_action"] = audit["next_action"]
        update["evidence_sufficient"] = False
        update["partial"] = False
    return update
