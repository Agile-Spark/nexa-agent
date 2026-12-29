"""把模型计划校验成可执行动作；非法则回退 Standard。"""

from __future__ import annotations

from typing import Any

from nexa.contracts.run import validate_json_input
from nexa.l3_scenarios.catalog.knowledge_qa.planning.types import (
    ACTION_TYPES,
    EVIDENCE_KINDS,
    MAX_ACTIONS,
    MODES,
    RETRY_EXTRA_TOP_K,
    TASKS,
    TOP_K,
)


def default_need() -> dict[str, Any]:
    return {
        "task": "lookup",
        "targets": [],
        "scope": {"category": "", "title_keywords": []},
        "constraints": [],
        "evidence_kind": "passages",
        "signals": {
            "multi_doc": False,
            "multi_condition": False,
            "depends_on_history": False,
            "underspecified": False,
            "needs_iteration": False,
        },
    }


def default_standard_plan(query: str, *, retry: int = 0) -> dict[str, Any]:
    return {
        "mode": "standard",
        "rewritten_query": query,
        "need": default_need(),
        "actions": [{"id": "a1", "type": "search_passages", "query": query, "titles": []}],
        "retrieval_config": _retrieval_config(query, retry),
    }


def _retrieval_config(query: str, retry: int) -> dict[str, Any]:
    return {
        "query": query,
        "mode": "hybrid",
        "top_k": TOP_K + RETRY_EXTRA_TOP_K * retry,
        "retry": retry,
    }


def _as_str_list(value: Any) -> list[str]:
    if not isinstance(value, list):
        return []
    return [str(item).strip() for item in value if str(item).strip()]


def normalize_need(draft: dict[str, Any] | None, *, category: str) -> dict[str, Any]:
    need = default_need()
    if not draft:
        if category:
            need["scope"]["category"] = category
        return need
    task = str(draft.get("task", "")).strip()
    kind = str(draft.get("evidence_kind", "")).strip()
    if task in TASKS:
        need["task"] = task
    if kind in EVIDENCE_KINDS:
        need["evidence_kind"] = kind
    need["targets"] = _as_str_list(draft.get("targets"))
    need["constraints"] = _as_str_list(draft.get("constraints"))
    scope = draft.get("scope") if isinstance(draft.get("scope"), dict) else {}
    need["scope"] = {
        "category": category or str(scope.get("category", "")).strip(),
        "title_keywords": _as_str_list(scope.get("title_keywords")),
    }
    signals = draft.get("signals") if isinstance(draft.get("signals"), dict) else {}
    for key in need["signals"]:
        need["signals"][key] = bool(signals.get(key))
    return need


def normalize_action_fields(raw: dict[str, Any], *, fallback_query: str = "") -> dict[str, Any]:
    """清理合法字符串，保留非法参数供工具边界判定。"""
    query = raw.get("query", "")
    category = raw.get("category", "")
    fields = {
        "query": (query.strip() or fallback_query) if isinstance(query, str) else query,
        "category": category.strip() if isinstance(category, str) else category,
    }
    for key in ("titles", "title_keywords", "doc_ids"):
        values = raw.get(key, [])
        if isinstance(values, list):
            values = [
                value.strip() if isinstance(value, str) else value
                for value in values
                if not isinstance(value, str) or value.strip()
            ]
        fields[key] = values
    return fields


def _normalize_action(raw: dict[str, Any], index: int, fallback_query: str) -> dict[str, Any]:
    return {
        "id": raw.get("id") or f"a{index}",
        "type": raw["type"].strip(),
        **normalize_action_fields(raw, fallback_query=fallback_query),
    }


def _unique_action_ids(actions: list[dict[str, Any]]) -> list[dict[str, Any]]:
    used: set[str] = set()
    unique: list[dict[str, Any]] = []
    next_index = 1
    for action in actions:
        action_id = str(action.get("id") or "")
        if not action_id or action_id in used:
            while f"a{next_index}" in used:
                next_index += 1
            action_id = f"a{next_index}"
        used.add(action_id)
        unique.append({**action, "id": action_id})
        next_index += 1
    return unique


def choose_mode(need: dict[str, Any], requested: str) -> str:
    signals = need.get("signals") or {}
    if requested == "agentic" and signals.get("needs_iteration"):
        return "agentic"
    if requested == "agentic":
        return "adaptive"
    if requested in MODES:
        return requested
    task = need.get("task")
    kind = need.get("evidence_kind")
    if task == "lookup" and kind == "passages" and not signals.get("multi_doc"):
        return "standard"
    return "adaptive"


def _valid_fields(
    fields: dict[str, Any], *, strings: tuple[str, ...], lists: tuple[str, ...]
) -> bool:
    return all(isinstance(fields.get(key, ""), str) for key in strings) and all(
        isinstance(values := fields.get(key, []), list)
        and all(isinstance(value, str) for value in values)
        for key in lists
    )


def _valid_draft(draft: dict[str, Any]) -> bool:
    try:
        validate_json_input(draft, max_depth=8)
    except ValueError:
        return False
    scope = draft.get("scope", {})
    signals = draft.get("signals", {})
    actions = draft.get("actions", [])
    return (
        _valid_fields(
            draft,
            strings=("task", "evidence_kind", "mode", "rewritten_query"),
            lists=("targets", "constraints"),
        )
        and all(
            not (value := draft.get(key, "").strip()) or value in choices
            for key, choices in (
                ("task", TASKS),
                ("evidence_kind", EVIDENCE_KINDS),
                ("mode", MODES),
            )
        )
        and isinstance(scope, dict)
        and _valid_fields(scope, strings=("category",), lists=("title_keywords",))
        and isinstance(signals, dict)
        and all(isinstance(value, bool) for value in signals.values())
        and isinstance(actions, list)
        and all(
            isinstance(action, dict)
            and _valid_fields(
                action,
                strings=("id", "type", "query", "category"),
                lists=("titles", "title_keywords", "doc_ids"),
            )
            and action.get("type", "").strip() in ACTION_TYPES
            for action in actions
        )
    )


def validate_plan(
    draft: dict[str, Any] | None,
    *,
    question: str,
    category: str,
    retry: int = 0,
) -> dict[str, Any]:
    if not isinstance(draft, dict) or not draft or not _valid_draft(draft):
        plan = default_standard_plan(question, retry=retry)
        plan["need"] = normalize_need(None, category=category)
        return plan

    query = draft.get("rewritten_query", "").strip() or question
    need = normalize_need(draft, category=category)
    requested = str(draft.get("mode", "")).strip()
    mode = choose_mode(need, requested)
    actions = _unique_action_ids(
        [
            _normalize_action(raw, index, query)
            for index, raw in enumerate(draft.get("actions", [])[:MAX_ACTIONS], start=1)
        ]
    )
    if not actions:
        if need["evidence_kind"] == "documents" or need["task"] == "enumerate":
            actions = [
                {
                    "id": "a1",
                    "type": "list_documents",
                    "query": query,
                    "titles": [],
                    "category": need["scope"]["category"],
                    "title_keywords": need["scope"]["title_keywords"],
                    "doc_ids": [],
                }
            ]
            mode = "adaptive" if mode == "standard" else mode
        elif need["targets"]:
            actions = [
                {
                    "id": f"a{i}",
                    "type": "search_in_docs",
                    "query": f"{title} {query}".strip(),
                    "titles": [title],
                    "category": need["scope"]["category"],
                    "title_keywords": [],
                    "doc_ids": [],
                }
                for i, title in enumerate(need["targets"][:MAX_ACTIONS], start=1)
            ]
            if mode == "standard":
                mode = "adaptive"
        else:
            return default_standard_plan(query, retry=retry) | {
                "need": need,
                "rewritten_query": query,
            }

    if mode == "standard":
        actions = [
            {
                "id": "a1",
                "type": "search_passages",
                "query": query,
                "titles": [],
                "category": category,
                "title_keywords": [],
                "doc_ids": [],
            }
        ]

    return {
        "mode": mode,
        "rewritten_query": query,
        "need": need,
        "actions": actions,
        "retrieval_config": _retrieval_config(query, retry),
    }
