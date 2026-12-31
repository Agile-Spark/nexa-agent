"""Routing and public projections for the legacy chat protocol."""

from __future__ import annotations

import re
from collections.abc import Iterable, Mapping
from typing import Any

from api.admin.public import PUBLIC_ERROR_MESSAGES, project_citations
from nexa.contracts.run import RunRecord, RunStatus

_CHITCHAT = re.compile(
    r"^(你好|您好|hi|hello|嗨|在吗|早上好|下午好|晚上好|谢谢|多谢|感谢|辛苦了|再见|拜拜"
    r"|你是谁|你能做什么|你可以做什么|你有什么功能)[\s!！。.,，?？~]*$",
    re.IGNORECASE,
)
_MODEL_UNAVAILABLE = {"model_unavailable", "model_not_registered", "circuit_breaker_open"}
_MODEL_TIMEOUT = "model_timeout"


def route_chat(question: str, category: str) -> tuple[str, dict[str, Any]]:
    question, category = question.strip(), category.strip()
    scene = "general_chat" if not category and _CHITCHAT.fullmatch(question) else "knowledge_qa"
    return scene, {"question": question, "category": category}


def wants_json(accept: str) -> bool:
    media_types = {item.partition(";")[0].strip().lower() for item in accept.split(",")}
    return "application/json" in media_types and "text/event-stream" not in media_types


def project_response(payload: Mapping[str, Any]) -> dict[str, Any]:
    return {
        "answer": payload.get("answer", ""),
        "citations": project_citations(payload.get("citations")),
        "partial": bool(payload.get("partial")),
    }


def project_done(run: RunRecord, latency_ms: int) -> dict[str, Any]:
    return {
        "session_id": run.session_id,
        "trace_id": run.run_id,
        "latency_ms": latency_ms,
        "response": project_response(run.result_payload or {}),
    }


def project_json(run: RunRecord, scene_id: str) -> dict[str, Any]:
    return {
        "run_id": run.run_id,
        "session_id": run.session_id,
        "scene_id": scene_id,
        "status": run.status.value,
        "response": project_response(run.result_payload or {}),
    }


def project_error(
    status: RunStatus | None, error_code: str, request_id: str
) -> tuple[int, dict[str, str]]:
    code = "internal"
    if error_code == "chat_compat_timeout" or error_code == _MODEL_TIMEOUT:
        http = 504
        message = "等待回答超时，请稍后重试。"
    elif status in {RunStatus.CANCELLED, RunStatus.BLOCKED_VERSION}:
        http = 409
        message = "对话已取消或当前版本不可用。"
    elif error_code in {"authorization_error", "tool_execution_forbidden"}:
        http = 403
        message = "没有访问所请求资源的权限。"
    elif error_code in _MODEL_UNAVAILABLE:
        http, code = 503, "model_unavailable"
        message = PUBLIC_ERROR_MESSAGES[code]
    elif error_code == "control_store_unavailable":
        http = 503
        message = "对话服务暂不可用，请稍后重试。"
    else:
        http = 500
        if error_code.startswith("model_") or error_code == "structured_output_validation_error":
            code = "model_error"
        message = PUBLIC_ERROR_MESSAGES[code]
    return http, {"code": code, "message": message, "request_id": request_id}


def project_turns(rows: Iterable[Mapping[str, Any]]) -> list[dict[str, Any]]:
    messages = []
    for row in rows:
        if row["status"] != RunStatus.SUCCEEDED or not isinstance(row["question"], str):
            continue
        response = project_response(row["result_payload"] or {})
        messages.extend(
            (
                {"role": "user", "content": row["question"]},
                {
                    "role": "assistant",
                    "content": response["answer"],
                    "citations": response["citations"],
                    "trace_id": row["run_id"],
                },
            )
        )
    return messages
