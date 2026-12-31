import pytest

from nexa.contracts.run import RunStatus
from nexa.l1_interface.http.chat_compat import (
    project_error,
    project_response,
    project_turns,
    route_chat,
    wants_json,
)


@pytest.mark.parametrize(
    ("question", "category", "scene"),
    [
        ("  HeLLo!  ", " ", "general_chat"),
        ("你能做什么？", "", "general_chat"),
        ("谢谢您的帮助", "", "knowledge_qa"),
        ("你好", " 制度 ", "knowledge_qa"),
        ("hello，报销怎么办？", "", "knowledge_qa"),
        ("hi\\nextra", "", "knowledge_qa"),
    ],
)
def test_legacy_routing(question, category, scene):
    assert route_chat(question, category) == (
        scene,
        {"question": question.strip(), "category": category.strip()},
    )


@pytest.mark.parametrize(
    ("header", "json_mode"),
    [
        ("", False),
        ("*/*", False),
        ("application/json; charset=UTF-8", True),
        ("application/json, text/event-stream;q=0.1", False),
        ("application/json-extra", False),
        ("APPLICATION/JSON", True),
    ],
)
def test_negotiation(header, json_mode):
    assert wants_json(header) is json_mode


@pytest.mark.parametrize(
    ("status", "error", "http", "code"),
    [
        (RunStatus.FAILED, "model_unavailable", 503, "model_unavailable"),
        (RunStatus.FAILED, "model_not_registered", 503, "model_unavailable"),
        (RunStatus.FAILED, "circuit_breaker_open", 503, "model_unavailable"),
        (RunStatus.FAILED, "authorization_error", 403, "internal"),
        (RunStatus.CANCELLED, "", 409, "internal"),
        (RunStatus.BLOCKED_VERSION, "", 409, "internal"),
        (RunStatus.FAILED, "model_request_error", 500, "model_error"),
        (RunStatus.FAILED, "private-diagnostic", 500, "internal"),
        (RunStatus.FAILED, "model_timeout", 504, "internal"),
        (None, "chat_compat_timeout", 504, "internal"),
    ],
)
def test_error_projection(status, error, http, code):
    result, body = project_error(status, error, "r")
    assert result == http
    assert set(body) == {"code", "message", "request_id"}
    assert (body["code"], body["request_id"]) == (code, "r")
    assert "private" not in body["message"]


def test_history_and_response_allowlist():
    result = {
        "answer": "答",
        "citations": [{"index": 1, "title": "文档", "internal": "secret"}],
        "partial": False,
        "internal": "secret",
    }
    response = project_response(result)
    assert response == {
        "answer": "答",
        "partial": False,
        "citations": [
            {
                "index": 1,
                "title": "文档",
                "category": "",
                "article_no": "",
                "page": None,
                "text": "",
            }
        ],
    }
    assert project_turns(
        [
            {"status": "failed", "question": "失败", "result_payload": None, "run_id": "f"},
            {"status": "succeeded", "question": "问", "result_payload": result, "run_id": "run_a"},
        ]
    ) == [
        {"role": "user", "content": "问"},
        {
            "role": "assistant",
            "content": "答",
            "citations": response["citations"],
            "trace_id": "run_a",
        },
    ]
