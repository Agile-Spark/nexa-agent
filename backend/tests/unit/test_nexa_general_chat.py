import asyncio
from dataclasses import replace
from datetime import UTC, datetime
from unittest.mock import AsyncMock

import pytest
from langgraph.checkpoint.memory import InMemorySaver

from nexa.contracts.errors import ModelUnavailableError
from nexa.contracts.model import ChatResponse, Usage
from nexa.contracts.run import RunSnapshot, ScenarioRunContext
from nexa.contracts.security import SecurityContext
from nexa.l3_scenarios.catalog.general_chat import GeneralChatScenario
from nexa.l3_scenarios.kernel.budget import BudgetLimits


class _Checkpoints:
    def open_session(self, thread_id, checkpoint_id):
        self.saver = InMemorySaver()
        return self

    def take_batch(self, *, thread_id):
        saved = self.saver.get_tuple({"configurable": {"thread_id": thread_id}})
        return _Batch(saved.checkpoint["id"] if saved else None)


class _Batch:
    def __init__(self, latest_checkpoint_id):
        self.latest_checkpoint_id = latest_checkpoint_id


@pytest.fixture
def context():
    now = datetime.now(UTC)
    security = SecurityContext(
        "tenant", "user", "user", frozenset(), frozenset(), frozenset(), "req", now, now
    )
    snapshot = RunSnapshot(
        "snapshot", "tenant", "run", "general_chat", "1", input_payload={"question": " 你好 "}
    )
    return ScenarioRunContext("live", security, snapshot, "run")


async def test_general_chat_projects_only_public_result_and_uses_history(context):
    history = [
        {
            "role": "user" if i % 2 == 0 else "assistant",
            "content": str(i),
            "tool_calls": ["private"],
        }
        for i in range(12)
    ]
    history.extend([{"role": "system", "content": "private"}, {"role": "assistant", "content": ""}])
    context = replace(
        context,
        snapshot=replace(
            context.snapshot, input_payload={"question": " 你好 ", "history": history}
        ),
    )
    model = AsyncMock()
    model.acomplete.return_value = ChatResponse(content=" 很高兴见到你！ ")
    scene = GeneralChatScenario(model, _Checkpoints())
    done = await scene.advance(context, None, None)
    assert done.kind == "succeeded"
    assert done.checkpoint_batch.latest_checkpoint_id
    expected = {
        "scene_id": "general_chat",
        "answer": "很高兴见到你！",
        "citations": [],
        "partial": False,
    }
    assert done.result_payload == expected
    (event,) = done.candidate_events
    assert (event.event_type, event.visibility, event.payload) == (
        "run.succeeded",
        "client",
        expected,
    )
    request = model.acomplete.call_args.args[0]
    assert request.model == "chat-default" and request.run_id == "run"
    assert not request.tools
    assert request.messages[0]["role"] == "system"
    assert request.messages[1:-1] == tuple(
        {"role": item["role"], "content": item["content"]} for item in history[4:12]
    )
    assert request.messages[-1] == {"role": "user", "content": "你好"}
    assert scene.manifest.document(scene.scene_id, scene.scene_version) == {
        "scene_id": "general_chat",
        "scene_version": "1",
        "state_codec_version": "general-chat/1",
        "policy_version": "read-only/1",
        "model_route_version": "chat-default/1",
        "prompt_versions": {"system": "general-chat-system/1"},
        "tool_versions": {},
        "index_versions": {},
    }


@pytest.mark.parametrize(
    "payload",
    [
        {},
        {"question": " "},
        {"question": 3},
        {"question": "x" * 2001},
        {"question": "x", "history": "bad"},
    ],
)
async def test_invalid_input_does_not_call_model(context, payload):
    model = AsyncMock()
    scene = GeneralChatScenario(model, _Checkpoints())
    outcome = await scene.advance(
        replace(context, snapshot=replace(context.snapshot, input_payload=payload)), None, None
    )
    assert outcome.kind == "failed" and outcome.error_code == "invalid_scenario_input"
    model.acomplete.assert_not_awaited()


@pytest.mark.parametrize(
    ("answer", "usage", "limits", "code", "calls"),
    [
        (None, Usage(), BudgetLimits(), "empty_answer", 1),
        (" " * 5, Usage(), BudgetLimits(), "empty_answer", 1),
        ("x" * 16_001, Usage(), BudgetLimits(), "answer_too_long", 1),
        ("\x00", Usage(), BudgetLimits(), "invalid_answer_text", 1),
        ("ok", Usage(total_tokens=2), BudgetLimits(max_total_tokens=1), "budget_exceeded", 1),
        ("ok", Usage(), BudgetLimits(max_model_calls=0), "budget_exceeded", 0),
        ("ok", Usage(), BudgetLimits(max_steps=0), "budget_exceeded", 0),
    ],
)
async def test_general_chat_controlled_failures(context, answer, usage, limits, code, calls):
    model = AsyncMock()
    model.acomplete.return_value = ChatResponse(content=answer, usage=usage)
    scene = GeneralChatScenario(model, _Checkpoints(), limits)
    outcome = await scene.advance(context, None, None)
    assert outcome.kind == "failed" and outcome.error_code == code
    assert outcome.result_payload is None
    assert outcome.candidate_events[0].payload == {"error_code": code}
    assert model.acomplete.await_count == calls


async def test_general_chat_wall_budget_cancels_inflight_model(context):
    cancelled = asyncio.Event()

    async def slow_model(_request):
        try:
            await asyncio.Future()
        finally:
            cancelled.set()

    model = AsyncMock()
    model.acomplete.side_effect = slow_model
    scene = GeneralChatScenario(model, _Checkpoints(), BudgetLimits(max_wall_seconds=0.2))
    outcome = await scene.advance(context, None, None)
    assert outcome.kind == "failed" and outcome.error_code == "budget_exceeded"
    assert cancelled.is_set()


@pytest.mark.parametrize("configured", [False, True])
async def test_model_unavailable_is_controlled(context, configured):
    model = AsyncMock() if configured else None
    if model:
        model.acomplete.side_effect = ModelUnavailableError("provider details")
    outcome = await GeneralChatScenario(model, _Checkpoints()).advance(context, None, None)
    assert outcome.kind == "failed"
    assert outcome.candidate_events[0].payload == {"error_code": "model_unavailable"}
