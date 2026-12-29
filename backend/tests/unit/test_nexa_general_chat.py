import asyncio
from dataclasses import replace
from datetime import UTC, datetime
from unittest.mock import AsyncMock

import pytest
from langgraph.checkpoint.memory import InMemorySaver

from nexa.contracts.errors import ModelUnavailableError
from nexa.contracts.model import ChatResponse, ModelDeploymentSpec, ModelRouterConfig, Usage
from nexa.contracts.run import RunSnapshot, ScenarioRunContext
from nexa.contracts.security import SecurityContext
from nexa.l3_scenarios.catalog.general_chat import GeneralChatScenario
from nexa.l3_scenarios.kernel.budget import BudgetLimits
from nexa.l5_model_gateway import ModelGateway, ModelRouter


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


@pytest.mark.parametrize("routing", ["retry", "fallback"])
@pytest.mark.parametrize(
    ("usages", "first_fails", "caps", "expected"),
    [
        ((4, 3), True, (5, 1), "failed"),
        ((4, 1), True, (5, 1), "succeeded"),
        ((4, None), True, (5, 1), "succeeded"),
        ((3, 2), True, (5, 2), "succeeded"),
        ((6,), True, (5,), "failed"),
        ((5, 0), True, (5,), "failed"),
        ((5,), False, (5,), "succeeded"),
    ],
)
async def test_general_chat_budgets_every_gateway_attempt(
    context, routing, usages, first_fails, caps, expected
):
    class OfflineProvider:
        def __init__(self):
            self.deployments = []
            self.caps = []
            self.validated = []

        def validate_chat_request(self, request, *, deployment):
            self.validated.append((deployment, request.max_tokens))

        async def acomplete(self, request, *, deployment):
            self.deployments.append(deployment)
            assert request.run_id == "run"
            self.caps.append(request.max_tokens)
            if first_fails and len(self.deployments) == 1:
                error = ModelUnavailableError("retryable")
                error.observed_usage = Usage(total_tokens=usages[0])
                raise error
            tokens = usages[len(self.deployments) - 1]
            if tokens is None:
                return ChatResponse(content="ok")
            return ChatResponse(content="ok", usage=Usage(total_tokens=tokens))

    class Ledger:
        def __init__(self):
            self.attempts = []

        async def record(self, run_id, call_id, attempt, provider, model, usage, outcome):
            self.attempts.append((run_id, call_id, attempt, provider, model, usage, outcome))

    primary = ModelDeploymentSpec("primary", "chat-default", "offline", "primary-model")
    backup = ModelDeploymentSpec("backup", "backup", "offline", "backup-model")
    if routing == "retry":
        config = ModelRouterConfig((primary,), num_retries=1)
        second_deployment = "primary"
    else:
        config = ModelRouterConfig((primary, backup), fallbacks={"chat-default": ("backup",)})
        second_deployment = "backup"

    provider, ledger = OfflineProvider(), Ledger()
    gateway = ModelGateway(provider, ModelRouter(config), ledger_hook=ledger)
    scenario = GeneralChatScenario(gateway, _Checkpoints(), BudgetLimits(max_total_tokens=5))
    outcome = await scenario.advance(context, None, None)
    assert outcome.kind == expected
    assert outcome.error_code == ("budget_exceeded" if expected == "failed" else None)
    assert [event.event_type for event in outcome.candidate_events] == [f"run.{expected}"]
    assert provider.deployments == ["primary", second_deployment][: len(caps)]
    assert tuple(provider.caps) == caps
    assert provider.validated == list(zip(provider.deployments, caps, strict=True))
    assert [(row[0], row[2], row[5].total_tokens, row[6]) for row in ledger.attempts] == [
        ("run", index, tokens or 0, "error" if index == 1 and first_fails else "success")
        for index, tokens in enumerate(usages[: len(caps)], 1)
    ]
    assert len({row[1] for row in ledger.attempts}) == 1
