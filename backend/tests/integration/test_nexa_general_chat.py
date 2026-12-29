import asyncio
import json

import psycopg
import pytest
from tests.integration.test_runs_api_and_sse import TENANT, _browsers, _listener_count, _next_frame

from nexa.composition import NexaSettings, wiring
from nexa.contracts.errors import ModelUnavailableError
from nexa.contracts.model import ChatResponse, ModelDeploymentSpec, ModelRouterConfig, Usage
from nexa.l3_scenarios.kernel.budget import BudgetLimits
from nexa.l5_model_gateway import ModelGateway, ModelRouter


class _OfflineProvider:
    def __init__(self, answer, exhausted=False):
        self.answer = answer
        self.exhausted = exhausted
        self.calls = []

    async def acomplete(self, request, *, deployment):
        self.calls.append((request, deployment))
        if self.exhausted:
            if len(self.calls) == 1:
                error = ModelUnavailableError("retryable")
                error.observed_usage = Usage(total_tokens=BudgetLimits().max_total_tokens)
                raise error
            return ChatResponse(content=self.answer)
        return ChatResponse(content=self.answer, usage=Usage(total_tokens=5))


@pytest.mark.parametrize(
    ("answer", "routing", "terminal", "payload"),
    [
        (
            "你好！",
            None,
            "run.succeeded",
            {"scene_id": "general_chat", "answer": "你好！", "citations": [], "partial": False},
        ),
        (" ", None, "run.failed", {"error_code": "empty_answer"}),
        (None, None, "run.failed", {"error_code": "model_unavailable"}),
        ("你好！", "retry", "run.failed", {"error_code": "budget_exceeded"}),
        ("你好！", "fallback", "run.failed", {"error_code": "budget_exceeded"}),
    ],
)
async def test_general_chat_through_api_worker_sse_and_postgres(
    kb_settings, monkeypatch, answer, routing, terminal, payload
):
    url = kb_settings.database_url
    provider = _OfflineProvider(answer, exhausted=routing is not None)
    route = ModelDeploymentSpec("offline", "chat-default", "fake", "chat-test")
    if answer is not None:
        if routing == "fallback":
            backup = ModelDeploymentSpec("backup", "backup", "fake", "chat-test-backup")
            config = ModelRouterConfig((route, backup), fallbacks={"chat-default": ("backup",)})
        else:
            config = ModelRouterConfig((route,), num_retries=int(routing == "retry"))
        gateway = ModelGateway(provider, ModelRouter(config))
        monkeypatch.setattr(wiring, "build_model_gateway", lambda _: gateway)
    else:
        monkeypatch.delenv("NEXA_MODEL_CONFIG", raising=False)
        monkeypatch.delenv("RAG_MODEL_CONFIG", raising=False)
    monkeypatch.setenv("NEXA_SSE_POLL_INTERVAL_SECONDS", "60")

    async with _browsers(kb_settings, live=True) as (app, employee, _):
        worker = wiring.wire_worker(NexaSettings(database_url=url))
        assert app.state.nexa_container.knowledge is worker.knowledge is None
        for container in (app.state.nexa_container, worker):
            assert {
                "general_chat",
                "runtime_check",
            } <= container.run_service.scenario_registry.keys()
        created = await employee.post(
            "/runs",
            json={
                "scene_id": "general_chat",
                "input": {
                    "question": "你好",
                    "history": [{"role": "assistant", "content": str(i)} for i in range(10)],
                },
            },
        )
        assert created.status_code == 202, created.text
        run_id = created.json()["run_id"]
        async with worker.worker_runtime.open(), asyncio.timeout(10):
            async with employee.inner.stream("GET", f"/runs/{run_id}/events") as response:
                assert response.status_code == 200
                lines = response.aiter_lines()
                assert (await _next_frame(lines))[:2] == [f"id: {run_id}:1", "event: run.queued"]
                assert await _listener_count(url) == 1
                await worker.worker_runtime.app.run_worker_async(
                    wait=False, install_signal_handlers=False, listen_notify=False
                )
                frame = await _next_frame(lines)
                assert frame[:2] == [f"id: {run_id}:2", f"event: {terminal}"]
                assert json.loads(frame[2].removeprefix("data: ")) == payload
                assert [line async for line in lines] == []
        if answer is not None:
            ((request, deployment),) = provider.calls
            assert (request.run_id, request.model, deployment) == (
                run_id,
                "chat-default",
                "offline",
            )
            assert request.max_tokens == BudgetLimits().max_total_tokens
            assert [message["content"] for message in request.messages[1:-1]] == list(
                map(str, range(2, 10))
            )
        else:
            assert provider.calls == []
        with psycopg.connect(url) as conn:
            checkpoint_id, saved = conn.execute(
                "SELECT checkpoint_id, result_payload FROM runtime.runs WHERE run_id=%s",
                (run_id,),
            ).fetchone()
            assert checkpoint_id
            assert saved == (payload if terminal == "run.succeeded" else None)
            assert conn.execute(
                """SELECT e.event_type, e.payload_jsonb, ref.checkpoint_id
                   FROM runtime.run_events e
                   JOIN runtime.run_checkpoint_refs ref USING (tenant_id, run_id, state_version)
                   JOIN runtime.checkpoints cp ON cp.thread_id=ref.thread_id
                     AND cp.checkpoint_id=ref.checkpoint_id AND cp.checkpoint_ns=''
                   WHERE e.run_id=%s AND ref.thread_id=%s AND e.visibility='client'""",
                (run_id, f"{TENANT}:{run_id}"),
            ).fetchall() == [(terminal, payload, checkpoint_id)]
            assert conn.execute(
                """SELECT event_type FROM runtime.run_events
                   WHERE run_id=%s AND visibility='client' ORDER BY seq""",
                (run_id,),
            ).fetchall() == [("run.queued",), (terminal,)]
            assert conn.execute(
                "SELECT status FROM runtime.procrastinate_jobs WHERE args->>'run_id'=%s",
                (run_id,),
            ).fetchall() == [("succeeded",)]
