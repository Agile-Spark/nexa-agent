import asyncio
import json
import os
import sys
from dataclasses import replace
from pathlib import Path

import httpx
import psycopg
import pytest
import yaml
from psycopg import sql
from tests.integration.conftest import (
    ADMIN_PASSWORD,
    TEST_ORIGIN,
    AsyncBrowserClient,
    call_chat_asgi,
)
from tests.integration.test_chat_api import parse_sse
from tests.integration.test_nexa_knowledge_qa import (
    ANSWER,
    DOC,
    PASSAGE,
    QUESTION,
    TITLE,
    OfflineProvider,
    _grant,
    _seed_docs,
)
from tests.integration.test_nexa_knowledge_qa import configured as configured
from tests.integration.test_nexa_knowledge_qa import offline_models as offline_models
from tests.integration.test_runs_api_and_sse import TENANT, _browsers, _next_frame
from tests.support.fake_agent import FakeChat
from tests.support.fake_embedder import FakeEmbedder

from api.admin.app import create_app
from nexa.composition import NexaSettings, wiring
from nexa.contracts.errors import ModelRequestError, ModelTimeoutError, ModelUnavailableError

pytestmark = pytest.mark.integration
JSON = {"Accept": "application/json"}


async def _drain(worker):
    await worker.app.run_worker_async(
        wait=False, install_signal_handlers=False, listen_notify=False
    )


async def _queued(url, count):
    async with asyncio.timeout(10):
        while True:
            with psycopg.connect(url) as conn:
                if (
                    conn.execute(
                        "SELECT count(*) FROM runtime.runs WHERE status='queued'"
                    ).fetchone()[0]
                    >= count
                ):
                    return
            await asyncio.sleep(0.02)


def _worker(settings):
    return wiring.wire_worker(
        replace(NexaSettings.from_env(), database_url=settings.database_url)
    ).worker_runtime


async def _ask(browser, worker, url, payload, headers=JSON):
    async with asyncio.timeout(12):
        request = asyncio.create_task(browser.post("/chat", json=payload, headers=headers))
        try:
            await _queued(url, 1)
            await _drain(worker)
            return await request
        finally:
            if not request.done():
                request.cancel()
                await asyncio.gather(request, return_exceptions=True)


async def _create_legacy(settings):
    legacy = create_app(
        settings,
        chat_factory=lambda _: FakeChat(intent="chitchat"),
        embedder_factory=lambda _: FakeEmbedder(),
    )
    async with (
        legacy.router.lifespan_context(legacy),
        httpx.AsyncClient(transport=httpx.ASGITransport(legacy), base_url=TEST_ORIGIN) as client,
    ):
        browser = AsyncBrowserClient(client, legacy)
        assert (await browser.login("employee-one", ADMIN_PASSWORD)).status_code == 200
        old = await browser.post("/chat", json={"question": "你好"})
        frames = parse_sse(old.text)
        assert frames[-1]["event"] == "done"
        return frames[-1]["data"]["session_id"]


async def test_default_compat_sse_json_knowledge_and_reopen(
    configured, offline_models, monkeypatch
):
    offline_models(OfflineProvider("standard"))
    model_file = Path(os.environ["RAG_MODEL_CONFIG"])
    model_file.write_text(model_file.read_text().replace("chat-default", "corporate-chat"))
    monkeypatch.setenv("RAG_CHAT_MODEL", "corporate-chat")
    configured = replace(configured, chat_model="corporate-chat")
    await asyncio.to_thread(_seed_docs, configured, [(DOC, TITLE, "travel", PASSAGE, 1)])
    url = configured.database_url
    async with _browsers(configured, live=True) as (app, employee, other):
        legacy_id = await _create_legacy(configured)
        with psycopg.connect(url) as conn:
            conn.execute(
                sql.SQL(
                    """UPDATE {} SET state='running', active_request_id='abandoned',
                       lease_expires_at=now()-interval '1 day', updated_at=now()-interval '1 day'
                       WHERE session_id=%s"""
                ).format(sql.Identifier(configured.schema, "chat_sessions")),
                (legacy_id,),
            )
        _grant(url)
        worker = _worker(configured)
        assert not app.state.use_legacy_chat
        async with worker.open(), asyncio.timeout(18):
            async with employee.inner.stream(
                "POST",
                "/api/chat",
                json={"question": "你好"},
                headers={
                    "Origin": TEST_ORIGIN,
                    "X-CSRF-Token": employee.csrf_token,
                    "Accept": "application/json, text/event-stream",
                },
            ) as sse:
                assert sse.status_code == 200
                assert sse.headers["content-type"].startswith("text/event-stream")
                lines = sse.aiter_lines()
                frame = await _next_frame(lines)
                assert frame[0] == "event: meta"
                meta = json.loads(frame[1].removeprefix("data: "))
                assert set(meta) == {"request_id", "session_id"}
                await _drain(worker)
                frame = await _next_frame(lines)
                assert frame[0] == "event: done"
                done = json.loads(frame[1].removeprefix("data: "))
                assert set(done) == {"session_id", "trace_id", "latency_ms", "response"}
                assert done["response"] == {"answer": ANSWER, "citations": [], "partial": False}
                assert [line async for line in lines] == []

            session = meta["session_id"]
            path = f"/chat/sessions/{session}"
            ctx = await app.state.governance.issue_context(
                employee.inner.cookies[configured.cookie_name]
            )
            foreign = replace(ctx, tenant_id="other-tenant")
            projection = app.state.nexa_container.chat_compat
            assert await projection.turns(foreign, session) == []
            assert await projection.list_sessions(foreign, 100) == []
            assert (await other.get(f"{path}/messages")).status_code == 404
            assert (await other.delete(path)).status_code == 404
            assert (
                await other.post("/chat", json={"question": "你好", "session_id": session})
            ).status_code == 404
            second = await _ask(
                employee,
                worker,
                url,
                {"question": QUESTION, "session_id": session, "category": " travel "},
            )
            assert second.status_code == 200, second.text
            body = second.json()
            assert set(body) == {"run_id", "session_id", "scene_id", "status", "response"}
            assert (body["scene_id"], body["session_id"], body["status"]) == (
                "knowledge_qa",
                session,
                "succeeded",
            )
            assert body["response"]["answer"] == ANSWER
            assert body["response"]["citations"][0]["title"] == TITLE

            category_priority = await _ask(
                employee,
                worker,
                url,
                {"question": "你好", "session_id": legacy_id, "category": "travel"},
            )
            assert category_priority.status_code == 200, category_priority.text
            assert category_priority.json()["scene_id"] == "knowledge_qa"
            assert category_priority.json()["session_id"] == legacy_id

        reopened = (await employee.get(f"{path}/messages")).json()["messages"]
        assert [(m["role"], m["content"]) for m in reopened] == [
            ("user", "你好"),
            ("assistant", ANSWER),
            ("user", QUESTION),
            ("assistant", ANSWER),
        ]
        assert reopened[1]["trace_id"] == done["trace_id"]
        assert reopened[3]["trace_id"] == body["run_id"]
        legacy_path = f"/chat/sessions/{legacy_id}"
        previous = (await employee.get(f"{legacy_path}/messages")).json()["messages"]
        assert len(previous) == 4 and previous[0]["content"] == "你好"
        assert previous[-1]["trace_id"] == category_priority.json()["run_id"]
        assert {
            s["session_id"] for s in (await employee.get("/chat/sessions")).json()["sessions"]
        } == {session, legacy_id}
        assert (await employee.get(f"{path}/usage")).status_code == 200
        with psycopg.connect(url) as conn:
            assert conn.execute(
                """SELECT manifest_jsonb #> '{input_payload,history}' FROM runtime.run_snapshots
                   WHERE tenant_id=%s AND run_id=%s""",
                (TENANT, body["run_id"]),
            ).fetchone()[0] == [
                {"role": "user", "content": "你好"},
                {"role": "assistant", "content": ANSWER},
            ]
            legacy_memory = conn.execute(
                """SELECT manifest_jsonb #> '{input_payload,history}'
                   FROM runtime.run_snapshots WHERE run_id=%s""",
                (category_priority.json()["run_id"],),
            ).fetchone()[0]
            assert legacy_memory == [
                {"role": message["role"], "content": message["content"]} for message in previous[:2]
            ]
        for id_, target, run_id in (
            (session, path, body["run_id"]),
            (legacy_id, legacy_path, category_priority.json()["run_id"]),
        ):
            events_path = f"/runs/{run_id}/events"
            replay = await employee.get(events_path)
            assert replay.status_code == 200
            assert ANSWER in replay.text
            assert (await employee.delete(target)).status_code == 204
            assert (await employee.get(f"{target}/messages")).status_code == 404
            replay = await employee.get(events_path)
            assert replay.status_code == 404
            assert ANSWER not in replay.text
            assert (
                await employee.post("/chat", json={"question": "你好", "session_id": id_})
            ).status_code == 404
            assert (
                await employee.post(
                    "/runs",
                    json={
                        "scene_id": "general_chat",
                        "session_id": id_,
                        "input": {"question": "你好"},
                    },
                )
            ).status_code == 404
        assert (await employee.get("/chat/sessions")).json() == {"sessions": []}


async def test_preflight_rejects_before_sse(kb_settings, offline_models):
    offline_models(OfflineProvider("standard"))
    async with _browsers(kb_settings) as (app, employee, _):
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app), base_url=TEST_ORIGIN
        ) as anon:
            assert (
                await anon.post("/chat", json={"question": "你好"}, headers={"Origin": TEST_ORIGIN})
            ).status_code == 401
        for headers in ({"Origin": "https://untrusted.example"}, {"X-CSRF-Token": "wrong"}):
            assert (
                await employee.post("/chat", json={"question": "你好"}, headers=headers)
            ).status_code == 403
        for payload in (
            {"question": " "},
            {"question": "a\u0000b"},
            {"question": "你好", "session_id": None},
            {"question": "你好", "session_id": ""},
            {"question": "你好", "unknown": True},
        ):
            assert (await employee.post("/chat", json=payload)).status_code == 422
        assert (
            await employee.post("/chat", json={"question": "你好", "session_id": "missing-id"})
        ).status_code == 404
        registry = app.state.run_service.scenario_registry
        scenario = registry.pop("general_chat")
        assert (await employee.post("/chat", json={"question": "你好"})).status_code == 404
        registry["general_chat"] = scenario
        app.state.run_service = None
        unavailable = await employee.post("/chat", json={"question": "你好"})
        assert unavailable.status_code == 503
        assert "text/event-stream" not in unavailable.headers["content-type"]


@pytest.mark.parametrize(
    ("error", "http_status"),
    [
        (ModelUnavailableError, 503),
        (ModelRequestError, 500),
        (ModelTimeoutError, 504),
    ],
)
async def test_committed_model_failure_maps_to_json_status(
    kb_settings, offline_models, error, http_status
):
    class FailingProvider(OfflineProvider):
        async def acomplete(self, request, *, deployment):
            raise error("private model diagnostics")

    offline_models(FailingProvider("standard"))
    async with _browsers(kb_settings) as (_, employee, _):
        worker = _worker(kb_settings)
        async with worker.open():
            response = await _ask(employee, worker, kb_settings.database_url, {"question": "你好"})
        assert response.status_code == http_status, response.text
        assert set(response.json()) == {"code", "message", "request_id"}
        assert "private" not in response.text


async def test_busy_disconnect_and_timeout_leave_run_to_worker(
    kb_settings, offline_models, monkeypatch
):
    offline_models(OfflineProvider("standard"))
    monkeypatch.setenv("NEXA_CHAT_COMPAT_TIMEOUT_SECONDS", "1.5")
    settings = replace(kb_settings, chat_max_active_graphs=2)
    async with _browsers(settings) as (app, employee, other):
        disconnected = asyncio.Event()
        meta = asyncio.Future()

        async def send(message):
            if message.get("body", b"").startswith(b"event: meta"):
                meta.set_result(parse_sse(message["body"].decode())[0]["data"]["session_id"])

        async with asyncio.timeout(8):
            first = asyncio.create_task(
                call_chat_asgi(employee, {"question": "你好"}, disconnected, send)
            )
            try:
                session = await meta
                idem = await employee.post(
                    "/chat", json={"question": "你好", "session_id": session}
                )
                assert idem.status_code == 409, idem.text
                other_entry = await employee.post(
                    "/runs",
                    json={
                        "scene_id": "runtime_check",
                        "session_id": session,
                        "input": {},
                    },
                )
                assert other_entry.status_code == 409, other_entry.text
                assert (await employee.delete(f"/chat/sessions/{session}")).status_code == 409
                inner = asyncio.create_task(
                    other.post("/chat", json={"question": "你好"}, headers=JSON)
                )
                await _queued(settings.database_url, 2)
                limited = await employee.post("/chat", json={"question": "你好"})
                assert limited.status_code == 429 and limited.headers["Retry-After"] == "1"
                disconnected.set()
                await asyncio.wait_for(first, timeout=0.5)
                assert not app.state.chat_semaphore.locked()
                timed = await inner
                assert timed.status_code == 504
                sse = await employee.post("/chat", json={"question": "你好"})
                frames = parse_sse(sse.text)
                assert [f["event"] for f in frames] == ["meta", "error"]
                assert set(frames[-1]["data"]) == {"code", "message", "request_id"}
            finally:
                disconnected.set()
                await asyncio.gather(first, return_exceptions=True)
        with psycopg.connect(settings.database_url) as conn:
            assert conn.execute(
                """SELECT r.status FROM runtime.runs r JOIN runtime.chat_sessions s
                     USING (tenant_id,session_id)
                   WHERE r.session_id=%s AND r.run_id=s.active_run_id""",
                (session,),
            ).fetchall() == [("queued",)]
            assert conn.execute(
                "SELECT count(*) FROM runtime.runs WHERE session_id=%s", (session,)
            ).fetchone() == (1,)
        worker = _worker(settings)
        async with worker.open():
            await _drain(worker)
            accepted = await employee.post(
                "/runs",
                json={
                    "scene_id": "general_chat",
                    "session_id": session,
                    "input": {"question": "hi"},
                },
            )
            assert accepted.status_code == 202, accepted.text
            blocked = await employee.post("/chat", json={"question": "你好", "session_id": session})
            assert blocked.status_code == 409, blocked.text
            await _drain(worker)
        assert (await employee.get(f"/chat/sessions/{session}/messages")).status_code == 200


async def test_first_chat_run_cannot_enter_busy_runtime_session(kb_settings, offline_models):
    offline_models(OfflineProvider("standard"))
    async with _browsers(kb_settings) as (_, employee, _):
        first = await employee.post("/runs", json={"scene_id": "runtime_check", "input": {}})
        assert first.status_code == 202, first.text
        session = first.json()["session_id"]
        via_chat = await employee.post(
            "/chat", json={"question": "你好", "session_id": session}, headers=JSON
        )
        assert via_chat.status_code == 409, via_chat.text
        for scene in ("general_chat", "knowledge_qa"):
            via_runs = await employee.post(
                "/runs",
                json={"scene_id": scene, "session_id": session, "input": {"question": "你好"}},
            )
            assert via_runs.status_code == 409, via_runs.text
        with psycopg.connect(kb_settings.database_url) as conn:
            assert conn.execute(
                "SELECT run_id,status FROM runtime.runs WHERE session_id=%s", (session,)
            ).fetchall() == [(first.json()["run_id"], "queued")]


async def test_failed_chat_turns_do_not_displace_successful_memory(kb_settings, offline_models):
    class SelectivelyFailingProvider(OfflineProvider):
        async def acomplete(self, request, *, deployment):
            if request.messages[-1]["content"] == "早上好":
                raise ModelRequestError("controlled failure")
            return await super().acomplete(request, deployment=deployment)

    offline_models(SelectivelyFailingProvider("standard"))
    url = kb_settings.database_url
    async with _browsers(kb_settings) as (_, employee, _):
        worker = _worker(kb_settings)
        async with worker.open():
            first = await _ask(employee, worker, url, {"question": "你好"})
            assert first.status_code == 200, first.text
            session = first.json()["session_id"]
            for _ in range(4):
                failure = await _ask(
                    employee, worker, url, {"question": "早上好", "session_id": session}
                )
                assert failure.status_code == 500, failure.text
            last = await _ask(employee, worker, url, {"question": "谢谢", "session_id": session})
            assert last.status_code == 200, last.text

        with psycopg.connect(url) as conn:
            assert conn.execute(
                """SELECT status FROM runtime.runs WHERE session_id=%s ORDER BY created_at""",
                (session,),
            ).fetchall() == [("succeeded",), *[("failed",)] * 4, ("succeeded",)]
            history = conn.execute(
                """SELECT manifest_jsonb #> '{input_payload,history}'
                   FROM runtime.run_snapshots WHERE run_id=%s""",
                (last.json()["run_id"],),
            ).fetchone()[0]
        assert history == [
            {"role": "user", "content": "你好"},
            {"role": "assistant", "content": ANSWER},
        ]


async def test_run_creation_reads_history_after_concurrent_chat_commit(
    kb_settings, offline_models, monkeypatch
):
    offline_models(OfflineProvider("standard"))
    url = kb_settings.database_url
    async with _browsers(kb_settings) as (app, employee, _):
        worker = _worker(kb_settings)
        async with worker.open(), asyncio.timeout(20):
            first = await _ask(employee, worker, url, {"question": "你好"})
            assert first.status_code == 200, first.text
            session = first.json()["session_id"]

            create = app.state.run_service.create_run
            creating, resume = asyncio.Event(), asyncio.Event()

            async def pause_create(*args, **kwargs):
                if kwargs["input_payload"]["question"] == "你是谁":
                    creating.set()
                    await resume.wait()
                return await create(*args, **kwargs)

            monkeypatch.setattr(app.state.run_service, "create_run", pause_create)
            delayed = asyncio.create_task(
                employee.post(
                    "/chat", json={"question": "你是谁", "session_id": session}, headers=JSON
                )
            )
            try:
                await creating.wait()
                intervening = await _ask(
                    employee, worker, url, {"question": "谢谢", "session_id": session}
                )
                assert intervening.status_code == 200, intervening.text
                resume.set()
                await _queued(url, 1)
                await _drain(worker)
                last = await delayed
            finally:
                if not delayed.done():
                    delayed.cancel()
                    await asyncio.gather(delayed, return_exceptions=True)
        assert last.status_code == 200, last.text
        with psycopg.connect(url) as conn:
            history = conn.execute(
                """SELECT manifest_jsonb #> '{input_payload,history}'
                   FROM runtime.run_snapshots WHERE run_id=%s""",
                (last.json()["run_id"],),
            ).fetchone()[0]
        assert history == [
            {"role": "user", "content": "你好"},
            {"role": "assistant", "content": ANSWER},
            {"role": "user", "content": "谢谢"},
            {"role": "assistant", "content": ANSWER},
        ]


@pytest.mark.parametrize("accept", ["application/json", "text/event-stream"])
async def test_wait_maps_real_run_pool_outage(kb_settings, offline_models, monkeypatch, accept):
    offline_models(OfflineProvider("standard"))
    async with _browsers(kb_settings) as (app, employee, _):
        create = app.state.run_service.create_run

        async def create_then_close_pool(*args, **kwargs):
            result = await create(*args, **kwargs)
            await app.state.nexa_container.run_pool.close()
            return result

        monkeypatch.setattr(app.state.run_service, "create_run", create_then_close_pool)
        response = await employee.post(
            "/chat", json={"question": "你好"}, headers={"Accept": accept}
        )
        if accept == "application/json":
            assert response.status_code == 503, response.text
            error = response.json()
        else:
            assert response.status_code == 200, response.text
            frames = parse_sse(response.text)
            assert [frame["event"] for frame in frames] == ["meta", "error"]
            error = frames[-1]["data"]
            assert error["request_id"] == frames[0]["data"]["request_id"]
        assert error["code"] == "internal"
        assert set(error) == {"code", "message", "request_id"}
        with psycopg.connect(kb_settings.database_url) as conn:
            assert conn.execute("SELECT status FROM runtime.runs").fetchall() == [("queued",)]


async def test_compose_worker_command_consumes_default_chat(kb_settings, tmp_path, monkeypatch):
    backend = Path(__file__).resolve().parents[2]
    compose = backend.parent / "payload/docker/docker-compose.yml"
    services = yaml.safe_load(compose.read_text())["services"]
    api, worker = services["backend"], services["runtime-worker"]
    assert worker["image"] == api["image"]
    assert worker["environment"] == api["environment"]
    assert worker["env_file"] == api["env_file"]
    assert worker["volumes"] == api["volumes"]
    assert worker["depends_on"] == {"backend": {"condition": "service_healthy"}}
    assert worker["healthcheck"] == {"disable": True}
    python, *command = worker["command"]
    assert python == "python"

    config = tmp_path / "models.yaml"
    config.write_text(
        """model_list:
  - model_name: corporate-chat
    litellm_params: {model: openai/gpt-4o-mini, api_key: offline, mock_response: "离线回答"}
""",
        encoding="utf-8",
    )
    monkeypatch.setenv("DATABASE_URL", kb_settings.database_url)
    monkeypatch.setenv("RAG_MODEL_CONFIG", str(config))
    monkeypatch.setenv("RAG_CHAT_MODEL", "corporate-chat")
    monkeypatch.setenv("RAG_EMBEDDING_PROVIDER", "litellm")
    monkeypatch.setenv("NEXA_CHAT_COMPAT_TIMEOUT_SECONDS", "30")
    settings = replace(kb_settings, chat_model="corporate-chat")
    log = tmp_path / "runtime-worker.log"
    async with _browsers(settings, live=True) as (_, employee, _):
        with log.open("wb") as output:
            process = await asyncio.create_subprocess_exec(
                sys.executable, *command, cwd=backend, stdout=output, stderr=output
            )
        try:
            async with asyncio.timeout(35):
                response = await employee.post(
                    "/chat", json={"question": "你好"}, headers=JSON, timeout=35
                )
            assert response.status_code == 200, (response.text, log.read_text())
            assert response.json()["response"]["answer"] == "离线回答"
        finally:
            if process.returncode is None:
                process.terminate()
                try:
                    await asyncio.wait_for(process.wait(), timeout=8)
                except TimeoutError:
                    process.kill()
                    await process.wait()


@pytest.mark.parametrize(("case", "http_status"), [("denied", 403), ("version", 409)])
async def test_committed_worker_rejection(kb_settings, offline_models, case, http_status):
    offline_models(OfflineProvider("standard"))
    async with _browsers(kb_settings) as (_, employee, _):
        if case == "version":
            worker = wiring.wire_worker(
                replace(NexaSettings.from_env(), database_url=kb_settings.database_url),
                scenario_registry={},
            ).worker_runtime
            question = "你好"
        else:
            worker = _worker(kb_settings)
            question = QUESTION
        async with worker.open():
            response = await _ask(
                employee, worker, kb_settings.database_url, {"question": question}
            )
        assert response.status_code == http_status, response.text
        with psycopg.connect(kb_settings.database_url) as conn:
            status = conn.execute("SELECT status FROM runtime.runs").fetchone()[0]
        assert status == ("failed" if case == "denied" else "blocked_version")
