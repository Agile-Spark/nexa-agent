import asyncio
import json
from dataclasses import replace

import httpx
import psycopg
import pytest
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


async def test_default_compat_sse_json_knowledge_and_reopen(configured, offline_models):
    offline_models(OfflineProvider("standard"))
    await asyncio.to_thread(_seed_docs, configured, [(DOC, TITLE, "travel", PASSAGE, 1)])
    url = configured.database_url
    async with _browsers(configured, live=True) as (app, employee, other):
        legacy_id = await _create_legacy(configured)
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
        for id_, target in ((session, path), (legacy_id, legacy_path)):
            assert (await employee.delete(target)).status_code == 204
            assert (await employee.get(f"{target}/messages")).status_code == 404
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
                "SELECT status FROM runtime.runs WHERE session_id=%s", (session,)
            ).fetchone() == ("queued",)
        worker = _worker(settings)
        async with worker.open():
            await _drain(worker)
        assert (await employee.get(f"/chat/sessions/{session}/messages")).status_code == 200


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
