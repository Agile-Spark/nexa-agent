from __future__ import annotations

import asyncio
import json
import socket
from contextlib import aclosing, asynccontextmanager

import httpx
import psycopg
import pytest
import uvicorn
from tests.integration.conftest import (
    ADMIN_PASSWORD,
    ADMIN_USER,
    TEST_ORIGIN,
    AsyncBrowserClient,
    ensure_admin,
)
from tests.support.fake_embedder import FakeEmbedder

from api.admin.app import create_app
from api.admin.routers import ROUTE_POLICIES
from nexa.composition import NexaSettings
from nexa.composition.wiring import wire_worker
from nexa.contracts.run import ApprovalDraft, EventNotification, RunStatus, TransitionCommand

pytestmark = pytest.mark.asyncio
REQUEST = {"scene_id": "runtime_check", "input": {"x": 1}}
TENANT = "default"


class _TestServer(uvicorn.Server):
    def __init__(self, app):
        super().__init__(uvicorn.Config(app, lifespan="off", log_level="warning", access_log=False))
        self.ready = asyncio.Event()

    async def startup(self, sockets=None):
        await super().startup(sockets=sockets)
        self.ready.set()


@asynccontextmanager
async def _live_url(app):
    server = _TestServer(app)
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        server_task = asyncio.create_task(server.serve(sockets=[sock]))
        try:
            async with asyncio.timeout(5):
                await server.ready.wait()
            yield f"http://127.0.0.1:{sock.getsockname()[1]}"
        finally:
            server.should_exit = True
            async with asyncio.timeout(5):
                await server_task


@asynccontextmanager
async def _browsers(settings, *, live=False):
    ensure_admin(settings)
    app = create_app(settings, embedder_factory=lambda _: FakeEmbedder())

    @asynccontextmanager
    async def asgi_url():
        yield TEST_ORIGIN

    async with app.router.lifespan_context(app), _live_url(app) if live else asgi_url() as url:
        async with (
            httpx.AsyncClient(
                base_url=url, transport=None if live else httpx.ASGITransport(app)
            ) as admin,
            httpx.AsyncClient(
                base_url=url, transport=None if live else httpx.ASGITransport(app)
            ) as first,
            httpx.AsyncClient(
                base_url=url, transport=None if live else httpx.ASGITransport(app)
            ) as second,
        ):
            admin_browser = AsyncBrowserClient(admin, app)
            assert (await admin_browser.login(ADMIN_USER, ADMIN_PASSWORD)).status_code == 200
            for username in ("employee-one", "employee-two"):
                response = await admin_browser.post(
                    "/users",
                    json={"username": username, "password": ADMIN_PASSWORD, "role": "employee"},
                )
                assert response.status_code == 201, response.text
            first_browser, second_browser = (
                AsyncBrowserClient(first, app),
                AsyncBrowserClient(second, app),
            )
            assert (await first_browser.login("employee-one", ADMIN_PASSWORD)).status_code == 200
            assert (await second_browser.login("employee-two", ADMIN_PASSWORD)).status_code == 200
            yield app, first_browser, second_browser


def _terminal_events(url, run_id, *, status="succeeded", count=0):
    with psycopg.connect(url) as conn:
        conn.execute(
            """INSERT INTO runtime.run_events
                   (tenant_id,run_id,seq,state_version,event_type,visibility)
               SELECT %s,%s,n,1,CASE WHEN n %% 9 = 0 THEN 'internal.trace' ELSE 'run.update' END,
                      CASE WHEN n %% 9 = 0 THEN 'internal' ELSE 'client' END
               FROM generate_series(2,%s) n""",
            (TENANT, run_id, count + 1),
        )
        conn.execute(
            """UPDATE runtime.runs SET status=%s,state_version=1,last_seq=%s
               WHERE tenant_id=%s AND run_id=%s""",
            (status, count + 1, TENANT, run_id),
        )


def _table_counts(url):
    with psycopg.connect(url) as conn:
        return conn.execute("""
            SELECT (SELECT count(*) FROM runtime.chat_sessions),
                   (SELECT count(*) FROM runtime.runs),
                   (SELECT count(*) FROM runtime.run_snapshots),
                   (SELECT count(*) FROM runtime.snapshot_refs),
                   (SELECT count(*) FROM runtime.run_events),
                   (SELECT count(*) FROM runtime.procrastinate_jobs)
        """).fetchone()


async def test_official_api_idempotency_and_session_ownership(kb_settings):
    url = kb_settings.database_url
    async with _browsers(kb_settings) as (app, employee, other):
        assert (await employee.get("/health")).status_code == 200
        assert (await employee.get("/api/health")).status_code == 200
        for prefix in ("", "/api"):
            assert ROUTE_POLICIES[("POST", f"{prefix}/runs")] == "login"
            assert ROUTE_POLICIES[("GET", f"{prefix}/runs/{{run_id}}/events")] == "login"
        assert (await employee.inner.post("/runs", json=REQUEST)).status_code == 403
        assert (
            await employee.post("/runs", json=REQUEST, headers={"Origin": "https://other.example"})
        ).status_code == 403
        key = {"Idempotency-Key": "same-key"}
        one, two = await asyncio.gather(
            employee.post("/runs", json=REQUEST, headers=key),
            employee.post("/api/runs", json=REQUEST, headers=key),
        )
        assert sorted((one.status_code, two.status_code)) == [200, 202], (one.text, two.text)
        assert one.json() == two.json()
        run_id, session_id = one.json()["run_id"], one.json()["session_id"]
        assert _table_counts(url) == (1, 1, 1, 4, 1, 1)
        repo = app.state.nexa_container.run_store
        assert (await repo.get_session(TENANT, session_id)).active_run_id == run_id
        assert (
            await employee.post("/runs", json={**REQUEST, "input": {"x": 2}}, headers=key)
        ).status_code == 409
        assert (
            await employee.post("/runs", json={**REQUEST, "scene_id": "different"}, headers=key)
        ).status_code == 409
        assert (
            await employee.post(
                "/runs", json={**REQUEST, "scene_version": "different"}, headers=key
            )
        ).status_code == 409
        assert (await other.post("/runs", json=REQUEST, headers=key)).status_code == 409
        for invalid in ("", "x" * 129):
            assert (
                await employee.post("/runs", json=REQUEST, headers={"Idempotency-Key": invalid})
            ).status_code == 400
        assert (
            await employee.post("/runs", json={**REQUEST, "idempotency_key": "body"}, headers=key)
        ).status_code == 400
        assert (
            await employee.post("/runs", json={**REQUEST, "session_id": "missing-session"})
        ).status_code == 404
        assert (
            await other.post("/runs", json={**REQUEST, "session_id": session_id})
        ).status_code == 404
        assert _table_counts(url) == (1, 1, 1, 4, 1, 1)
        reused = await employee.post("/api/runs", json={**REQUEST, "session_id": session_id})
        assert reused.status_code == 202
        assert reused.json()["session_id"] == session_id
        assert (await repo.get_session(TENANT, session_id)).active_run_id == reused.json()["run_id"]
        with psycopg.connect(url) as conn:
            conn.execute(
                "INSERT INTO control.tenants (tenant_id,name) VALUES ('another','Another')"
            )
            conn.execute("""
                INSERT INTO control.principals
                    (tenant_id,principal_id,username,username_key,password_hash)
                VALUES ('another','someone','someone','someone','unused')
            """)
            conn.execute("""
                INSERT INTO runtime.runs (tenant_id,run_id,principal_id,status)
                VALUES ('another','foreign-run','someone','succeeded')
            """)
            conn.execute("""
                INSERT INTO runtime.chat_sessions (tenant_id,session_id,principal_id)
                VALUES ('another','foreign-session','someone')
            """)
            conn.execute(
                """
                UPDATE control.policies SET rules_jsonb=jsonb_set(
                    rules_jsonb,'{rules}',(SELECT jsonb_agg(value)
                        FROM jsonb_array_elements(rules_jsonb->'rules')
                        WHERE value->>'id' NOT LIKE 'employee-chat:%%')
                ) WHERE tenant_id=%s
            """,
                (TENANT,),
            )
        assert (
            await employee.post("/runs", json={**REQUEST, "session_id": "foreign-session"})
        ).status_code == 404
        _terminal_events(url, run_id)
        assert (await employee.get(f"/runs/{run_id}/events")).status_code == 200
        assert (await employee.get(f"/api/runs/{run_id}/events")).status_code == 200
        assert (await other.get(f"/runs/{run_id}/events")).status_code == 403
        for run in ("foreign-run", "missing-run"):
            assert (await employee.get(f"/runs/{run}/events")).status_code == 404
        assert (await employee.post("/runs", json=REQUEST)).status_code == 202


@pytest.mark.parametrize(
    "status", ["succeeded", "failed", "cancelled", "manual_review", "blocked_version"]
)
async def test_terminal_sse_drains_all_client_pages_without_a_lease(kb_settings, status):
    url = kb_settings.database_url
    async with _browsers(kb_settings) as (app, employee, _):
        created = await employee.post("/runs", json=REQUEST)
        assert created.status_code == 202, created.text
        run_id = created.json()["run_id"]
        _terminal_events(url, run_id, status=status, count=131)
        response = await employee.get(f"/api/runs/{run_id}/events")
        assert response.status_code == 200
        ids = [line for line in response.text.splitlines() if line.startswith("id: ")]
        assert ids == [f"id: {run_id}:{seq}" for seq in range(1, 133) if seq % 9]
        assert len(ids) == 118
        assert "internal.trace" not in response.text
        path = f"/runs/{run_id}/events"
        for value in (
            "",
            "broken",
            "different:1",
            f"{run_id}:-1",
            f"{run_id}:+1",
            f"{run_id}:9999999999",
        ):
            assert (await employee.get(path, headers={"Last-Event-ID": value})).status_code == 400
        assert (
            await employee.get(
                path,
                headers={"Last-Event-ID": ""},
                params={"last_event_id": f"{run_id}:0"},
            )
        ).status_code == 400
        assert (await employee.get(path, params={"last_event_id": ""})).status_code == 400
        record = await app.state.run_service.get_run(TENANT, run_id)
        assert (
            record.lease_owner is None and record.lease_until is None and record.fencing_token == 0
        )


async def test_real_store_failures_map_to_503_before_response_and_roll_back(kb_settings):
    url = kb_settings.database_url
    async with _browsers(kb_settings) as (_app, employee, _other):
        created = await employee.post("/runs", json=REQUEST)
        assert created.status_code == 202, created.text
        baseline = _table_counts(url)
        with psycopg.connect(url) as conn:
            conn.execute("ALTER TABLE runtime.procrastinate_jobs RENAME TO unavailable_jobs")
        try:
            assert (await employee.post("/runs", json=REQUEST)).status_code == 503
        finally:
            with psycopg.connect(url) as conn:
                conn.execute("ALTER TABLE runtime.unavailable_jobs RENAME TO procrastinate_jobs")
        assert _table_counts(url) == baseline
        with psycopg.connect(url) as conn:
            conn.execute("ALTER TABLE runtime.run_events RENAME TO unavailable_events")
        try:
            run_id = created.json()["run_id"]
            assert (await employee.get(f"/runs/{run_id}/events")).status_code == 503
            assert await _listener_count(url) == 0
            assert (await employee.get("/health")).status_code == 503
            assert (await employee.get("/api/health")).status_code == 503
        finally:
            with psycopg.connect(url) as conn:
                conn.execute("ALTER TABLE runtime.unavailable_events RENAME TO run_events")


async def _listener_count(url):
    async with await psycopg.AsyncConnection.connect(url) as conn:
        cursor = await conn.execute(
            "SELECT count(*) FROM pg_stat_activity "
            "WHERE application_name='nexa_run_events' AND datname=current_database()"
        )
        return (await cursor.fetchone())[0]


async def _wait_for_disconnect(url):
    async with asyncio.timeout(3):
        while await _listener_count(url):
            pass


async def _next_frame(lines):
    frame = []
    async for line in lines:
        if not line and frame:
            return frame
        if line:
            frame.append(line)
    raise AssertionError("stream ended before the next frame")


async def test_live_sse_disconnect_and_window_b_replays_one_approval(kb_settings, monkeypatch):
    url = kb_settings.database_url
    monkeypatch.setenv("NEXA_SSE_POLL_INTERVAL_SECONDS", "60")
    monkeypatch.setenv("NEXA_SSE_HEARTBEAT_INTERVAL_SECONDS", "0.2")
    async with _browsers(kb_settings, live=True) as (app, employee, _):
        result = await employee.post("/runs", json=REQUEST)
        assert result.status_code == 202, result.text
        run_id = result.json()["run_id"]
        path = f"/runs/{run_id}/events"
        async with employee.inner.stream("GET", path) as response:
            assert response.status_code == 200
            lines = response.aiter_lines()
            queued = await _next_frame(lines)
            assert queued[:2] == [f"id: {run_id}:1", "event: run.queued"]
            assert await _listener_count(url) == 1
            assert await _next_frame(lines) == [": heartbeat"]
        await _wait_for_disconnect(url)
        repo = app.state.nexa_container.run_store
        lease = await repo.acquire_lease(TENANT, run_id, "trigger-window-b", 30, 0)
        committed = await repo.commit_transition(
            TransitionCommand(
                TENANT,
                run_id,
                0,
                "trigger-window-b",
                lease.fencing_token,
                RunStatus.WAITING_APPROVAL,
                approval_draft=ApprovalDraft(
                    "op",
                    "step",
                    "tool",
                    "v1",
                    "resource",
                    "args",
                    {},
                    interrupt_id="interrupt",
                ),
            )
        )
        assert committed.last_seq == 2
        async with employee.inner.stream(
            "GET", path, headers={"Last-Event-ID": f"{run_id}:1"}
        ) as response:
            assert response.status_code == 200
            lines = response.aiter_lines()
            card = await _next_frame(lines)
            assert card[:2] == [f"id: {run_id}:2", "event: approval.requested"]
            assert json.loads(card[2][6:])["approval_id"] == committed.approval_id
            assert await _next_frame(lines) == [": heartbeat"]
        await _wait_for_disconnect(url)
        async with employee.inner.stream(
            "GET", path, headers={"Last-Event-ID": f"{run_id}:2"}
        ) as response:
            assert await _next_frame(response.aiter_lines()) == [": heartbeat"]
        await _wait_for_disconnect(url)
        record = await app.state.run_service.get_run(TENANT, run_id)
        assert record.status is RunStatus.WAITING_APPROVAL and record.lease_owner is None
        assert record.fencing_token == lease.fencing_token


async def test_live_sse_notify_wakes_before_polling(kb_settings, monkeypatch):
    url = kb_settings.database_url
    monkeypatch.setenv("NEXA_SSE_POLL_INTERVAL_SECONDS", "60")
    monkeypatch.setenv("NEXA_SSE_HEARTBEAT_INTERVAL_SECONDS", "60")
    async with _browsers(kb_settings, live=True) as (app, employee, _):
        reply = await employee.post("/runs", json=REQUEST)
        assert reply.status_code == 202
        run_id = reply.json()["run_id"]
        worker = wire_worker(NexaSettings(database_url=url))
        async with employee.inner.stream("GET", f"/runs/{run_id}/events") as response:
            assert response.status_code == 200
            lines = response.aiter_lines()
            assert (await _next_frame(lines))[0] == f"id: {run_id}:1"
            async with worker.worker_runtime.open():
                await worker.worker_runtime.app.run_worker_async(
                    wait=False,
                    install_signal_handlers=False,
                    listen_notify=False,
                )
            async with asyncio.timeout(3):
                assert (await _next_frame(lines))[:2] == [f"id: {run_id}:2", "event: run.succeeded"]
                assert [line async for line in lines] == []
        assert await _listener_count(url) == 0
        assert (await app.state.run_service.get_run(TENANT, run_id)).status is RunStatus.SUCCEEDED


async def test_event_relay_notifies_and_dead_letters_using_real_pg(kb_settings, monkeypatch):
    url = kb_settings.database_url
    monkeypatch.setenv("NEXA_EVENT_RELAY_MAX_ATTEMPTS", "2")
    async with _browsers(kb_settings) as (app, employee, _):
        repo = app.state.nexa_container.run_store
        relay = app.state.nexa_container.event_relay
        async with await psycopg.AsyncConnection.connect(url, autocommit=True) as listener:
            await listener.execute("LISTEN nexa_run_events")
            ok = await employee.post("/runs", json=REQUEST)
            assert ok.status_code == 202
            ok_id = ok.json()["run_id"]
            async with aclosing(listener.notifies()) as notifications, asyncio.timeout(3):
                payload = json.loads((await anext(notifications)).payload)
            assert payload == {"tenant_id": TENANT, "run_id": ok_id, "seq": 1}

        async def injected_pg_failure(events):
            assert events
            async with repo._conn() as conn:
                await conn.execute("SELECT pg_notify('nexa_run_events', repeat('x', 8000))")

        monkeypatch.setattr(repo, "notify_events", injected_pg_failure)
        failed = await employee.post("/runs", json=REQUEST)
        assert failed.status_code == 202
        failed_id = failed.json()["run_id"]
        with psycopg.connect(url) as conn:
            assert conn.execute(
                "SELECT attempt FROM runtime.run_events WHERE run_id=%s",
                (failed_id,),
            ).fetchone() == (1,)
        assert await relay.flush_pending_events() == (0, 1)
        assert await relay.flush_pending_events() == (0, 0)
        assert await repo.mark_events_published([EventNotification(TENANT, failed_id, 1)]) == 0
        assert not await repo.record_publish_failure(
            EventNotification(TENANT, ok_id, 1), max_attempts=1
        )
        with psycopg.connect(url) as conn:
            assert conn.execute(
                """SELECT attempt,published_at IS NULL,dead_lettered_at IS NOT NULL
                   FROM runtime.run_events WHERE run_id=%s""",
                (failed_id,),
            ).fetchone() == (2, True, True)
            assert conn.execute(
                """SELECT attempt,published_at IS NOT NULL,dead_lettered_at IS NULL
                   FROM runtime.run_events WHERE run_id=%s""",
                (ok_id,),
            ).fetchone() == (0, True, True)
