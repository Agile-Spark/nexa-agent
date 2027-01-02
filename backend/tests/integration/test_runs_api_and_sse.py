from __future__ import annotations

import asyncio
import json
import socket
from contextlib import aclosing, asynccontextmanager
from datetime import UTC, datetime, timedelta

import httpx
import psycopg
import pytest
import uvicorn
from langgraph.graph import END, START, StateGraph
from langgraph.types import Command, interrupt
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
from nexa.contracts.run import (
    ApprovalDraft,
    CandidateEvent,
    EventNotification,
    RunStatus,
    ScenarioManifest,
    ScenarioOutcome,
    TransitionCommand,
    canonical_digest,
)
from nexa.contracts.security import SecurityContext
from nexa.l6_adapters.checkpointer import DeferredPostgresSaver
from nexa.l6_adapters.db import alembic_runner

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


async def test_run_request_rejects_values_postgres_cannot_store(kb_settings):
    async with _browsers(kb_settings) as (_app, employee, _other):
        before = _table_counts(kb_settings.database_url)
        for payload in (
            r'{"nested":[{"x":1e400}]}',
            r'{"nested":[{"x":"\u0000"}]}',
            r'{"nested":[{"\u0000":1}]}',
            r'{"nested":[{"x":"\ud800"}]}',
            r'{"nested":[{"\udfff":1}]}',
        ):
            with pytest.raises(ValueError):
                canonical_digest(json.loads(payload))
            response = await employee.post(
                "/runs",
                content='{"scene_id":"runtime_check","input":' + payload + "}",
                headers={"Content-Type": "application/json"},
            )
            assert response.status_code == 422, response.text
            assert response.json()["detail"][0]["loc"] == ["body", "input"]
        for field, value in (
            ("idempotency_key", "key\u0000suffix"),
            ("idempotency_key", "\udfff"),
            ("scene_id", "\ud800"),
            ("scene_version", "v\u0000"),
        ):
            body = json.dumps(REQUEST | {field: value})
            response = await employee.post(
                "/runs", content=body, headers={"Content-Type": "application/json"}
            )
            assert response.status_code == 422, response.text
            assert response.json()["detail"][0]["loc"] == ["body", field]
        response = await employee.post(
            "/runs", json=REQUEST, headers={"Idempotency-Key": "key\x00suffix"}
        )
        assert response.status_code == 400, response.text
        assert _table_counts(kb_settings.database_url) == before


async def test_run_request_bounds_json_input_depth(kb_settings):
    async with _browsers(kb_settings, live=True) as (app, employee, _):
        before = _table_counts(kb_settings.database_url)
        headers = {"Content-Type": "application/json"}
        for path in ("/runs", "/api/runs"):
            for depth in (550, 10_000):
                nested_json = "[" * depth + "0" + "]" * depth
                rejected = await employee.post(
                    path,
                    content='{"scene_id":"runtime_check","input":{"nested":' + nested_json + "}}",
                    headers=headers,
                )
                assert rejected.status_code == 422, rejected.text
                assert rejected.json()["detail"][0]["loc"] == ["body", "input"]
                assert _table_counts(kb_settings.database_url) == before

            malformed = await employee.post(path, content="not JSON", headers=headers)
            assert malformed.status_code == 422, malformed.text
            assert malformed.json()["detail"][0]["type"] == "json_invalid"
            assert _table_counts(kb_settings.database_url) == before

        nested = 0
        for _ in range(16):
            nested = [nested]
        payload = {"nested": nested}
        accepted = await employee.post("/runs", json=REQUEST | {"input": payload})
        assert accepted.status_code == 202, accepted.text
        snapshot = await app.state.nexa_container.run_store.get_snapshot(
            TENANT, accepted.json()["run_id"]
        )
        assert snapshot.input_payload == payload


async def test_health_and_startup_reject_configured_alembic_without_head(
    kb_settings, monkeypatch, tmp_path
):
    async with _browsers(kb_settings) as (_app, employee, _other):
        assert (await employee.get("/health")).status_code == 200
        (tmp_path / "migrations" / "versions").mkdir(parents=True)
        config = tmp_path / "alembic.ini"
        config.write_text("[alembic]\nscript_location = %(here)s/migrations\n")
        monkeypatch.setattr(alembic_runner, "_CONFIG", config)
        assert (await employee.get("/health")).status_code == 503
        assert (await employee.get("/api/health")).status_code == 503
        fresh = create_app(kb_settings)
        with pytest.raises(RuntimeError, match="no migration head"):
            async with fresh.router.lifespan_context(fresh):
                pytest.fail("startup admitted a configuration without a migration head")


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


class _InterruptibleScenario:
    scene_id = "window_b"
    scene_version = "1"
    manifest = ScenarioManifest("state/1", "policy/1", "model/1")

    def __init__(self):
        self.resumed = []

        async def approval_node(state):
            decision = interrupt({"action": "test approval"})
            self.resumed.append(decision)
            return {"x": state["x"], "decision": decision}

        self.builder = StateGraph(dict)
        self.builder.add_node("approval", approval_node)
        self.builder.add_edge(START, "approval")
        self.builder.add_edge("approval", END)

    async def advance(self, ctx, checkpoint_id, signal):
        saver = DeferredPostgresSaver(self.pool, require_exact_checkpoint_id=signal is not None)
        graph = self.builder.compile(checkpointer=saver)
        config = {"configurable": {"thread_id": f"{ctx.security.tenant_id}:{ctx.run_id}"}}
        if checkpoint_id is not None:
            config["configurable"]["checkpoint_id"] = checkpoint_id
        if signal is not None:
            result = await graph.ainvoke(
                Command(resume={signal.interrupt_id: signal.payload["decision"]}), config
            )
            return ScenarioOutcome(
                "succeeded",
                checkpoint_batch=saver.take_batch(),
                result_payload={**result, "restored_from": checkpoint_id},
                candidate_events=(CandidateEvent("run.succeeded"),),
            )
        result = await graph.ainvoke(dict(ctx.snapshot.input_payload), config)
        (paused,) = result["__interrupt__"]
        return ScenarioOutcome(
            "wait_approval",
            checkpoint_batch=saver.take_batch(),
            approval_draft=ApprovalDraft(
                "op", "step", "tool", "v1", "resource", "args", {}, interrupt_id=paused.id
            ),
        )


async def test_live_sse_disconnect_and_window_b_replays_one_approval(kb_settings, monkeypatch):
    url = kb_settings.database_url
    monkeypatch.setenv("NEXA_SSE_POLL_INTERVAL_SECONDS", "60")
    monkeypatch.setenv("NEXA_SSE_HEARTBEAT_INTERVAL_SECONDS", "0.2")
    async with _browsers(kb_settings, live=True) as (app, employee, _):
        scenario = _InterruptibleScenario()
        registry = {scenario.scene_id: {scenario.scene_version: scenario}}
        app.state.run_service.scenario_registry.update(registry)
        worker = wire_worker(NexaSettings(database_url=url), scenario_registry=registry)
        scenario.pool = worker.run_pool
        result = await employee.post("/runs", json={**REQUEST, "scene_id": scenario.scene_id})
        assert result.status_code == 202, result.text
        run_id = result.json()["run_id"]
        path = f"/runs/{run_id}/events"
        repo = app.state.nexa_container.run_store
        before_notify = asyncio.Event()
        disconnected = asyncio.Event()

        async def crash_before_notify(events):
            assert [event.event_type for event in events] == ["approval.requested"]
            before_notify.set()
            await disconnected.wait()
            raise RuntimeError("worker lost after commit and before notification")

        async def drain():
            await worker.worker_runtime.app.run_worker_async(
                wait=False, install_signal_handlers=False, listen_notify=False
            )

        async with worker.worker_runtime.open(), asyncio.timeout(8):
            with monkeypatch.context() as patch:
                patch.setattr(worker.event_relay, "notify_committed", crash_before_notify)
                async with asyncio.TaskGroup() as tasks:
                    async with employee.inner.stream("GET", path) as response:
                        assert response.status_code == 200
                        queued = await _next_frame(response.aiter_lines())
                        assert queued[:2] == [f"id: {run_id}:1", "event: run.queued"]
                        assert await _listener_count(url) == 1
                        tasks.create_task(drain())
                        await before_notify.wait()
                    await _wait_for_disconnect(url)
                    disconnected.set()

            record = await repo.get_run(TENANT, run_id)
            assert record.status is RunStatus.WAITING_APPROVAL and record.lease_owner is None
            assert record.checkpoint_id and record.last_seq == 2
            thread = f"{TENANT}:{run_id}"
            checkpoint = await repo.saver.aget_tuple(
                {"configurable": {"thread_id": thread, "checkpoint_id": record.checkpoint_id}}
            )
            assert checkpoint.checkpoint["id"] == record.checkpoint_id
            assert any(channel == "__interrupt__" for _, channel, _ in checkpoint.pending_writes)
            with psycopg.connect(url) as conn:
                assert conn.execute(
                    "SELECT checkpoint_id,thread_id,state_version FROM runtime.run_checkpoint_refs "
                    "WHERE run_id=%s",
                    (run_id,),
                ).fetchall() == [(record.checkpoint_id, thread, record.state_version)]
                ((approval_id, approval_status),) = conn.execute(
                    "SELECT approval_id,status FROM runtime.approvals WHERE run_id=%s", (run_id,)
                ).fetchall()
                assert approval_status == "pending"
                assert conn.execute(
                    "SELECT published_at FROM runtime.run_events WHERE run_id=%s AND seq=2",
                    (run_id,),
                ).fetchone() == (None,)

            async with employee.inner.stream(
                "GET", path, headers={"Last-Event-ID": f"{run_id}:1"}
            ) as response:
                assert response.status_code == 200
                lines = response.aiter_lines()
                card = await _next_frame(lines)
                assert card[:2] == [f"id: {run_id}:2", "event: approval.requested"]
                payload = json.loads(card[2][6:])
                assert payload["approval_id"] == approval_id
                assert await _next_frame(lines) == [": heartbeat"]
            await _wait_for_disconnect(url)

            ctx = SecurityContext(
                TENANT,
                "sse-approver",
                "sse-approver",
                frozenset({"admin"}),
                frozenset({"approvals:decide"}),
                frozenset(),
                "request-sse",
                datetime.now(UTC),
                datetime.now(UTC) + timedelta(hours=1),
            )
            await app.state.run_service.submit_approval_decision(
                ctx,
                run_id=run_id,
                approval_id=approval_id,
                decision="approved",
                expected_state_version=record.state_version,
                interrupt_id=payload["interrupt_id"],
            )
            await drain()
            await drain()
            finished = await repo.get_run(TENANT, run_id)
            assert finished.status is RunStatus.SUCCEEDED
            assert finished.result_payload == {
                "x": 1,
                "decision": "approved",
                "restored_from": record.checkpoint_id,
            }
            assert scenario.resumed == ["approved"]
            assert await repo.list_unconsumed_signals(TENANT, run_id) == ()
            replay = await employee.get(path, headers={"Last-Event-ID": f"{run_id}:2"})
            assert "event: approval.requested" not in replay.text
            assert replay.text.count("event: run.succeeded") == 1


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


@pytest.mark.parametrize("commit_after_page", [False, True])
async def test_live_sse_closes_after_racing_terminal_commit_without_notify(
    kb_settings, monkeypatch, commit_after_page
):
    monkeypatch.setenv("NEXA_SSE_POLL_INTERVAL_SECONDS", "2")
    monkeypatch.setenv("NEXA_SSE_HEARTBEAT_INTERVAL_SECONDS", "0.1")
    async with _browsers(kb_settings, live=True) as (app, employee, _):
        repo = app.state.nexa_container.run_store
        created = await employee.post("/runs", json=REQUEST)
        assert created.status_code == 202, created.text
        run_id = created.json()["run_id"]
        lease = await repo.acquire_lease(TENANT, run_id, "sse-test", 30)
        list_events = repo.list_events_after
        committed = False

        async def read_page(*args, **kwargs):
            nonlocal committed
            if committed:
                return await list_events(*args, **kwargs)
            committed = True
            early_page = await list_events(*args, **kwargs) if commit_after_page else None
            await repo.commit_transition(
                TransitionCommand(
                    TENANT,
                    run_id,
                    lease.state_version,
                    "sse-test",
                    lease.fencing_token,
                    RunStatus.SUCCEEDED,
                    candidate_events=(
                        CandidateEvent("run.succeeded"),
                        CandidateEvent("internal.trace", visibility="internal"),
                    ),
                )
            )
            return early_page if commit_after_page else await list_events(*args, **kwargs)

        monkeypatch.setattr(repo, "list_events_after", read_page)
        async with employee.inner.stream(
            "GET", f"/runs/{run_id}/events", headers={"Last-Event-ID": f"{run_id}:1"}
        ) as response:
            assert response.status_code == 200
            async with asyncio.timeout(1):
                lines = response.aiter_lines()
                assert (await _next_frame(lines))[:2] == [f"id: {run_id}:2", "event: run.succeeded"]
                assert [line async for line in lines] == []


async def test_live_sse_heartbeat_neither_polls_nor_survives_recent_activity(
    kb_settings, monkeypatch
):
    monkeypatch.setenv("NEXA_SSE_POLL_INTERVAL_SECONDS", "60")
    monkeypatch.setenv("NEXA_SSE_HEARTBEAT_INTERVAL_SECONDS", "0.15")
    async with _browsers(kb_settings, live=True) as (app, employee, _):
        repo = app.state.nexa_container.run_store
        calls = []
        list_events = repo.list_events_after

        async def count_pages(*args, **kwargs):
            calls.append(args[2])
            return await list_events(*args, **kwargs)

        monkeypatch.setattr(repo, "list_events_after", count_pages)
        response = await employee.post("/runs", json=REQUEST)
        assert response.status_code == 202
        run_id = response.json()["run_id"]
        lease = await repo.acquire_lease(TENANT, run_id, "sse-test", 30)
        loop = asyncio.get_running_loop()
        async with (
            asyncio.timeout(5),
            employee.inner.stream(
                "GET", f"/runs/{run_id}/events", headers={"Last-Event-ID": f"{run_id}:1"}
            ) as stream,
        ):
            assert stream.status_code == 200
            lines = stream.aiter_lines()
            for _ in range(3):
                assert await _next_frame(lines) == [": heartbeat"]
            assert calls == [1]
            # A newly committed event becomes visible between two idle heartbeats.
            transition = await repo.commit_transition(
                TransitionCommand(
                    TENANT,
                    run_id,
                    0,
                    "sse-test",
                    lease.fencing_token,
                    RunStatus.QUEUED,
                    candidate_events=(CandidateEvent("run.update"),),
                )
            )
            await asyncio.sleep(0.08)
            await app.state.nexa_container.event_relay.notify_committed(transition.events)
            assert (await _next_frame(lines))[:2] == [f"id: {run_id}:2", "event: run.update"]
            sent_at = loop.time()
            assert await _next_frame(lines) == [": heartbeat"]
            assert loop.time() - sent_at >= 0.12
            assert calls == [1, 1]


async def test_live_sse_heartbeat_survives_internal_event_backlog(kb_settings, monkeypatch):
    monkeypatch.setenv("NEXA_SSE_POLL_INTERVAL_SECONDS", "60")
    monkeypatch.setenv("NEXA_SSE_HEARTBEAT_INTERVAL_SECONDS", "0.06")
    async with _browsers(kb_settings, live=True) as (app, employee, _):
        reply = await employee.post("/runs", json=REQUEST)
        assert reply.status_code == 202
        run_id = reply.json()["run_id"]
        repo = app.state.nexa_container.run_store
        list_events = repo.list_events_after
        pages = 0

        async def read_page(*args, **kwargs):
            nonlocal pages
            events = await list_events(*args, **kwargs)
            assert not events
            pages += 1
            if pages > 1:
                # Model query latency while the listener has a backlog of notifications.
                await asyncio.sleep(0.005)
            return events

        monkeypatch.setattr(repo, "list_events_after", read_page)
        async with employee.inner.stream(
            "GET", f"/runs/{run_id}/events", headers={"Last-Event-ID": f"{run_id}:1"}
        ) as stream:
            assert stream.status_code == 200
            async with await psycopg.AsyncConnection.connect(kb_settings.database_url) as conn:
                await conn.execute(
                    """WITH inserted AS (
                         INSERT INTO runtime.run_events
                             (tenant_id,run_id,seq,state_version,event_type,visibility)
                         SELECT %s,%s,n,0,'internal.trace','internal'
                         FROM generate_series(2,351) n
                         RETURNING tenant_id,run_id,seq
                       )
                       SELECT pg_notify('nexa_run_events', row_to_json(inserted)::text)
                       FROM inserted""",
                    (TENANT, run_id),
                )
                await conn.execute(
                    "UPDATE runtime.runs SET last_seq=351 WHERE tenant_id=%s AND run_id=%s",
                    (TENANT, run_id),
                )
            lines = stream.aiter_lines()
            async with asyncio.timeout(0.25):
                assert await _next_frame(lines) == [": heartbeat"]
            assert 1 < pages < 351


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

        with psycopg.connect(url) as conn:
            conn.execute("""
                CREATE FUNCTION runtime.reject_publish() RETURNS trigger LANGUAGE plpgsql AS $$
                BEGIN
                    IF NEW.published_at IS NOT NULL THEN
                        RAISE EXCEPTION 'injected publish failure';
                    END IF;
                    RETURN NEW;
                END $$;
                CREATE TRIGGER reject_publish BEFORE UPDATE ON runtime.run_events
                    FOR EACH ROW EXECUTE FUNCTION runtime.reject_publish();
            """)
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
        assert not await repo.publish_event(EventNotification(TENANT, failed_id, 1))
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


async def test_racing_relay_does_not_dead_letter_a_notified_event(kb_settings, monkeypatch):
    url = kb_settings.database_url
    monkeypatch.setenv("NEXA_EVENT_RELAY_MAX_ATTEMPTS", "1")
    async with (
        _browsers(kb_settings) as (app, employee, _),
        await psycopg.AsyncConnection.connect(url, autocommit=True) as listener,
        await psycopg.AsyncConnection.connect(url, autocommit=True) as lock,
        aclosing(listener.notifies()) as notifications,
        asyncio.timeout(8),
    ):
        await listener.execute("LISTEN nexa_run_events")
        await lock.execute("""
            CREATE FUNCTION runtime.fail_contended_publish() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN
                IF NEW.published_at IS NOT NULL AND NOT pg_try_advisory_xact_lock(7703) THEN
                    RAISE EXCEPTION 'injected failure after pg_notify';
                END IF;
                RETURN NEW;
            END $$;
            CREATE TRIGGER fail_contended_publish BEFORE UPDATE ON runtime.run_events
                FOR EACH ROW EXECUTE FUNCTION runtime.fail_contended_publish();
        """)
        await lock.execute("SELECT pg_advisory_lock(7703)")
        repo = app.state.nexa_container.run_store
        relay = app.state.nexa_container.event_relay
        failure_pending = asyncio.Event()
        settle_failure = asyncio.Event()
        record_failure = repo.record_publish_failure

        async def delay_failure(notification, *, max_attempts):
            failure_pending.set()
            await settle_failure.wait()
            return await record_failure(notification, max_attempts=max_attempts)

        monkeypatch.setattr(repo, "record_publish_failure", delay_failure)
        async with asyncio.TaskGroup() as tasks:
            request = tasks.create_task(employee.post("/runs", json=REQUEST))
            await failure_pending.wait()
            await lock.execute("SELECT pg_notify('nexa_run_events', 'rollback probe')")
            assert (await anext(notifications)).payload == "rollback probe"

            await lock.execute("SELECT pg_advisory_unlock(7703)")
            assert await relay.flush_pending_events() == (1, 0)
            payload = json.loads((await anext(notifications)).payload)
            settle_failure.set()

        response = request.result()
        assert response.status_code == 202
        run_id = response.json()["run_id"]
        assert payload == {"tenant_id": TENANT, "run_id": run_id, "seq": 1}
        assert await relay.flush_pending_events() == (0, 0)
        with psycopg.connect(url) as conn:
            assert conn.execute(
                """SELECT attempt,published_at IS NOT NULL,dead_lettered_at IS NULL
                   FROM runtime.run_events WHERE run_id=%s""",
                (run_id,),
            ).fetchone() == (0, True, True)
