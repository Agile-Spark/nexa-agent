from __future__ import annotations

from types import SimpleNamespace

import httpx
import pytest
from fastapi import FastAPI

from api.admin.routers import ROUTE_POLICIES
from nexa.contracts.run import CreateRunResult, RunEvent, RunRecord, RunSnapshot, RunStatus
from nexa.l1_interface.sse.run_events import router as sse_router


class StreamStub:
    def __init__(self, events):
        self.events = events

    async def list_events_after(
        self, tenant_id, run_id, after_seq, *, visibility="client", limit=100
    ):
        return tuple(
            e
            for e in self.events
            if e.run_id == run_id and e.seq > after_seq and e.visibility == visibility
        )


class StoreStub:
    def __init__(self, run):
        self.run = run

    async def get_run(self, tenant_id, run_id):
        return self.run if run_id == self.run.run_id and tenant_id == self.run.tenant_id else None


def _run(status=RunStatus.SUCCEEDED):
    return RunRecord("tenant-77", "run-api", "session-api", "principal-77", status, last_seq=2)


@pytest.mark.anyio
async def test_sse_filters_visibility_cursor_and_closes_on_terminal():
    app = FastAPI()
    app.include_router(sse_router)
    events = (
        RunEvent(
            "tenant-77",
            "run-api",
            1,
            0,
            "run.queued",
            {"n": 1},
            __import__("datetime").datetime.now(),
            "client",
        ),
        RunEvent(
            "tenant-77",
            "run-api",
            2,
            1,
            "internal.trace",
            {"n": 2},
            __import__("datetime").datetime.now(),
            "internal",
        ),
    )
    app.state.nexa_container = SimpleNamespace(
        run_store=StoreStub(_run()), event_stream=StreamStub(events)
    )

    @app.middleware("http")
    async def inject_context(request, call_next):
        request.state.security_context = SimpleNamespace(
            tenant_id="tenant-77", principal_id="principal-77"
        )
        return await call_next(request)

    app.dependency_overrides.clear()
    from api.admin.deps import require_runs_read

    app.dependency_overrides[require_runs_read] = lambda: None
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as client:
        response = await client.get("/runs/run-api/events", params={"last_event_id": "run-api:0"})
    assert response.status_code == 200
    assert "run.queued" in response.text
    assert "internal.trace" not in response.text


def test_routes_are_registered_with_both_prefixes():
    assert ROUTE_POLICIES[("POST", "/runs")] == "login"
    assert ROUTE_POLICIES[("POST", "/api/runs")] == "login"
    assert ROUTE_POLICIES[("GET", "/runs/{run_id}/events")] == "login"
    assert ROUTE_POLICIES[("GET", "/api/runs/{run_id}/events")] == "login"


def test_invalid_cursor_is_rejected():
    from nexa.contracts.run import EventCursor

    with pytest.raises(ValueError):
        EventCursor.parse("run-api:-1")
    with pytest.raises(ValueError):
        EventCursor.parse(":1")


@pytest.mark.anyio
async def test_post_runs_idempotency_response_and_header_mismatch():
    app = FastAPI()
    from api.admin.deps import require_runs_write
    from nexa.l1_interface.http.runs import router as http_runs_router

    class Service:
        async def create_run(self, ctx, **kwargs):
            return CreateRunResult(
                _run(RunStatus.QUEUED),
                RunSnapshot("snap", "tenant-77", "run-api", "demo", "v1"),
                True,
            )

    app.include_router(http_runs_router)
    app.state.nexa_container = SimpleNamespace(run_service=Service())

    @app.middleware("http")
    async def context(request, call_next):
        request.state.security_context = SimpleNamespace(
            tenant_id="tenant-77", principal_id="principal-77"
        )
        return await call_next(request)

    app.dependency_overrides[require_runs_write] = lambda: None
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as client:
        ok = await client.post(
            "/runs", json={"scene_id": "demo", "input": {}, "idempotency_key": "k"}
        )
        bad = await client.post(
            "/runs",
            headers={"Idempotency-Key": "other"},
            json={"scene_id": "demo", "input": {}, "idempotency_key": "k"},
        )
    assert ok.status_code == 202
    assert bad.status_code == 400
