"""两套路径的路由分类与匿名/员工边界。"""

from __future__ import annotations

import pytest
from fastapi.testclient import TestClient
from tests.integration.conftest import (
    ADMIN_PASSWORD,
    ADMIN_USER,
    TEST_ORIGIN,
    BrowserClient,
    InlineWorker,
)
from tests.support.fake_embedder import FakeEmbedder

from api.admin.app import create_app
from api.admin.routers import ROUTE_POLICIES
from rag_agent.config import Settings
from rag_agent.identity.bootstrap import bootstrap_admin

pytestmark = pytest.mark.integration


def test_route_policies_cover_both_prefixes(kb_settings: Settings, worker: InlineWorker) -> None:
    bootstrap_admin(
        kb_settings.database_url,
        kb_settings.schema,
        username=ADMIN_USER,
        password=ADMIN_PASSWORD,
    )
    app = create_app(kb_settings, spawn_worker=worker, embedder_factory=lambda _s: FakeEmbedder())
    with TestClient(app) as inner:
        assert inner.get("/health").status_code == 200
        assert inner.get("/api/health").status_code == 200
        for (method, path), policy in ROUTE_POLICIES.items():
            if policy == "anon" or "{" in path:
                continue
            response = inner.request(
                method,
                path,
                headers={"Origin": TEST_ORIGIN, "Authorization": "Bearer leftover"},
                json={} if method in {"POST", "PATCH"} else None,
            )
            assert response.status_code == 401, f"{method} {path} -> {response.status_code}"
        admin = BrowserClient(inner)
        assert admin.login(ADMIN_USER, ADMIN_PASSWORD).status_code == 200
        assert admin.get("/api/users").status_code == 200
        created = admin.post(
            "/users",
            json={"username": "staff", "role": "employee", "password": "password12"},
        )
        assert created.status_code == 201
        admin.post("/auth/logout")
        employee = BrowserClient(inner)
        assert employee.login("staff", "password12").status_code == 200
        assert employee.get("/settings").status_code == 403
        assert employee.get("/api/settings").status_code == 403
        assert employee.get("/api/users").status_code == 403
        assert employee.post("/api/search", json={"query": "x"}).status_code == 403
        assert employee.get("/api/chat/usage/stats").status_code == 403
        assert employee.get("/chat/sessions").status_code == 200
        inner.cookies.clear()
        for method, path in (
            ("GET", "/approvals"),
            ("GET", "/api/approvals"),
            ("GET", "/approvals/approval-missing"),
            ("GET", "/api/approvals/approval-missing"),
            ("POST", "/approvals/approval-missing/decision"),
            ("POST", "/api/approvals/approval-missing/decision"),
        ):
            assert (method, path.replace("approval-missing", "{approval_id}")) in ROUTE_POLICIES
            unauth = inner.request(
                method,
                path,
                headers={"Origin": TEST_ORIGIN},
                json={} if method == "POST" else None,
            )
            assert unauth.status_code == 401, f"{method} {path} -> {unauth.status_code}"
        logged_in = BrowserClient(inner)
        assert logged_in.login("staff", "password12").status_code == 200
        missing_csrf = logged_in.inner.post(
            "/approvals/approval-missing/decision",
            json={
                "decision": "approved",
                "expected_state_version": 1,
                "interrupt_id": "interrupt-1",
            },
            headers={"Origin": TEST_ORIGIN},
        )
        assert missing_csrf.status_code == 403
        missing_origin = logged_in.inner.post(
            "/api/approvals/approval-missing/decision",
            json={
                "decision": "approved",
                "expected_state_version": 1,
                "interrupt_id": "interrupt-1",
            },
            headers={"X-CSRF-Token": logged_in.csrf_token},
        )
        assert missing_origin.status_code == 403
