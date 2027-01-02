"""审批 HTTP 接口与 business_ops 端到端：AC-6 / AC-7。"""

from __future__ import annotations

import asyncio
import threading
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta

import psycopg
import pytest
from fastapi.testclient import TestClient
from psycopg.types.json import Jsonb
from tests.integration.conftest import (
    ADMIN_PASSWORD,
    ADMIN_USER,
    BrowserClient,
)
from tests.support.fake_embedder import FakeEmbedder

from api.admin.app import create_app
from nexa.composition import NexaSettings
from nexa.composition.wiring import wire_worker
from nexa.contracts.run import RunStatus
from rag_agent.config import Settings
from rag_agent.identity.bootstrap import bootstrap_admin

pytestmark = pytest.mark.integration

TENANT = "default"
EMPLOYEE_PASSWORD = "password12"
RUN_INPUT = {
    "project_key": "ops",
    "title": "Printer",
    "priority": "high",
    "reason": "need a printer",
}
APPROVAL_FIELDS = {
    "approval_id",
    "run_id",
    "principal_id",
    "tool_name",
    "tool_version",
    "target_resource",
    "canonical_args_hash",
    "operation_id",
    "status",
    "interrupt_id",
    "reason",
    "run_status",
    "run_state_version",
    "expires_at",
    "decided_by",
    "decided_at",
    "created_at",
    "updated_at",
}


def _grant_write_tool(url: str, *principal_ids: str) -> None:
    with psycopg.connect(url) as conn:
        rules = conn.execute(
            "SELECT rules_jsonb FROM control.policies WHERE tenant_id=%s AND active",
            (TENANT,),
        ).fetchone()[0]
        if not any(
            rule.get("actions") == ["tool:execute:biz_create_ticket"] for rule in rules["rules"]
        ):
            rules["rules"].append(
                {
                    "effect": "allow",
                    "roles": ["*"],
                    "actions": ["tool:execute:biz_create_ticket"],
                    "resources": ["*"],
                }
            )
            conn.execute(
                "UPDATE control.policies SET rules_jsonb=%s WHERE tenant_id=%s AND active",
                (Jsonb(rules), TENANT),
            )
        for principal_id in principal_ids:
            conn.execute(
                """UPDATE control.principals
                      SET scopes = ARRAY(
                          SELECT DISTINCT unnest(scopes || ARRAY['biz:ticket:write'])
                      )
                    WHERE tenant_id=%s AND principal_id=%s""",
                (TENANT, principal_id),
            )


def _principal_id(url: str, username: str) -> str:
    with psycopg.connect(url) as conn:
        return conn.execute(
            "SELECT principal_id FROM control.principals WHERE tenant_id=%s AND username_key=%s",
            (TENANT, username),
        ).fetchone()[0]


def _run_status(url: str, run_id: str) -> tuple[str, int]:
    with psycopg.connect(url) as conn:
        return conn.execute(
            "SELECT status, state_version FROM runtime.runs WHERE tenant_id=%s AND run_id=%s",
            (TENANT, run_id),
        ).fetchone()


async def _drain(url: str) -> None:
    worker = wire_worker(NexaSettings(database_url=url))
    async with worker.worker_runtime.open():
        await worker.worker_runtime.app.run_worker_async(
            wait=False,
            install_signal_handlers=False,
            listen_notify=False,
        )


def _sse_events(text: str) -> list[tuple[int, str]]:
    events: list[tuple[int, str]] = []
    current_id = None
    current_event = None
    for line in text.splitlines():
        if line.startswith("id: "):
            current_id = int(line.split(":", 1)[1].strip().split(":")[-1])
        elif line.startswith("event: "):
            current_event = line.split(":", 1)[1].strip()
        elif line == "" and current_id is not None and current_event is not None:
            events.append((current_id, current_event))
            current_id = current_event = None
    return events


def _login(inner: TestClient, username: str, password: str) -> BrowserClient:
    client = BrowserClient(inner)
    assert client.login(username, password).status_code == 200
    return client


def test_approvals_http_e2e_covers_authz_and_business_ops(kb_settings: Settings) -> None:
    url = kb_settings.database_url
    bootstrap_admin(url, kb_settings.schema, username=ADMIN_USER, password=ADMIN_PASSWORD)
    app = create_app(kb_settings, embedder_factory=lambda _s: FakeEmbedder())
    with TestClient(app) as inner:
        assert inner.get("/approvals").status_code == 401
        assert inner.get("/api/approvals").status_code == 401
        admin = _login(inner, ADMIN_USER, ADMIN_PASSWORD)
        for username, role in (
            ("staff-one", "employee"),
            ("staff-two", "employee"),
            ("admin-two", "admin"),
        ):
            created = admin.post(
                "/users",
                json={"username": username, "role": role, "password": EMPLOYEE_PASSWORD},
            )
            assert created.status_code == 201, created.text
        admin.post("/auth/logout")
        inner.cookies.clear()

        owner_id = _principal_id(url, "staff-one")
        admin_id = _principal_id(url, ADMIN_USER)
        _grant_write_tool(url, owner_id, admin_id)

        employee = _login(inner, "staff-one", EMPLOYEE_PASSWORD)
        created = employee.post("/runs", json={"scene_id": "business_ops", "input": RUN_INPUT})
        assert created.status_code == 202, created.text
        run_id = created.json()["run_id"]
        asyncio.run(_drain(url))
        status, version = _run_status(url, run_id)
        assert status == RunStatus.WAITING_APPROVAL.value

        employee = _login(inner, "staff-one", EMPLOYEE_PASSWORD)
        listed = employee.get("/approvals")
        assert listed.status_code == 200, listed.text
        body = listed.json()
        assert body["total"] >= 1
        assert body["limit"] == 50 and body["offset"] == 0
        assert all(entry["principal_id"] == owner_id for entry in body["items"])
        item = next(entry for entry in body["items"] if entry["run_id"] == run_id)
        assert set(item) == APPROVAL_FIELDS
        assert item["status"] == "pending"
        assert item["interrupt_id"]
        assert item["canonical_args_hash"]
        assert item["operation_id"]
        assert item["run_state_version"] == version
        approval_id = item["approval_id"]

        detail = employee.get(f"/api/approvals/{approval_id}")
        assert detail.status_code == 200, detail.text
        assert set(detail.json()) == APPROVAL_FIELDS
        assert detail.json()["reason"] == "need a printer"

        other = _login(inner, "staff-two", EMPLOYEE_PASSWORD)
        assert other.get(f"/approvals/{approval_id}").status_code == 403
        other_run = other.get("/approvals", params={"run_id": run_id})
        assert other_run.status_code == 403
        employee = _login(inner, "staff-one", EMPLOYEE_PASSWORD)
        employee_decide = employee.post(
            f"/approvals/{approval_id}/decision",
            json={
                "decision": "approved",
                "expected_state_version": version,
                "interrupt_id": item["interrupt_id"],
            },
        )
        assert employee_decide.status_code == 403

        admin = _login(inner, ADMIN_USER, ADMIN_PASSWORD)
        admin_run = admin.post(
            "/runs", json={"scene_id": "business_ops", "input": {**RUN_INPUT, "title": "Admin"}}
        )
        assert admin_run.status_code == 202, admin_run.text
        admin_run_id = admin_run.json()["run_id"]
        asyncio.run(_drain(url))
        admin = _login(inner, ADMIN_USER, ADMIN_PASSWORD)
        admin_listed = admin.get("/approvals", params={"run_id": admin_run_id})
        assert admin_listed.status_code == 200, admin_listed.text
        admin_item = admin_listed.json()["items"][0]
        self_decide = admin.post(
            f"/approvals/{admin_item['approval_id']}/decision",
            json={
                "decision": "approved",
                "expected_state_version": admin_item["run_state_version"],
                "interrupt_id": admin_item["interrupt_id"],
            },
        )
        assert self_decide.status_code == 403
        with psycopg.connect(url) as conn:
            denied = conn.execute(
                """SELECT result FROM control.audit_logs
                    WHERE action='approvals:decide' AND target=%s AND result='denied'
                    ORDER BY created_at DESC LIMIT 1""",
                (f"approval:{admin_item['approval_id']}",),
            ).fetchone()
        assert denied == ("denied",)

        admin_two = _login(inner, "admin-two", EMPLOYEE_PASSWORD)
        extra = admin_two.post(
            f"/approvals/{approval_id}/decision",
            json={
                "decision": "approved",
                "expected_state_version": version,
                "interrupt_id": item["interrupt_id"],
                "extra": True,
            },
        )
        assert extra.status_code == 422
        missing = admin_two.get("/approvals/approval-does-not-exist")
        assert missing.status_code == 404

        with psycopg.connect(url) as conn:
            conn.execute("INSERT INTO control.tenants (tenant_id, name) VALUES ('other', 'Other')")
            conn.execute(
                """INSERT INTO control.principals
                       (tenant_id, principal_id, username, username_key, password_hash)
                   VALUES ('other', 'other-user', 'other-user', 'other-user', 'unused')"""
            )
            conn.execute(
                """INSERT INTO runtime.runs
                       (tenant_id, run_id, principal_id, status, last_seq)
                   VALUES ('other', 'run-other', 'other-user', 'waiting_approval', 1)"""
            )
            conn.execute(
                """INSERT INTO runtime.approvals
                       (tenant_id, approval_id, run_id, principal_id, tool_name, tool_version,
                        target_resource, canonical_args_hash, operation_id, status, expires_at)
                   VALUES ('other', 'approval-other', 'run-other', 'other-user',
                           'biz_create_ticket', '1', 'ticket:ops', 'hash', 'op-other',
                           'pending', clock_timestamp() + interval '1 hour')"""
            )
        admin_two = _login(inner, "admin-two", EMPLOYEE_PASSWORD)
        assert admin_two.get("/approvals/approval-other").status_code == 404
        missing_decision = {
            "decision": "approved",
            "expected_state_version": version,
            "interrupt_id": item["interrupt_id"],
        }
        other_decision = admin_two.post("/approvals/approval-other/decision", json=missing_decision)
        assert other_decision.status_code == 404
        missing_post = admin_two.post(
            "/approvals/approval-does-not-exist/decision", json=missing_decision
        )
        assert missing_post.status_code == 404

        bad_version = admin_two.post(
            f"/approvals/{approval_id}/decision",
            json={
                "decision": "approved",
                "expected_state_version": version + 9,
                "interrupt_id": item["interrupt_id"],
            },
        )
        assert bad_version.status_code == 409
        assert "state version mismatch" in bad_version.text
        bad_interrupt = admin_two.post(
            f"/approvals/{approval_id}/decision",
            json={
                "decision": "approved",
                "expected_state_version": version,
                "interrupt_id": "wrong-interrupt",
            },
        )
        assert bad_interrupt.status_code == 409
        assert "interrupt mismatch" in bad_interrupt.text
        with psycopg.connect(url) as conn:
            pending = conn.execute(
                "SELECT status FROM runtime.approvals WHERE tenant_id=%s AND approval_id=%s",
                (TENANT, approval_id),
            ).fetchone()
        assert pending == ("pending",)
        assert _run_status(url, run_id) == (RunStatus.WAITING_APPROVAL.value, version)

        decided = admin_two.post(
            f"/api/approvals/{approval_id}/decision",
            json={
                "decision": "approved",
                "expected_state_version": version,
                "interrupt_id": item["interrupt_id"],
                "comment": "ok",
            },
        )
        assert decided.status_code == 200, decided.text
        payload = decided.json()
        assert payload["approval_id"] == approval_id
        assert payload["run_id"] == run_id
        assert payload["decision"] == "approved"
        assert payload["run_status"] == "queued"
        assert payload["state_version"] == version + 1
        assert payload["enqueued_job_id"] is not None

        replay = admin_two.post(
            f"/approvals/{approval_id}/decision",
            json={
                "decision": "approved",
                "expected_state_version": version,
                "interrupt_id": item["interrupt_id"],
            },
        )
        assert replay.status_code == 409

        asyncio.run(_drain(url))
        final_status, _ = _run_status(url, run_id)
        assert final_status == RunStatus.SUCCEEDED.value

        employee = _login(inner, "staff-one", EMPLOYEE_PASSWORD)
        events = employee.get(f"/runs/{run_id}/events")
        assert events.status_code == 200, events.text
        parsed = _sse_events(events.text)
        seqs = [seq for seq, _ in parsed]
        assert seqs == sorted(seqs)
        names = [name for _, name in parsed]
        assert "approval.requested" in names
        assert "approval.decided" in names
        assert "run.succeeded" in names
        assert names.index("approval.requested") < names.index("approval.decided")
        assert names.index("approval.decided") < names.index("run.succeeded")

        with psycopg.connect(url) as conn:
            ledger = conn.execute(
                """SELECT status, approval_id FROM runtime.operation_ledger
                    WHERE tenant_id=%s AND run_id=%s""",
                (TENANT, run_id),
            ).fetchone()
            approval = conn.execute(
                """SELECT status, decided_by FROM runtime.approvals
                    WHERE tenant_id=%s AND approval_id=%s""",
                (TENANT, approval_id),
            ).fetchone()
            ok_audit = conn.execute(
                """SELECT result FROM control.audit_logs
                    WHERE action='approvals:decide' AND target=%s AND result='ok'""",
                (f"approval:{approval_id}",),
            ).fetchone()
            write_audit = conn.execute(
                """SELECT result FROM control.audit_logs
                    WHERE action='tool:execute:biz_create_ticket' AND result='ok'
                    ORDER BY created_at DESC LIMIT 1"""
            ).fetchone()
        assert ledger is not None and ledger[0] == "succeeded" and ledger[1] == approval_id
        assert approval[0] == "consumed"
        assert approval[1] == _principal_id(url, "admin-two")
        assert ok_audit == ("ok",)
        assert write_audit == ("ok",)

        employee = _login(inner, "staff-one", EMPLOYEE_PASSWORD)
        assert employee.get("/approvals", params={"limit": 0}).status_code == 422
        saved = app.state.run_service
        app.state.run_service = None
        try:
            assert employee.get("/approvals").status_code == 503
        finally:
            app.state.run_service = saved


def _update_policy(url: str, mutator) -> None:
    with psycopg.connect(url) as conn:
        rules = conn.execute(
            "SELECT rules_jsonb FROM control.policies WHERE tenant_id=%s AND active",
            (TENANT,),
        ).fetchone()[0]
        mutator(rules)
        conn.execute(
            "UPDATE control.policies SET rules_jsonb=%s WHERE tenant_id=%s AND active",
            (Jsonb(rules), TENANT),
        )


def _pending_business_ops(kb_settings: Settings):
    url = kb_settings.database_url
    bootstrap_admin(url, kb_settings.schema, username=ADMIN_USER, password=ADMIN_PASSWORD)
    app = create_app(kb_settings, embedder_factory=lambda _s: FakeEmbedder())
    inner_cm = TestClient(app)
    inner = inner_cm.__enter__()
    admin = _login(inner, ADMIN_USER, ADMIN_PASSWORD)
    for username, role in (
        ("staff-one", "employee"),
        ("staff-two", "employee"),
        ("admin-two", "admin"),
    ):
        created = admin.post(
            "/users",
            json={"username": username, "role": role, "password": EMPLOYEE_PASSWORD},
        )
        assert created.status_code == 201, created.text
    admin.post("/auth/logout")
    inner.cookies.clear()
    owner_id = _principal_id(url, "staff-one")
    admin_id = _principal_id(url, ADMIN_USER)
    admin_two_id = _principal_id(url, "admin-two")
    _grant_write_tool(url, owner_id, admin_id, admin_two_id)
    employee = _login(inner, "staff-one", EMPLOYEE_PASSWORD)
    created = employee.post("/runs", json={"scene_id": "business_ops", "input": RUN_INPUT})
    assert created.status_code == 202, created.text
    run_id = created.json()["run_id"]
    asyncio.run(_drain(url))
    status, version = _run_status(url, run_id)
    assert status == RunStatus.WAITING_APPROVAL.value
    employee = _login(inner, "staff-one", EMPLOYEE_PASSWORD)
    listed = employee.get("/approvals", params={"run_id": run_id})
    assert listed.status_code == 200, listed.text
    item = listed.json()["items"][0]
    return {
        "url": url,
        "app": app,
        "inner": inner,
        "inner_cm": inner_cm,
        "run_id": run_id,
        "version": version,
        "item": item,
        "owner_id": owner_id,
    }


def test_approvals_list_enforces_item_deny_and_non_admin_scope(kb_settings: Settings) -> None:
    ctx = _pending_business_ops(kb_settings)
    try:
        url = ctx["url"]
        inner = ctx["inner"]
        approval_id = ctx["item"]["approval_id"]
        run_id = ctx["run_id"]

        def deny_one(rules: dict) -> None:
            rules["rules"].insert(
                0,
                {
                    "effect": "deny",
                    "roles": ["*"],
                    "actions": ["approvals:read"],
                    "resources": [f"approval:{approval_id}"],
                },
            )

        _update_policy(url, deny_one)
        admin = _login(inner, ADMIN_USER, ADMIN_PASSWORD)
        assert admin.get(f"/approvals/{approval_id}").status_code == 403
        listed = admin.get("/approvals")
        assert listed.status_code == 200, listed.text
        assert listed.json()["total"] == 0
        assert listed.json()["items"] == []
        filtered = admin.get("/approvals", params={"run_id": run_id})
        assert filtered.status_code == 200, filtered.text
        assert filtered.json()["total"] == 0
        assert all(entry["approval_id"] != approval_id for entry in filtered.json()["items"])

        def widen_employee(rules: dict) -> None:
            rules["rules"] = [
                rule
                for rule in rules["rules"]
                if rule.get("resources") != [f"approval:{approval_id}"]
            ]
            rules["rules"].append(
                {
                    "effect": "allow",
                    "roles": ["employee"],
                    "scopes": ["approvals:read"],
                    "actions": ["approvals:read"],
                    "resources": ["*"],
                }
            )

        _update_policy(url, widen_employee)
        other = _login(inner, "staff-two", EMPLOYEE_PASSWORD)
        assert other.get(f"/approvals/{approval_id}").status_code == 403
        other_list = other.get("/approvals")
        assert other_list.status_code == 200, other_list.text
        assert other_list.json()["items"] == []
        assert other_list.json()["total"] == 0
        other_run = other.get("/approvals", params={"run_id": run_id})
        assert other_run.status_code == 403
    finally:
        ctx["inner_cm"].__exit__(None, None, None)


def test_approvals_http_auth_precedes_validation_and_strict_types(kb_settings: Settings) -> None:
    ctx = _pending_business_ops(kb_settings)
    try:
        inner = ctx["inner"]
        approval_id = ctx["item"]["approval_id"]
        version = ctx["version"]
        interrupt_id = ctx["item"]["interrupt_id"]
        inner.cookies.clear()
        assert inner.get("/approvals", params={"limit": 0}).status_code == 401
        assert inner.get("/approvals", params={"unknown": "1"}).status_code == 401
        unauth_decision = inner.post(
            f"/approvals/{approval_id}/decision",
            json={
                "decision": "approved",
                "expected_state_version": True,
                "interrupt_id": interrupt_id,
            },
        )
        assert unauth_decision.status_code == 401

        admin = _login(inner, "admin-two", EMPLOYEE_PASSWORD)
        unknown = admin.get("/approvals", params={"foo": "bar"})
        assert unknown.status_code == 422
        huge = admin.get("/approvals", params={"offset": str(2**63)})
        assert huge.status_code == 422
        overflow_ok = admin.get("/approvals", params={"offset": str(2**63 - 1)})
        assert overflow_ok.status_code == 200, overflow_ok.text
        assert overflow_ok.json()["items"] == []
        assert overflow_ok.json()["total"] >= 1
        for bad_version in (True, False, "1"):
            response = admin.post(
                f"/approvals/{approval_id}/decision",
                json={
                    "decision": "approved",
                    "expected_state_version": bad_version,
                    "interrupt_id": interrupt_id,
                },
            )
            assert response.status_code == 422, response.text
        still = admin.get(f"/approvals/{approval_id}")
        assert still.status_code == 200
        assert still.json()["status"] == "pending"
        assert still.json()["run_state_version"] == version
    finally:
        ctx["inner_cm"].__exit__(None, None, None)


def test_approval_decision_rolls_back_when_ok_audit_fails(kb_settings: Settings) -> None:
    from nexa.contracts.errors import ControlStoreUnavailableError

    ctx = _pending_business_ops(kb_settings)
    try:
        url = ctx["url"]
        inner = ctx["inner"]
        app = ctx["app"]
        approval_id = ctx["item"]["approval_id"]
        run_id = ctx["run_id"]
        version = ctx["version"]
        interrupt_id = ctx["item"]["interrupt_id"]
        repo = app.state.run_service.run_store
        original = repo._insert_ok_audit

        async def boom(*_args, **_kwargs):
            raise ControlStoreUnavailableError("audit store unavailable")

        repo._insert_ok_audit = boom
        admin = _login(inner, "admin-two", EMPLOYEE_PASSWORD)
        failed = admin.post(
            f"/approvals/{approval_id}/decision",
            json={
                "decision": "approved",
                "expected_state_version": version,
                "interrupt_id": interrupt_id,
            },
        )
        assert failed.status_code == 503, failed.text
        assert _run_status(url, run_id)[0] == RunStatus.WAITING_APPROVAL.value
        with psycopg.connect(url) as conn:
            approval = conn.execute(
                "SELECT status FROM runtime.approvals WHERE tenant_id=%s AND approval_id=%s",
                (TENANT, approval_id),
            ).fetchone()
            ok_count = conn.execute(
                """SELECT count(*) FROM control.audit_logs
                    WHERE action='approvals:decide' AND target=%s AND result='ok'""",
                (f"approval:{approval_id}",),
            ).fetchone()[0]
        assert approval == ("pending",)
        assert ok_count == 0

        repo._insert_ok_audit = original
        admin = _login(inner, "admin-two", EMPLOYEE_PASSWORD)
        retried = admin.post(
            f"/approvals/{approval_id}/decision",
            json={
                "decision": "approved",
                "expected_state_version": version,
                "interrupt_id": interrupt_id,
            },
        )
        assert retried.status_code == 200, retried.text
        assert retried.json()["run_status"] == "queued"
        with psycopg.connect(url) as conn:
            ok_count = conn.execute(
                """SELECT count(*) FROM control.audit_logs
                    WHERE action='approvals:decide' AND target=%s AND result='ok'""",
                (f"approval:{approval_id}",),
            ).fetchone()[0]
            approval = conn.execute(
                "SELECT status FROM runtime.approvals WHERE tenant_id=%s AND approval_id=%s",
                (TENANT, approval_id),
            ).fetchone()
        assert ok_count == 1
        assert approval == ("approved",)
        assert _run_status(url, run_id)[0] == RunStatus.QUEUED.value
    finally:
        ctx["inner_cm"].__exit__(None, None, None)


def _insert_listed_approval(
    conn: psycopg.Connection,
    *,
    principal_id: str,
    run_id: str,
    approval_id: str,
    created_at: datetime,
    events: int = 2,
) -> None:
    conn.execute(
        """INSERT INTO runtime.runs(tenant_id, run_id, principal_id, status, last_seq)
           VALUES (%s, %s, %s, 'waiting_approval', %s)""",
        (TENANT, run_id, principal_id, events),
    )
    conn.execute(
        """INSERT INTO runtime.approvals(
               tenant_id, approval_id, run_id, principal_id, tool_name, tool_version,
               target_resource, canonical_args_hash, operation_id, status, expires_at,
               created_at, updated_at
           ) VALUES (%s, %s, %s, %s, 'biz_create_ticket', '1', 'ticket:ops', 'hash',
                     %s, 'pending', %s, %s, %s)""",
        (
            TENANT,
            approval_id,
            run_id,
            principal_id,
            f"op-{approval_id}",
            created_at + timedelta(hours=1),
            created_at,
            created_at,
        ),
    )
    for seq in range(1, events + 1):
        conn.execute(
            """INSERT INTO runtime.run_events(
                   tenant_id, run_id, seq, state_version, event_type, payload_jsonb
               ) VALUES (%s, %s, %s, 1, %s, %s)""",
            (
                TENANT,
                run_id,
                seq,
                "approval.requested" if seq == events else "run.queued",
                Jsonb(
                    {
                        "approval_id": approval_id,
                        "interrupt_id": f"interrupt-{approval_id}",
                        "reason": "need a printer",
                    }
                ),
            ),
        )


def _seed_pending_approvals(url: str, principal_id: str, count: int, *, prefix: str) -> list[str]:
    base = datetime(2026, 1, 1, tzinfo=UTC)
    approval_ids: list[str] = []
    with psycopg.connect(url, autocommit=True) as conn:
        for index in range(count):
            approval_id = f"{prefix}-{index:03d}"
            _insert_listed_approval(
                conn,
                principal_id=principal_id,
                run_id=f"run-{prefix}-{index:03d}",
                approval_id=approval_id,
                created_at=base + timedelta(seconds=index),
            )
            approval_ids.append(approval_id)
    return approval_ids


def _admin_app(kb_settings: Settings):
    url = kb_settings.database_url
    bootstrap_admin(url, kb_settings.schema, username=ADMIN_USER, password=ADMIN_PASSWORD)
    app = create_app(kb_settings, embedder_factory=lambda _s: FakeEmbedder())
    inner_cm = TestClient(app)
    inner = inner_cm.__enter__()
    admin = _login(inner, ADMIN_USER, ADMIN_PASSWORD)
    return {
        "url": url,
        "app": app,
        "inner": inner,
        "inner_cm": inner_cm,
        "admin": admin,
        "principal_id": _principal_id(url, ADMIN_USER),
    }


def test_approvals_http_list_keeps_one_snapshot_across_internal_batches(
    kb_settings: Settings,
) -> None:
    ctx = _admin_app(kb_settings)
    try:
        approval_ids = _seed_pending_approvals(ctx["url"], ctx["principal_id"], 201, prefix="snap")
        newest = approval_ids[-1]
        oldest = approval_ids[0]
        second_oldest = approval_ids[1]
        repo = ctx["app"].state.run_service.run_store
        started = threading.Event()
        release = threading.Event()
        original_conn = repo._conn

        @asynccontextmanager
        async def hooked():
            async with original_conn() as conn:
                original_execute = conn.execute

                async def execute(query, params=None, **kwargs):
                    result = await original_execute(query, params, **kwargs)
                    sql = query if isinstance(query, str) else ""
                    if "SELECT a.approval_id, a.run_id, a.principal_id" in sql:
                        started.set()
                        await asyncio.to_thread(release.wait)
                    return result

                conn.execute = execute  # type: ignore[method-assign]
                yield conn

        repo._conn = hooked  # type: ignore[method-assign]

        def invalidate_newest() -> None:
            assert started.wait(timeout=15)
            with psycopg.connect(ctx["url"], autocommit=True) as conn:
                conn.execute(
                    """UPDATE runtime.approvals
                          SET status='invalidated'
                        WHERE tenant_id=%s AND approval_id=%s""",
                    (TENANT, newest),
                )
            release.set()

        worker = threading.Thread(target=invalidate_newest)
        worker.start()
        try:
            response = ctx["admin"].get(
                "/approvals", params={"status": "pending", "offset": 199, "limit": 2}
            )
        finally:
            release.set()
            worker.join(timeout=15)
            repo._conn = original_conn
        assert response.status_code == 200, response.text
        payload = response.json()
        assert payload["total"] == 201
        assert [item["approval_id"] for item in payload["items"]] == [second_oldest, oldest]
        assert all(item["status"] == "pending" for item in payload["items"])
        later = ctx["admin"].get(
            "/approvals", params={"status": "pending", "offset": 199, "limit": 2}
        )
        assert later.status_code == 200, later.text
        assert later.json()["total"] == 200
        assert [item["approval_id"] for item in later.json()["items"]] == [oldest]
    finally:
        ctx["inner_cm"].__exit__(None, None, None)


def test_approvals_http_list_reuses_policy_and_hydrates_only_final_page(
    kb_settings: Settings,
) -> None:
    ctx = _admin_app(kb_settings)
    try:
        approval_ids = _seed_pending_approvals(ctx["url"], ctx["principal_id"], 8, prefix="page")
        denied = {approval_ids[0], approval_ids[3], approval_ids[7]}

        def deny_some(rules: dict) -> None:
            for approval_id in denied:
                rules["rules"].insert(
                    0,
                    {
                        "effect": "deny",
                        "roles": ["*"],
                        "actions": ["approvals:read"],
                        "resources": [f"approval:{approval_id}"],
                    },
                )

        _update_policy(ctx["url"], deny_some)
        visible = [item for item in reversed(approval_ids) if item not in denied]
        store = ctx["app"].state.governance._store
        original_policy = store.get_active_policy
        policy_reads = {"count": 0}

        async def counted_policy(tenant_id: str):
            policy_reads["count"] += 1
            return await original_policy(tenant_id)

        store.get_active_policy = counted_policy
        repo = ctx["app"].state.run_service.run_store
        original_conn = repo._conn
        hydrate_ids: list[list[str]] = []

        @asynccontextmanager
        async def hooked():
            async with original_conn() as conn:
                original_execute = conn.execute

                async def execute(query, params=None, **kwargs):
                    sql = query if isinstance(query, str) else ""
                    if "a.approval_id = ANY(%s)" in sql and params is not None:
                        hydrate_ids.append(list(params[1]))
                    return await original_execute(query, params, **kwargs)

                conn.execute = execute  # type: ignore[method-assign]
                yield conn

        repo._conn = hooked  # type: ignore[method-assign]
        first = ctx["admin"].get("/approvals", params={"status": "pending", "limit": 1})
        assert first.status_code == 200, first.text
        assert policy_reads["count"] == 1
        assert first.json()["total"] == len(visible)
        assert [item["approval_id"] for item in first.json()["items"]] == visible[:1]
        assert hydrate_ids == [visible[:1]]

        collected: list[str] = []
        offset = 0
        while True:
            page = ctx["admin"].get(
                "/approvals", params={"status": "pending", "limit": 1, "offset": offset}
            )
            assert page.status_code == 200, page.text
            assert page.json()["total"] == len(visible)
            items = page.json()["items"]
            if not items:
                break
            collected.extend(item["approval_id"] for item in items)
            offset += 1
        assert collected == visible
        repo._conn = original_conn
        store.get_active_policy = original_policy
    finally:
        ctx["inner_cm"].__exit__(None, None, None)


def test_approval_decision_rejects_oversized_state_version_without_side_effects(
    kb_settings: Settings,
) -> None:
    ctx = _pending_business_ops(kb_settings)
    try:
        url = ctx["url"]
        inner = ctx["inner"]
        approval_id = ctx["item"]["approval_id"]
        run_id = ctx["run_id"]
        version = ctx["version"]
        interrupt_id = ctx["item"]["interrupt_id"]
        admin = _login(inner, "admin-two", EMPLOYEE_PASSWORD)
        payloads = (
            {"expected_state_version": int("9" * 4300)},
            {"expected_state_version": 2**63 - 1},
            {"expected_state_version": 2**63},
        )
        expected_codes = (422, 409, 422)
        for payload, status in zip(payloads, expected_codes, strict=True):
            response = admin.post(
                f"/approvals/{approval_id}/decision",
                json={
                    "decision": "approved",
                    "interrupt_id": interrupt_id,
                    **payload,
                },
            )
            assert response.status_code == status, response.text
            assert response.status_code != 500
            still = admin.get(f"/approvals/{approval_id}")
            assert still.status_code == 200
            assert still.json()["status"] == "pending"
            assert still.json()["run_state_version"] == version
            assert _run_status(url, run_id) == (RunStatus.WAITING_APPROVAL.value, version)
    finally:
        ctx["inner_cm"].__exit__(None, None, None)
