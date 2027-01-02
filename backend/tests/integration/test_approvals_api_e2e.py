"""审批 HTTP 接口与 business_ops 端到端：AC-6 / AC-7。"""

from __future__ import annotations

import asyncio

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
        bad_version = admin_two.post(
            f"/approvals/{approval_id}/decision",
            json={
                "decision": "approved",
                "expected_state_version": version + 9,
                "interrupt_id": item["interrupt_id"],
            },
        )
        assert bad_version.status_code == 409
        bad_interrupt = admin_two.post(
            f"/approvals/{approval_id}/decision",
            json={
                "decision": "approved",
                "expected_state_version": version + 1,
                "interrupt_id": "wrong-interrupt",
            },
        )
        assert bad_interrupt.status_code == 409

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
