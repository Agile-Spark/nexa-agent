from __future__ import annotations

import psycopg
from psycopg.types.json import Jsonb
from tests.integration.test_runs_api_and_sse import TENANT, _browsers, _table_counts

from nexa.composition import wiring
from nexa.contracts.model import ChatResponse, ModelDeploymentSpec, ModelRouterConfig, Usage
from nexa.l5_model_gateway import ModelGateway, ModelRouter

JSON = {"Accept": "application/json"}
KB = "policies"


class _OfflineChat:
    async def acomplete(self, request, *, deployment):
        del request, deployment
        return ChatResponse(content="ok", usage=Usage(total_tokens=1))


def _install_chat_gateway(monkeypatch):
    route = ModelDeploymentSpec("offline", "chat-default", "fake", "chat-test")
    gateway = ModelGateway(_OfflineChat(), ModelRouter(ModelRouterConfig((route,))))
    monkeypatch.setattr(wiring, "build_model_gateway", lambda _: gateway)
    monkeypatch.setenv("NEXA_SSE_POLL_INTERVAL_SECONDS", "60")


def _insert_release(url, scene_id, scene_version, status):
    with psycopg.connect(url) as conn:
        conn.execute(
            """INSERT INTO control.scene_releases
               (tenant_id, scene_id, scene_version, manifest_jsonb, status)
               VALUES (%s,%s,%s,%s,%s)
               ON CONFLICT (tenant_id, scene_id, scene_version)
               DO UPDATE SET status=EXCLUDED.status, updated_at=clock_timestamp()""",
            (TENANT, scene_id, scene_version, Jsonb({}), status),
        )


def _insert_index(url, kb_id, index_version, status):
    with psycopg.connect(url) as conn:
        conn.execute(
            """INSERT INTO control.kbs (tenant_id, kb_id, name, active_index_version)
               VALUES (%s,%s,%s,%s)
               ON CONFLICT (tenant_id, kb_id) DO NOTHING""",
            (TENANT, kb_id, kb_id, index_version),
        )
        conn.execute(
            """INSERT INTO control.kb_index_versions
               (tenant_id, kb_id, index_version, embedding_model, dim, status)
               VALUES (%s,%s,%s,'fake',1024,%s)
               ON CONFLICT (tenant_id, kb_id, index_version)
               DO UPDATE SET status=EXCLUDED.status, updated_at=clock_timestamp()""",
            (TENANT, kb_id, index_version, status),
        )


def _run_count(url):
    with psycopg.connect(url) as conn:
        return conn.execute("SELECT count(*) FROM runtime.runs").fetchone()[0]


async def test_create_run_http_maps_version_conflict_and_keeps_compat(kb_settings):
    url = kb_settings.database_url
    async with _browsers(kb_settings) as (_app, employee, _other):
        unregistered = await employee.post(
            "/runs", json={"scene_id": "runtime_check", "input": {"x": 1}}
        )
        assert unregistered.status_code == 202, unregistered.text
        baseline = _table_counts(url)

        _insert_release(url, "runtime_check", "1", "retiring")
        retiring = await employee.post(
            "/runs", json={"scene_id": "runtime_check", "scene_version": "1", "input": {"x": 2}}
        )
        assert retiring.status_code == 409, retiring.text
        assert _table_counts(url) == baseline

        _insert_release(url, "runtime_check", "1", "retired")
        retired = await employee.post(
            "/runs", json={"scene_id": "runtime_check", "scene_version": "1", "input": {"x": 3}}
        )
        assert retired.status_code == 409, retired.text
        assert _table_counts(url) == baseline

        _insert_release(url, "knowledge_qa", "1", "active")
        _insert_index(url, "default", "v1", "retiring")
        index_retiring = await employee.post(
            "/runs", json={"scene_id": "knowledge_qa", "scene_version": "1", "input": {"q": 1}}
        )
        assert index_retiring.status_code == 409, index_retiring.text
        assert _table_counts(url) == baseline

        with psycopg.connect(url) as conn:
            conn.execute("ALTER TABLE control.scene_releases RENAME TO unavailable_releases")
        try:
            unavailable = await employee.post(
                "/runs", json={"scene_id": "runtime_check", "input": {"x": 4}}
            )
            assert unavailable.status_code == 503, unavailable.text
        finally:
            with psycopg.connect(url) as conn:
                conn.execute("ALTER TABLE control.unavailable_releases RENAME TO scene_releases")
        assert _table_counts(url) == baseline


async def test_chat_http_maps_version_conflict_and_keeps_unavailable(kb_settings, monkeypatch):
    url = kb_settings.database_url
    _install_chat_gateway(monkeypatch)
    monkeypatch.setenv("NEXA_KNOWLEDGE_TENANT_ID", TENANT)
    monkeypatch.setenv("NEXA_KNOWLEDGE_KB_ID", KB)
    monkeypatch.setenv("NEXA_KNOWLEDGE_SCHEMA", kb_settings.schema)
    async with _browsers(kb_settings) as (_app, employee, _other):
        _insert_release(url, "general_chat", "1", "retired")
        before = _run_count(url)
        retired = await employee.post("/chat", json={"question": "你好"}, headers=JSON)
        assert retired.status_code == 409, retired.text
        assert retired.json()["detail"] == "当前版本不可用。"
        assert _run_count(url) == before

        _insert_release(url, "knowledge_qa", "1", "active")
        _insert_index(url, KB, "v1", "retired")
        index_retired = await employee.post(
            "/chat", json={"question": "差旅报销凭证要求是什么？"}, headers=JSON
        )
        assert index_retired.status_code == 409, index_retired.text
        assert index_retired.json()["detail"] == "当前版本不可用。"
        assert _run_count(url) == before

        with psycopg.connect(url) as conn:
            conn.execute("ALTER TABLE control.scene_releases RENAME TO unavailable_releases")
        try:
            unavailable = await employee.post("/chat", json={"question": "你好"}, headers=JSON)
            assert unavailable.status_code == 503, unavailable.text
        finally:
            with psycopg.connect(url) as conn:
                conn.execute("ALTER TABLE control.unavailable_releases RENAME TO scene_releases")
        assert _run_count(url) == before
