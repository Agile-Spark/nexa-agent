from __future__ import annotations

import asyncio
from datetime import UTC, datetime, timedelta

import psycopg
import pytest
from psycopg.types.json import Jsonb
from tests.integration.conftest import ADMIN_USER
from tests.integration.test_nexa_admin_services import _wait_for_lock_waiters
from tests.integration.test_runs_api_and_sse import TENANT, _browsers

from nexa.contracts.security import SecurityContext

KB = "policies"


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


def _insert_index(url, kb_id, index_version, status, *, active_index_version=None):
    with psycopg.connect(url) as conn:
        conn.execute(
            """INSERT INTO control.kbs (tenant_id, kb_id, name, active_index_version)
               VALUES (%s,%s,%s,%s)
               ON CONFLICT (tenant_id, kb_id) DO UPDATE
               SET active_index_version=EXCLUDED.active_index_version,
                   updated_at=clock_timestamp()""",
            (TENANT, kb_id, kb_id, active_index_version or index_version),
        )
        conn.execute(
            """INSERT INTO control.kb_index_versions
               (tenant_id, kb_id, index_version, embedding_model, dim, status)
               VALUES (%s,%s,%s,'fake',1024,%s)
               ON CONFLICT (tenant_id, kb_id, index_version)
               DO UPDATE SET status=EXCLUDED.status, updated_at=clock_timestamp()""",
            (TENANT, kb_id, index_version, status),
        )


def _admin_ctx(url) -> SecurityContext:
    with psycopg.connect(url) as conn:
        row = conn.execute(
            """SELECT principal_id, roles, scopes, allowed_kb_ids
               FROM control.principals
               WHERE tenant_id=%s AND username_key=%s""",
            (TENANT, ADMIN_USER),
        ).fetchone()
    assert row is not None
    now = datetime.now(UTC)
    return SecurityContext(
        TENANT,
        row[0],
        f"actor-{row[0]}",
        frozenset(row[1]),
        frozenset(row[2] or ()),
        frozenset(row[3] or ()),
        "req-idempotent-retire",
        now,
        now + timedelta(hours=1),
    )


def _create_artifacts(url):
    with psycopg.connect(url) as conn:
        return conn.execute(
            """
            SELECT (SELECT count(*) FROM runtime.runs),
                   (SELECT count(*) FROM runtime.run_events WHERE event_type='run.queued'),
                   (SELECT count(*) FROM runtime.procrastinate_jobs)
            """
        ).fetchone()


async def _wait_for_runs_insert(url):
    await _wait_for_lock_waiters(url, query_contains="INSERT INTO runtime.runs")


async def _assert_same_key_retry_survives_force_retire(
    app,
    employee,
    url,
    *,
    body,
    retire,
    key,
):
    # API wiring keeps a single run-store connection; enlarge it so the
    # concurrent retry can wait on the version advisory lock instead of the pool.
    await app.state.nexa_container.run_pool.resize(1, 4)
    locker = psycopg.connect(url)
    first_task = retry_task = retire_task = None
    try:
        locker.execute("LOCK TABLE runtime.runs IN SHARE MODE")
        first_task = asyncio.create_task(
            employee.post("/runs", json=body, headers={"Idempotency-Key": key})
        )
        await _wait_for_runs_insert(url)
        retire_task = asyncio.create_task(retire())
        await _wait_for_lock_waiters(url, query_contains="pg_advisory_xact_lock")
        retry_task = asyncio.create_task(
            employee.post("/runs", json=body, headers={"Idempotency-Key": key})
        )
        await _wait_for_lock_waiters(url, minimum=2, query_contains="pg_advisory_xact_lock")
        assert not retire_task.done()
        assert not retry_task.done()
        locker.rollback()
        first = await first_task
        retired = await retire_task
        retry = await retry_task
    finally:
        if not locker.closed:
            locker.rollback()
            locker.close()
        for task in (first_task, retry_task, retire_task):
            if task is not None and not task.done():
                task.cancel()
                await asyncio.gather(task, return_exceptions=True)

    assert first.status_code == 202, first.text
    later = await employee.post("/runs", json=body, headers={"Idempotency-Key": key})
    fresh = await employee.post("/runs", json=body, headers={"Idempotency-Key": f"{key}-new"})
    assert retry.status_code == 200, retry.text
    assert later.status_code == 200, later.text
    assert retry.json() == first.json() == later.json()
    assert fresh.status_code == 409, fresh.text
    assert retired.status == "retiring"
    assert _create_artifacts(url) == (1, 1, 1)
    return first, retry, retired


@pytest.mark.asyncio
async def test_http_same_key_retry_replays_when_force_retire_scene_races(kb_settings):
    url = kb_settings.database_url
    async with _browsers(kb_settings) as (app, employee, _other):
        _insert_release(url, "runtime_check", "1", "active")
        admin = _admin_ctx(url)
        await _assert_same_key_retry_survives_force_retire(
            app,
            employee,
            url,
            body={"scene_id": "runtime_check", "scene_version": "1", "input": {"x": 1}},
            retire=lambda: app.state.nexa_container.release_service.retire_release(
                admin, scene_id="runtime_check", scene_version="1", force=True
            ),
            key="scene-race",
        )


@pytest.mark.asyncio
async def test_http_same_key_retry_replays_when_force_retire_default_alias_races(
    kb_settings, monkeypatch
):
    url = kb_settings.database_url
    monkeypatch.setenv("NEXA_KNOWLEDGE_TENANT_ID", TENANT)
    monkeypatch.setenv("NEXA_KNOWLEDGE_KB_ID", KB)
    monkeypatch.setenv("NEXA_KNOWLEDGE_SCHEMA", kb_settings.schema)
    async with _browsers(kb_settings) as (app, employee, _other):
        _insert_release(url, "knowledge_qa", "1", "active")
        _insert_index(url, KB, "v2", "active", active_index_version="v2")
        _insert_index(url, KB, "v1", "active", active_index_version="v2")
        admin = _admin_ctx(url)
        await _assert_same_key_retry_survives_force_retire(
            app,
            employee,
            url,
            body={"scene_id": "knowledge_qa", "scene_version": "1", "input": {"q": 1}},
            retire=lambda: app.state.nexa_container.kb_service.retire_index_version(
                admin, kb_id=KB, index_version="v1", force=True
            ),
            key="alias-race",
        )


@pytest.mark.asyncio
async def test_http_same_key_retry_replays_when_force_retire_literal_default_races(
    kb_settings, monkeypatch
):
    url = kb_settings.database_url
    monkeypatch.setenv("NEXA_KNOWLEDGE_TENANT_ID", TENANT)
    monkeypatch.setenv("NEXA_KNOWLEDGE_KB_ID", KB)
    monkeypatch.setenv("NEXA_KNOWLEDGE_SCHEMA", kb_settings.schema)
    async with _browsers(kb_settings) as (app, employee, _other):
        _insert_release(url, "knowledge_qa", "1", "active")
        _insert_index(url, "default", "v2", "active", active_index_version="v2")
        _insert_index(url, "default", "v1", "active", active_index_version="v2")
        admin = _admin_ctx(url)
        await _assert_same_key_retry_survives_force_retire(
            app,
            employee,
            url,
            body={"scene_id": "knowledge_qa", "scene_version": "1", "input": {"q": 1}},
            retire=lambda: app.state.nexa_container.kb_service.retire_index_version(
                admin, kb_id="default", index_version="v1", force=True
            ),
            key="default-fallback-race",
        )
