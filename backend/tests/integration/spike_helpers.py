# ruff: noqa: E501
from __future__ import annotations

import os
import urllib.parse
import uuid
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

import psycopg
import pytest
from langgraph.checkpoint.postgres.aio import AsyncPostgresSaver
from procrastinate import App, PsycopgConnector
from psycopg.rows import dict_row
from psycopg_pool import AsyncConnectionPool

DDL = """
CREATE TABLE runs (tenant_id text NOT NULL, run_id text NOT NULL, status text NOT NULL, checkpoint_id text, state_version integer NOT NULL DEFAULT 0, lease_owner text, fencing_token integer NOT NULL DEFAULT 0, lease_until timestamptz, result_payload jsonb, updated_at timestamptz DEFAULT clock_timestamp(), PRIMARY KEY (tenant_id, run_id));
CREATE TABLE run_checkpoint_refs (tenant_id text NOT NULL, run_id text NOT NULL, state_version integer NOT NULL, checkpoint_id text NOT NULL, thread_id text NOT NULL, created_at timestamptz DEFAULT clock_timestamp(), PRIMARY KEY (tenant_id, run_id, state_version));
CREATE TABLE approvals (tenant_id text NOT NULL, approval_id text NOT NULL, run_id text NOT NULL, decision text, status text NOT NULL, PRIMARY KEY (tenant_id, approval_id));
CREATE TABLE run_signals (tenant_id text NOT NULL, run_id text NOT NULL, signal_key text NOT NULL, payload jsonb, created_at timestamptz DEFAULT clock_timestamp(), PRIMARY KEY (tenant_id, run_id, signal_key));
CREATE TABLE run_events (tenant_id text NOT NULL, run_id text NOT NULL, event_id bigserial, event_type text NOT NULL, payload jsonb, created_at timestamptz DEFAULT clock_timestamp(), PRIMARY KEY (tenant_id, run_id, event_id));
"""


def procrastinate_url(database_url: str, schema: str) -> str:
    queue_url = database_url + ("&" if "?" in database_url else "?")
    return queue_url + "options=" + urllib.parse.quote(f'-c search_path="{schema}"', safe="")


@asynccontextmanager
async def queue_app(database_url: str, schema: str):
    app = App(connector=PsycopgConnector(conninfo=procrastinate_url(database_url, schema)))
    async with app.open_async():
        yield app


def schema_name() -> str:
    return f"ingest_test_spike_{uuid.uuid4().hex[:12]}"


def require_spike_database_url() -> str:
    value = os.environ.get("DATABASE_URL", "").strip()
    if not value:
        pytest.skip("未设置 DATABASE_URL，跳过 Spike 集成测试")
    try:
        conn = psycopg.connect(value)
        conn.close()
    except Exception as exc:  # noqa: BLE001
        pytest.skip(f"无法连接 PostgreSQL：{exc}")
    return value


@asynccontextmanager
async def spike_schema(database_url: str) -> AsyncIterator[tuple[str, AsyncConnectionPool]]:
    schema = schema_name()
    admin = await psycopg.AsyncConnection.connect(database_url)
    await admin.execute(f'CREATE SCHEMA "{schema}"')
    await admin.commit()
    await admin.close()
    pool = AsyncConnectionPool(
        conninfo=database_url,
        kwargs={"options": f'-c search_path="{schema}"', "row_factory": dict_row},
        open=False,
    )
    await pool.open()
    try:
        setup_conn = await psycopg.AsyncConnection.connect(
            database_url, options=f'-c search_path="{schema}"'
        )
        await setup_conn.set_autocommit(True)
        await AsyncPostgresSaver(setup_conn).setup()
        await setup_conn.close()
        async with queue_app(database_url, schema) as app:
            await app.schema_manager.apply_schema_async()
        async with pool.connection() as conn:
            await conn.execute(DDL)
            await conn.commit()
        yield schema, pool
    finally:
        await pool.close()
        admin = await psycopg.AsyncConnection.connect(database_url)
        await admin.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await admin.commit()
        await admin.close()
