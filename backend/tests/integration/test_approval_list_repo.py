"""Approval list snapshot consistency and page-then-join query plan."""

from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta

import psycopg
import pytest
from psycopg.types.json import Jsonb

from nexa.l6_adapters.db.alembic_runner import upgrade_db
from nexa.l6_adapters.repositories.run_repo import PostgresRunRepository

pytestmark = pytest.mark.integration

TENANT = "default"
PRINCIPAL = "alice"


def _seed_principal(url: str) -> None:
    with psycopg.connect(url, autocommit=True) as conn:
        conn.execute(
            """INSERT INTO control.principals(
                   tenant_id, principal_id, username, username_key, password_hash
               ) VALUES (%s, %s, %s, %s, 'x')
               ON CONFLICT DO NOTHING""",
            (TENANT, PRINCIPAL, PRINCIPAL, PRINCIPAL),
        )


def _insert_approval(
    conn: psycopg.Connection,
    *,
    run_id: str,
    approval_id: str,
    events: int = 1,
    status: str = "pending",
) -> None:
    conn.execute(
        """INSERT INTO runtime.runs(tenant_id, run_id, principal_id, status, last_seq)
           VALUES (%s, %s, %s, 'waiting_approval', %s)""",
        (TENANT, run_id, PRINCIPAL, events),
    )
    conn.execute(
        """INSERT INTO runtime.approvals(
               tenant_id, approval_id, run_id, principal_id, tool_name, tool_version,
               target_resource, canonical_args_hash, operation_id, status, expires_at
           ) VALUES (%s, %s, %s, %s, 'biz_create_ticket', '1', 'ticket:ops', 'hash',
                     %s, %s, %s)""",
        (
            TENANT,
            approval_id,
            run_id,
            PRINCIPAL,
            f"op-{approval_id}",
            status,
            datetime.now(UTC) + timedelta(hours=1),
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


@pytest.fixture
def approval_db(temp_database_url: str) -> str:
    upgrade_db(temp_database_url)
    _seed_principal(temp_database_url)
    return temp_database_url


async def test_list_approvals_count_and_page_share_repeatable_read_snapshot(
    approval_db: str,
) -> None:
    with psycopg.connect(approval_db, autocommit=True) as conn:
        _insert_approval(conn, run_id="run-snap", approval_id="appr-snap")
    repo = PostgresRunRepository(approval_db)
    started = asyncio.Event()
    release = asyncio.Event()
    original_conn = repo._conn

    @asynccontextmanager
    async def hooked():
        async with original_conn() as conn:
            original_execute = conn.execute

            async def execute(query, params=None, **kwargs):
                result = await original_execute(query, params, **kwargs)
                sql = query if isinstance(query, str) else ""
                if "count(*) AS total" in sql:
                    started.set()
                    await release.wait()
                return result

            conn.execute = execute  # type: ignore[method-assign]
            yield conn

    repo._conn = hooked  # type: ignore[method-assign]
    task = asyncio.create_task(repo.list_approvals(TENANT, status="pending", limit=50, offset=0))
    await started.wait()
    with psycopg.connect(approval_db, autocommit=True) as conn:
        conn.execute(
            "UPDATE runtime.approvals SET status='approved' WHERE tenant_id=%s AND approval_id=%s",
            (TENANT, "appr-snap"),
        )
    release.set()
    items, total = await task
    assert total == 1
    assert len(items) == 1
    assert items[0].approval.approval_id == "appr-snap"
    assert items[0].approval.status == "pending"

    later_items, later_total = await PostgresRunRepository(approval_db).list_approvals(
        TENANT, status="pending", limit=50, offset=1
    )
    assert later_total == 0
    assert later_items == ()

    remaining, remaining_total = await PostgresRunRepository(approval_db).list_approvals(
        TENANT, status="approved", limit=50, offset=5
    )
    assert remaining_total == 1
    assert remaining == ()


async def test_list_approvals_pages_before_event_backfill(approval_db: str) -> None:
    matching = 80
    page_size = 10
    with psycopg.connect(approval_db, autocommit=True) as conn:
        for index in range(matching):
            _insert_approval(
                conn,
                run_id=f"run-{index:03d}",
                approval_id=f"appr-{index:03d}",
                events=8,
            )
    repo = PostgresRunRepository(approval_db)
    items, total = await repo.list_approvals(TENANT, limit=page_size, offset=0)
    assert total == matching
    assert len(items) == page_size
    assert items[0].interrupt_id
    where, params = repo._approval_filters(TENANT, run_id=None, principal_id=None, status=None)
    with psycopg.connect(approval_db) as conn:
        plan = conn.execute(
            "EXPLAIN (ANALYZE, FORMAT JSON) " + repo._approval_page_sql(where),
            [*params, page_size, 0],
        ).fetchone()[0]

    def walk(node: dict) -> list[dict]:
        found = [node]
        for child in node.get("Plans", ()):
            found.extend(walk(child))
        return found

    nodes = walk(plan[0]["Plan"])
    event_nodes = [
        node
        for node in nodes
        if "run_events" in str(node.get("Relation Name", ""))
        or "run_events" in str(node.get("Alias", ""))
    ]
    assert event_nodes, plan
    assert max(int(node.get("Actual Loops", 0)) for node in event_nodes) <= page_size
    approval_scans = [
        node
        for node in nodes
        if node.get("Relation Name") == "approvals" and node.get("Node Type") != "CTE Scan"
    ]
    assert approval_scans
