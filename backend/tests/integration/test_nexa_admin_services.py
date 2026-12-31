from datetime import UTC, datetime, timedelta

import psycopg
import pytest

from nexa.contracts.errors import ActiveReferencesError, AuthorizationError, VersionConflict
from nexa.contracts.run import TERMINAL_RUN_STATUSES
from nexa.contracts.security import SecurityContext
from nexa.l2_application.admin import KBService, ReleaseService
from nexa.l6_adapters.repositories.control_repo import PostgresControlRepository
from nexa.l6_adapters.repositories.run_repo import PostgresRunRepository
from nexa.x1_governance.policy.engine import PolicyEngine

pytestmark = pytest.mark.integration

TENANT = "default"


def _ctx(principal_id: str, roles: tuple[str, ...]) -> SecurityContext:
    now = datetime.now(UTC)
    return SecurityContext(
        TENANT,
        principal_id,
        principal_id,
        frozenset(roles),
        frozenset(),
        frozenset({"company-policy", "other-kb"}),
        "req-admin",
        now,
        now + timedelta(hours=1),
    )


def _insert_principal(
    conn: psycopg.Connection, principal_id: str, role: str, status: str = "active"
) -> None:
    conn.execute(
        """
        INSERT INTO control.principals (
            tenant_id, principal_id, username, username_key, password_hash, roles, status
        ) VALUES (%s, %s, %s, %s, 'unused', %s, %s)
        """,
        (TENANT, principal_id, principal_id, principal_id, [role], status),
    )


def _insert_run(
    conn: psycopg.Connection,
    *,
    run_id: str,
    principal_id: str,
    scene_id: str,
    scene_version: str,
    index_key: str | None = None,
    index_version: str | None = None,
    status: str = "queued",
    extra_index_key: str | None = None,
) -> None:
    snapshot_id = f"snap-{run_id}"
    conn.execute(
        """
        INSERT INTO runtime.runs(tenant_id, run_id, principal_id, status, snapshot_id)
        VALUES (%s, %s, %s, %s, %s)
        """,
        (TENANT, run_id, principal_id, status, snapshot_id),
    )
    conn.execute(
        """
        INSERT INTO runtime.run_snapshots(
            tenant_id, snapshot_id, run_id, manifest_jsonb, manifest_digest
        )
        VALUES (%s, %s, %s, '{}'::jsonb, 'digest')
        """,
        (TENANT, snapshot_id, run_id),
    )
    conn.execute(
        """
        INSERT INTO runtime.snapshot_refs(
            tenant_id, snapshot_id, ref_kind, ref_key, ref_version
        )
        VALUES (%s, %s, 'scene', %s, %s)
        """,
        (TENANT, snapshot_id, scene_id, scene_version),
    )
    if index_key and index_version:
        conn.execute(
            """
            INSERT INTO runtime.snapshot_refs(
                tenant_id, snapshot_id, ref_kind, ref_key, ref_version
            )
            VALUES (%s, %s, 'index', %s, %s)
            """,
            (TENANT, snapshot_id, index_key, index_version),
        )
    if extra_index_key and index_version:
        conn.execute(
            """
            INSERT INTO runtime.snapshot_refs(
                tenant_id, snapshot_id, ref_kind, ref_key, ref_version
            )
            VALUES (%s, %s, 'index', %s, %s)
            """,
            (TENANT, snapshot_id, extra_index_key, index_version),
        )


def _services(database_url: str, *, default_kb_id: str = "company-policy"):
    store = PostgresControlRepository(database_url)
    runs = PostgresRunRepository(database_url)
    policy = PolicyEngine(store)
    return (
        ReleaseService(store, runs, policy, store),
        KBService(store, runs, policy, store, default_kb_id=default_kb_id),
        store,
        runs,
    )


async def test_release_auth_audit_and_retire_gates(migrated_temp_db: str) -> None:
    with psycopg.connect(migrated_temp_db, autocommit=True) as conn:
        _insert_principal(conn, "admin", "admin")
        _insert_principal(conn, "employee", "employee")
        _insert_principal(conn, "disabled", "admin", status="disabled")
    releases, _, store, runs = _services(migrated_temp_db)
    admin = _ctx("admin", ("admin",))
    employee = _ctx("employee", ("employee",))
    disabled = _ctx("disabled", ("admin",))

    with pytest.raises(AuthorizationError):
        await releases.publish_release(
            employee, scene_id="knowledge_qa", scene_version="1", manifest={"a": 1}
        )
    with pytest.raises(AuthorizationError):
        await releases.retire_release(disabled, scene_id="knowledge_qa", scene_version="1")
    denied = await store._one(
        "SELECT result, action FROM control.audit_logs WHERE result = 'denied' ORDER BY created_at",
        (),
    )
    assert denied is not None

    published = await releases.publish_release(
        admin, scene_id="knowledge_qa", scene_version="1", manifest={"a": 1}
    )
    assert published.status == "active"
    activated = await releases.activate_release(admin, scene_id="knowledge_qa", scene_version="1")
    assert activated.status == "active"

    with psycopg.connect(migrated_temp_db, autocommit=True) as conn:
        _insert_run(
            conn,
            run_id="run-scene",
            principal_id="admin",
            scene_id="knowledge_qa",
            scene_version="1",
            status="waiting_approval",
        )
    assert await runs.count_active_snapshot_refs(TENANT, "scene", "knowledge_qa", "1") == 1
    with pytest.raises(ActiveReferencesError):
        await releases.retire_release(admin, scene_id="knowledge_qa", scene_version="1")
    retiring = await releases.retire_release(
        admin, scene_id="knowledge_qa", scene_version="1", force=True
    )
    assert retiring.status == "retiring"

    with psycopg.connect(migrated_temp_db, autocommit=True) as conn:
        for status in TERMINAL_RUN_STATUSES:
            conn.execute(
                "UPDATE runtime.runs SET status = %s WHERE tenant_id = %s AND run_id = %s",
                (status.value, TENANT, "run-scene"),
            )
            assert await runs.count_active_snapshot_refs(TENANT, "scene", "knowledge_qa", "1") == 0
            conn.execute(
                "UPDATE runtime.runs SET status = 'running' WHERE tenant_id = %s AND run_id = %s",
                (TENANT, "run-scene"),
            )
        conn.execute(
            "UPDATE runtime.runs SET status = 'succeeded' WHERE tenant_id = %s AND run_id = %s",
            (TENANT, "run-scene"),
        )
    retired = await releases.retire_release(admin, scene_id="knowledge_qa", scene_version="1")
    assert retired.status == "retired"
    ok = await store._one(
        """
        SELECT result FROM control.audit_logs
        WHERE action = 'release:retire' AND result = 'ok'
        ORDER BY created_at DESC
        """,
        (),
    )
    assert ok is not None


async def test_kb_auth_switch_and_default_alias_retire(migrated_temp_db: str) -> None:
    with psycopg.connect(migrated_temp_db, autocommit=True) as conn:
        _insert_principal(conn, "admin", "admin")
        _insert_principal(conn, "employee", "employee")
    _, kbs, store, runs = _services(migrated_temp_db)
    admin = _ctx("admin", ("admin",))
    employee = _ctx("employee", ("employee",))

    with pytest.raises(AuthorizationError):
        await kbs.register_kb(employee, kb_id="company-policy", name="Policy")

    await kbs.register_kb(admin, kb_id="company-policy", name="Policy")
    await kbs.register_index_version(
        admin,
        kb_id="company-policy",
        index_version="v1",
        embedding_model="bge-m3",
        dim=1024,
        status="active",
    )
    await kbs.switch_active_index(admin, kb_id="company-policy", index_version="v1")
    await kbs.register_index_version(
        admin,
        kb_id="company-policy",
        index_version="v2",
        embedding_model="bge-m3",
        dim=1024,
    )
    with pytest.raises(VersionConflict):
        await kbs.switch_active_index(admin, kb_id="company-policy", index_version="v2")
    await kbs.activate_index_version(admin, kb_id="company-policy", index_version="v2")
    switched = await kbs.switch_active_index(admin, kb_id="company-policy", index_version="v2")
    assert switched.active_index_version == "v2"
    old = await store.get_kb_index_version(TENANT, "company-policy", "v1")
    assert old is not None and old.status == "active"
    with pytest.raises(VersionConflict):
        await kbs.retire_index_version(admin, kb_id="company-policy", index_version="v2")

    with psycopg.connect(migrated_temp_db, autocommit=True) as conn:
        _insert_run(
            conn,
            run_id="run-default",
            principal_id="admin",
            scene_id="knowledge_qa",
            scene_version="1",
            index_key="default",
            index_version="v1",
            extra_index_key="company-policy",
            status="running",
        )
    assert (
        await runs.count_active_snapshot_refs(
            TENANT, "index", "company-policy", "v1", alias_ref_keys=("default",)
        )
        == 1
    )
    with pytest.raises(ActiveReferencesError):
        await kbs.retire_index_version(admin, kb_id="company-policy", index_version="v1")
    retiring = await kbs.retire_index_version(
        admin, kb_id="company-policy", index_version="v1", force=True
    )
    assert retiring.status == "retiring"
    with psycopg.connect(migrated_temp_db, autocommit=True) as conn:
        conn.execute(
            "UPDATE runtime.runs SET status = 'cancelled' WHERE tenant_id = %s AND run_id = %s",
            (TENANT, "run-default"),
        )
    retired = await kbs.retire_index_version(admin, kb_id="company-policy", index_version="v1")
    assert retired.status == "retired"
    audits = await store._one(
        """
        SELECT count(*) AS total FROM control.audit_logs
        WHERE tenant_id = %s AND action LIKE 'kb:%%'
        """,
        (TENANT,),
    )
    assert audits is not None and audits["total"] >= 1
