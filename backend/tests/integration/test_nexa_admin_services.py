from __future__ import annotations

import asyncio
from datetime import UTC, datetime, timedelta
from uuid import uuid4

import psycopg
import pytest
from psycopg import sql
from sqlalchemy.engine import make_url

from nexa.contracts.control import KBRecord
from nexa.contracts.errors import (
    ActiveReferencesError,
    AuthorizationError,
    ControlStoreUnavailableError,
    VersionConflict,
)
from nexa.contracts.run import TERMINAL_RUN_STATUSES
from nexa.contracts.security import SecurityContext
from nexa.l2_application.admin import KBService, ReleaseService
from nexa.l6_adapters.db.transition_transaction import transition_transaction
from nexa.l6_adapters.repositories.control_repo import PostgresControlRepository
from nexa.l6_adapters.repositories.run_repo import PostgresRunRepository
from nexa.x1_governance.policy.engine import PolicyEngine

pytestmark = pytest.mark.integration

TENANT = "default"
OTHER_TENANT = "other"


def _ctx(
    principal_id: str,
    roles: tuple[str, ...],
    *,
    tenant_id: str = TENANT,
    request_id: str = "req-admin",
    actor_id: str | None = None,
) -> SecurityContext:
    now = datetime.now(UTC)
    return SecurityContext(
        tenant_id,
        principal_id,
        actor_id or f"actor-{principal_id}",
        frozenset(roles),
        frozenset(),
        frozenset({"company-policy", "other-kb"}),
        request_id,
        now,
        now + timedelta(hours=1),
    )


def _insert_tenant(conn: psycopg.Connection, tenant_id: str) -> None:
    conn.execute(
        """
        INSERT INTO control.tenants (tenant_id, name)
        VALUES (%s, %s)
        ON CONFLICT (tenant_id) DO NOTHING
        """,
        (tenant_id, tenant_id),
    )
    conn.execute(
        """
        INSERT INTO control.policies (tenant_id, policy_version, rules_jsonb, active)
        SELECT %s, policy_version, rules_jsonb, TRUE
        FROM control.policies
        WHERE tenant_id = 'default' AND active
        ON CONFLICT DO NOTHING
        """,
        (tenant_id,),
    )


def _insert_principal(
    conn: psycopg.Connection,
    principal_id: str,
    role: str,
    status: str = "active",
    *,
    tenant_id: str = TENANT,
) -> None:
    conn.execute(
        """
        INSERT INTO control.principals (
            tenant_id, principal_id, username, username_key, password_hash, roles, status
        ) VALUES (%s, %s, %s, %s, 'unused', %s, %s)
        """,
        (tenant_id, principal_id, principal_id, principal_id, [role], status),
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
    tenant_id: str = TENANT,
) -> None:
    snapshot_id = f"snap-{run_id}"
    conn.execute(
        """
        INSERT INTO runtime.runs(tenant_id, run_id, principal_id, status, snapshot_id)
        VALUES (%s, %s, %s, %s, %s)
        """,
        (tenant_id, run_id, principal_id, status, snapshot_id),
    )
    conn.execute(
        """
        INSERT INTO runtime.run_snapshots(
            tenant_id, snapshot_id, run_id, manifest_jsonb, manifest_digest
        )
        VALUES (%s, %s, %s, '{}'::jsonb, 'digest')
        """,
        (tenant_id, snapshot_id, run_id),
    )
    conn.execute(
        """
        INSERT INTO runtime.snapshot_refs(
            tenant_id, snapshot_id, ref_kind, ref_key, ref_version
        )
        VALUES (%s, %s, 'scene', %s, %s)
        """,
        (tenant_id, snapshot_id, scene_id, scene_version),
    )
    if index_key and index_version:
        conn.execute(
            """
            INSERT INTO runtime.snapshot_refs(
                tenant_id, snapshot_id, ref_kind, ref_key, ref_version
            )
            VALUES (%s, %s, 'index', %s, %s)
            """,
            (tenant_id, snapshot_id, index_key, index_version),
        )
    if extra_index_key and index_version:
        conn.execute(
            """
            INSERT INTO runtime.snapshot_refs(
                tenant_id, snapshot_id, ref_kind, ref_key, ref_version
            )
            VALUES (%s, %s, 'index', %s, %s)
            """,
            (tenant_id, snapshot_id, extra_index_key, index_version),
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


def _audit_rows(conn: psycopg.Connection, *, tenant_id: str = TENANT) -> list[dict]:
    rows = conn.execute(
        """
        SELECT audit_id, tenant_id, principal_id, actor_id, action, target, result,
               request_id, payload_jsonb
        FROM control.audit_logs
        WHERE tenant_id = %s
        ORDER BY created_at, audit_id
        """,
        (tenant_id,),
    ).fetchall()
    keys = (
        "audit_id",
        "tenant_id",
        "principal_id",
        "actor_id",
        "action",
        "target",
        "result",
        "request_id",
        "payload_jsonb",
    )
    return [dict(zip(keys, row, strict=True)) for row in rows]


async def _wait_for_lock_waiters(
    database_url: str,
    *,
    minimum: int = 1,
    query_contains: str | None = None,
    timeout: float = 5.0,
) -> None:
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout
    pattern = f"%{query_contains}%" if query_contains else None
    while True:
        with psycopg.connect(database_url, autocommit=True) as conn:
            waiting = conn.execute(
                """
                SELECT count(*)
                FROM pg_stat_activity
                WHERE datname = current_database()
                  AND pid <> pg_backend_pid()
                  AND wait_event_type = 'Lock'
                  AND (%s::text IS NULL OR query ILIKE %s)
                """,
                (pattern, pattern),
            ).fetchone()
        if waiting is not None and waiting[0] >= minimum:
            return
        if loop.time() >= deadline:
            detail = f" matching {query_contains!r}" if query_contains else ""
            raise AssertionError(f"timed out waiting for {minimum} lock waiter(s){detail}")
        await asyncio.sleep(0.02)


def _assert_audit(
    row: dict,
    *,
    ctx: SecurityContext,
    action: str,
    target: str,
    result: str,
    payload: dict | None = None,
) -> None:
    assert row["audit_id"]
    assert row["tenant_id"] == ctx.tenant_id
    assert row["principal_id"] == ctx.principal_id
    assert row["actor_id"] == ctx.actor_id
    assert row["action"] == action
    assert row["target"] == target
    assert row["result"] == result
    assert row["request_id"] == ctx.request_id
    if payload is not None:
        for key, value in payload.items():
            assert row["payload_jsonb"][key] == value


async def test_release_auth_audit_and_retire_gates(migrated_temp_db: str) -> None:
    with psycopg.connect(migrated_temp_db, autocommit=True) as conn:
        _insert_principal(conn, "admin", "admin")
        _insert_principal(conn, "employee", "employee")
        _insert_principal(conn, "disabled", "admin", status="disabled")
    releases, _, store, runs = _services(migrated_temp_db)
    admin = _ctx("admin", ("admin",), request_id="req-release")
    employee = _ctx("employee", ("employee",), request_id="req-employee")
    disabled = _ctx("disabled", ("admin",), request_id="req-disabled")

    with pytest.raises(AuthorizationError):
        await releases.publish_release(
            employee, scene_id="knowledge_qa", scene_version="1", manifest={"a": 1}
        )
    with pytest.raises(AuthorizationError):
        await releases.retire_release(disabled, scene_id="knowledge_qa", scene_version="1")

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

    with psycopg.connect(migrated_temp_db, autocommit=True) as conn:
        audits = _audit_rows(conn)
    denied_publish = next(
        row for row in audits if row["action"] == "release:publish" and row["result"] == "denied"
    )
    _assert_audit(
        denied_publish,
        ctx=employee,
        action="release:publish",
        target="scene:knowledge_qa@1",
        result="denied",
        payload={"reason": "authorization_denied"},
    )
    denied_retire = next(
        row
        for row in audits
        if row["action"] == "release:retire"
        and row["result"] == "denied"
        and row["principal_id"] == "disabled"
    )
    _assert_audit(
        denied_retire,
        ctx=disabled,
        action="release:retire",
        target="scene:knowledge_qa@1",
        result="denied",
        payload={"reason": "principal_inactive"},
    )
    ok_publish = next(
        row for row in audits if row["action"] == "release:publish" and row["result"] == "ok"
    )
    _assert_audit(
        ok_publish,
        ctx=admin,
        action="release:publish",
        target="scene:knowledge_qa@1",
        result="ok",
        payload={"status": "active"},
    )
    ok_activate = next(
        row for row in audits if row["action"] == "release:activate" and row["result"] == "ok"
    )
    _assert_audit(
        ok_activate,
        ctx=admin,
        action="release:activate",
        target="scene:knowledge_qa@1",
        result="ok",
        payload={"status": "active"},
    )
    denied_refs = next(
        row
        for row in audits
        if row["action"] == "release:retire"
        and row["result"] == "denied"
        and row["payload_jsonb"].get("reason") == "active_references_exist"
    )
    _assert_audit(
        denied_refs,
        ctx=admin,
        action="release:retire",
        target="scene:knowledge_qa@1",
        result="denied",
        payload={"reason": "active_references_exist", "force": False},
    )
    ok_retires = [
        row for row in audits if row["action"] == "release:retire" and row["result"] == "ok"
    ]
    assert {row["payload_jsonb"]["new_status"] for row in ok_retires} == {"retiring", "retired"}
    for row in ok_retires:
        _assert_audit(
            row, ctx=admin, action="release:retire", target="scene:knowledge_qa@1", result="ok"
        )
    assert store is not None


async def test_kb_auth_switch_and_default_alias_retire(migrated_temp_db: str) -> None:
    with psycopg.connect(migrated_temp_db, autocommit=True) as conn:
        _insert_principal(conn, "admin", "admin")
        _insert_principal(conn, "employee", "employee")
    _, kbs, store, runs = _services(migrated_temp_db)
    admin = _ctx("admin", ("admin",), request_id="req-kb")
    employee = _ctx("employee", ("employee",), request_id="req-kb-denied")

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
            run_id="run-default-only",
            principal_id="admin",
            scene_id="knowledge_qa",
            scene_version="1",
            index_key="default",
            index_version="v1",
            status="running",
        )
    assert (
        await runs.count_active_snapshot_refs(
            TENANT, "index", "company-policy", "v1", alias_ref_keys=("default",)
        )
        == 1
    )
    assert await runs.count_active_snapshot_refs(TENANT, "index", "company-policy", "v1") == 0
    with pytest.raises(ActiveReferencesError):
        await kbs.retire_index_version(admin, kb_id="company-policy", index_version="v1")

    with psycopg.connect(migrated_temp_db, autocommit=True) as conn:
        conn.execute(
            "UPDATE runtime.runs SET status = 'succeeded' WHERE tenant_id = %s AND run_id = %s",
            (TENANT, "run-default-only"),
        )
        _insert_run(
            conn,
            run_id="run-dual-key",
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
            (TENANT, "run-dual-key"),
        )
    retired = await kbs.retire_index_version(admin, kb_id="company-policy", index_version="v1")
    assert retired.status == "retired"

    with psycopg.connect(migrated_temp_db, autocommit=True) as conn:
        audits = _audit_rows(conn)
    denied = next(
        row for row in audits if row["action"] == "kb:register" and row["result"] == "denied"
    )
    _assert_audit(
        denied,
        ctx=employee,
        action="kb:register",
        target="kb:company-policy",
        result="denied",
        payload={"reason": "authorization_denied"},
    )
    for action, target, payload in (
        ("kb:register", "kb:company-policy", {"name": "Policy"}),
        ("kb:register_index_version", "kb:company-policy@v1", {"status": "active", "dim": 1024}),
        ("kb:switch_active_index", "kb:company-policy", {"active_index_version": "v1"}),
        ("kb:activate_index_version", "kb:company-policy@v2", {"status": "active"}),
        ("kb:switch_active_index", "kb:company-policy", {"active_index_version": "v2"}),
    ):
        row = next(
            item
            for item in audits
            if item["action"] == action
            and item["result"] == "ok"
            and item["target"] == target
            and all(item["payload_jsonb"].get(key) == value for key, value in payload.items())
        )
        _assert_audit(row, ctx=admin, action=action, target=target, result="ok", payload=payload)
    pointer_denied = next(
        row
        for row in audits
        if row["action"] == "kb:retire_index_version"
        and row["payload_jsonb"].get("reason") == "active_index_pointer"
    )
    _assert_audit(
        pointer_denied,
        ctx=admin,
        action="kb:retire_index_version",
        target="kb:company-policy@v2",
        result="denied",
    )
    refs_denied = [
        row
        for row in audits
        if row["action"] == "kb:retire_index_version"
        and row["payload_jsonb"].get("reason") == "active_references_exist"
    ]
    assert len(refs_denied) == 2
    for row in refs_denied:
        _assert_audit(
            row,
            ctx=admin,
            action="kb:retire_index_version",
            target="kb:company-policy@v1",
            result="denied",
            payload={"force": False, "active_refs": 1},
        )
    retire_ok = [
        row
        for row in audits
        if row["action"] == "kb:retire_index_version" and row["result"] == "ok"
    ]
    assert {row["payload_jsonb"]["new_status"] for row in retire_ok} == {"retiring", "retired"}
    for row, payload in (
        (
            next(item for item in retire_ok if item["payload_jsonb"]["new_status"] == "retiring"),
            {"new_status": "retiring", "active_refs": 1, "force": True},
        ),
        (
            next(item for item in retire_ok if item["payload_jsonb"]["new_status"] == "retired"),
            {"new_status": "retired", "active_refs": 0, "force": False},
        ),
    ):
        _assert_audit(
            row,
            ctx=admin,
            action="kb:retire_index_version",
            target="kb:company-policy@v1",
            result="ok",
            payload=payload,
        )


async def test_ok_audit_failure_rolls_back_publish(migrated_temp_db: str) -> None:
    role = f"nexa_admin_role_{uuid4().hex}"
    role_ident = sql.Identifier(role)
    with psycopg.connect(migrated_temp_db, autocommit=True) as conn:
        _insert_principal(conn, "admin", "admin")
        conn.execute(sql.SQL("CREATE ROLE {} LOGIN NOSUPERUSER").format(role_ident))
        conn.execute(
            sql.SQL("GRANT CONNECT ON DATABASE {} TO {}").format(
                sql.Identifier(conn.info.dbname), role_ident
            )
        )
        conn.execute(sql.SQL("GRANT USAGE ON SCHEMA control, runtime TO {}").format(role_ident))
        conn.execute(
            sql.SQL("GRANT SELECT ON ALL TABLES IN SCHEMA control TO {}").format(role_ident)
        )
        conn.execute(sql.SQL("GRANT UPDATE ON control.principals TO {}").format(role_ident))
        conn.execute(
            sql.SQL("GRANT UPDATE (updated_at) ON control.policies TO {}").format(role_ident)
        )
        conn.execute(
            sql.SQL(
                "GRANT INSERT, UPDATE ON control.scene_releases, control.kbs, "
                "control.kb_index_versions TO {}"
            ).format(role_ident)
        )
        conn.execute(sql.SQL("GRANT SELECT, INSERT ON control.audit_logs TO {}").format(role_ident))
        conn.execute(sql.SQL("REVOKE INSERT ON control.audit_logs FROM {}").format(role_ident))
    app_url = make_url(migrated_temp_db).set(username=role).render_as_string(hide_password=False)
    releases, _, _, _ = _services(app_url)
    admin = _ctx("admin", ("admin",))
    with pytest.raises(ControlStoreUnavailableError) as caught:
        await releases.publish_release(
            admin, scene_id="knowledge_qa", scene_version="atomic", manifest={"a": 1}
        )
    cause = caught.value.__cause__
    assert cause is not None
    assert isinstance(cause, psycopg.errors.InsufficientPrivilege)
    message = str(cause).lower()
    assert "audit_logs" in message
    assert "principals" not in message
    assert "policies" not in message
    table_name = getattr(getattr(cause, "diag", None), "table_name", None)
    if table_name:
        assert table_name == "audit_logs"
    with psycopg.connect(migrated_temp_db, autocommit=True) as conn:
        release = conn.execute(
            """
            SELECT status FROM control.scene_releases
            WHERE tenant_id = %s AND scene_id = %s AND scene_version = %s
            """,
            (TENANT, "knowledge_qa", "atomic"),
        ).fetchone()
        audits = conn.execute(
            "SELECT count(*) FROM control.audit_logs WHERE tenant_id = %s",
            (TENANT,),
        ).fetchone()
        conn.execute(sql.SQL("DROP OWNED BY {}").format(role_ident))
        conn.execute(sql.SQL("DROP ROLE {}").format(role_ident))
    assert release is None
    assert audits == (0,)


async def test_principal_revoke_committed_before_activate_write(migrated_temp_db: str) -> None:
    with psycopg.connect(migrated_temp_db, autocommit=True) as conn:
        _insert_principal(conn, "admin", "admin")
    releases, _, _, _ = _services(migrated_temp_db)
    admin = _ctx("admin", ("admin",))
    draft = await releases.publish_release(
        admin, scene_id="knowledge_qa", scene_version="lock", manifest={"a": 1}, status="draft"
    )
    assert draft.status == "draft"

    locker = psycopg.connect(migrated_temp_db)
    try:
        locker.execute(
            """
            SELECT status FROM control.principals
            WHERE tenant_id = %s AND principal_id = %s
            FOR UPDATE
            """,
            (TENANT, "admin"),
        )
        task = asyncio.create_task(
            releases.activate_release(admin, scene_id="knowledge_qa", scene_version="lock")
        )
        await _wait_for_lock_waiters(migrated_temp_db, query_contains="control.principals")
        locker.execute(
            """
            UPDATE control.principals SET status = 'disabled'
            WHERE tenant_id = %s AND principal_id = %s
            """,
            (TENANT, "admin"),
        )
        locker.commit()
    finally:
        locker.close()
    with pytest.raises(AuthorizationError):
        await task
    current = await PostgresControlRepository(migrated_temp_db).get_scene_release(
        TENANT, "knowledge_qa", "lock"
    )
    assert current is not None and current.status == "draft"
    with pytest.raises(AuthorizationError):
        await releases.activate_release(admin, scene_id="knowledge_qa", scene_version="lock")
    with psycopg.connect(migrated_temp_db, autocommit=True) as conn:
        denied = [
            row
            for row in _audit_rows(conn)
            if row["action"] == "release:activate" and row["result"] == "denied"
        ]
    assert denied
    _assert_audit(
        denied[0],
        ctx=admin,
        action="release:activate",
        target="scene:knowledge_qa@lock",
        result="denied",
        payload={"reason": "principal_inactive"},
    )


async def test_kb_register_and_index_status_constraints(migrated_temp_db: str) -> None:
    with psycopg.connect(migrated_temp_db, autocommit=True) as conn:
        _insert_principal(conn, "admin", "admin")
    _, kbs, store, _ = _services(migrated_temp_db)
    admin = _ctx("admin", ("admin",))
    await kbs.register_kb(admin, kb_id="company-policy", name="Policy")
    await kbs.register_index_version(
        admin, kb_id="company-policy", index_version="v-build", embedding_model="bge-m3", dim=1024
    )
    with pytest.raises(VersionConflict):
        await kbs.register_kb(
            admin, kb_id="company-policy", name="Policy", active_index_version="v-build"
        )
    await kbs.register_index_version(
        admin,
        kb_id="company-policy",
        index_version="v4",
        embedding_model="bge-m3",
        dim=1024,
        status="active",
    )
    await kbs.switch_active_index(admin, kb_id="company-policy", index_version="v4")
    with pytest.raises(VersionConflict):
        await kbs.register_index_version(
            admin,
            kb_id="company-policy",
            index_version="v4",
            embedding_model="other",
            dim=8,
            status="building",
        )
    current = await store.get_kb_index_version(TENANT, "company-policy", "v4")
    assert current is not None
    assert (current.status, current.embedding_model, current.dim) == ("active", "bge-m3", 1024)
    await kbs.register_index_version(
        admin,
        kb_id="company-policy",
        index_version="v5",
        embedding_model="bge-m3",
        dim=1024,
        status="active",
    )
    await kbs.switch_active_index(admin, kb_id="company-policy", index_version="v5")
    with psycopg.connect(migrated_temp_db, autocommit=True) as conn:
        _insert_run(
            conn,
            run_id="run-v4",
            principal_id="admin",
            scene_id="knowledge_qa",
            scene_version="1",
            index_key="company-policy",
            index_version="v4",
            status="running",
        )
    retiring = await kbs.retire_index_version(
        admin, kb_id="company-policy", index_version="v4", force=True
    )
    assert retiring.status == "retiring"
    with pytest.raises(VersionConflict):
        await kbs.register_index_version(
            admin,
            kb_id="company-policy",
            index_version="v4",
            embedding_model="bge-m3",
            dim=1024,
            status="active",
        )
    retired = await store.get_kb_index_version(TENANT, "company-policy", "v4")
    assert retired is not None and retired.status == "retiring"
    with pytest.raises(VersionConflict):
        await kbs.register_kb(
            admin, kb_id="company-policy", name="Policy", active_index_version="v-build"
        )


async def test_switch_and_retire_serialize_on_kb_pointer(migrated_temp_db: str) -> None:
    with psycopg.connect(migrated_temp_db, autocommit=True) as conn:
        _insert_principal(conn, "admin", "admin")
    _, kbs, store, _ = _services(migrated_temp_db)
    admin = _ctx("admin", ("admin",))
    await kbs.register_kb(admin, kb_id="company-policy", name="Policy")
    await kbs.register_index_version(
        admin,
        kb_id="company-policy",
        index_version="v3",
        embedding_model="bge-m3",
        dim=1024,
        status="active",
    )
    await kbs.switch_active_index(admin, kb_id="company-policy", index_version="v3")
    await kbs.register_index_version(
        admin,
        kb_id="company-policy",
        index_version="v4",
        embedding_model="bge-m3",
        dim=1024,
        status="active",
    )

    switch_result: list[object] = []
    retire_result: list[object] = []

    async def do_switch() -> None:
        try:
            switch_result.append(
                await kbs.switch_active_index(admin, kb_id="company-policy", index_version="v4")
            )
        except Exception as exc:  # noqa: BLE001
            switch_result.append(exc)

    async def do_retire() -> None:
        try:
            retire_result.append(
                await kbs.retire_index_version(admin, kb_id="company-policy", index_version="v4")
            )
        except Exception as exc:  # noqa: BLE001
            retire_result.append(exc)

    await asyncio.gather(do_switch(), do_retire())
    kb = await store.get_kb(TENANT, "company-policy")
    version = await store.get_kb_index_version(TENANT, "company-policy", "v4")
    assert kb is not None and version is not None
    assert not (kb.active_index_version == "v4" and version.status == "retired")
    if version.status == "retired":
        assert kb.active_index_version != "v4"
        assert isinstance(switch_result[0], VersionConflict)
    if kb.active_index_version == "v4":
        assert version.status == "active"
        assert isinstance(retire_result[0], VersionConflict)


async def test_concurrent_publish_and_activate_retire_races(migrated_temp_db: str) -> None:
    with psycopg.connect(migrated_temp_db, autocommit=True) as conn:
        _insert_principal(conn, "admin", "admin")
    releases, _, store, _ = _services(migrated_temp_db)
    winner = _ctx("admin", ("admin",), request_id="req-publish-a", actor_id="actor-publish-a")
    loser = _ctx("admin", ("admin",), request_id="req-publish-b", actor_id="actor-publish-b")

    first: list[object] = []
    second: list[object] = []

    async def publish(ctx: SecurityContext, manifest: dict, bucket: list[object]) -> None:
        try:
            bucket.append(
                await releases.publish_release(
                    ctx, scene_id="knowledge_qa", scene_version="race", manifest=manifest
                )
            )
        except Exception as exc:  # noqa: BLE001
            bucket.append(exc)

    locker = psycopg.connect(migrated_temp_db)
    try:
        locker.execute(
            "SELECT pg_advisory_xact_lock(hashtextextended(%s, 0))",
            (f"nexa:release:{TENANT}:knowledge_qa:race",),
        )
        task_a = asyncio.create_task(publish(winner, {"side": "A"}, first))
        task_b = asyncio.create_task(publish(loser, {"side": "B"}, second))
        await _wait_for_lock_waiters(
            migrated_temp_db, minimum=2, query_contains="pg_advisory_xact_lock"
        )
        locker.commit()
    finally:
        locker.close()
    await asyncio.gather(task_a, task_b)
    successes = [item for item in (*first, *second) if not isinstance(item, Exception)]
    failures = [item for item in (*first, *second) if isinstance(item, Exception)]
    stored = await store.get_scene_release(TENANT, "knowledge_qa", "race")
    assert stored is not None and stored.status == "active"
    assert stored.manifest["side"] in {"A", "B"}
    assert stored.updated_at >= stored.created_at
    assert len(successes) == 1
    assert len(failures) == 1
    assert isinstance(failures[0], VersionConflict)
    winner_ctx = winner if stored.manifest["side"] == "A" else loser
    loser_ctx = loser if winner_ctx is winner else winner
    with psycopg.connect(migrated_temp_db, autocommit=True) as conn:
        audits = [
            row
            for row in _audit_rows(conn)
            if row["action"] == "release:publish" and row["target"] == "scene:knowledge_qa@race"
        ]
    ok_rows = [row for row in audits if row["result"] == "ok"]
    denied_rows = [row for row in audits if row["result"] == "denied"]
    assert len(ok_rows) == 1 and len(denied_rows) == 1
    _assert_audit(
        ok_rows[0],
        ctx=winner_ctx,
        action="release:publish",
        target="scene:knowledge_qa@race",
        result="ok",
        payload={"status": "active"},
    )
    _assert_audit(
        denied_rows[0],
        ctx=loser_ctx,
        action="release:publish",
        target="scene:knowledge_qa@race",
        result="denied",
        payload={"reason": "manifest_immutable"},
    )

    same_a = _ctx("admin", ("admin",), request_id="req-same-a", actor_id="actor-same-a")
    same_b = _ctx("admin", ("admin",), request_id="req-same-b", actor_id="actor-same-b")
    same_first: list[object] = []
    same_second: list[object] = []
    locker = psycopg.connect(migrated_temp_db)
    try:
        locker.execute(
            "SELECT pg_advisory_xact_lock(hashtextextended(%s, 0))",
            (f"nexa:release:{TENANT}:knowledge_qa:same",),
        )

        async def publish_same(ctx: SecurityContext, bucket: list[object]) -> None:
            try:
                bucket.append(
                    await releases.publish_release(
                        ctx,
                        scene_id="knowledge_qa",
                        scene_version="same",
                        manifest={"side": "same"},
                    )
                )
            except Exception as exc:  # noqa: BLE001
                bucket.append(exc)

        task_a = asyncio.create_task(publish_same(same_a, same_first))
        task_b = asyncio.create_task(publish_same(same_b, same_second))
        await _wait_for_lock_waiters(
            migrated_temp_db, minimum=2, query_contains="pg_advisory_xact_lock"
        )
        locker.commit()
    finally:
        locker.close()
    await asyncio.gather(task_a, task_b)
    assert not isinstance(same_first[0], Exception)
    assert not isinstance(same_second[0], Exception)
    stored_same = await store.get_scene_release(TENANT, "knowledge_qa", "same")
    assert stored_same is not None
    assert stored_same.updated_at >= stored_same.created_at
    with psycopg.connect(migrated_temp_db, autocommit=True) as conn:
        same_audits = [
            row
            for row in _audit_rows(conn)
            if row["action"] == "release:publish" and row["target"] == "scene:knowledge_qa@same"
        ]
    assert {row["request_id"] for row in same_audits} == {"req-same-a", "req-same-b"}
    assert all(row["result"] == "ok" for row in same_audits)

    await releases.publish_release(
        winner, scene_id="knowledge_qa", scene_version="act", manifest={"a": 1}, status="draft"
    )
    activate_ctx = _ctx("admin", ("admin",), request_id="req-act", actor_id="actor-act")
    retire_ctx = _ctx("admin", ("admin",), request_id="req-ret", actor_id="actor-ret")
    activate_out: list[object] = []
    retire_out: list[object] = []

    async def activate() -> None:
        try:
            activate_out.append(
                await releases.activate_release(
                    activate_ctx, scene_id="knowledge_qa", scene_version="act"
                )
            )
        except Exception as exc:  # noqa: BLE001
            activate_out.append(exc)

    async def retire() -> None:
        try:
            retire_out.append(
                await releases.retire_release(
                    retire_ctx, scene_id="knowledge_qa", scene_version="act"
                )
            )
        except Exception as exc:  # noqa: BLE001
            retire_out.append(exc)

    locker = psycopg.connect(migrated_temp_db)
    try:
        locker.execute(
            """
            SELECT status FROM control.scene_releases
            WHERE tenant_id = %s AND scene_id = %s AND scene_version = %s
            FOR UPDATE
            """,
            (TENANT, "knowledge_qa", "act"),
        )
        activate_task = asyncio.create_task(activate())
        await _wait_for_lock_waiters(migrated_temp_db, query_contains="control.scene_releases")
        retire_task = asyncio.create_task(retire())
        await _wait_for_lock_waiters(migrated_temp_db, minimum=2)
        locker.commit()
    finally:
        locker.close()
    await asyncio.gather(activate_task, retire_task)
    current = await store.get_scene_release(TENANT, "knowledge_qa", "act")
    assert current is not None
    assert current.status in {"active", "retired"}
    if current.status == "retired":
        assert not isinstance(retire_out[0], Exception)
        if not isinstance(activate_out[0], Exception):
            later = await store.get_scene_release(TENANT, "knowledge_qa", "act")
            assert later is not None and later.status == "retired"
    else:
        assert not isinstance(activate_out[0], Exception)
        assert isinstance(retire_out[0], Exception)
    with psycopg.connect(migrated_temp_db, autocommit=True) as conn:
        act_audits = [
            row
            for row in _audit_rows(conn)
            if row["target"] == "scene:knowledge_qa@act"
            and row["action"] in {"release:activate", "release:retire"}
        ]
    assert {row["request_id"] for row in act_audits} <= {"req-publish-a", "req-act", "req-ret"}
    assert any(row["request_id"] == "req-act" for row in act_audits)
    assert any(row["request_id"] == "req-ret" for row in act_audits)


async def test_activate_then_retire_and_retire_then_activate_are_serialized(
    migrated_temp_db: str,
) -> None:
    with psycopg.connect(migrated_temp_db, autocommit=True) as conn:
        _insert_principal(conn, "admin", "admin")
    releases, _, store, _ = _services(migrated_temp_db)
    admin = _ctx("admin", ("admin",), request_id="req-seed")
    activate_ctx = _ctx("admin", ("admin",), request_id="req-activate-first", actor_id="actor-a")
    retire_ctx = _ctx("admin", ("admin",), request_id="req-retire-second", actor_id="actor-r")

    await releases.publish_release(
        admin, scene_id="knowledge_qa", scene_version="ord1", manifest={"a": 1}, status="draft"
    )
    original_get = store.get_scene_release
    paused = asyncio.Event()
    resume = asyncio.Event()

    async def pause_get(tenant_id: str, scene_id: str, scene_version: str):
        record = await original_get(tenant_id, scene_id, scene_version)
        if scene_version == "ord1" and not paused.is_set():
            paused.set()
            await resume.wait()
        return record

    store.get_scene_release = pause_get  # type: ignore[method-assign]
    activate_task = asyncio.create_task(
        releases.activate_release(activate_ctx, scene_id="knowledge_qa", scene_version="ord1")
    )
    await paused.wait()
    retire_task = asyncio.create_task(
        releases.retire_release(retire_ctx, scene_id="knowledge_qa", scene_version="ord1")
    )
    await _wait_for_lock_waiters(migrated_temp_db, query_contains="pg_advisory_xact_lock")
    resume.set()
    activated = await activate_task
    retired = await retire_task
    store.get_scene_release = original_get  # type: ignore[method-assign]
    assert activated.status == "active"
    assert retired.status == "retired"
    current = await store.get_scene_release(TENANT, "knowledge_qa", "ord1")
    assert current is not None and current.status == "retired"

    await releases.publish_release(
        admin, scene_id="knowledge_qa", scene_version="ord2", manifest={"a": 1}, status="draft"
    )
    paused = asyncio.Event()
    resume = asyncio.Event()

    async def pause_get_retire(tenant_id: str, scene_id: str, scene_version: str):
        record = await original_get(tenant_id, scene_id, scene_version)
        if scene_version == "ord2" and not paused.is_set():
            paused.set()
            await resume.wait()
        return record

    store.get_scene_release = pause_get_retire  # type: ignore[method-assign]
    retire_first = asyncio.create_task(
        releases.retire_release(retire_ctx, scene_id="knowledge_qa", scene_version="ord2")
    )
    await paused.wait()
    activate_second = asyncio.create_task(
        releases.activate_release(activate_ctx, scene_id="knowledge_qa", scene_version="ord2")
    )
    await _wait_for_lock_waiters(migrated_temp_db, query_contains="pg_advisory_xact_lock")
    resume.set()
    retired_first = await retire_first
    with pytest.raises(VersionConflict):
        await activate_second
    store.get_scene_release = original_get  # type: ignore[method-assign]
    assert retired_first.status == "retired"
    current = await store.get_scene_release(TENANT, "knowledge_qa", "ord2")
    assert current is not None and current.status == "retired"
    with psycopg.connect(migrated_temp_db, autocommit=True) as conn:
        denied = [
            row
            for row in _audit_rows(conn)
            if row["action"] == "release:activate"
            and row["result"] == "denied"
            and row["target"] == "scene:knowledge_qa@ord2"
        ]
    assert denied
    _assert_audit(
        denied[0],
        ctx=activate_ctx,
        action="release:activate",
        target="scene:knowledge_qa@ord2",
        result="denied",
        payload={"reason": "retired_release"},
    )


async def test_published_manifest_stays_immutable_and_jsonb_roundtrip(
    migrated_temp_db: str,
) -> None:
    with psycopg.connect(migrated_temp_db, autocommit=True) as conn:
        _insert_principal(conn, "admin", "admin")
    releases, _, store, _ = _services(migrated_temp_db)
    admin = _ctx("admin", ("admin",))
    first = await releases.publish_release(
        admin, scene_id="knowledge_qa", scene_version="num", manifest={"n": 1e20}
    )
    assert first.manifest["n"] == 100000000000000000000
    again = await releases.publish_release(
        admin, scene_id="knowledge_qa", scene_version="num", manifest={"n": 1e20}
    )
    assert again.manifest["n"] == 100000000000000000000
    with pytest.raises(VersionConflict):
        await releases.publish_release(
            admin,
            scene_id="knowledge_qa",
            scene_version="num",
            manifest={"n": 1e20},
            status="draft",
        )
    with pytest.raises(VersionConflict):
        await releases.publish_release(
            admin, scene_id="knowledge_qa", scene_version="num", manifest={"n": 2}
        )
    stored = await store.get_scene_release(TENANT, "knowledge_qa", "num")
    assert stored is not None
    assert stored.status == "active"
    assert stored.manifest["n"] == 100000000000000000000

    for version, value, expected in (
        ("sci-pos", 1.2e20, 120000000000000000000),
        ("sci-neg", -1.2e20, -120000000000000000000),
        ("sci-mid", 1.25e17, 125000000000000000),
        ("neg-zero", -0.0, 0.0),
    ):
        published = await releases.publish_release(
            admin, scene_id="knowledge_qa", scene_version=version, manifest={"n": value}
        )
        assert published.manifest["n"] == expected
        republished = await releases.publish_release(
            admin, scene_id="knowledge_qa", scene_version=version, manifest={"n": value}
        )
        assert republished.manifest["n"] == expected
        with pytest.raises(VersionConflict):
            await releases.publish_release(
                admin, scene_id="knowledge_qa", scene_version=version, manifest={"n": 2}
            )


async def test_cross_tenant_isolation_for_same_resource_names(migrated_temp_db: str) -> None:
    with psycopg.connect(migrated_temp_db, autocommit=True) as conn:
        _insert_principal(conn, "admin", "admin")
        _insert_tenant(conn, OTHER_TENANT)
        _insert_principal(conn, "admin", "admin", tenant_id=OTHER_TENANT)
    releases, kbs, store, _ = _services(migrated_temp_db)
    admin = _ctx("admin", ("admin",), request_id="req-default")
    other = _ctx("admin", ("admin",), tenant_id=OTHER_TENANT, request_id="req-other")

    await releases.publish_release(
        admin, scene_id="knowledge_qa", scene_version="1", manifest={"tenant": "default"}
    )
    await releases.publish_release(
        other, scene_id="knowledge_qa", scene_version="1", manifest={"tenant": "other"}
    )
    default_release = await store.get_scene_release(TENANT, "knowledge_qa", "1")
    other_release = await store.get_scene_release(OTHER_TENANT, "knowledge_qa", "1")
    assert default_release is not None and default_release.manifest["tenant"] == "default"
    assert other_release is not None and other_release.manifest["tenant"] == "other"

    await kbs.register_kb(admin, kb_id="company-policy", name="Default KB")
    await kbs.register_kb(other, kb_id="company-policy", name="Other KB")
    default_kb = await store.get_kb(TENANT, "company-policy")
    other_kb = await store.get_kb(OTHER_TENANT, "company-policy")
    assert default_kb is not None and default_kb.name == "Default KB"
    assert other_kb is not None and other_kb.name == "Other KB"

    with psycopg.connect(migrated_temp_db, autocommit=True) as conn:
        default_audits = _audit_rows(conn, tenant_id=TENANT)
        other_audits = _audit_rows(conn, tenant_id=OTHER_TENANT)
    assert default_audits and other_audits
    assert all(
        row["tenant_id"] == TENANT and row["request_id"] == "req-default" for row in default_audits
    )
    assert all(
        row["tenant_id"] == OTHER_TENANT and row["request_id"] == "req-other"
        for row in other_audits
    )


async def test_split_store_audit_rollback_and_nested_denied_persist(
    migrated_temp_db: str,
) -> None:
    with psycopg.connect(migrated_temp_db, autocommit=True) as conn:
        _insert_principal(conn, "admin", "admin")
        _insert_principal(conn, "employee", "employee")
    control = PostgresControlRepository(migrated_temp_db)
    audit = PostgresControlRepository(migrated_temp_db)
    runs = PostgresRunRepository(migrated_temp_db)
    policy = PolicyEngine(control)

    class CommitFailStore(PostgresControlRepository):
        async def run_in_control_write(self, tenant_id, fn):
            async with await psycopg.AsyncConnection.connect(
                self._database_url, row_factory=psycopg.rows.dict_row
            ) as conn:
                own, published = self._publish_write_connection(conn)
                try:
                    await fn(self)
                    raise RuntimeError("forced commit failure")
                finally:
                    self._reset_write_connection(own, published)

    failing = CommitFailStore(migrated_temp_db)
    failing_releases = ReleaseService(failing, runs, PolicyEngine(failing), audit)
    admin = _ctx("admin", ("admin",), request_id="req-split-ok", actor_id="actor-split-ok")
    with pytest.raises(RuntimeError, match="forced commit failure"):
        await failing_releases.publish_release(
            admin, scene_id="knowledge_qa", scene_version="split", manifest={"a": 1}
        )
    with psycopg.connect(migrated_temp_db, autocommit=True) as conn:
        release = conn.execute(
            """
            SELECT 1 FROM control.scene_releases
            WHERE tenant_id = %s AND scene_id = %s AND scene_version = %s
            """,
            (TENANT, "knowledge_qa", "split"),
        ).fetchone()
        ok_audits = [
            row
            for row in _audit_rows(conn)
            if row["request_id"] == "req-split-ok" and row["result"] == "ok"
        ]
    assert release is None
    assert ok_audits == []

    releases = ReleaseService(control, runs, policy, audit)
    employee = _ctx(
        "employee", ("employee",), request_id="req-nested-denied", actor_id="actor-nested"
    )

    async def outer(_store):
        await releases.publish_release(
            employee, scene_id="knowledge_qa", scene_version="nested", manifest={"a": 1}
        )

    with pytest.raises(AuthorizationError):
        await control.run_in_control_write(TENANT, outer)
    with psycopg.connect(migrated_temp_db, autocommit=True) as conn:
        denied = [
            row
            for row in _audit_rows(conn)
            if row["request_id"] == "req-nested-denied" and row["result"] == "denied"
        ]
        nested = conn.execute(
            """
            SELECT 1 FROM control.scene_releases
            WHERE tenant_id = %s AND scene_version = %s
            """,
            (TENANT, "nested"),
        ).fetchone()
    assert nested is None
    assert denied
    _assert_audit(
        denied[0],
        ctx=employee,
        action="release:publish",
        target="scene:knowledge_qa@nested",
        result="denied",
        payload={"reason": "authorization_denied"},
    )


async def test_policy_revoke_committed_before_activate_write(migrated_temp_db: str) -> None:
    with psycopg.connect(migrated_temp_db, autocommit=True) as conn:
        _insert_principal(conn, "admin", "admin")
    releases, _, store, _ = _services(migrated_temp_db)
    admin = _ctx("admin", ("admin",), request_id="req-policy", actor_id="actor-policy")
    draft = await releases.publish_release(
        admin, scene_id="knowledge_qa", scene_version="policy", manifest={"a": 1}, status="draft"
    )
    assert draft.status == "draft"

    locker = psycopg.connect(migrated_temp_db)
    try:
        locker.execute(
            """
            SELECT policy_version FROM control.policies
            WHERE tenant_id = %s AND active
            FOR UPDATE
            """,
            (TENANT,),
        )
        task = asyncio.create_task(
            releases.activate_release(admin, scene_id="knowledge_qa", scene_version="policy")
        )
        await _wait_for_lock_waiters(migrated_temp_db, query_contains="control.policies")
        locker.execute(
            """
            UPDATE control.policies
            SET rules_jsonb = jsonb_set(rules_jsonb, '{rules}', '[]'::jsonb)
            WHERE tenant_id = %s AND active
            """,
            (TENANT,),
        )
        locker.commit()
    finally:
        locker.close()
    with pytest.raises(AuthorizationError):
        await task
    current = await store.get_scene_release(TENANT, "knowledge_qa", "policy")
    assert current is not None and current.status == "draft"
    with pytest.raises(AuthorizationError):
        await releases.activate_release(admin, scene_id="knowledge_qa", scene_version="policy")
    with psycopg.connect(migrated_temp_db, autocommit=True) as conn:
        denied = [
            row
            for row in _audit_rows(conn)
            if row["action"] == "release:activate" and row["result"] == "denied"
        ]
    assert denied
    _assert_audit(
        denied[0],
        ctx=admin,
        action="release:activate",
        target="scene:knowledge_qa@policy",
        result="denied",
        payload={"reason": "authorization_denied"},
    )


async def test_register_kb_missing_key_preserves_committed_pointer(
    migrated_temp_db: str,
) -> None:
    with psycopg.connect(migrated_temp_db, autocommit=True) as conn:
        _insert_principal(conn, "admin", "admin")
    _, kbs, store, _ = _services(migrated_temp_db)
    first = _ctx("admin", ("admin",), request_id="req-reg-a", actor_id="actor-reg-a")
    second = _ctx("admin", ("admin",), request_id="req-reg-b", actor_id="actor-reg-b")
    original = store.get_kb
    paused = asyncio.Event()
    resume = asyncio.Event()

    async def pause_get(tenant_id: str, kb_id: str):
        record = await original(tenant_id, kb_id)
        if kb_id == "company-policy" and record is None and not paused.is_set():
            paused.set()
            await resume.wait()
        return record

    store.get_kb = pause_get  # type: ignore[method-assign]
    task_a = asyncio.create_task(kbs.register_kb(first, kb_id="company-policy", name="Policy-A"))
    await paused.wait()
    task_b = asyncio.create_task(kbs.register_kb(second, kb_id="company-policy", name="Policy-B"))
    await _wait_for_lock_waiters(migrated_temp_db, query_contains="pg_advisory_xact_lock")
    assert not task_b.done()
    resume.set()
    await task_a
    await task_b
    store.get_kb = original  # type: ignore[method-assign]
    await kbs.register_index_version(
        first,
        kb_id="company-policy",
        index_version="v1",
        embedding_model="bge-m3",
        dim=1024,
        status="active",
    )
    await kbs.switch_active_index(first, kb_id="company-policy", index_version="v1")
    stale = await store.upsert_kb(
        KBRecord(
            TENANT,
            "company-policy",
            "Policy-A",
            None,
            (await store.get_kb(TENANT, "company-policy")).created_at,
            (await store.get_kb(TENANT, "company-policy")).updated_at,
        )
    )
    assert stale.active_index_version == "v1"
    current = await store.get_kb(TENANT, "company-policy")
    assert current is not None and current.active_index_version == "v1"


async def test_port_retire_waits_for_uncommitted_pointer_switch(migrated_temp_db: str) -> None:
    with psycopg.connect(migrated_temp_db, autocommit=True) as conn:
        _insert_principal(conn, "admin", "admin")
    _, kbs, store, _ = _services(migrated_temp_db)
    admin = _ctx("admin", ("admin",))
    await kbs.register_kb(admin, kb_id="company-policy", name="Policy")
    await kbs.register_index_version(
        admin,
        kb_id="company-policy",
        index_version="v3",
        embedding_model="bge-m3",
        dim=1024,
        status="active",
    )
    switcher = psycopg.connect(migrated_temp_db)
    try:
        switcher.execute(
            """
            SELECT kb_id FROM control.kbs
            WHERE tenant_id = %s AND kb_id = %s
            FOR UPDATE
            """,
            (TENANT, "company-policy"),
        )
        switcher.execute(
            """
            UPDATE control.kbs
            SET active_index_version = 'v3'
            WHERE tenant_id = %s AND kb_id = %s
            """,
            (TENANT, "company-policy"),
        )
        retire_task = asyncio.create_task(
            store.update_kb_index_version_status(
                TENANT,
                "company-policy",
                "v3",
                "retired",
                updated_at=datetime.now(UTC),
            )
        )
        await _wait_for_lock_waiters(migrated_temp_db, query_contains="control.kbs")
        assert not retire_task.done()
        switcher.commit()
    finally:
        switcher.close()
    retired = await retire_task
    kb = await store.get_kb(TENANT, "company-policy")
    version = await store.get_kb_index_version(TENANT, "company-policy", "v3")
    assert kb is not None and version is not None
    assert kb.active_index_version == "v3"
    assert version.status == "active"
    assert retired is None


async def test_cross_tenant_active_refs_do_not_block_same_resource_names(
    migrated_temp_db: str,
) -> None:
    with psycopg.connect(migrated_temp_db, autocommit=True) as conn:
        _insert_principal(conn, "admin", "admin")
        _insert_tenant(conn, OTHER_TENANT)
        _insert_principal(conn, "admin", "admin", tenant_id=OTHER_TENANT)
        _insert_run(
            conn,
            run_id="run-other-scene",
            principal_id="admin",
            scene_id="knowledge_qa",
            scene_version="1",
            index_key="company-policy",
            index_version="v1",
            status="running",
            tenant_id=OTHER_TENANT,
        )
    releases, kbs, store, runs = _services(migrated_temp_db)
    admin = _ctx("admin", ("admin",), request_id="req-default-retire", actor_id="actor-default")
    await releases.publish_release(
        admin, scene_id="knowledge_qa", scene_version="1", manifest={"tenant": "default"}
    )
    await kbs.register_kb(admin, kb_id="company-policy", name="Default KB")
    await kbs.register_index_version(
        admin,
        kb_id="company-policy",
        index_version="v1",
        embedding_model="bge-m3",
        dim=1024,
        status="active",
    )
    assert await runs.count_active_snapshot_refs(TENANT, "scene", "knowledge_qa", "1") == 0
    assert await runs.count_active_snapshot_refs(OTHER_TENANT, "scene", "knowledge_qa", "1") == 1
    assert await runs.count_active_snapshot_refs(TENANT, "index", "company-policy", "v1") == 0
    assert await runs.count_active_snapshot_refs(OTHER_TENANT, "index", "company-policy", "v1") == 1
    retired_release = await releases.retire_release(
        admin, scene_id="knowledge_qa", scene_version="1"
    )
    retired_index = await kbs.retire_index_version(
        admin, kb_id="company-policy", index_version="v1"
    )
    assert retired_release.status == "retired"
    assert retired_index.status == "retired"
    with psycopg.connect(migrated_temp_db, autocommit=True) as conn:
        audits = _audit_rows(conn)
    release_ok = next(
        row for row in audits if row["action"] == "release:retire" and row["result"] == "ok"
    )
    index_ok = next(
        row
        for row in audits
        if row["action"] == "kb:retire_index_version" and row["result"] == "ok"
    )
    _assert_audit(
        release_ok,
        ctx=admin,
        action="release:retire",
        target="scene:knowledge_qa@1",
        result="ok",
        payload={"new_status": "retired", "active_refs": 0},
    )
    _assert_audit(
        index_ok,
        ctx=admin,
        action="kb:retire_index_version",
        target="kb:company-policy@v1",
        result="ok",
        payload={"new_status": "retired", "active_refs": 0},
    )


async def test_split_policy_store_holds_lock_across_activate(migrated_temp_db: str) -> None:
    with psycopg.connect(migrated_temp_db, autocommit=True) as conn:
        _insert_principal(conn, "admin", "admin")
    control = PostgresControlRepository(migrated_temp_db)
    policy_store = PostgresControlRepository(migrated_temp_db)
    runs = PostgresRunRepository(migrated_temp_db)
    policy = PolicyEngine(policy_store)
    releases = ReleaseService(control, runs, policy, control)
    admin = _ctx("admin", ("admin",), request_id="req-split-policy", actor_id="actor-split-policy")
    draft = await releases.publish_release(
        admin,
        scene_id="knowledge_qa",
        scene_version="split-policy",
        manifest={"a": 1},
        status="draft",
    )
    assert draft.status == "draft"

    original_authorize = policy.authorize
    paused = asyncio.Event()
    resume = asyncio.Event()

    async def pause_authorize(ctx, action, resource, attrs=None):
        allowed = await original_authorize(ctx, action, resource, attrs)
        if attrs and attrs.get("operation") == "activate" and not paused.is_set():
            paused.set()
            await resume.wait()
        return allowed

    policy.authorize = pause_authorize  # type: ignore[method-assign]
    activate_task = asyncio.create_task(
        releases.activate_release(admin, scene_id="knowledge_qa", scene_version="split-policy")
    )
    await paused.wait()

    def revoke_allow_rule() -> None:
        with psycopg.connect(migrated_temp_db) as conn:
            conn.execute(
                """
                UPDATE control.policies
                SET rules_jsonb = jsonb_set(rules_jsonb, '{rules}', '[]'::jsonb)
                WHERE tenant_id = %s AND active
                """,
                (TENANT,),
            )
            conn.commit()

    revoke_task = asyncio.create_task(asyncio.to_thread(revoke_allow_rule))
    await _wait_for_lock_waiters(migrated_temp_db, query_contains="control.policies")
    assert not revoke_task.done()
    resume.set()
    activated = await activate_task
    await revoke_task
    policy.authorize = original_authorize  # type: ignore[method-assign]
    assert activated.status == "active"
    current = await control.get_scene_release(TENANT, "knowledge_qa", "split-policy")
    assert current is not None and current.status == "active"
    with psycopg.connect(migrated_temp_db, autocommit=True) as conn:
        ok_rows = [
            row
            for row in _audit_rows(conn)
            if row["request_id"] == "req-split-policy"
            and row["action"] == "release:activate"
            and row["result"] == "ok"
        ]
    assert len(ok_rows) == 1
    _assert_audit(
        ok_rows[0],
        ctx=admin,
        action="release:activate",
        target="scene:knowledge_qa@split-policy",
        result="ok",
        payload={"status": "active"},
    )


async def test_split_policy_store_revoke_committed_before_activate_write(
    migrated_temp_db: str,
) -> None:
    with psycopg.connect(migrated_temp_db, autocommit=True) as conn:
        _insert_principal(conn, "admin", "admin")
    control = PostgresControlRepository(migrated_temp_db)
    policy_store = PostgresControlRepository(migrated_temp_db)
    runs = PostgresRunRepository(migrated_temp_db)
    releases = ReleaseService(control, runs, PolicyEngine(policy_store), control)
    admin = _ctx("admin", ("admin",), request_id="req-split-revoke", actor_id="actor-split-revoke")
    draft = await releases.publish_release(
        admin,
        scene_id="knowledge_qa",
        scene_version="split-revoke",
        manifest={"a": 1},
        status="draft",
    )
    assert draft.status == "draft"

    locker = psycopg.connect(migrated_temp_db)
    try:
        locker.execute(
            """
            SELECT policy_version FROM control.policies
            WHERE tenant_id = %s AND active
            FOR UPDATE
            """,
            (TENANT,),
        )
        task = asyncio.create_task(
            releases.activate_release(admin, scene_id="knowledge_qa", scene_version="split-revoke")
        )
        await _wait_for_lock_waiters(migrated_temp_db, query_contains="control.policies")
        locker.execute(
            """
            UPDATE control.policies
            SET rules_jsonb = jsonb_set(rules_jsonb, '{rules}', '[]'::jsonb)
            WHERE tenant_id = %s AND active
            """,
            (TENANT,),
        )
        locker.commit()
    finally:
        locker.close()
    with pytest.raises(AuthorizationError):
        await task
    current = await control.get_scene_release(TENANT, "knowledge_qa", "split-revoke")
    assert current is not None and current.status == "draft"


async def test_runtime_bound_retire_waits_for_uncommitted_pointer_switch(
    migrated_temp_db: str,
) -> None:
    with psycopg.connect(migrated_temp_db, autocommit=True) as conn:
        _insert_principal(conn, "admin", "admin")
    _, kbs, store, _ = _services(migrated_temp_db)
    admin = _ctx("admin", ("admin",))
    await kbs.register_kb(admin, kb_id="company-policy", name="Policy")
    await kbs.register_index_version(
        admin,
        kb_id="company-policy",
        index_version="v1",
        embedding_model="bge-m3",
        dim=1024,
        status="active",
    )
    original = store.set_kb_active_index_version
    paused = asyncio.Event()
    resume = asyncio.Event()

    async def pause_switch(tenant_id, kb_id, active_index_version, *, updated_at):
        result = await original(tenant_id, kb_id, active_index_version, updated_at=updated_at)
        if active_index_version == "v1" and not paused.is_set():
            paused.set()
            await resume.wait()
        return result

    store.set_kb_active_index_version = pause_switch  # type: ignore[method-assign]
    switch_task = asyncio.create_task(
        kbs.switch_active_index(admin, kb_id="company-policy", index_version="v1")
    )
    await paused.wait()
    other = PostgresControlRepository(migrated_temp_db)

    async def retire_on_runtime_connection():
        async with await psycopg.AsyncConnection.connect(
            migrated_temp_db, row_factory=psycopg.rows.dict_row
        ) as conn:
            token = transition_transaction.set((migrated_temp_db, conn))
            try:
                return await other.update_kb_index_version_status(
                    TENANT,
                    "company-policy",
                    "v1",
                    "retired",
                    updated_at=datetime.now(UTC),
                )
            finally:
                transition_transaction.reset(token)

    retire_task = asyncio.create_task(retire_on_runtime_connection())
    await _wait_for_lock_waiters(migrated_temp_db, query_contains="pg_advisory_xact_lock")
    assert not retire_task.done()
    resume.set()
    switched = await switch_task
    retired = await retire_task
    store.set_kb_active_index_version = original  # type: ignore[method-assign]
    kb = await store.get_kb(TENANT, "company-policy")
    version = await store.get_kb_index_version(TENANT, "company-policy", "v1")
    assert switched.active_index_version == "v1"
    assert retired is None
    assert kb is not None and kb.active_index_version == "v1"
    assert version is not None and version.status == "active"


async def test_upsert_kb_insert_rejects_missing_active_pointer(migrated_temp_db: str) -> None:
    store = PostgresControlRepository(migrated_temp_db)
    now = datetime.now(UTC)
    with pytest.raises(VersionConflict, match="kb pointer write rejected"):
        await store.upsert_kb(KBRecord(TENANT, "ghost-kb", "Ghost", "missing-v1", now, now))
    assert await store.get_kb(TENANT, "ghost-kb") is None
    assert await store.get_kb_index_version(TENANT, "ghost-kb", "missing-v1") is None


async def test_injected_audit_port_records_ok_and_denied(migrated_temp_db: str) -> None:
    with psycopg.connect(migrated_temp_db, autocommit=True) as conn:
        _insert_principal(conn, "admin", "admin")
        _insert_principal(conn, "employee", "employee")
    store = PostgresControlRepository(migrated_temp_db)
    runs = PostgresRunRepository(migrated_temp_db)
    policy = PolicyEngine(store)

    class RecordingAudit:
        def __init__(self, inner: PostgresControlRepository) -> None:
            self._inner = inner
            self.appends: list[dict] = []
            self.persists: list[dict] = []

        async def append(self, ctx, event) -> None:
            self.appends.append(dict(event))
            await self._inner.append(ctx, event)

        async def persist(self, ctx, event) -> None:
            self.persists.append(dict(event))
            await self._inner.persist(ctx, event)

    audit = RecordingAudit(store)
    releases = ReleaseService(store, runs, policy, audit)
    admin = _ctx("admin", ("admin",), request_id="req-audit-ok", actor_id="actor-audit-ok")
    employee = _ctx(
        "employee", ("employee",), request_id="req-audit-denied", actor_id="actor-audit-denied"
    )
    published = await releases.publish_release(
        admin, scene_id="knowledge_qa", scene_version="audit-port", manifest={"a": 1}
    )
    assert published.status == "active"
    with pytest.raises(AuthorizationError):
        await releases.publish_release(
            employee, scene_id="knowledge_qa", scene_version="audit-denied", manifest={"a": 1}
        )
    assert len(audit.appends) == 1 and audit.appends[0]["result"] == "ok"
    assert len(audit.persists) == 1 and audit.persists[0]["result"] == "denied"
    with psycopg.connect(migrated_temp_db, autocommit=True) as conn:
        rows = _audit_rows(conn)
    assert {row["request_id"] for row in rows} >= {"req-audit-ok", "req-audit-denied"}
    assert any(row["request_id"] == "req-audit-ok" and row["result"] == "ok" for row in rows)
    assert any(
        row["request_id"] == "req-audit-denied" and row["result"] == "denied" for row in rows
    )


async def test_publish_rejects_non_string_manifest_keys(migrated_temp_db: str) -> None:
    with psycopg.connect(migrated_temp_db, autocommit=True) as conn:
        _insert_principal(conn, "admin", "admin")
    releases, _, store, _ = _services(migrated_temp_db)
    admin = _ctx("admin", ("admin",), request_id="req-bad-keys")
    with pytest.raises(ValueError, match="JSON object keys must be strings"):
        await releases.publish_release(
            admin,
            scene_id="knowledge_qa",
            scene_version="bad-keys",
            manifest={"nested": {"(1, 2)": "preserve", (1, 2): "overwrite"}},
        )
    assert await store.get_scene_release(TENANT, "knowledge_qa", "bad-keys") is None
    with psycopg.connect(migrated_temp_db, autocommit=True) as conn:
        audits = [row for row in _audit_rows(conn) if row["request_id"] == "req-bad-keys"]
    assert audits == []
