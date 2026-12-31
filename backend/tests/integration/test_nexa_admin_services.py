from __future__ import annotations

import asyncio
from datetime import UTC, datetime, timedelta
from uuid import uuid4

import psycopg
import pytest
from psycopg import sql
from sqlalchemy.engine import make_url

from nexa.contracts.errors import (
    ActiveReferencesError,
    AuthorizationError,
    ControlStoreUnavailableError,
    VersionConflict,
)
from nexa.contracts.run import TERMINAL_RUN_STATUSES
from nexa.contracts.security import SecurityContext
from nexa.l2_application.admin import KBService, ReleaseService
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
) -> SecurityContext:
    now = datetime.now(UTC)
    return SecurityContext(
        tenant_id,
        principal_id,
        principal_id,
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
    with pytest.raises(ControlStoreUnavailableError):
        await releases.publish_release(
            admin, scene_id="knowledge_qa", scene_version="atomic", manifest={"a": 1}
        )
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
        await asyncio.sleep(0.2)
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
    admin = _ctx("admin", ("admin",))

    first: list[object] = []
    second: list[object] = []

    async def publish(manifest: dict, bucket: list[object]) -> None:
        try:
            bucket.append(
                await releases.publish_release(
                    admin, scene_id="knowledge_qa", scene_version="race", manifest=manifest
                )
            )
        except Exception as exc:  # noqa: BLE001
            bucket.append(exc)

    await asyncio.gather(publish({"side": "A"}, first), publish({"side": "B"}, second))
    successes = [item for item in (*first, *second) if not isinstance(item, Exception)]
    failures = [item for item in (*first, *second) if isinstance(item, Exception)]
    stored = await store.get_scene_release(TENANT, "knowledge_qa", "race")
    assert stored is not None and stored.status == "active"
    assert stored.manifest["side"] in {"A", "B"}
    assert len(successes) == 1
    assert len(failures) == 1
    assert isinstance(failures[0], VersionConflict)

    await releases.publish_release(
        admin, scene_id="knowledge_qa", scene_version="act", manifest={"a": 1}, status="draft"
    )
    activate_out: list[object] = []
    retire_out: list[object] = []

    async def activate() -> None:
        try:
            activate_out.append(
                await releases.activate_release(admin, scene_id="knowledge_qa", scene_version="act")
            )
        except Exception as exc:  # noqa: BLE001
            activate_out.append(exc)

    async def retire() -> None:
        try:
            retire_out.append(
                await releases.retire_release(admin, scene_id="knowledge_qa", scene_version="act")
            )
        except Exception as exc:  # noqa: BLE001
            retire_out.append(exc)

    await asyncio.gather(activate(), retire())
    current = await store.get_scene_release(TENANT, "knowledge_qa", "act")
    assert current is not None
    if current.status == "retired":
        if activate_out and not isinstance(activate_out[0], Exception):
            later = await store.get_scene_release(TENANT, "knowledge_qa", "act")
            assert later is not None and later.status == "retired"
    elif current.status == "active":
        assert not isinstance(activate_out[0], Exception)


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
