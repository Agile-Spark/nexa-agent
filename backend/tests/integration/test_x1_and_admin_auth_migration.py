import asyncio
from dataclasses import FrozenInstanceError, replace
from datetime import timedelta
from uuid import UUID

import psycopg
import pytest
from alembic import command
from fastapi.testclient import TestClient
from psycopg import sql
from psycopg.types.json import Jsonb
from tests.integration.conftest import (
    ADMIN_PASSWORD,
    ADMIN_USER,
    BrowserClient,
    InlineWorker,
    ensure_admin,
)
from tests.support.fake_agent import FakeChat
from tests.support.fake_embedder import FakeEmbedder

from api.admin.app import create_app
from nexa.composition.wiring import build_legacy_governance, wire_api
from nexa.contracts.errors import AccountConflictError, AuthenticationError
from nexa.l6_adapters.db.alembic_runner import alembic_config, upgrade_db
from nexa.x1_governance.api import token_digest
from nexa.x1_governance.identity.clock import FrozenClock
from nexa.x1_governance.identity.roles import DEFAULT_ROLE_SCOPES
from rag_agent.config import Settings
from rag_agent.identity.bootstrap import bootstrap_admin
from rag_agent.identity.store import IdentityStore
from rag_agent.infrastructure.db.connect import connect
from rag_agent.infrastructure.db.migrate import migrate

pytestmark = pytest.mark.integration

# Alembic 0003 is frozen under the zero-DDL constraint. Approval scopes are
# injected in memory for policy_version == "v1-default" and are not written back.
MIGRATED_ROLE_SCOPES = {
    "employee": frozenset({"chat:read", "chat:write", "runs:read", "runs:write"}),
    "admin": frozenset(
        {
            "chat:read",
            "chat:write",
            "runs:read",
            "runs:write",
            "kb:read",
            "kb:write",
            "search:query",
            "settings:read",
            "users:read",
            "users:write",
            "audit:read",
        }
    ),
}


async def test_legacy_accounts_sessions_and_roles_migrate_idempotently(
    unmigrated_kb_settings: Settings,
) -> None:
    temp_database_url = unmigrated_kb_settings.database_url
    schema = "ingest_bge_m3_1024"
    clock = FrozenClock()
    now = clock.now()
    with connect(temp_database_url) as conn:
        migrate(conn, schema)
    admin_id = UUID(
        bootstrap_admin(
            temp_database_url,
            schema,
            username=ADMIN_USER,
            password=ADMIN_PASSWORD,
            clock=clock,
        )
    )
    employee_id = UUID("00000000-0000-0000-0000-000000000076")
    token = "legacy-token-for-migration-test"
    digest = token_digest(token)
    with connect(temp_database_url) as conn:
        store = IdentityStore(conn, schema)
        store.insert_user(
            user_id=employee_id,
            username="Employee",
            username_key="employee",
            password_hash="old-hash",
            role="employee",
            now=now,
        )
        store.update_user(employee_id, enabled=False, now=now)
        store.insert_auth_session(
            token_digest=digest,
            user_id=admin_id,
            csrf_token="legacy-csrf",
            created_at=now,
            expires_at=now + timedelta(hours=8),
        )
        store.touch_auth_session(digest, now + timedelta(seconds=1))
        store.insert_auth_session(
            token_digest="revoked-digest",
            user_id=employee_id,
            csrf_token="revoked-csrf",
            created_at=now,
            expires_at=now + timedelta(hours=8),
        )
        store.revoke_auth_session("revoked-digest", now)

    upgrade_db(temp_database_url)
    with psycopg.connect(temp_database_url, autocommit=True) as conn:
        principals = conn.execute("""
            SELECT principal_id, roles, scopes, status FROM control.principals ORDER BY username_key
            """).fetchall()
        assert [(row[0], row[1], frozenset(row[2]), row[3]) for row in principals] == [
            (str(admin_id), ["admin"], MIGRATED_ROLE_SCOPES["admin"], "active"),
            (str(employee_id), ["employee"], MIGRATED_ROLE_SCOPES["employee"], "disabled"),
        ]
        policy_rules = conn.execute(
            "SELECT rules_jsonb FROM control.policies WHERE tenant_id='default' AND active"
        ).fetchone()[0]
        assert policy_rules["role_scopes"]["employee"] == [
            "chat:read",
            "chat:write",
            "runs:read",
            "runs:write",
        ]
        assert "approvals:read" not in policy_rules["role_scopes"]["admin"]
        assert all(
            "approvals:" not in action
            for rule in policy_rules["rules"]
            for action in rule.get("actions", ())
        )
        sessions = conn.execute("""
            SELECT token_digest, principal_id, csrf_token, created_at, last_seen_at, expires_at,
                   revoked_at FROM control.auth_sessions ORDER BY token_digest
            """).fetchall()
        assert set(sessions) == {
            (
                digest,
                str(admin_id),
                "legacy-csrf",
                now,
                now + timedelta(seconds=1),
                now + timedelta(hours=8),
                None,
            ),
            (
                "revoked-digest",
                str(employee_id),
                "revoked-csrf",
                now,
                now,
                now + timedelta(hours=8),
                now,
            ),
        }
        conn.execute(
            "UPDATE control.principals SET password_hash = 'new-hash' WHERE principal_id = %s",
            (str(employee_id),),
        )

        # Re-run the data revision itself, in addition to repeating upgrade at head.
        config = alembic_config()
        config.attributes["database_url"] = temp_database_url
        command.stamp(config, "0002")
        upgrade_db(temp_database_url)
        upgrade_db(temp_database_url)
        assert conn.execute("SELECT count(*) FROM control.principals").fetchone() == (2,)
        assert conn.execute("SELECT count(*) FROM control.auth_sessions").fetchone() == (2,)
        assert conn.execute("SELECT count(*) FROM control.policies").fetchone() == (1,)
        assert conn.execute(
            "SELECT password_hash FROM control.principals WHERE principal_id = %s",
            (str(employee_id),),
        ).fetchone() == ("new-hash",)

    x1 = build_legacy_governance(temp_database_url, schema, clock=clock)
    assert (await x1.issue_context(token)).principal_id == str(admin_id)

    # Migrated principals keep 0003 scopes; v1-default injects approval grants in memory.
    app = create_app(replace(unmigrated_kb_settings, schema=schema))
    app.state.clock = clock
    with TestClient(app) as inner:
        inner.cookies.set(unmigrated_kb_settings.cookie_name, token)
        listed = inner.get("/approvals")
        assert listed.status_code == 200, listed.text
        assert listed.json()["items"] == []

    # A final legacy logout can land after the revision has finished.
    with connect(temp_database_url) as conn:
        IdentityStore(conn, schema).revoke_auth_session(digest, now + timedelta(seconds=2))
    upgrade_db(temp_database_url)
    app = create_app(replace(unmigrated_kb_settings, schema=schema))
    app.state.clock = clock
    with TestClient(app) as inner:
        assert inner.get("/health").status_code == 200
        inner.cookies.set(unmigrated_kb_settings.cookie_name, token)
        assert inner.get("/auth/me").status_code == 401
    with psycopg.connect(temp_database_url) as conn:
        assert conn.execute(
            "SELECT revoked_at FROM control.auth_sessions WHERE token_digest = %s", (digest,)
        ).fetchone() == (now + timedelta(seconds=2),)


async def test_x1_concurrent_bootstrap_context_and_append(migrated_temp_db: str) -> None:
    clock = FrozenClock()
    x1 = build_legacy_governance(migrated_temp_db, "ingest_bge_m3_1024", clock=clock)
    results = await asyncio.gather(
        x1.bootstrap_admin(username=" admin ", password=ADMIN_PASSWORD),
        x1.bootstrap_admin(username="another", password=ADMIN_PASSWORD),
        return_exceptions=True,
    )
    (admin_id,) = [result for result in results if isinstance(result, str)]
    (conflict,) = [result for result in results if isinstance(result, AccountConflictError)]
    assert "已初始化" in str(conflict)
    with psycopg.connect(migrated_temp_db, autocommit=True) as conn:
        (username,) = conn.execute(
            "SELECT username FROM control.principals WHERE principal_id = %s", (admin_id,)
        ).fetchone()
        issued = await x1.authenticate("default", username, ADMIN_PASSWORD, request_id="login-76")
        ctx = await x1.issue_context(issued.token, request_id="operation-76")
        assert ctx.principal_id == admin_id
        assert ctx.roles == frozenset({"admin"})
        assert ctx.scopes == DEFAULT_ROLE_SCOPES["admin"]
        with pytest.raises(FrozenInstanceError):
            ctx.principal_id = "changed"
        assert "password" not in repr(ctx) and issued.token not in repr(ctx)
        assert issued.csrf_token not in repr(ctx)
        assert await x1.authorize(ctx, "admin:access", "api:admin")
        assert not await x1.authorize(
            ctx, "admin:access", "api:admin", {"target_tenant_id": "other"}
        )
        employee = await x1.create_principal(
            ctx, username="operator", role="employee", password=ADMIN_PASSWORD
        )
        employee_ctx = (
            await x1.authenticate("default", employee.username, ADMIN_PASSWORD)
        ).security_context
        assert await x1.authorize(
            employee_ctx,
            "runs:read",
            "run:76",
            {"owner_id": employee.principal_id},
        )
        assert not await x1.authorize(
            employee_ctx,
            "runs:read",
            "run:76",
            {"owner_id": admin_id},
        )
        await x1.audit(ctx, "test:append", "test:target", "ok", {"value": 76})
        assert conn.execute(
            """
            SELECT principal_id, actor_id, request_id, payload_jsonb
            FROM control.audit_logs WHERE action = 'test:append'
            """
        ).fetchone() == (admin_id, admin_id, "operation-76", {"value": 76})

        clock.advance(timedelta(minutes=29))
        await x1.issue_context(issued.token, touch=True)
        clock.advance(timedelta(minutes=2))
        assert (await x1.issue_context(issued.token)).principal_id == admin_id
        conn.execute("UPDATE control.tenants SET status = 'suspended' WHERE tenant_id = 'default'")
        with pytest.raises(AuthenticationError):
            await x1.issue_context(issued.token)


def test_admin_routes_use_x1_policy_and_control_store(
    kb_settings: Settings,
    worker: InlineWorker,
) -> None:
    ensure_admin(kb_settings)
    app = create_app(kb_settings, spawn_worker=worker, embedder_factory=lambda _: FakeEmbedder())
    clock = FrozenClock()
    app.state.clock = clock
    observed = {}

    @app.middleware("http")
    async def observe_context(request, call_next):
        response = await call_next(request)
        if hasattr(request.state, "security_context"):
            observed[(request.method, request.url.path)] = request.state.security_context
        return response

    with (
        TestClient(app) as inner,
        psycopg.connect(kb_settings.database_url, autocommit=True) as conn,
    ):
        browser = BrowserClient(inner)
        assert browser.login(ADMIN_USER, "incorrect-password").status_code == 401
        signed_in = browser.login(ADMIN_USER, ADMIN_PASSWORD)
        assert signed_in.status_code == 200
        admin_id = signed_in.json()["id"]
        assert browser.get("/auth/me").json() == signed_in.json()
        assert browser.get("/users").status_code == 200
        assert browser.get("/chat/sessions").status_code == 200
        assert conn.execute(
            sql.SQL("SELECT count(*) FROM {}.auth_sessions").format(
                sql.Identifier(kb_settings.schema)
            )
        ).fetchone() == (0,)

        users = sql.Identifier(kb_settings.schema, "users")
        new = browser.post(
            "/users", json={"username": "Employee", "password": ADMIN_PASSWORD, "role": "employee"}
        )
        assert new.status_code == 201
        employee_id = new.json()["id"]
        assert conn.execute(
            sql.SQL("SELECT role, enabled FROM {} WHERE id = %s").format(users), (employee_id,)
        ).fetchone() == ("employee", True)
        assert browser.patch(f"/users/{employee_id}", json={"enabled": False}).status_code == 200
        assert (
            browser.post(
                f"/users/{employee_id}/reset-password", json={"new_password": "new-password-76"}
            ).status_code
            == 204
        )
        assert conn.execute(
            sql.SQL("""
                SELECT p.status, u.enabled, p.password_hash = u.password_hash
                FROM control.principals p JOIN {} u ON p.principal_id = u.id::text
                WHERE p.principal_id = %s
                """).format(users),
            (employee_id,),
        ).fetchone() == ("disabled", False, True)

        clock.advance(timedelta(minutes=29))
        conn.execute(
            "UPDATE control.policies SET rules_jsonb = %s WHERE tenant_id = 'default'",
            (Jsonb({"default_effect": "deny"}),),
        )
        assert browser.get("/users").status_code == 403
        clock.advance(timedelta(minutes=2))
        assert browser.get("/auth/me").status_code == 401
        assert browser.login(ADMIN_USER, ADMIN_PASSWORD).status_code == 200
        assert browser.post("/auth/logout").status_code == 204
        assert browser.get("/auth/me").status_code == 401

        for route in [
            ("POST", "/auth/login"),
            ("GET", "/auth/me"),
            ("GET", "/users"),
            ("GET", "/chat/sessions"),
            ("POST", "/auth/logout"),
        ]:
            assert observed[route].principal_id == admin_id
            assert observed[route].tenant_id == "default"

        assert set(conn.execute("SELECT action, result FROM control.audit_logs").fetchall()) >= {
            ("bootstrap_admin", "ok"),
            ("login", "denied"),
            ("login", "ok"),
            ("create_user", "ok"),
            ("patch_user", "ok"),
            ("reset_password", "ok"),
            ("logout", "ok"),
        }


def test_startup_requires_alembic_and_backfills_bootstrapped_chat_owner(
    unmigrated_kb_settings: Settings,
) -> None:
    settings = unmigrated_kb_settings
    temp_database_url = settings.database_url
    app = create_app(
        settings,
        embedder_factory=lambda _: FakeEmbedder(),
        chat_factory=lambda _: FakeChat(intent="chitchat"),
    )
    with pytest.raises(RuntimeError, match="alembic upgrade head"), TestClient(app):
        pytest.fail("API started without the control schema")
    upgrade_db(temp_database_url)
    ensure_admin(settings)
    with psycopg.connect(temp_database_url) as conn:
        assert conn.execute("SELECT to_regclass(%s)", (f"{settings.schema}.users",)).fetchone() == (
            None,
        )

    with TestClient(app) as inner:
        browser = BrowserClient(inner)
        signed_in = browser.login(ADMIN_USER, ADMIN_PASSWORD)
        assert signed_in.status_code == 200
        reply = browser.post("/chat", json={"question": "你好"})
        assert reply.status_code == 200
        assert "event: done" in reply.text
        assert len(browser.get("/chat/sessions").json()["sessions"]) == 1
    with psycopg.connect(temp_database_url) as conn:
        assert conn.execute(
            sql.SQL("SELECT owner_id::text FROM {}").format(
                sql.Identifier(settings.schema, "chat_sessions")
            )
        ).fetchone() == (signed_in.json()["id"],)


def test_chat_routes_enforce_tenant_policy(client: BrowserClient, kb_settings: Settings) -> None:
    trace = "0" * 32
    with psycopg.connect(kb_settings.database_url, autocommit=True) as conn:
        (rules,) = conn.execute("SELECT rules_jsonb FROM control.policies").fetchone()

        def set_rules(value):
            conn.execute("UPDATE control.policies SET rules_jsonb = %s", (Jsonb(value),))

        assert client.get("/chat/usage/stats").status_code == 200
        assert client.get(f"/chat/traces/{trace}").status_code == 404
        set_rules({"default_effect": "deny"})
        assert client.get("/chat/sessions").status_code == 403
        assert client.post("/chat", json={"question": "你好"}).status_code == 403
        assert client.get("/chat/usage/stats").status_code == 403
        assert client.get(f"/chat/traces/{trace}").status_code == 403

        rules["rules"].append(
            {
                "effect": "deny",
                "roles": ["admin"],
                "actions": ["chat:read", "chat:write"],
                "resources": ["api:chat"],
            }
        )
        set_rules(rules)
        assert client.get("/api/chat/sessions").status_code == 403
        assert client.delete("/api/chat/sessions/session1").status_code == 403
        assert client.get("/api/chat/usage/stats").status_code == 200


async def test_legacy_chat_is_bound_to_its_data_tenant(
    kb_settings: Settings, monkeypatch: pytest.MonkeyPatch
) -> None:
    ensure_admin(kb_settings)
    app = create_app(
        kb_settings,
        embedder_factory=lambda _: FakeEmbedder(),
        chat_factory=lambda _: FakeChat(intent="chitchat"),
    )
    with TestClient(app) as inner:
        browser = BrowserClient(inner)
        signed_in = browser.login(ADMIN_USER, ADMIN_PASSWORD)
        assert signed_in.status_code == 200
        assert browser.post("/chat", json={"question": "旧会话内容"}).status_code == 200
        (session,) = browser.get("/chat/sessions").json()["sessions"]

    with psycopg.connect(kb_settings.database_url) as conn:
        conn.execute("INSERT INTO control.tenants (tenant_id, name) VALUES ('other', 'Other')")
        conn.execute("""
            INSERT INTO control.principals
                (tenant_id, principal_id, username, username_key, password_hash, roles)
            SELECT 'other', principal_id, 'other-admin', 'other-admin', password_hash, roles
            FROM control.principals WHERE tenant_id = 'default'
            """)
        conn.execute("""
            INSERT INTO control.policies (tenant_id, policy_version, rules_jsonb, active)
            SELECT 'other', policy_version, rules_jsonb, active
            FROM control.policies WHERE tenant_id = 'default'
            """)

    monkeypatch.setenv("DATABASE_URL", kb_settings.database_url)
    monkeypatch.setenv("NEXA_DEFAULT_TENANT_ID", "other")
    governance = wire_api().governance
    assert governance is not None
    assert governance.default_tenant_id == "other"
    issued = await governance.authenticate("other", "other-admin", ADMIN_PASSWORD)
    assert issued.security_context.principal_id == signed_in.json()["id"]

    path = f"/chat/sessions/{session['session_id']}"
    with TestClient(app) as inner:
        browser = BrowserClient(inner)
        assert browser.login("other-admin", ADMIN_PASSWORD).status_code == 401
        inner.cookies.set(kb_settings.cookie_name, issued.token)
        browser.csrf_token = issued.csrf_token
        assert browser.get("/chat/sessions").status_code == 401
        assert browser.get(f"/api{path}/messages").status_code == 401
        assert browser.delete(path).status_code == 401

    with TestClient(app) as inner:
        browser = BrowserClient(inner)
        assert browser.login(ADMIN_USER, ADMIN_PASSWORD).status_code == 200
        assert browser.get("/chat/sessions").json()["sessions"] == [session]
        history = browser.get(f"{path}/messages")
        assert history.status_code == 200
        assert "旧会话内容" in history.text


def test_health_rechecks_the_control_schema_after_startup(
    client: BrowserClient, kb_settings: Settings, database_url: str
) -> None:
    paths = ("/health", "/api/health")
    with psycopg.connect(kb_settings.database_url, autocommit=True) as conn:
        for path in paths:
            assert client.get(path).json() == {"status": "ok"}
        conn.execute("UPDATE control.alembic_version SET version_num = '0002'")
        for path in paths:
            response = client.get(path)
            assert response.status_code == 503
            assert response.json() == {"status": "not_ready"}
        conn.execute("UPDATE control.alembic_version SET version_num = '0003'")
        for path in paths:
            assert client.get(path).status_code == 503
        from nexa.l6_adapters.db.alembic_runner import required_control_revision

        conn.execute(
            "UPDATE control.alembic_version SET version_num = %s", (required_control_revision(),)
        )
        for path in paths:
            assert client.get(path).status_code == 200
        allow_connections = sql.SQL("ALTER DATABASE {} ALLOW_CONNECTIONS ").format(
            sql.Identifier(conn.info.dbname)
        )
        with psycopg.connect(database_url, autocommit=True) as maintenance:
            maintenance.execute(allow_connections + sql.SQL("false"))
            try:
                for path in paths:
                    assert client.get(path).status_code == 503
            finally:
                maintenance.execute(allow_connections + sql.SQL("true"))
        for path in paths:
            assert client.get(path).status_code == 200
        conn.execute("DROP TABLE control.alembic_version")
        for path in paths:
            assert client.get(path).status_code == 503


@pytest.mark.parametrize(
    ("path", "status", "headers", "at_31_minutes"),
    [
        ("/chat/sessions?limit=0", 422, {}, 401),
        ("/users?page_size=0", 422, {}, 401),
        ("/chat/sessions/missing1/messages", 404, {}, 401),
        ("/chat/sessions", 200, {"X-Nexa-Poll": "1"}, 401),
        ("/chat/sessions", 200, {}, 200),
    ],
)
def test_idle_renewal_follows_response(
    kb_settings: Settings, path: str, status: int, headers: dict[str, str], at_31_minutes: int
) -> None:
    ensure_admin(kb_settings)
    app = create_app(kb_settings)
    clock = FrozenClock()
    app.state.clock = clock
    initial = clock.now()
    with TestClient(app) as inner, psycopg.connect(kb_settings.database_url) as conn:
        browser = BrowserClient(inner)
        assert browser.login(ADMIN_USER, ADMIN_PASSWORD).status_code == 200
        clock.advance(timedelta(minutes=29))
        assert browser.get(path, headers=headers).status_code == status
        expected_last_seen = clock.now() if at_31_minutes == 200 else initial
        assert conn.execute("SELECT last_seen_at FROM control.auth_sessions").fetchone() == (
            expected_last_seen,
        )
        clock.advance(timedelta(minutes=2))
        assert browser.get("/auth/me").status_code == at_31_minutes


def test_idle_renewal_storage_failure_returns_redacted_503(
    kb_settings: Settings, caplog: pytest.LogCaptureFixture
) -> None:
    ensure_admin(kb_settings)
    app = create_app(
        kb_settings,
        embedder_factory=lambda _: FakeEmbedder(),
        chat_factory=lambda _: FakeChat(intent="chitchat"),
    )
    clock = FrozenClock()
    app.state.clock = clock
    initial = clock.now()
    with (
        TestClient(app) as inner,
        psycopg.connect(kb_settings.database_url, autocommit=True) as conn,
    ):
        browser = BrowserClient(inner)
        assert browser.login(ADMIN_USER, ADMIN_PASSWORD).status_code == 200
        (digest,) = conn.execute("SELECT token_digest FROM control.auth_sessions").fetchone()
        conn.execute("""
            CREATE FUNCTION control.reject_touch() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN
                RAISE EXCEPTION 'session row detail' USING DETAIL = NEW::text;
            END;
            $$;
            CREATE TRIGGER reject_touch BEFORE UPDATE OF last_seen_at ON control.auth_sessions
            FOR EACH ROW EXECUTE FUNCTION control.reject_touch();
            """)
        clock.advance(timedelta(minutes=29))
        for response in (
            browser.get("/users"),
            browser.post("/chat", json={"question": "你好"}),
        ):
            assert response.status_code == 503
            assert response.json() == {"detail": "认证服务暂不可用。"}
            assert response.headers["cache-control"] == "no-store"
        assert browser.get("/chat/sessions", headers={"X-Nexa-Poll": "1"}).json() == {
            "sessions": []
        }
        assert conn.execute("SELECT last_seen_at FROM control.auth_sessions").fetchone() == (
            initial,
        )
        clock.advance(timedelta(minutes=2))
        assert browser.get("/auth/me").status_code == 401
        assert inner.cookies.get(kb_settings.cookie_name) not in caplog.text
        assert browser.csrf_token not in caplog.text
    assert "会话存储暂不可用" in caplog.text
    assert "session row detail" not in caplog.text
    assert digest not in caplog.text
    assert all(record.exc_info is None for record in caplog.records)


def test_last_admin_uses_effective_policy(client: BrowserClient, kb_settings: Settings) -> None:
    primary = client.get("/auth/me").json()["id"]
    backup = client.post(
        "/users", json={"username": "backup", "password": ADMIN_PASSWORD, "role": "admin"}
    ).json()["id"]
    with psycopg.connect(kb_settings.database_url, autocommit=True) as conn:
        conn.execute(
            "UPDATE control.principals SET roles = ARRAY['admin', 'suspended-admin']"
            " WHERE principal_id = %s",
            (backup,),
        )
        (rules,) = conn.execute("SELECT rules_jsonb FROM control.policies").fetchone()
        rules["rules"].append(
            {
                "effect": "deny",
                "roles": ["suspended-admin"],
                "actions": ["admin:access"],
                "resources": ["api:admin"],
            }
        )
        conn.execute("UPDATE control.policies SET rules_jsonb = %s", (Jsonb(rules),))

        assert client.patch(f"/users/{primary}", json={"enabled": False}).status_code == 409
        assert client.patch(f"/users/{primary}", json={"role": "employee"}).status_code == 409
        assert conn.execute(
            "SELECT status, roles FROM control.principals WHERE principal_id = %s", (primary,)
        ).fetchone() == ("active", ["admin"])
        assert client.get("/users").status_code == 200

        # A custom role with a real allow rule can keep account management available.
        rules["rules"].append(
            {
                "effect": "allow",
                "roles": ["account-manager"],
                "actions": ["admin:access"],
                "resources": ["api:admin"],
            }
        )
        conn.execute("UPDATE control.policies SET rules_jsonb = %s", (Jsonb(rules),))
        conn.execute(
            "UPDATE control.principals SET roles = ARRAY['account-manager']"
            " WHERE principal_id = %s",
            (backup,),
        )
        assert client.patch(f"/users/{primary}", json={"enabled": False}).status_code == 200
        assert client.login("backup", ADMIN_PASSWORD).status_code == 200
        assert client.get("/users").status_code == 200


def test_legacy_account_api_excludes_incompatible_principals(
    client: BrowserClient, kb_settings: Settings
) -> None:
    admin = client.get("/auth/me").json()["id"]
    with psycopg.connect(kb_settings.database_url, autocommit=True) as conn:
        conn.execute(
            """
            INSERT INTO control.principals (
                tenant_id, principal_id, principal_kind, username, username_key, password_hash
            )
            SELECT p.tenant_id, i.id, i.kind, i.name, i.name, p.password_hash
            FROM control.principals p CROSS JOIN (VALUES
                ('00000000-0000-0000-0000-000000000001', 'service', 'service-user'),
                ('00000000-0000-0000-0000-000000000002', 'system', 'system-user'),
                ('imported-id', 'user', 'text-user')
            ) AS i(id, kind, name) WHERE p.principal_id = %s
            """,
            (admin,),
        )
        first = client.get("/users?page_size=1").json()
        assert first["total"] == 1
        assert [item["id"] for item in first["items"]] == [admin]
        second = client.get("/users?page=2&page_size=1").json()
        assert second["total"] == 1 and second["items"] == []
        assert client.login("text-user", ADMIN_PASSWORD).status_code == 401
        assert conn.execute("SELECT count(*) FROM control.auth_sessions").fetchone() == (1,)
        assert conn.execute(
            "SELECT result FROM control.audit_logs WHERE action = 'login' ORDER BY created_at"
        ).fetchall() == [("ok",), ("denied",)]
