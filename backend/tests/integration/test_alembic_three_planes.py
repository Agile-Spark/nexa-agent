import ast
import os
import subprocess
import sys
from pathlib import Path
from uuid import uuid4

import psycopg
import pytest
from psycopg import sql
from psycopg.errors import (
    ForeignKeyViolation,
    InsufficientPrivilege,
    RaiseException,
    UniqueViolation,
)
from sqlalchemy.engine import make_url
from tests.integration.conftest import temp_database_url as database_fixture

from nexa.l6_adapters.db.alembic_runner import alembic_head, upgrade_db
from nexa.l6_adapters.db.baseline import verify_db_baseline

pytestmark = pytest.mark.integration


def _alembic(db: str, *args: str) -> str:
    run = subprocess.run(
        [sys.executable, "-m", "alembic", *args],
        cwd=Path(__file__).resolve().parents[2],
        env={**os.environ, "DATABASE_URL": db},
        capture_output=True,
        text=True,
        check=True,
    )
    return run.stdout


def test_alembic_upgrade_is_idempotent_and_native_objects_work(temp_database_url: str) -> None:
    _alembic(temp_database_url, "upgrade", "head")
    with psycopg.connect(temp_database_url, autocommit=True) as conn:
        before = conn.execute(
            """
            SELECT t.created_at, t.updated_at, p.created_at, p.updated_at, p.rules_jsonb
            FROM control.tenants t JOIN control.policies p USING (tenant_id)
            WHERE t.tenant_id = 'default'
            """
        ).fetchall()
        _alembic(temp_database_url, "upgrade", "head")
        assert _alembic(temp_database_url, "current").strip() == f"{alembic_head()} (head)"
        verify_db_baseline(temp_database_url)
        assert (
            conn.execute(
                """
            SELECT t.created_at, t.updated_at, p.created_at, p.updated_at, p.rules_jsonb
            FROM control.tenants t JOIN control.policies p USING (tenant_id)
            WHERE t.tenant_id = 'default'
            """
            ).fetchall()
            == before
        )

        assert conn.execute(
            "SELECT v FROM runtime.checkpoint_migrations ORDER BY v"
        ).fetchall() == [(i,) for i in range(10)]
        assert conn.execute(
            """
            SELECT count(*) FROM pg_indexes WHERE schemaname = 'runtime'
              AND indexname IN ('checkpoints_thread_id_idx', 'checkpoint_blobs_thread_id_idx',
                                'checkpoint_writes_thread_id_idx')
            """
        ).fetchone() == (3,)
        conn.execute("SET search_path TO runtime, public")
        assert conn.execute("SELECT worker_id FROM procrastinate_register_worker_v1()").fetchone()
        conn.execute(
            "INSERT INTO procrastinate_jobs(queue_name, task_name) VALUES ('test', 'task')"
        )
        assert conn.execute("SELECT type FROM procrastinate_events").fetchall() == [("deferred",)]
        assert not conn.execute(
            """
            SELECT 1 FROM pg_tables WHERE schemaname = 'public'
            AND (tablename LIKE 'checkpoint%' OR tablename LIKE 'procrastinate%')
            """
        ).fetchall()


def test_vector_is_required_before_any_schema_is_created(temp_database_url: str) -> None:
    with psycopg.connect(temp_database_url, autocommit=True) as conn:
        conn.execute("DROP EXTENSION vector")
        with pytest.raises(RuntimeError, match="Install the vector extension"):
            upgrade_db(temp_database_url)
        assert (
            conn.execute(
                "SELECT nspname FROM pg_namespace"
                " WHERE nspname IN ('control', 'knowledge', 'runtime')"
            ).fetchall()
            == []
        )


def test_baseline_detects_missing_constraints_and_disabled_trigger(migrated_temp_db: str) -> None:
    with psycopg.connect(migrated_temp_db, autocommit=True) as conn:
        conn.execute(
            "ALTER TABLE knowledge.documents DROP CONSTRAINT documents_tenant_id_kb_id_fkey"
        )
        conn.execute("ALTER TABLE control.audit_logs DISABLE TRIGGER audit_logs_append_only")
        conn.execute("DROP INDEX control.policies_active_tenant_idx")
        with pytest.raises(RuntimeError) as exc:
            verify_db_baseline(migrated_temp_db)
        assert "knowledge.documents f constraint" in str(exc.value)
        assert "audit trigger" in str(exc.value)
        assert "unique active policy" in str(exc.value)


def test_tenant_fk_and_uniqueness_guards(migrated_temp_db: str) -> None:
    with psycopg.connect(migrated_temp_db, autocommit=True) as conn:
        conn.execute("INSERT INTO control.tenants (tenant_id, name) VALUES ('b', 'Tenant B')")
        conn.execute("""
            INSERT INTO control.principals (
                tenant_id, principal_id, username, username_key, password_hash
            )
            VALUES ('default', 'alice', 'Alice', 'alice', 'unused'),
                   ('b', 'bob', 'Bob', 'bob', 'unused')
            """)
        conn.execute("""
            INSERT INTO runtime.chat_sessions(tenant_id, session_id, principal_id)
            VALUES ('b', 'b-session', 'bob')
            """)
        conn.execute("""
            INSERT INTO control.kbs(tenant_id, kb_id, name)
            VALUES ('default', 'kb', 'A'), ('b', 'kb', 'B')
            """)
        conn.execute("""
            INSERT INTO knowledge.documents(tenant_id, kb_id, doc_id, title, storage_key, sha256)
            VALUES ('default', 'kb', 'a-doc', '', '', 'a'),
                   ('b', 'kb', 'b-doc', '', '', 'b')
            """)
        conn.execute("""
            INSERT INTO control.kb_index_versions(
                tenant_id, kb_id, index_version, embedding_model, dim, status
            ) VALUES ('default', 'kb', 'a-v1', 'embedding', 1024, 'active'),
                     ('b', 'kb', 'b-v1', 'embedding', 1024, 'active')
            """)
        run = """
            INSERT INTO runtime.runs(
                tenant_id, run_id, principal_id, session_id, status, idempotency_key
            )
            VALUES (%s, %s, %s, %s, 'queued', 'key')
            """
        with pytest.raises(ForeignKeyViolation):
            conn.execute(run, ("default", "r1", "bob", None))
        with pytest.raises(ForeignKeyViolation):
            conn.execute(run, ("default", "r1", "alice", "b-session"))
        chunks = """
            INSERT INTO knowledge.chunks(tenant_id, kb_id, index_version, doc_id, chunk_id, text)
            VALUES ('default', 'kb', %s, %s, 'chunk', 'text')
            """
        with pytest.raises(ForeignKeyViolation):
            conn.execute(chunks, ("a-v1", "b-doc"))
        with pytest.raises(ForeignKeyViolation):
            conn.execute(chunks, ("b-v1", "a-doc"))
        conn.execute(chunks, ("a-v1", "a-doc"))

        conn.execute(run, ("default", "r1", "alice", None))
        with pytest.raises(UniqueViolation):
            conn.execute(run, ("default", "r2", "alice", None))
        conn.execute(run, ("b", "r1", "bob", "b-session"))
        ledger = """
            INSERT INTO runtime.operation_ledger(
                tenant_id, operation_id, run_id, logical_step, tool_name, tool_version,
                target_resource, canonical_args_hash, fencing_token, status
            ) VALUES (%s, %s, 'r1', 'step', 'tool', 'v1', 'target', 'hash', 0, 'intent')
            """
        conn.execute(ledger, ("default", "op1"))
        with pytest.raises(UniqueViolation):
            conn.execute(ledger, ("default", "op2"))
        conn.execute(ledger, ("b", "op1"))


def test_0005_grant_migration_is_zero_ddl_and_app_role_can_write_control_tables(
    temp_database_url: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    source = (
        Path(__file__).resolve().parents[2]
        / "migrations"
        / "versions"
        / "0005_grant_control_admin_writes.py"
    ).read_text()
    tree = ast.parse(source)
    ddl = {"CREATE", "ALTER", "DROP"}
    for node in ast.walk(tree):
        if isinstance(node, ast.Constant) and isinstance(node.value, str):
            tokens = {part.strip(",()").upper() for part in node.value.replace(".", " ").split()}
            assert tokens.isdisjoint(ddl), node.value
    role = f"nexa_test_role_{uuid4().hex}"
    role_name = sql.Identifier(role)
    with psycopg.connect(temp_database_url, autocommit=True) as conn:
        conn.execute(sql.SQL("CREATE ROLE {}").format(role_name))
        try:
            monkeypatch.setenv("NEXA_DB_APP_ROLE", role)
            upgrade_db(temp_database_url)
            _alembic(temp_database_url, "upgrade", "head")
            assert _alembic(temp_database_url, "current").strip() == f"{alembic_head()} (head)"
            assert alembic_head() == "0005"
            verify_db_baseline(temp_database_url)
            conn.execute(sql.SQL("SET ROLE {}").format(role_name))
            conn.execute(
                """
                INSERT INTO control.kbs(tenant_id, kb_id, name)
                VALUES ('default', 'kb-grant', 'KB')
                """
            )
            conn.execute(
                """
                UPDATE control.kbs SET name = 'KB2'
                WHERE tenant_id = 'default' AND kb_id = 'kb-grant'
                """
            )
            assert conn.execute(
                "SELECT name FROM control.kbs WHERE kb_id = 'kb-grant'"
            ).fetchone() == ("KB2",)
            conn.execute(
                """
                INSERT INTO control.kb_index_versions(
                    tenant_id, kb_id, index_version, embedding_model, dim, status
                ) VALUES ('default', 'kb-grant', 'v1', 'embedding', 1024, 'building')
                """
            )
            conn.execute(
                """
                UPDATE control.kb_index_versions SET status = 'active'
                WHERE tenant_id = 'default' AND kb_id = 'kb-grant' AND index_version = 'v1'
                """
            )
            conn.execute(
                """
                INSERT INTO control.scene_releases(
                    tenant_id, scene_id, scene_version, manifest_jsonb, status
                ) VALUES ('default', 'scene', '1', '{}'::jsonb, 'draft')
                """
            )
            conn.execute(
                """
                UPDATE control.scene_releases SET status = 'active'
                WHERE tenant_id = 'default' AND scene_id = 'scene' AND scene_version = '1'
                """
            )
            for statement in (
                "DELETE FROM control.scene_releases WHERE scene_id = 'scene'",
                "DELETE FROM control.kbs WHERE kb_id = 'kb-grant'",
                "DELETE FROM control.kb_index_versions WHERE kb_id = 'kb-grant'",
            ):
                with pytest.raises(InsufficientPrivilege):
                    conn.execute(statement)
            conn.execute(
                """
                INSERT INTO control.audit_logs(tenant_id, audit_id, action, target, result)
                VALUES ('default', 'audit-grant', 'test', 'target', 'ok')
                """
            )
            for statement in (
                "UPDATE control.audit_logs SET result = 'mutated' WHERE audit_id = 'audit-grant'",
                "DELETE FROM control.audit_logs WHERE audit_id = 'audit-grant'",
            ):
                with pytest.raises(InsufficientPrivilege):
                    conn.execute(statement)
        finally:
            conn.execute("RESET ROLE")
            conn.execute(sql.SQL("DROP OWNED BY {}").format(role_name))
            conn.execute(sql.SQL("DROP ROLE {}").format(role_name))


def test_audit_role_and_owner_cannot_mutate(
    temp_database_url: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    role = f"nexa_test_role_{uuid4().hex}"
    role_name = sql.Identifier(role)
    with psycopg.connect(temp_database_url, autocommit=True) as conn:
        conn.execute(sql.SQL("CREATE ROLE {}").format(role_name))
        try:
            monkeypatch.setenv("NEXA_DB_APP_ROLE", role)
            upgrade_db(temp_database_url)
            conn.execute(sql.SQL("SET ROLE {}").format(role_name))
            conn.execute("""
                INSERT INTO control.audit_logs(tenant_id, audit_id, action, target, result)
                VALUES ('default', 'audit-1', 'test', 'target', 'ok')
                """)
            assert conn.execute("SELECT result FROM control.audit_logs").fetchall() == [("ok",)]
            statements = (
                "UPDATE control.audit_logs SET result = 'mutated' WHERE audit_id = 'audit-1'",
                "DELETE FROM control.audit_logs WHERE audit_id = 'audit-1'",
            )
            for stmt in statements:
                with pytest.raises(InsufficientPrivilege):
                    conn.execute(stmt)
            conn.execute("RESET ROLE")
            for stmt in statements:
                with pytest.raises(RaiseException, match="append-only"):
                    conn.execute(stmt)
            assert conn.execute("SELECT result FROM control.audit_logs").fetchall() == [("ok",)]
        finally:
            conn.execute("RESET ROLE")
            conn.execute(sql.SQL("DROP OWNED BY {}").format(role_name))
            conn.execute(sql.SQL("DROP ROLE {}").format(role_name))


def test_alembic_current_leaves_empty_database_untouched(temp_database_url: str) -> None:
    assert _alembic(temp_database_url, "current").strip() == ""
    with psycopg.connect(temp_database_url) as conn:
        assert conn.execute("SELECT to_regnamespace('control')").fetchone() == (None,)


def test_baseline_rejects_replaced_audit_trigger_function(migrated_temp_db: str) -> None:
    with psycopg.connect(migrated_temp_db, autocommit=True) as conn:
        conn.execute("""
            CREATE OR REPLACE FUNCTION control.prevent_audit_log_mutation() RETURNS trigger
            LANGUAGE plpgsql AS $$ BEGIN RETURN NEW; END; $$
            """)
        assert conn.execute("""
            SELECT tgenabled FROM pg_trigger
            WHERE tgrelid = 'control.audit_logs'::regclass AND tgname = 'audit_logs_append_only'
            """).fetchone() == ("O",)
        with pytest.raises(RuntimeError, match="unexpected audit trigger function body"):
            verify_db_baseline(migrated_temp_db)


def test_upgrade_rejects_inherited_audit_mutation_grants(
    temp_database_url: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    suffix = uuid4().hex
    parent = sql.Identifier(f"nexa_parent_{suffix}")
    child = f"nexa_child_{suffix}"
    child_ident = sql.Identifier(child)
    with psycopg.connect(temp_database_url, autocommit=True) as conn:
        conn.execute(sql.SQL("CREATE ROLE {}").format(parent))
        try:
            conn.execute(sql.SQL("CREATE ROLE {} INHERIT IN ROLE {}").format(child_ident, parent))
            conn.execute(
                sql.SQL("ALTER DEFAULT PRIVILEGES GRANT UPDATE, DELETE ON TABLES TO {}").format(
                    parent
                )
            )
            monkeypatch.setenv("NEXA_DB_APP_ROLE", child)
            with pytest.raises(RuntimeError, match="expected UPDATE on control.audit_logs"):
                upgrade_db(temp_database_url)
            assert conn.execute("SELECT to_regclass('control.audit_logs')").fetchone() == (None,)
        finally:
            conn.execute(sql.SQL("DROP OWNED BY {}").format(parent))
            conn.execute(sql.SQL("DROP ROLE IF EXISTS {}").format(child_ident))
            conn.execute(sql.SQL("DROP ROLE {}").format(parent))


@pytest.mark.parametrize("app_is_owner", [True, False], ids=["owner", "owner-member"])
def test_upgrade_rejects_audit_owner_access(
    temp_database_url: str, monkeypatch: pytest.MonkeyPatch, app_is_owner: bool
) -> None:
    suffix = uuid4().hex
    owner = f"nexa_owner_{suffix}"
    member = f"nexa_member_{suffix}"
    owner_ident = sql.Identifier(owner)
    member_ident = sql.Identifier(member)
    url = make_url(temp_database_url)
    owner_url = url.update_query_dict({"options": f"-crole={owner}"}).render_as_string(
        hide_password=False
    )
    with psycopg.connect(temp_database_url, autocommit=True) as conn:
        conn.execute(sql.SQL("CREATE ROLE {} NOSUPERUSER").format(owner_ident))
        try:
            conn.execute(
                sql.SQL("GRANT CREATE ON DATABASE {} TO {}").format(
                    sql.Identifier(url.database), owner_ident
                )
            )
            if not app_is_owner:
                conn.execute(sql.SQL("CREATE ROLE {} IN ROLE {}").format(member_ident, owner_ident))
            monkeypatch.setenv("NEXA_DB_APP_ROLE", owner if app_is_owner else member)
            with pytest.raises(RuntimeError, match="owner of control.audit_logs"):
                upgrade_db(owner_url)
            assert conn.execute("SELECT to_regclass('control.audit_logs')").fetchone() == (None,)
        finally:
            conn.execute(sql.SQL("DROP ROLE IF EXISTS {}").format(member_ident))
            conn.execute(sql.SQL("DROP OWNED BY {} CASCADE").format(owner_ident))
            conn.execute(sql.SQL("DROP ROLE {}").format(owner_ident))


def test_temp_database_fixture_skips_without_createdb(database_url, monkeypatch) -> None:
    role = f"nexa_no_createdb_{uuid4().hex}"
    role_ident = sql.Identifier(role)
    with psycopg.connect(database_url, autocommit=True) as conn:
        conn.execute(sql.SQL("CREATE ROLE {} NOSUPERUSER NOCREATEDB").format(role_ident))
        try:
            restricted = make_url(database_url).update_query_dict({"options": f"-crole={role}"})
            monkeypatch.setenv("DATABASE_URL", restricted.render_as_string(hide_password=False))
            with pytest.raises(pytest.skip.Exception, match="无 CREATEDB 权限"):
                next(database_fixture.__wrapped__())
        finally:
            conn.execute(sql.SQL("DROP ROLE {}").format(role_ident))
