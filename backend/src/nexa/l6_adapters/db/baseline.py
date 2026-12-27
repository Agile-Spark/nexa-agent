from psycopg import connect

from .alembic_runner import alembic_config, alembic_head

# Catalog signatures include ordered local and referenced columns.
_KEYS = {
    "control.tenants": (("p", "tenant_id", "", ""),),
    "control.principals": (
        ("p", "tenant_id, principal_id", "", ""),
        ("f", "tenant_id", "control.tenants", "tenant_id"),
        ("u", "tenant_id, username_key", "", ""),
    ),
    "control.auth_sessions": (
        ("p", "tenant_id, token_digest", "", ""),
        ("f", "tenant_id, principal_id", "control.principals", "tenant_id, principal_id"),
    ),
    "control.policies": (
        ("p", "tenant_id, policy_version", "", ""),
        ("f", "tenant_id", "control.tenants", "tenant_id"),
    ),
    "control.scene_releases": (
        ("p", "tenant_id, scene_id, scene_version", "", ""),
        ("f", "tenant_id", "control.tenants", "tenant_id"),
    ),
    "control.kbs": (
        ("p", "tenant_id, kb_id", "", ""),
        ("f", "tenant_id", "control.tenants", "tenant_id"),
    ),
    "control.kb_index_versions": (
        ("p", "tenant_id, kb_id, index_version", "", ""),
        ("f", "tenant_id, kb_id", "control.kbs", "tenant_id, kb_id"),
    ),
    "control.audit_logs": (
        ("p", "tenant_id, audit_id", "", ""),
        ("f", "tenant_id", "control.tenants", "tenant_id"),
    ),
    "knowledge.documents": (
        ("p", "tenant_id, kb_id, doc_id", "", ""),
        ("f", "tenant_id, kb_id", "control.kbs", "tenant_id, kb_id"),
        ("u", "tenant_id, kb_id, sha256", "", ""),
    ),
    "knowledge.chunks": (
        ("p", "tenant_id, kb_id, index_version, chunk_id", "", ""),
        (
            "f",
            "tenant_id, kb_id, index_version",
            "control.kb_index_versions",
            "tenant_id, kb_id, index_version",
        ),
        ("f", "tenant_id, kb_id, doc_id", "knowledge.documents", "tenant_id, kb_id, doc_id"),
    ),
    "runtime.chat_sessions": (
        ("p", "tenant_id, session_id", "", ""),
        ("f", "tenant_id, principal_id", "control.principals", "tenant_id, principal_id"),
    ),
    "runtime.runs": (
        ("p", "tenant_id, run_id", "", ""),
        ("u", "tenant_id, idempotency_key", "", ""),
        ("f", "tenant_id, principal_id", "control.principals", "tenant_id, principal_id"),
        ("f", "tenant_id, session_id", "runtime.chat_sessions", "tenant_id, session_id"),
    ),
    "runtime.run_snapshots": (
        ("p", "tenant_id, snapshot_id", "", ""),
        ("f", "tenant_id, run_id", "runtime.runs", "tenant_id, run_id"),
    ),
    "runtime.snapshot_refs": (
        ("p", "tenant_id, snapshot_id, ref_kind, ref_key, ref_version", "", ""),
        ("f", "tenant_id, snapshot_id", "runtime.run_snapshots", "tenant_id, snapshot_id"),
    ),
    "runtime.run_checkpoint_refs": (
        ("p", "tenant_id, run_id, checkpoint_id", "", ""),
        ("u", "tenant_id, run_id, state_version", "", ""),
        ("f", "tenant_id, run_id", "runtime.runs", "tenant_id, run_id"),
    ),
    "runtime.run_signals": (
        ("p", "tenant_id, run_id, signal_id", "", ""),
        ("f", "tenant_id, run_id", "runtime.runs", "tenant_id, run_id"),
    ),
    "runtime.run_events": (
        ("p", "tenant_id, run_id, seq", "", ""),
        ("f", "tenant_id, run_id", "runtime.runs", "tenant_id, run_id"),
    ),
    "runtime.approvals": (
        ("p", "tenant_id, approval_id", "", ""),
        ("f", "tenant_id, run_id", "runtime.runs", "tenant_id, run_id"),
        ("f", "tenant_id, principal_id", "control.principals", "tenant_id, principal_id"),
    ),
    "runtime.operation_ledger": (
        ("p", "tenant_id, operation_id", "", ""),
        ("u", "tenant_id, run_id, logical_step", "", ""),
        ("f", "tenant_id, run_id", "runtime.runs", "tenant_id, run_id"),
        ("f", "tenant_id, approval_id", "runtime.approvals", "tenant_id, approval_id"),
    ),
}
_SCHEMAS = ["control", "knowledge", "runtime"]
_REQUIRED_TABLES = set(_KEYS) | {
    "runtime.checkpoint_migrations",
    "runtime.checkpoints",
    "runtime.checkpoint_blobs",
    "runtime.checkpoint_writes",
    "runtime.procrastinate_jobs",
    "runtime.procrastinate_events",
    "runtime.procrastinate_periodic_defers",
    "runtime.procrastinate_workers",
}


def verify_db_baseline(database_url: str) -> None:
    """Raise RuntimeError with every missing or incompatible baseline object."""
    issues = []
    with connect(database_url) as conn:
        namespaces = {
            row[0]
            for row in conn.execute(
                "SELECT nspname FROM pg_namespace WHERE nspname = ANY(%s)", (_SCHEMAS,)
            )
        }
        tables = {
            row[0]
            for row in conn.execute(
                """
                SELECT schemaname || '.' || tablename FROM pg_tables
                WHERE schemaname = ANY(%s)
                """,
                (_SCHEMAS,),
            )
        }
        issues.extend(f"missing schema {name}" for name in sorted(set(_SCHEMAS) - namespaces))
        issues.extend(f"missing table {name}" for name in sorted(_REQUIRED_TABLES - tables))
        version_schema = alembic_config().get_main_option("version_table_schema")
        if f"{version_schema}.alembic_version" not in tables or {
            row[0] for row in conn.execute("SELECT version_num FROM control.alembic_version")
        } != {alembic_head()}:
            issues.append(f"Alembic revision is not at head ({alembic_head()})")

        keys = {table: set() for table in _KEYS}
        for table, kind, columns, target, target_columns in conn.execute(
            """
            SELECT ns.nspname || '.' || rel.relname, c.contype::text,
                (SELECT string_agg(a.attname, ', ' ORDER BY k.ord)
                 FROM unnest(c.conkey) WITH ORDINALITY AS k(attnum, ord)
                 JOIN pg_attribute a ON a.attrelid = rel.oid AND a.attnum = k.attnum),
                coalesce(fns.nspname || '.' || frel.relname, ''),
                coalesce((SELECT string_agg(a.attname, ', ' ORDER BY k.ord)
                          FROM unnest(c.confkey) WITH ORDINALITY AS k(attnum, ord)
                          JOIN pg_attribute a ON a.attrelid = frel.oid AND a.attnum = k.attnum),
                         '')
            FROM pg_constraint c
            JOIN pg_class rel ON rel.oid = c.conrelid
            JOIN pg_namespace ns ON ns.oid = rel.relnamespace
            LEFT JOIN pg_class frel ON frel.oid = c.confrelid
            LEFT JOIN pg_namespace fns ON fns.oid = frel.relnamespace
            WHERE c.contype IN ('p', 'f', 'u') AND c.convalidated
              AND ns.nspname || '.' || rel.relname = ANY(%s)
            """,
            (list(keys),),
        ):
            if columns.split(", ")[0] != "tenant_id" or (
                kind == "f" and target_columns.split(", ")[0] != "tenant_id"
            ):
                issues.append(f"{table} {kind} constraint lacks a tenant_id prefix: {columns}")
            keys[table].add((kind, columns, target, target_columns))
        for table, expected in _KEYS.items():
            for kind, columns, target, foreign in sorted(set(expected) - keys[table]):
                reference = f" -> {target}({foreign})" if target else ""
                issues.append(f"missing {table} {kind} constraint ({columns}){reference}")

        if not conn.execute(
            """
            SELECT 1 FROM pg_index i
            JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = i.indkey[0]
            WHERE i.indrelid = to_regclass('control.policies')
              AND i.indisunique AND i.indisvalid AND i.indnkeyatts = 1 AND a.attname = 'tenant_id'
              AND pg_get_expr(i.indpred, i.indrelid) IN ('active', '(active = true)')
            """
        ).fetchone():
            issues.append("missing unique active policy per tenant")
        audit_trigger = conn.execute(
            """
            SELECT p.prosrc FROM pg_trigger
            JOIN pg_proc p ON p.oid = tgfoid
            JOIN pg_language l ON l.oid = p.prolang AND l.lanname = 'plpgsql'
            WHERE tgrelid = to_regclass('control.audit_logs')
              AND tgfoid = to_regprocedure('control.prevent_audit_log_mutation()')
              AND tgname = 'audit_logs_append_only' AND tgenabled IN ('O', 'A')
              AND tgtype = 27 AND tgqual IS NULL
            """
        ).fetchone()
        if audit_trigger is None:
            issues.append("missing enabled BEFORE UPDATE OR DELETE audit trigger")
        elif " ".join(audit_trigger[0].split()) != (
            "BEGIN RAISE EXCEPTION 'control.audit_logs is append-only'; END;"
        ):
            issues.append("unexpected audit trigger function body")
        if (
            "control.tenants" in tables
            and not conn.execute(
                "SELECT 1 FROM control.tenants WHERE tenant_id = 'default'"
            ).fetchone()
        ):
            issues.append("missing default tenant")
        if (
            "control.policies" in tables
            and not conn.execute(
                """
            SELECT 1 FROM control.policies
            WHERE tenant_id = 'default' AND policy_version = 'v1-default' AND active
            """
            ).fetchone()
        ):
            issues.append("missing active v1-default policy")

    if issues:
        raise RuntimeError("Database baseline check failed:\n" + "\n".join(issues))
