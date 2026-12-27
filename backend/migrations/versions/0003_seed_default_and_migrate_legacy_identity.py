"""Seed the default tenant and copy legacy accounts and sessions."""

import json
import os

from alembic import op

revision = "0003"
down_revision = "0002"
branch_labels = None
depends_on = None

ROLE_SCOPES = {
    "employee": ["chat:read", "chat:write", "runs:read", "runs:write"],
    "admin": [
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
    ],
}


def upgrade() -> None:
    conn = op.get_bind()
    op.execute("""
        INSERT INTO control.tenants (tenant_id, name) VALUES ('default', 'Default Tenant')
        ON CONFLICT (tenant_id) DO NOTHING
        """)
    rules = [
        {
            "id": "admin-api",
            "effect": "allow",
            "roles": ["admin"],
            "actions": ["admin:access"],
            "resources": ["api:admin"],
        },
        *(
            {
                "id": f"{role}-{scope}",
                "effect": "allow",
                "roles": [role],
                "scopes": [scope],
                "actions": [scope],
                "resources": ["*"],
                "conditions": {"owner_only": True}
                if role == "employee" and scope.startswith("runs:")
                else {},
            }
            for role, scopes in ROLE_SCOPES.items()
            for scope in scopes
        ),
    ]
    conn.exec_driver_sql(
        """
        INSERT INTO control.policies (tenant_id, policy_version, rules_jsonb, active)
        VALUES ('default', 'v1-default', %(rules)s::jsonb, TRUE)
        ON CONFLICT DO NOTHING
        """,
        {
            "rules": json.dumps(
                {"default_effect": "deny", "role_scopes": ROLE_SCOPES, "rules": rules}
            )
        },
    )

    legacy = op.get_context().config.attributes.get("legacy_schema") or os.getenv(
        "NEXA_LEGACY_SCHEMA", "ingest_bge_m3_1024"
    )
    if legacy in {"control", "knowledge", "runtime"}:
        raise ValueError("NEXA_LEGACY_SCHEMA must name the legacy schema.")
    quote = conn.dialect.identifier_preparer.quote_identifier
    users = f"{quote(legacy)}.users"
    sessions = f"{quote(legacy)}.auth_sessions"
    if not conn.exec_driver_sql("SELECT to_regclass(%(name)s)", {"name": users}).scalar():
        return
    conn.exec_driver_sql(
        f"""
        INSERT INTO control.principals (
            tenant_id, principal_id, username, username_key, password_hash,
            roles, scopes, status, created_at, updated_at
        )
        SELECT 'default', id::text, username, username_key, password_hash, ARRAY[role],
               CASE WHEN role = 'admin' THEN %(admin)s::text[] ELSE %(employee)s::text[] END,
               CASE WHEN enabled THEN 'active' ELSE 'disabled' END, created_at, updated_at
        FROM {users.replace("%", "%%")}
        ON CONFLICT (tenant_id, principal_id) DO NOTHING
        """,
        ROLE_SCOPES,
    )
    if conn.exec_driver_sql("SELECT to_regclass(%(name)s)", {"name": sessions}).scalar():
        conn.exec_driver_sql(
            f"""
            INSERT INTO control.auth_sessions AS current (
                tenant_id, token_digest, principal_id, csrf_token,
                created_at, last_seen_at, expires_at, revoked_at
            )
            SELECT 'default', token_digest, user_id::text, csrf_token,
                   created_at, last_seen_at, expires_at, revoked_at
            FROM {sessions.replace("%", "%%")}
            ON CONFLICT (tenant_id, token_digest) DO UPDATE SET revoked_at = excluded.revoked_at
            WHERE current.principal_id = excluded.principal_id
              AND current.revoked_at IS NULL AND excluded.revoked_at IS NOT NULL
            """
        )


def downgrade() -> None:
    raise NotImplementedError("Restoring legacy identity requires a database backup.")
