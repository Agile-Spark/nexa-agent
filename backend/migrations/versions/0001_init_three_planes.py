"""Create the three business schemas and append-only audit table."""

import os
from pathlib import Path

from alembic import op

revision = "0001"
down_revision = None
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.get_bind().exec_driver_sql(
        (Path(__file__).resolve().parents[1] / "sql" / "three_planes.sql").read_text()
    )
    op.execute("REVOKE UPDATE, DELETE, TRUNCATE ON control.audit_logs FROM PUBLIC")
    role = os.getenv("NEXA_DB_APP_ROLE")
    if not role:
        return
    owner_access = (
        op.get_bind()
        .exec_driver_sql(
            """
            SELECT r.rolsuper OR pg_has_role(r.oid, c.relowner, 'MEMBER')
            FROM pg_roles r CROSS JOIN pg_class c
            WHERE r.rolname = %(role)s AND c.oid = 'control.audit_logs'::regclass
            """,
            {"role": role},
        )
        .scalar_one_or_none()
    )
    if owner_access is not None:
        if owner_access:
            raise RuntimeError(
                f"NEXA_DB_APP_ROLE {role!r} must not be a superuser, the owner of "
                "control.audit_logs, or a member of the owner role."
            )
        role_ident = op.get_bind().dialect.identifier_preparer.quote_identifier(role)
        for statement in (
            "GRANT USAGE ON SCHEMA control, knowledge, runtime TO {}",
            "GRANT SELECT ON ALL TABLES IN SCHEMA control TO {}",
            "GRANT INSERT, UPDATE ON control.principals, control.auth_sessions TO {}",
            "GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA knowledge, runtime TO {}",
            "REVOKE UPDATE, DELETE, TRUNCATE ON control.audit_logs FROM {}",
            "GRANT SELECT, INSERT ON control.audit_logs TO {}",
        ):
            op.get_bind().exec_driver_sql(
                statement.format(role_ident),
                execution_options={"no_parameters": True},
            )

        for privilege, expected in (
            ("UPDATE", False),
            ("DELETE", False),
            ("TRUNCATE", False),
            ("SELECT", True),
            ("INSERT", True),
        ):
            granted = (
                op.get_bind()
                .exec_driver_sql(
                    "SELECT has_table_privilege(%(role)s, 'control.audit_logs', %(privilege)s)",
                    {"role": role, "privilege": privilege},
                )
                .scalar_one()
            )
            if granted != expected:
                raise RuntimeError(
                    f"NEXA_DB_APP_ROLE {role!r}: expected {privilege} on control.audit_logs "
                    f"to be {expected}, got {granted}. Check ownership and inherited grants."
                )


def downgrade() -> None:
    raise NotImplementedError("Restoring an earlier schema requires a database backup.")
