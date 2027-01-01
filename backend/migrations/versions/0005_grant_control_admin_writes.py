"""Grant control-plane admin write privileges without schema changes."""

import os

from alembic import op

revision = "0005"
down_revision = "0004"
branch_labels = None
depends_on = None

_TABLES = (
    "control.scene_releases",
    "control.kbs",
    "control.kb_index_versions",
)


def _app_role():
    role = os.getenv("NEXA_DB_APP_ROLE")
    if not role:
        return None
    bind = op.get_bind()
    owner_access = bind.exec_driver_sql(
        """
        SELECT r.rolsuper OR pg_has_role(r.oid, c.relowner, 'MEMBER')
        FROM pg_roles r CROSS JOIN pg_class c
        WHERE r.rolname = %(role)s AND c.oid = 'control.audit_logs'::regclass
        """,
        {"role": role},
    ).scalar_one_or_none()
    if owner_access is None:
        return None
    if owner_access:
        raise RuntimeError(
            f"NEXA_DB_APP_ROLE {role!r} must not be a superuser, the owner of "
            "control.audit_logs, or a member of the owner role."
        )
    return role, bind.dialect.identifier_preparer.quote_identifier(role)


def _assert_privilege(role: str, table: str, privilege: str, expected: bool) -> None:
    granted = (
        op.get_bind()
        .exec_driver_sql(
            "SELECT has_table_privilege(%(role)s, %(table)s, %(privilege)s)",
            {"role": role, "table": table, "privilege": privilege},
        )
        .scalar_one()
    )
    if granted != expected:
        raise RuntimeError(
            f"NEXA_DB_APP_ROLE {role!r}: expected {privilege} on {table} "
            f"to be {expected}, got {granted}."
        )


def upgrade() -> None:
    resolved = _app_role()
    if resolved is None:
        return
    role, role_ident = resolved
    op.get_bind().exec_driver_sql(
        "GRANT INSERT, UPDATE ON control.scene_releases, control.kbs, "
        f"control.kb_index_versions TO {role_ident}",
        execution_options={"no_parameters": True},
    )
    # FOR SHARE on control.policies requires UPDATE; grant only updated_at so
    # the app role can lock the active policy row without rewriting rules.
    op.get_bind().exec_driver_sql(
        f"GRANT UPDATE (updated_at) ON control.policies TO {role_ident}",
        execution_options={"no_parameters": True},
    )
    for table in _TABLES:
        for privilege, expected in (
            ("SELECT", True),
            ("INSERT", True),
            ("UPDATE", True),
            ("DELETE", False),
        ):
            _assert_privilege(role, table, privilege, expected)
    for privilege, expected in (
        ("SELECT", True),
        ("INSERT", True),
        ("UPDATE", False),
        ("DELETE", False),
        ("TRUNCATE", False),
    ):
        _assert_privilege(role, "control.audit_logs", privilege, expected)


def downgrade() -> None:
    resolved = _app_role()
    if resolved is None:
        return
    _, role_ident = resolved
    op.get_bind().exec_driver_sql(
        "REVOKE INSERT, UPDATE ON control.scene_releases, control.kbs, "
        f"control.kb_index_versions FROM {role_ident}",
        execution_options={"no_parameters": True},
    )
    op.get_bind().exec_driver_sql(
        f"REVOKE UPDATE (updated_at) ON control.policies FROM {role_ident}",
        execution_options={"no_parameters": True},
    )
