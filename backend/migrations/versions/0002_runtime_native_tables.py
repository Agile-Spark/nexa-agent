"""Install the locked LangGraph and Procrastinate schemas in runtime."""

import os
from pathlib import Path

from alembic import op

revision = "0002"
down_revision = "0001"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute("SET LOCAL search_path TO runtime, public")
    source = Path(__file__).resolve().parents[1] / "sql"
    conn = op.get_bind().execution_options(no_parameters=True)
    for filename in ("langgraph_checkpoint_postgres_3_3_0.sql", "procrastinate_3_12_0.sql"):
        conn.exec_driver_sql((source / filename).read_text())

    role = os.getenv("NEXA_DB_APP_ROLE")
    if (
        role
        and op.get_bind()
        .exec_driver_sql("SELECT 1 FROM pg_roles WHERE rolname = %(role)s", {"role": role})
        .scalar()
    ):
        for statement in (
            "GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA runtime TO {}",
            "GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA runtime TO {}",
        ):
            conn.exec_driver_sql(
                statement.format(conn.dialect.identifier_preparer.quote_identifier(role)),
            )


def downgrade() -> None:
    raise NotImplementedError("Restoring an earlier schema requires a database backup.")
