# ruff: noqa: E501,E701,E702,F401,I001
"""Add an index for unpublished runtime events."""

from alembic import op

revision = "0004"
down_revision = "0003"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute(
        "CREATE INDEX IF NOT EXISTS run_events_unpublished_idx ON runtime.run_events (created_at, tenant_id, run_id, seq) WHERE published_at IS NULL AND dead_lettered_at IS NULL"
    )


def downgrade() -> None:
    op.execute("DROP INDEX IF EXISTS runtime.run_events_unpublished_idx")
