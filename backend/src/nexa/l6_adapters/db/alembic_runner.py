from pathlib import Path

from alembic import command
from alembic.config import Config
from alembic.script import ScriptDirectory
from alembic.util import CommandError
from psycopg import Connection

_CONFIG = Path(__file__).resolve().parents[4] / "alembic.ini"
# The deployed API image ships src/ only. Keep this in sync with the migration head.
_EMBEDDED_CONTROL_REVISION = "0005"


def alembic_config() -> Config:
    return Config(str(_CONFIG))


def upgrade_db(database_url: str, *, legacy_schema: str | None = None) -> None:
    config = alembic_config()
    config.attributes.update(database_url=database_url, legacy_schema=legacy_schema)
    command.upgrade(config, "head")


def require_alembic_head(conn: Connection) -> None:
    (ready,) = conn.execute("""
        SELECT to_regclass('control.alembic_version') IS NOT NULL
           AND to_regclass('control.tenants') IS NOT NULL
           AND to_regclass('control.principals') IS NOT NULL
           AND to_regclass('control.auth_sessions') IS NOT NULL
           AND to_regclass('control.policies') IS NOT NULL
           AND to_regclass('control.audit_logs') IS NOT NULL
           AND to_regclass('runtime.runs') IS NOT NULL
           AND to_regclass('runtime.run_events') IS NOT NULL
        """).fetchone()
    required = required_control_revision()
    if not ready or conn.execute("SELECT version_num FROM control.alembic_version").fetchall() != [
        (required,)
    ]:
        raise RuntimeError(
            "Control schema is not ready. Stop the legacy API and run "
            "`cd backend && uv run alembic upgrade head` before starting the admin API."
        )


def alembic_head() -> str | None:
    return ScriptDirectory.from_config(alembic_config()).get_current_head()


def required_control_revision() -> str:
    if not _CONFIG.is_file():
        return _EMBEDDED_CONTROL_REVISION
    try:
        head = alembic_head()
    except CommandError as exc:
        raise RuntimeError("Unable to resolve the configured Alembic migration head") from exc
    if not head:
        raise RuntimeError("Alembic configuration has no migration head")
    return head
