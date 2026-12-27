from pathlib import Path

from alembic import command
from alembic.config import Config
from alembic.script import ScriptDirectory

_CONFIG = Path(__file__).resolve().parents[4] / "alembic.ini"


def alembic_config() -> Config:
    return Config(str(_CONFIG))


def upgrade_db(database_url: str, *, legacy_schema: str | None = None) -> None:
    config = alembic_config()
    config.attributes.update(database_url=database_url, legacy_schema=legacy_schema)
    command.upgrade(config, "head")


def alembic_head() -> str | None:
    return ScriptDirectory.from_config(alembic_config()).get_current_head()
