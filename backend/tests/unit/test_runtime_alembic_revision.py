import pytest

from nexa.l6_adapters.db import alembic_runner


def test_embedded_control_revision_matches_migration_head():
    assert alembic_runner._EMBEDDED_CONTROL_REVISION == alembic_runner.alembic_head()
    assert alembic_runner.required_control_revision() == alembic_runner.alembic_head()


def test_required_revision_in_runtime_image_without_alembic_config(monkeypatch, tmp_path):
    monkeypatch.setattr(alembic_runner, "_CONFIG", tmp_path / "alembic.ini")
    assert alembic_runner.required_control_revision() == "0005"


def test_configured_alembic_with_empty_revisions_fails_closed(monkeypatch, tmp_path):
    (tmp_path / "migrations" / "versions").mkdir(parents=True)
    config = tmp_path / "alembic.ini"
    config.write_text("[alembic]\nscript_location = %(here)s/migrations\n")
    monkeypatch.setattr(alembic_runner, "_CONFIG", config)
    assert alembic_runner.alembic_head() is None
    with pytest.raises(RuntimeError, match="no migration head"):
        alembic_runner.required_control_revision()
