from __future__ import annotations

import json
from unittest.mock import AsyncMock, Mock

import pytest

from nexa.contracts.errors import AuthorizationError, ResourceNotFoundError
from nexa.contracts.run import (
    RunRecord,
    RunSnapshot,
    RunStatus,
    ScenarioManifest,
    ScenarioOutcome,
    canonical_digest,
)
from nexa.contracts.security import PrincipalKind
from nexa.l2_application.execution import RunService
from nexa.l2_application.execution.session_service import SessionService


def _snapshot(scenario) -> RunSnapshot:
    digest = canonical_digest(scenario.manifest.document("scene", "1"))
    return RunSnapshot(
        "snap",
        "tenant",
        "run",
        "scene",
        "1",
        state_codec_version=scenario.manifest.state_codec_version,
        manifest_digest=digest,
    )


def _run(*, status=RunStatus.SUCCEEDED, checkpoint_id="ckpt") -> RunRecord:
    return RunRecord(
        tenant_id="tenant",
        run_id="run",
        principal_id="principal",
        status=status,
        session_id="session",
        checkpoint_id=checkpoint_id,
    )


@pytest.fixture
def replay_service():
    store = AsyncMock()
    store.acquire_lease = AsyncMock()
    store.renew_lease = AsyncMock()
    store.commit_transition = AsyncMock()
    store.record_approval_decision = AsyncMock()
    scenario = Mock(scene_version="1", manifest=ScenarioManifest("1", "1", "1"))
    scenario.advance = AsyncMock(
        return_value=ScenarioOutcome("succeeded", result_payload={"ok": 1})
    )
    relay = Mock()
    relay.notify_committed = AsyncMock()
    service = RunService(
        store, SessionService(store), relay, scenario_registry={"scene": {"1": scenario}}
    )
    store.get_run.return_value = _run()
    store.get_snapshot.return_value = _snapshot(scenario)
    store.list_unconsumed_signals.return_value = ()
    return service


def _assert_zero_writes(service: RunService) -> None:
    service.run_store.acquire_lease.assert_not_called()
    service.run_store.renew_lease.assert_not_called()
    service.run_store.commit_transition.assert_not_called()
    service.run_store.record_approval_decision.assert_not_called()
    service.event_relay.notify_committed.assert_not_called()


async def test_replay_offline_succeeded_is_zero_write(replay_service):
    outcome = ScenarioOutcome(
        "succeeded",
        result_payload={"ok": 1},
        finalize_success=AsyncMock(),
    )
    replay_service.scenario_registry["scene"]["1"].advance.return_value = outcome
    result = await replay_service.replay_offline("tenant", "run")
    assert result.outcome_kind == "succeeded"
    assert result.mode == "offline_replay"
    assert result.result_payload == {"ok": 1}
    outcome.finalize_success.assert_not_called()
    _assert_zero_writes(replay_service)
    context = replay_service.scenario_registry["scene"]["1"].advance.await_args.args[0]
    assert context.mode == "offline_replay"


async def test_replay_offline_wait_approval_reads_unconsumed_signal(replay_service):
    replay_service.run_store.get_run.return_value = _run(status=RunStatus.WAITING_APPROVAL)
    replay_service.scenario_registry["scene"]["1"].advance.return_value = ScenarioOutcome(
        "wait_approval"
    )
    result = await replay_service.replay_offline("tenant", "run")
    assert result.outcome_kind == "wait_approval"
    replay_service.run_store.list_unconsumed_signals.assert_awaited()
    _assert_zero_writes(replay_service)


async def test_replay_offline_blocked_version_skips_scenario(replay_service):
    replay_service.scenario_registry["scene"].pop("1")
    result = await replay_service.replay_offline("tenant", "run")
    assert result.outcome_kind == "blocked_version"
    assert result.blocked_reason == "scene_artifact_missing"
    _assert_zero_writes(replay_service)


async def test_replay_offline_disabled_principal_fails_closed(replay_service):
    control = AsyncMock()

    async def _passthrough(_tenant_id, fn):
        return await fn(control)

    control.run_in_control_write.side_effect = _passthrough
    control.get_scene_release.return_value = None
    control.get_kb_index_version.return_value = None
    control.get_principal.return_value = Mock(
        status="disabled",
        principal_kind=PrincipalKind.USER,
        roles=frozenset(),
        scopes=frozenset(),
        allowed_kb_ids=frozenset(),
    )
    replay_service.control_store = control
    result = await replay_service.replay_offline("tenant", "run")
    assert result.outcome_kind == "failed"
    assert result.error_code == AuthorizationError.code
    replay_service.scenario_registry["scene"]["1"].advance.assert_not_called()
    _assert_zero_writes(replay_service)


@pytest.mark.parametrize("missing", ["run", "snapshot"])
async def test_replay_offline_missing_run_or_snapshot(replay_service, missing):
    if missing == "run":
        replay_service.run_store.get_run.return_value = None
    else:
        replay_service.run_store.get_snapshot.return_value = None
    with pytest.raises(ResourceNotFoundError):
        await replay_service.replay_offline("tenant", "run")
    _assert_zero_writes(replay_service)


def test_cli_verify_db_baseline_and_offline_replay_parsing(monkeypatch, capsys):
    from entrypoints import cli

    monkeypatch.setattr(
        cli.NexaSettings, "from_env", lambda: cli.NexaSettings(database_url="postgresql://db")
    )
    monkeypatch.setattr("nexa.composition.wiring.verify_db_baseline", lambda url: None)
    monkeypatch.setattr("sys.argv", ["cli", "verify-db-baseline"])
    assert cli.main() == 0
    assert "Database baseline verified." in capsys.readouterr().out

    captured = {}

    async def fake_replay(
        settings, *, tenant_id, run_id, checkpoint_id=None, scenario_registry=None
    ):
        captured.update(
            tenant_id=tenant_id,
            run_id=run_id,
            checkpoint_id=checkpoint_id,
            url=settings.database_url,
        )
        return {"mode": "offline_replay", "outcome_kind": "succeeded"}

    monkeypatch.setattr(cli, "run_offline_replay", fake_replay)
    monkeypatch.setattr(
        "sys.argv",
        ["cli", "offline-replay", "--tenant-id", "t1", "--run-id", "r1", "--checkpoint-id", "c1"],
    )
    assert cli.main() == 0
    payload = json.loads(capsys.readouterr().out)
    assert payload["mode"] == "offline_replay"
    assert captured == {
        "tenant_id": "t1",
        "run_id": "r1",
        "checkpoint_id": "c1",
        "url": "postgresql://db",
    }


def test_cli_offline_replay_missing_database_url(monkeypatch):
    from entrypoints import cli

    monkeypatch.setattr(cli.NexaSettings, "from_env", lambda: cli.NexaSettings(database_url=None))
    monkeypatch.setattr(
        "sys.argv", ["cli", "offline-replay", "--tenant-id", "t1", "--run-id", "r1"]
    )
    with pytest.raises(SystemExit) as exc:
        cli.main()
    assert exc.value.code == 1


def test_cli_offline_replay_missing_run_returns_one(monkeypatch, capsys):
    from entrypoints import cli

    async def boom(*args, **kwargs):
        raise ResourceNotFoundError("run or snapshot not found")

    monkeypatch.setattr(
        cli.NexaSettings,
        "from_env",
        lambda: cli.NexaSettings(database_url="postgresql://db"),
    )
    monkeypatch.setattr(cli, "run_offline_replay", boom)
    monkeypatch.setattr(
        "sys.argv",
        ["cli", "offline-replay", "--tenant-id", "t1", "--run-id", "missing"],
    )
    assert cli.main() == 1
    assert "run or snapshot not found" in capsys.readouterr().err
