from __future__ import annotations

import json
import os
import subprocess
import sys
from decimal import Decimal
from pathlib import Path
from types import MappingProxyType
from unittest.mock import AsyncMock, Mock

import pytest

from nexa.composition.wiring import _jsonable_replay
from nexa.contracts.errors import (
    AuthorizationError,
    ControlStoreUnavailableError,
    KnowledgeStoreUnavailableError,
    ReplayBlocked,
    ResourceNotFoundError,
)
from nexa.contracts.run import (
    OfflineReplayResult,
    ResumeSignal,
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

BACKEND = Path(__file__).resolve().parents[2]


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
        store,
        SessionService(store),
        relay,
        scenario_registry={"scene": {"1": scenario}},
        offline_replay=True,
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


async def test_replay_offline_rejects_live_assembly(replay_service):
    replay_service.offline_replay = False
    with pytest.raises(ReplayBlocked):
        await replay_service.replay_offline("tenant", "run")
    replay_service.scenario_registry["scene"]["1"].advance.assert_not_called()
    _assert_zero_writes(replay_service)


async def test_replay_offline_keeps_business_failed_report(replay_service):
    replay_service.scenario_registry["scene"]["1"].advance.return_value = ScenarioOutcome(
        "failed", error_code=AuthorizationError.code
    )
    result = await replay_service.replay_offline("tenant", "run")
    assert result.outcome_kind == "failed"
    assert result.error_code == AuthorizationError.code
    _assert_zero_writes(replay_service)


@pytest.mark.parametrize("checkpoint_id", [None, "ckpt"])
async def test_replay_offline_failed_terminal_still_checks_scene_and_principal(
    replay_service, checkpoint_id
):
    replay_service.run_store.get_run.return_value = _run(status=RunStatus.FAILED)
    replay_service.run_store.list_events_after = AsyncMock(return_value=())
    scenario = replay_service.scenario_registry["scene"].pop("1")
    missing = await replay_service.replay_offline("tenant", "run", checkpoint_id=checkpoint_id)
    assert missing.outcome_kind == "blocked_version"
    assert missing.blocked_reason == "scene_artifact_missing"
    scenario.advance.assert_not_called()

    replay_service.scenario_registry["scene"]["1"] = scenario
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
    disabled = await replay_service.replay_offline("tenant", "run", checkpoint_id=checkpoint_id)
    assert disabled.outcome_kind == "failed"
    assert disabled.error_code == AuthorizationError.code
    scenario.advance.assert_not_called()
    _assert_zero_writes(replay_service)


@pytest.mark.parametrize("checkpoint_id", [None, "ckpt"])
async def test_replay_offline_failed_terminal_reexecutes_existing_scene(
    replay_service, checkpoint_id
):
    replay_service.run_store.get_run.return_value = _run(status=RunStatus.FAILED)
    replay_service.run_store.list_events_after = AsyncMock(
        return_value=(
            Mock(
                event_type="run.failed",
                payload={"error_code": "approval_mismatch"},
                seq=1,
            ),
        )
    )
    replay_service.scenario_registry["scene"]["1"].advance.return_value = ScenarioOutcome(
        "wait_approval"
    )
    result = await replay_service.replay_offline("tenant", "run", checkpoint_id=checkpoint_id)
    assert result.source_status is RunStatus.FAILED
    assert result.outcome_kind == "wait_approval"
    replay_service.scenario_registry["scene"]["1"].advance.assert_awaited()
    _assert_zero_writes(replay_service)


@pytest.mark.parametrize("checkpoint_id", [None, "ckpt"])
async def test_replay_offline_failed_terminal_honors_explicit_signal(replay_service, checkpoint_id):
    replay_service.run_store.get_run.return_value = _run(status=RunStatus.FAILED)
    signal = ResumeSignal("sig-1", "approval", "interrupt-1", {"decision": "approved"})
    replay_service.scenario_registry["scene"]["1"].advance.return_value = ScenarioOutcome(
        "succeeded", result_payload={"ok": 1}
    )
    result = await replay_service.replay_offline(
        "tenant", "run", checkpoint_id=checkpoint_id, signal=signal
    )
    assert result.outcome_kind == "succeeded"
    assert result.result_payload == {"ok": 1}
    replay_service.scenario_registry["scene"]["1"].advance.assert_awaited()
    _assert_zero_writes(replay_service)


@pytest.mark.parametrize(
    ("error_code", "exc_type"),
    [
        (ReplayBlocked.code, ReplayBlocked),
        (ControlStoreUnavailableError.code, ControlStoreUnavailableError),
        (KnowledgeStoreUnavailableError.code, KnowledgeStoreUnavailableError),
    ],
)
async def test_replay_offline_reraises_blocked_and_store_failures(
    replay_service, error_code, exc_type
):
    replay_service.scenario_registry["scene"]["1"].advance.return_value = ScenarioOutcome(
        "failed", error_code=error_code
    )
    with pytest.raises(exc_type):
        await replay_service.replay_offline("tenant", "run")
    _assert_zero_writes(replay_service)


@pytest.mark.parametrize(
    ("error_code", "exc_type"),
    [
        (ReplayBlocked.code, ReplayBlocked),
        (ControlStoreUnavailableError.code, ControlStoreUnavailableError),
        (KnowledgeStoreUnavailableError.code, KnowledgeStoreUnavailableError),
    ],
)
async def test_replay_offline_failed_existing_scene_reraises_replay_errors(
    replay_service, error_code, exc_type
):
    replay_service.run_store.get_run.return_value = _run(status=RunStatus.FAILED)
    replay_service.run_store.list_events_after = AsyncMock(
        return_value=(
            Mock(
                event_type="run.failed",
                payload={"error_code": "approval_mismatch"},
                seq=1,
            ),
        )
    )
    replay_service.scenario_registry["scene"]["1"].advance.return_value = ScenarioOutcome(
        "failed", error_code=error_code
    )
    with pytest.raises(exc_type):
        await replay_service.replay_offline("tenant", "run")
    _assert_zero_writes(replay_service)


def test_jsonable_replay_converts_mapping_proxy():
    result = OfflineReplayResult(
        tenant_id="tenant",
        run_id="run",
        snapshot_id="snap",
        scene_id="scene",
        scene_version="1",
        manifest_digest="digest",
        mode="offline_replay",
        source_status=RunStatus.SUCCEEDED,
        outcome_kind="succeeded",
        result_payload=MappingProxyType({"ok": 1, "nested": MappingProxyType({"x": "y"})}),
    )
    payload = _jsonable_replay(result)
    assert payload["result_payload"] == {"ok": 1, "nested": {"x": "y"}}
    assert payload["source_status"] == "succeeded"
    json.dumps(payload, allow_nan=False)


def test_jsonable_replay_rejects_non_string_keys_and_plain_value_objects():
    with pytest.raises(TypeError, match="keys must be strings"):
        _jsonable_replay({1: "first", "1": "second"})

    class HasValue:
        value = "scalar"

    with pytest.raises(TypeError):
        json.dumps(_jsonable_replay({"item": HasValue()}), allow_nan=False)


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


def test_cli_offline_replay_blank_database_url(monkeypatch):
    from entrypoints import cli

    monkeypatch.setattr(cli.NexaSettings, "from_env", lambda: cli.NexaSettings(database_url="   "))
    monkeypatch.setattr(
        "sys.argv", ["cli", "offline-replay", "--tenant-id", "t1", "--run-id", "r1"]
    )
    with pytest.raises(SystemExit) as exc:
        cli.main()
    assert exc.value.code == 1


def test_cli_offline_replay_invalid_settings_are_readable(monkeypatch, capsys):
    from entrypoints import cli

    def boom():
        raise ValueError("could not convert string to float: 'nope'")

    monkeypatch.setattr(cli.NexaSettings, "from_env", boom)
    monkeypatch.setattr(
        "sys.argv", ["cli", "offline-replay", "--tenant-id", "t1", "--run-id", "r1"]
    )
    assert cli.main() == 1
    err = capsys.readouterr().err
    assert "could not convert string to float" in err
    assert "Traceback" not in err


@pytest.mark.parametrize("report", [{"amount": Decimal("1.5")}, {"score": float("nan")}])
def test_cli_offline_replay_rejects_non_json_before_stdout(monkeypatch, capsys, report):
    from entrypoints import cli

    async def fake_replay(*args, **kwargs):
        return report

    monkeypatch.setattr(
        cli.NexaSettings, "from_env", lambda: cli.NexaSettings(database_url="postgresql://db")
    )
    monkeypatch.setattr(cli, "run_offline_replay", fake_replay)
    monkeypatch.setattr(
        "sys.argv", ["cli", "offline-replay", "--tenant-id", "t1", "--run-id", "r1"]
    )
    assert cli.main() == 1
    captured = capsys.readouterr()
    assert captured.out == ""
    assert captured.err


def test_cli_offline_replay_rejects_unpaired_surrogate_before_stdout(monkeypatch, capsys):
    from entrypoints import cli

    async def fake_replay(*args, **kwargs):
        return {"answer": "\ud800"}

    monkeypatch.setattr(
        cli.NexaSettings, "from_env", lambda: cli.NexaSettings(database_url="postgresql://db")
    )
    monkeypatch.setattr(cli, "run_offline_replay", fake_replay)
    monkeypatch.setattr(
        "sys.argv", ["cli", "offline-replay", "--tenant-id", "t1", "--run-id", "r1"]
    )
    assert cli.main() == 1
    captured = capsys.readouterr()
    assert captured.out == ""
    assert captured.err


def test_cli_verify_db_baseline_keeps_legacy_argument_exits(monkeypatch, capsys):
    from entrypoints import cli

    monkeypatch.setattr(
        cli.NexaSettings, "from_env", lambda: cli.NexaSettings(database_url="postgresql://db")
    )
    monkeypatch.setattr("nexa.composition.wiring.verify_db_baseline", lambda url: None)
    monkeypatch.setattr("sys.argv", ["cli", "verify-db-baseline", "--"])
    assert cli.main() == 0
    assert "Database baseline verified." in capsys.readouterr().out

    monkeypatch.setattr("sys.argv", ["cli", "verify-db-baseline", "--bad"])
    assert cli.main() == 2


def test_cli_offline_replay_business_failed_exits_zero(monkeypatch, capsys):
    from entrypoints import cli

    async def fake_replay(*args, **kwargs):
        return {
            "mode": "offline_replay",
            "outcome_kind": "failed",
            "error_code": "authorization_error",
        }

    monkeypatch.setattr(
        cli.NexaSettings, "from_env", lambda: cli.NexaSettings(database_url="postgresql://db")
    )
    monkeypatch.setattr(cli, "run_offline_replay", fake_replay)
    monkeypatch.setattr(
        "sys.argv", ["cli", "offline-replay", "--tenant-id", "t1", "--run-id", "r1"]
    )
    assert cli.main() == 0
    payload = json.loads(capsys.readouterr().out)
    assert payload["outcome_kind"] == "failed"


def test_cli_offline_replay_replay_blocked_exits_one(monkeypatch, capsys):
    from entrypoints import cli

    async def boom(*args, **kwargs):
        raise ReplayBlocked("offline replay is blocked")

    monkeypatch.setattr(
        cli.NexaSettings, "from_env", lambda: cli.NexaSettings(database_url="postgresql://db")
    )
    monkeypatch.setattr(cli, "run_offline_replay", boom)
    monkeypatch.setattr(
        "sys.argv", ["cli", "offline-replay", "--tenant-id", "t1", "--run-id", "r1"]
    )
    assert cli.main() == 1
    assert "offline replay is blocked" in capsys.readouterr().err


def test_cli_missing_run_id_subprocess_exits_one():
    env = os.environ.copy()
    env["DATABASE_URL"] = "postgresql://db"
    env["LANGSMITH_TRACING"] = "false"
    result = subprocess.run(
        [sys.executable, "-m", "entrypoints.cli", "offline-replay", "--tenant-id", "t1"],
        cwd=BACKEND,
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 1
    assert result.stdout == ""
    assert result.stderr


def test_cli_blank_database_url_subprocess_exits_one():
    env = os.environ.copy()
    env["DATABASE_URL"] = "   "
    env["LANGSMITH_TRACING"] = "false"
    result = subprocess.run(
        [
            sys.executable,
            "-m",
            "entrypoints.cli",
            "offline-replay",
            "--tenant-id",
            "t1",
            "--run-id",
            "r1",
        ],
        cwd=BACKEND,
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 1
    assert "DATABASE_URL" in result.stderr
    assert result.stdout == ""


def test_cli_invalid_runtime_setting_subprocess_is_readable():
    env = os.environ.copy()
    env["DATABASE_URL"] = "postgresql://db"
    env["NEXA_RUN_LEASE_TTL_SECONDS"] = "nope"
    env["LANGSMITH_TRACING"] = "false"
    result = subprocess.run(
        [
            sys.executable,
            "-m",
            "entrypoints.cli",
            "offline-replay",
            "--tenant-id",
            "t1",
            "--run-id",
            "r1",
        ],
        cwd=BACKEND,
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 1
    assert "Traceback" not in result.stderr
    assert result.stderr
    assert result.stdout == ""
