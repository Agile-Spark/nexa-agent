from datetime import UTC, datetime
from unittest.mock import AsyncMock, Mock

import pytest

from nexa.contracts.ports.runstore import RunStorePort
from nexa.contracts.run import ScenarioManifest, canonical_digest, validate_json_input
from nexa.contracts.security import SecurityContext
from nexa.l2_application.execution import RunService
from nexa.l2_application.execution.session_service import SessionService


@pytest.fixture
def run_service():
    store = AsyncMock(spec=RunStorePort)
    store.create_run_with_snapshot.return_value = Mock(created=False)
    scenario = Mock(scene_version="1", manifest=ScenarioManifest("1", "1", "1"))
    return RunService(
        store, SessionService(store), Mock(), scenario_registry={"scene": {"1": scenario}}
    )


@pytest.fixture
def security_context():
    now = datetime.now(UTC)
    return SecurityContext(
        "tenant", "principal", "actor", frozenset(), frozenset(), frozenset(), "request", now, now
    )


@pytest.mark.parametrize("container_type", [dict, list])
def test_run_input_rejects_cycles_before_suspending(run_service, security_context, container_type):
    cycle = container_type()
    if isinstance(cycle, dict):
        cycle["self"] = cycle
        payload = cycle
    else:
        cycle.append(cycle)
        payload = {"nested": cycle}

    with pytest.raises(ValueError, match="circular references"):
        validate_json_input(payload)
    with pytest.raises(ValueError, match="circular references"):
        canonical_digest(payload)
    with pytest.raises(ValueError, match="circular references"):
        run_service.create_run(security_context, scene_id="scene", input_payload=payload).send(None)
    run_service.run_store.create_run_with_snapshot.assert_not_awaited()


async def test_run_input_accepts_and_copies_shared_containers(run_service, security_context):
    shared = [{"text": "original"}]
    payload = {"first": shared, "second": {"nested": shared}}
    validate_json_input(payload)
    await run_service.create_run(security_context, scene_id="scene", input_payload=payload)
    args = run_service.run_store.create_run_with_snapshot.await_args
    copied = args.kwargs["snapshot"].input_payload
    assert copied == payload
    shared[0]["text"] = "changed"
    assert copied["first"] == copied["second"]["nested"] == [{"text": "original"}]


@pytest.mark.parametrize("state", ["active", "missing", "disabled", "store_failure"])
async def test_resume_loads_current_principal_before_entering_scenario(run_service, state):
    from nexa.contracts.errors import ControlStoreUnavailableError
    from nexa.contracts.run import RunRecord, RunSnapshot, RunStatus, ScenarioOutcome
    from nexa.contracts.security import PrincipalKind

    service = run_service
    scenario = service.scenario_registry["scene"]["1"]
    scenario.advance = AsyncMock(return_value=ScenarioOutcome("succeeded"))
    snapshot = RunSnapshot(
        "snap",
        "tenant",
        "run",
        "scene",
        "1",
        manifest_digest=canonical_digest(scenario.manifest.document("scene", "1")),
    )
    run = RunRecord(
        tenant_id="tenant",
        run_id="run",
        principal_id="principal",
        status=RunStatus.RUNNING,
        session_id="session",
        state_version=5,
        fencing_token=4,
        checkpoint_id="prior",
    )
    service.run_store.get_snapshot.return_value = snapshot
    service.run_store.list_unconsumed_signals.return_value = ()
    control = AsyncMock()
    service.control_store = control
    control.get_principal.return_value = (
        None
        if state == "missing"
        else Mock(
            status=state,
            principal_kind=PrincipalKind.SERVICE,
            roles=frozenset({"team"}),
            scopes=frozenset({"read"}),
            allowed_kb_ids=frozenset({"assigned"}),
        )
    )
    if state == "store_failure":
        control.get_principal.side_effect = ControlStoreUnavailableError("unavailable")
        with pytest.raises(ControlStoreUnavailableError):
            await service._prepare_transition(run, "owner")
        scenario.advance.assert_not_awaited()
    else:
        command = await service._prepare_transition(run, "owner")
        assert (command.expected_state_version, command.lease_owner, command.fencing_token) == (
            5,
            "owner",
            4,
        )
        if state == "active":
            context, checkpoint, _ = scenario.advance.await_args.args
            assert context.mode == "resume" and checkpoint == "prior"
            assert context.security.principal_kind is PrincipalKind.SERVICE
            assert context.security.roles == {"team"}
            assert context.security.scopes == {"read"}
            assert context.security.allowed_kb_ids == {"assigned"}
        else:
            scenario.advance.assert_not_awaited()
            assert command.next_status is RunStatus.FAILED
            assert command.candidate_events[0].payload == {"error_code": "authorization_error"}
    control.get_principal.assert_awaited_once_with("tenant", "principal")
