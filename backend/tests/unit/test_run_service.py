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
