from datetime import UTC, datetime
from unittest.mock import AsyncMock, Mock

import pytest

from nexa.contracts.control import KBIndexVersionRecord, SceneReleaseRecord
from nexa.contracts.errors import AuthorizationError, ControlStoreUnavailableError, VersionConflict
from nexa.contracts.ports.control import AuditLogPort, ControlStorePort
from nexa.contracts.ports.runstore import RunStorePort
from nexa.contracts.run import (
    ApprovalDraft,
    LeaseToken,
    ResumeSignal,
    RunRecord,
    RunSnapshot,
    RunStatus,
    ScenarioManifest,
    ScenarioOutcome,
    canonical_digest,
    validate_json_input,
)
from nexa.contracts.security import PrincipalKind, SecurityContext
from nexa.contracts.tool import ApprovalRecord, ApprovalView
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
        state_codec_version=scenario.manifest.state_codec_version,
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

    async def _passthrough(_tenant_id, fn):
        return await fn(control)

    control.run_in_control_write.side_effect = _passthrough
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
    expected_loads = 2 if state == "active" else 1
    assert control.get_principal.await_count == expected_loads
    control.get_principal.assert_awaited_with("tenant", "principal")


def _now():
    return datetime.now(UTC)


def _release(scene_version: str, status: str, *, scene_id: str = "scene") -> SceneReleaseRecord:
    now = _now()
    return SceneReleaseRecord(
        "tenant", scene_id, scene_version, {"scene_id": scene_id}, status, now, now
    )


def _index(
    status: str, *, kb_id: str = "default", index_version: str = "v1"
) -> KBIndexVersionRecord:
    now = _now()
    return KBIndexVersionRecord("tenant", kb_id, index_version, "fake", 1024, status, now, now)


def _gated_service(*, versions=("1",), index_versions=None, default_kb_id=None):
    store = AsyncMock(spec=RunStorePort)
    store.create_run_with_snapshot.return_value = Mock(created=False)
    store.replay_run.return_value = None
    registry = {
        "scene": {
            version: Mock(
                scene_version=version,
                manifest=ScenarioManifest("1", "1", "1", index_versions=index_versions or {}),
            )
            for version in versions
        }
    }
    control = AsyncMock(spec=ControlStorePort)
    control.get_scene_release.return_value = None
    control.list_scene_releases.return_value = ()
    control.get_kb_index_version.return_value = None

    async def _passthrough(_tenant_id, fn):
        return await fn(control)

    control.run_in_control_write.side_effect = _passthrough
    service = RunService(
        store,
        SessionService(store),
        Mock(),
        scenario_registry=registry,
        control_store=control,
        default_kb_id=default_kb_id,
    )
    return service, control


async def test_create_run_allows_missing_control_records(security_context):
    service, _control = _gated_service()
    await service.create_run(security_context, scene_id="scene", input_payload={"ok": True})
    service.run_store.create_run_with_snapshot.assert_awaited()


@pytest.mark.parametrize("status", ["draft", "retiring", "retired"])
async def test_create_run_rejects_non_active_scene_release(security_context, status):
    service, control = _gated_service()
    control.get_scene_release.return_value = _release("1", status)
    with pytest.raises(VersionConflict):
        await service.create_run(
            security_context, scene_id="scene", scene_version="1", input_payload={}
        )
    service.run_store.create_run_with_snapshot.assert_not_awaited()


async def test_create_run_selects_latest_active_release(security_context):
    service, control = _gated_service(versions=("1", "2"))
    control.list_scene_releases.return_value = (
        _release("2", "active"),
        _release("1", "retiring"),
    )
    await service.create_run(security_context, scene_id="scene", input_payload={})
    snapshot = service.run_store.create_run_with_snapshot.await_args.kwargs["snapshot"]
    assert snapshot.scene_version == "2"


async def test_create_run_rejects_when_no_active_release(security_context):
    service, control = _gated_service(versions=("1", "2"))
    control.list_scene_releases.return_value = (
        _release("2", "retiring"),
        _release("1", "retired"),
    )
    with pytest.raises(VersionConflict):
        await service.create_run(security_context, scene_id="scene", input_payload={})
    service.run_store.create_run_with_snapshot.assert_not_awaited()


@pytest.mark.parametrize("status", ["building", "retiring", "retired"])
@pytest.mark.parametrize(
    ("default_kb_id", "kb_id"),
    [(None, "default"), ("company-policy", "company-policy")],
)
async def test_create_run_rejects_non_active_index_version(
    security_context, status, default_kb_id, kb_id
):
    service, control = _gated_service(index_versions={"default": "v1"}, default_kb_id=default_kb_id)
    control.get_kb_index_version.return_value = _index(status, kb_id=kb_id)
    with pytest.raises(VersionConflict):
        await service.create_run(security_context, scene_id="scene", input_payload={})
    control.get_kb_index_version.assert_awaited_with("tenant", kb_id, "v1")
    service.run_store.create_run_with_snapshot.assert_not_awaited()


async def test_create_run_falls_back_to_default_kb_index(security_context):
    service, control = _gated_service(
        index_versions={"default": "v1"}, default_kb_id="company-policy"
    )

    async def lookup(_tenant, kb_id, _version):
        if kb_id == "company-policy":
            return None
        return _index("retired", kb_id="default")

    control.get_kb_index_version.side_effect = lookup
    with pytest.raises(VersionConflict):
        await service.create_run(security_context, scene_id="scene", input_payload={})
    lookups = [item.args for item in control.get_kb_index_version.await_args_list]
    assert ("tenant", "company-policy", "v1") in lookups
    assert ("tenant", "default", "v1") in lookups
    assert lookups.index(("tenant", "company-policy", "v1")) < lookups.index(
        ("tenant", "default", "v1")
    )


async def test_create_run_idempotent_replay_skips_version_gates(security_context):
    service, control = _gated_service()
    replay = Mock(created=False)
    service.run_store.replay_run.return_value = replay
    control.get_scene_release.return_value = _release("1", "retiring")
    result = await service.create_run(
        security_context,
        scene_id="scene",
        scene_version="1",
        input_payload={},
        idempotency_key="idem-1",
    )
    assert result is replay
    control.get_scene_release.assert_not_awaited()
    service.run_store.create_run_with_snapshot.assert_not_awaited()


async def test_create_run_replays_committed_run_after_locked_version_conflict(security_context):
    service, control = _gated_service()
    replay = Mock(created=False)
    service.run_store.replay_run.side_effect = [None, None, replay]
    control.get_scene_release.side_effect = [_release("1", "active"), _release("1", "retiring")]
    result = await service.create_run(
        security_context,
        scene_id="scene",
        scene_version="1",
        input_payload={},
        idempotency_key="idem-1",
    )
    assert result is replay
    assert service.run_store.replay_run.await_count == 3
    service.run_store.create_run_with_snapshot.assert_not_awaited()


async def test_create_run_keeps_version_conflict_when_new_key_loses_race(security_context):
    service, control = _gated_service()
    control.get_scene_release.side_effect = [_release("1", "active"), _release("1", "retiring")]
    with pytest.raises(VersionConflict):
        await service.create_run(
            security_context,
            scene_id="scene",
            scene_version="1",
            input_payload={},
            idempotency_key="fresh-key",
        )
    service.run_store.create_run_with_snapshot.assert_not_awaited()


def _transition_fixture(*, index_versions=None, default_kb_id=None, release_status=None):
    service, control = _gated_service(index_versions=index_versions, default_kb_id=default_kb_id)
    scenario = service.scenario_registry["scene"]["1"]
    scenario.advance = AsyncMock(return_value=ScenarioOutcome("succeeded"))
    snapshot = RunSnapshot(
        "snap",
        "tenant",
        "run",
        "scene",
        "1",
        state_codec_version="1",
        index_versions=index_versions or {},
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
    service.run_store.list_unconsumed_signals.return_value = (
        ResumeSignal("sig-1", "approval", "interrupt-1", {"decision": "approved"}),
    )
    control.get_principal.return_value = Mock(
        status="active",
        principal_kind=PrincipalKind.USER,
        roles=frozenset({"employee"}),
        scopes=frozenset(),
        allowed_kb_ids=frozenset(),
    )
    if release_status is not None:
        control.get_scene_release.return_value = _release("1", release_status)
    return service, control, scenario, snapshot, run


@pytest.mark.parametrize("status", ["active", "retiring"])
async def test_prepare_transition_allows_retiring_in_flight_run(status):
    service, _control, scenario, _snapshot, run = _transition_fixture(
        index_versions={"default": "v1"}, release_status=status
    )
    service.control_store.get_kb_index_version.return_value = _index(status)
    command = await service._prepare_transition(run, "owner")
    scenario.advance.assert_awaited()
    assert command.next_status is RunStatus.SUCCEEDED
    assert command.consumed_signal_ids == ("sig-1",)


@pytest.mark.parametrize(
    ("setup", "reason"),
    [
        ("scene_retired", "scene_release_retired"),
        ("index_retired", "kb_index_version_retired"),
        ("missing_artifact", "scene_artifact_missing"),
        ("codec", "state_codec_incompatible"),
        ("digest", "manifest_digest_mismatch"),
    ],
)
async def test_prepare_transition_blocks_incompatible_versions(setup, reason):
    service, control, scenario, snapshot, run = _transition_fixture(
        index_versions={"default": "v1"}
    )
    if setup == "scene_retired":
        control.get_scene_release.return_value = _release("1", "retired")
    elif setup == "index_retired":
        control.get_kb_index_version.return_value = _index("retired")
    elif setup == "missing_artifact":
        service.scenario_registry["scene"].pop("1")
    elif setup == "codec":
        scenario.manifest = ScenarioManifest("2", "1", "1", index_versions={"default": "v1"})
    else:
        scenario.manifest = ScenarioManifest("1", "changed", "1", index_versions={"default": "v1"})
    command = await service._prepare_transition(run, "owner")
    scenario.advance.assert_not_awaited()
    assert command.next_status is RunStatus.BLOCKED_VERSION
    assert command.consumed_signal_ids == ()
    assert command.candidate_events[0].event_type == "run.blocked_version"
    assert command.candidate_events[0].payload == {
        "reason": reason,
        "scene_id": snapshot.scene_id,
        "scene_version": snapshot.scene_version,
        "state_codec_version": snapshot.state_codec_version,
    }


async def test_prepare_transition_propagates_control_store_failure():
    service, control, scenario, _snapshot, run = _transition_fixture()
    control.get_scene_release.side_effect = ControlStoreUnavailableError("unavailable")
    with pytest.raises(ControlStoreUnavailableError):
        await service._prepare_transition(run, "owner")
    scenario.advance.assert_not_awaited()


async def test_prepare_transition_maps_default_index_to_configured_kb():
    service, control, scenario, _snapshot, run = _transition_fixture(
        index_versions={"default": "v1"}, default_kb_id="company-policy"
    )
    control.get_kb_index_version.return_value = _index("retired", kb_id="company-policy")
    command = await service._prepare_transition(run, "owner")
    scenario.advance.assert_not_awaited()
    control.get_kb_index_version.assert_awaited_with("tenant", "company-policy", "v1")
    assert command.next_status is RunStatus.BLOCKED_VERSION
    assert command.candidate_events[0].payload["reason"] == "kb_index_version_retired"


async def test_prepare_transition_locks_mapped_kb_ids_in_resource_order():
    service, control, scenario, _snapshot, run = _transition_fixture(
        index_versions={"default": "v1", "finance": "v1"}, default_kb_id="policies"
    )
    control.get_kb_index_version.return_value = _index("active", kb_id="policies")
    command = await service._prepare_transition(run, "owner")
    scenario.advance.assert_awaited()
    assert command.next_status is RunStatus.SUCCEEDED
    locked = [call.args[1] for call in control.get_kb_index_version.await_args_list]
    # Each compatibility check pre-locks mapped kb_ids in sorted resource order.
    assert locked[0:3] == ["default", "finance", "policies"]
    assert locked[5:8] == ["default", "finance", "policies"]


async def test_prepare_transition_locks_literal_default_fallback_in_resource_order():
    service, control, scenario, _snapshot, run = _transition_fixture(
        index_versions={"finance": "v1", "default": "v1"}, default_kb_id="policies"
    )

    async def lookup(_tenant, kb_id, _version):
        if kb_id == "policies":
            return None
        return _index("active", kb_id=kb_id)

    control.get_kb_index_version.side_effect = lookup
    command = await service._prepare_transition(run, "owner")
    scenario.advance.assert_awaited()
    assert command.next_status is RunStatus.SUCCEEDED
    locked = [call.args[1] for call in control.get_kb_index_version.await_args_list]
    assert locked[0:3] == ["default", "finance", "policies"]


async def test_prepare_transition_reloads_principal_after_final_version_check():
    service, control, scenario, _snapshot, run = _transition_fixture()
    loads = {"count": 0}

    async def principal(_tenant_id, _principal_id):
        loads["count"] += 1
        status = "active" if loads["count"] == 1 else "disabled"
        return Mock(
            status=status,
            principal_kind=PrincipalKind.USER,
            roles=frozenset({"employee"}),
            scopes=frozenset(),
            allowed_kb_ids=frozenset(),
        )

    control.get_principal.side_effect = principal
    command = await service._prepare_transition(run, "owner")
    scenario.advance.assert_not_awaited()
    assert loads["count"] == 2
    assert command.next_status is RunStatus.FAILED
    assert command.candidate_events[0].payload == {"error_code": "authorization_error"}


async def test_prepare_transition_passes_active_lease_token():
    service, _control, scenario, _snapshot, run = _transition_fixture()
    await service._prepare_transition(run, "owner")
    context = scenario.advance.await_args.args[0]
    assert context.lease == LeaseToken(
        run.tenant_id,
        run.run_id,
        "owner",
        run.fencing_token,
        run.state_version,
        run.lease_until,
    )


async def test_prepare_transition_enqueues_reconcile_follow_up():
    service, _control, scenario, _snapshot, run = _transition_fixture()
    scenario.advance = AsyncMock(return_value=ScenarioOutcome("reconcile"))
    command = await service._prepare_transition(run, "owner")
    assert command.next_status is RunStatus.RECONCILING
    assert command.next_job is not None
    assert command.next_job.task_name == "nexa.advance_run"
    assert command.next_job.payload["expected_state_version"] == run.state_version + 1


async def test_prepare_transition_forwards_invalidated_approval_fields():
    service, _control, scenario, _snapshot, run = _transition_fixture()
    draft = ApprovalDraft(
        "op-2",
        "biz_create_ticket:rev2",
        "biz_create_ticket",
        "1",
        "ticket:ops",
        "hash",
        {"project_key": "ops"},
        interrupt_id="interrupt-2",
        supersedes_approval_id="approval-old",
        supersedes_status="expired",
    )
    scenario.advance = AsyncMock(
        return_value=ScenarioOutcome(
            "wait_approval",
            approval_draft=draft,
            invalidated_approval_id="approval-old",
            invalidated_approval_status="expired",
        )
    )
    command = await service._prepare_transition(run, "owner")
    assert command.next_status is RunStatus.WAITING_APPROVAL
    assert command.invalidated_approval_id == "approval-old"
    assert command.invalidated_approval_status == "expired"
    assert command.next_job is None


def _approval_view() -> ApprovalView:
    return ApprovalView(
        approval=ApprovalRecord(
            "tenant",
            "approval-1",
            "run-1",
            "owner",
            "biz_create_ticket",
            "1",
            "ticket:ops",
            "hash",
            "op-1",
            "pending",
            datetime.now(UTC),
        ),
        interrupt_id="interrupt-1",
        reason="need ticket",
        run_status=RunStatus.WAITING_APPROVAL,
        run_state_version=1,
        created_at=datetime.now(UTC),
        updated_at=datetime.now(UTC),
    )


async def test_get_and_list_approvals_delegate_to_store(run_service):
    view = _approval_view()
    run_service.run_store.get_approval.return_value = view
    run_service.run_store.list_approvals.return_value = ((view,), 1)
    assert await run_service.get_approval("tenant", "approval-1") is view
    items, total = await run_service.list_approvals(
        "tenant", run_id="run-1", principal_id="owner", status="pending", limit=10, offset=2
    )
    assert items == (view,) and total == 1
    run_service.run_store.get_approval.assert_awaited_once_with("tenant", "approval-1")
    run_service.run_store.list_approvals.assert_awaited_once_with(
        "tenant",
        run_id="run-1",
        principal_id="owner",
        status="pending",
        limit=10,
        offset=2,
    )
    run_service.run_store.list_visible_approvals.return_value = ((view,), 1)

    def visible(approval_id: str, run_id: str, principal_id: str) -> bool:
        return True

    items, total = await run_service.list_visible_approvals(
        "tenant",
        run_id="run-1",
        principal_id="owner",
        status="pending",
        limit=10,
        offset=2,
        is_visible=visible,
    )
    assert items == (view,) and total == 1
    run_service.run_store.list_visible_approvals.assert_awaited_once_with(
        "tenant",
        run_id="run-1",
        principal_id="owner",
        status="pending",
        limit=10,
        offset=2,
        is_visible=visible,
    )


@pytest.mark.parametrize("same_field", ["principal_id", "actor_id"])
async def test_submit_approval_decision_rejects_self_approval(same_field):
    store = AsyncMock(spec=RunStorePort)
    store.get_run.return_value = RunRecord(
        "tenant", "run-1", None, "owner", RunStatus.WAITING_APPROVAL, 1
    )
    audit = AsyncMock(spec=AuditLogPort)
    relay = Mock()
    relay.notify_committed = AsyncMock()
    service = RunService(
        store,
        SessionService(store),
        relay,
        scenario_registry={},
        audit_log=audit,
    )
    now = datetime.now(UTC)
    ctx = SecurityContext(
        "tenant",
        "owner" if same_field == "principal_id" else "approver",
        "owner" if same_field == "actor_id" else "approver",
        frozenset({"admin"}),
        frozenset(),
        frozenset(),
        "request",
        now,
        now,
    )
    with pytest.raises(AuthorizationError, match="approver cannot decide own run"):
        await service.submit_approval_decision(
            ctx,
            run_id="run-1",
            approval_id="approval-1",
            decision="approved",
            expected_state_version=1,
            interrupt_id="interrupt-1",
        )
    store.record_approval_decision.assert_not_awaited()
    event = audit.append.await_args.args[1]
    assert event["result"] == "denied"
    assert event["action"] == "approvals:decide"


async def test_submit_approval_decision_writes_ok_audit():
    store = AsyncMock(spec=RunStorePort)
    store.get_run.return_value = RunRecord(
        "tenant", "run-1", None, "owner", RunStatus.WAITING_APPROVAL, 1
    )
    store.record_approval_decision.return_value = Mock(events=(), status=RunStatus.QUEUED)
    audit = AsyncMock(spec=AuditLogPort)
    relay = Mock()
    relay.notify_committed = AsyncMock()
    service = RunService(
        store,
        SessionService(store),
        relay,
        scenario_registry={},
        audit_log=audit,
    )
    now = datetime.now(UTC)
    ctx = SecurityContext(
        "tenant",
        "approver",
        "approver",
        frozenset({"admin"}),
        frozenset(),
        frozenset(),
        "request",
        now,
        now,
    )
    result = await service.submit_approval_decision(
        ctx,
        run_id="run-1",
        approval_id="approval-1",
        decision="approved",
        expected_state_version=1,
        interrupt_id="interrupt-1",
    )
    assert result.status is RunStatus.QUEUED
    command = store.record_approval_decision.await_args.args[0]
    assert command.ok_audit is not None
    assert command.ok_audit["result"] == "ok"
    assert command.ok_audit["action"] == "approvals:decide"
    audit.append.assert_not_awaited()
    relay.notify_committed.assert_awaited_once()


@pytest.mark.parametrize(
    "version",
    [10**4300, 2**63 - 1, 2**63, -1],
    ids=["4300-nines", "bigint-max", "bigint-overflow", "negative"],
)
async def test_submit_approval_decision_rejects_out_of_range_state_version(version):
    store = AsyncMock(spec=RunStorePort)
    store.get_run.return_value = RunRecord(
        "tenant", "run-1", None, "owner", RunStatus.WAITING_APPROVAL, 1
    )
    service = RunService(store, SessionService(store), Mock(), scenario_registry={})
    now = datetime.now(UTC)
    ctx = SecurityContext(
        "tenant",
        "approver",
        "approver",
        frozenset({"admin"}),
        frozenset(),
        frozenset(),
        "request",
        now,
        now,
    )
    with pytest.raises(VersionConflict, match="state version mismatch"):
        await service.submit_approval_decision(
            ctx,
            run_id="run-1",
            approval_id="approval-1",
            decision="approved",
            expected_state_version=version,
            interrupt_id="interrupt-1",
        )
    store.record_approval_decision.assert_not_awaited()
