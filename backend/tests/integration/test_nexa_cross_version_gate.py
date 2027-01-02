from __future__ import annotations

import asyncio
from dataclasses import replace
from datetime import UTC, datetime, timedelta

import psycopg
import pytest
from langgraph.checkpoint.base import empty_checkpoint
from langgraph.types import Interrupt
from psycopg.types.json import Jsonb
from tests.integration.test_nexa_admin_services import _wait_for_lock_waiters

from nexa.composition import NexaSettings
from nexa.composition.wiring import wire_worker
from nexa.contracts.errors import ActiveReferencesError, AuthorizationError, VersionConflict
from nexa.contracts.model import ChatResponse, ModelDeploymentSpec, ModelRouterConfig, Usage
from nexa.contracts.run import (
    ApprovalDraft,
    CandidateEvent,
    RunStatus,
    ScenarioManifest,
    ScenarioOutcome,
)
from nexa.contracts.security import SecurityContext
from nexa.l3_scenarios.catalog.general_chat import GeneralChatScenario
from nexa.l5_model_gateway import ModelGateway, ModelRouter
from nexa.l6_adapters.checkpointer import DeferredPostgresSaver

pytestmark = pytest.mark.asyncio

TN = "default"
OWNER = "cross-version-owner"
ACTOR = "cross-version-approver"
KB = "company-policy"


def _seed(url, *, roles=("employee",), allowed_kb_ids=(), status="active"):
    with psycopg.connect(url) as conn:
        conn.execute(
            """INSERT INTO control.principals
               (tenant_id, principal_id, principal_kind, username, username_key,
                password_hash, roles, allowed_kb_ids, status)
               VALUES (%s,%s,'user',%s,%s,'unused',%s,%s,%s)""",
            (TN, OWNER, OWNER, OWNER, list(roles), list(allowed_kb_ids), status),
        )
    now = datetime.now(UTC)
    return SecurityContext(
        TN,
        OWNER,
        ACTOR,
        frozenset(roles),
        frozenset(),
        frozenset(allowed_kb_ids),
        "request-cross-version",
        now,
        now + timedelta(hours=1),
    )


def _insert_release(url, scene_id, scene_version, status, *, manifest=None):
    with psycopg.connect(url) as conn:
        conn.execute(
            """INSERT INTO control.scene_releases
               (tenant_id, scene_id, scene_version, manifest_jsonb, status)
               VALUES (%s,%s,%s,%s,%s)
               ON CONFLICT (tenant_id, scene_id, scene_version)
               DO UPDATE SET status=EXCLUDED.status, updated_at=clock_timestamp()""",
            (TN, scene_id, scene_version, Jsonb(manifest or {}), status),
        )


def _set_release_status(url, scene_id, scene_version, status):
    with psycopg.connect(url) as conn:
        conn.execute(
            """UPDATE control.scene_releases
               SET status=%s, updated_at=clock_timestamp()
               WHERE tenant_id=%s AND scene_id=%s AND scene_version=%s""",
            (status, TN, scene_id, scene_version),
        )


def _insert_index(url, kb_id, index_version, status):
    with psycopg.connect(url) as conn:
        conn.execute(
            """INSERT INTO control.kbs (tenant_id, kb_id, name, active_index_version)
               VALUES (%s,%s,%s,%s)
               ON CONFLICT (tenant_id, kb_id) DO NOTHING""",
            (TN, kb_id, kb_id, index_version),
        )
        conn.execute(
            """INSERT INTO control.kb_index_versions
               (tenant_id, kb_id, index_version, embedding_model, dim, status)
               VALUES (%s,%s,%s,'fake',1024,%s)
               ON CONFLICT (tenant_id, kb_id, index_version)
               DO UPDATE SET status=EXCLUDED.status, updated_at=clock_timestamp()""",
            (TN, kb_id, index_version, status),
        )


def _set_index_status(url, kb_id, index_version, status):
    with psycopg.connect(url) as conn:
        conn.execute(
            """UPDATE control.kb_index_versions
               SET status=%s, updated_at=clock_timestamp()
               WHERE tenant_id=%s AND kb_id=%s AND index_version=%s""",
            (status, TN, kb_id, index_version),
        )


def _worker(url, registry, *, default_kb_id=None):
    container = wire_worker(NexaSettings(database_url=url), scenario_registry=registry)
    if default_kb_id is not None:
        container.run_service.default_kb_id = default_kb_id
    return container


def _draft():
    return ApprovalDraft(
        "op-1",
        "step-1",
        "controlled.tool",
        "1",
        "controlled:target",
        "hash",
        {},
        interrupt_id="interrupt-1",
    )


def _config(thread, checkpoint_id=None):
    return {
        "configurable": {
            "thread_id": thread,
            "checkpoint_ns": "",
            **({"checkpoint_id": checkpoint_id} if checkpoint_id else {}),
        }
    }


async def _batch(saver, thread, parent=None, *, interrupt_id=None):
    checkpoint = empty_checkpoint()
    checkpoint["channel_values"] = {"value": "stored"}
    checkpoint["channel_versions"] = {"value": "1"}
    written = await saver.aput(_config(thread, parent), checkpoint, {"step": 0}, {"value": "1"})
    await saver.aput_writes(written, [("value", "pending")], "completed-task")
    if interrupt_id is not None:
        await saver.aput_writes(
            written, [("__interrupt__", [Interrupt("approve", id=interrupt_id)])], "task-1"
        )
    return saver.take_batch(thread_id=thread, checkpoint_ns="")


class VersionedScenario:
    def __init__(
        self,
        version,
        *,
        scene_id="crossver",
        codec=None,
        policy_version="policy/1",
        index_versions=None,
        pause=False,
        policy=None,
        kb_id=None,
    ):
        self.scene_id = scene_id
        self.scene_version = version
        self.manifest = ScenarioManifest(
            codec or f"state/{version}",
            policy_version,
            "route/1",
            index_versions=index_versions or {},
        )
        self.pool = None
        self.pause = pause
        self.policy = policy
        self.kb_id = kb_id
        self.advanced = 0

    async def advance(self, ctx, checkpoint_id, signal):
        self.advanced += 1
        if not self.pause:
            return ScenarioOutcome(
                "succeeded",
                candidate_events=(CandidateEvent("run.succeeded"),),
                result_payload={"scene_version": ctx.snapshot.scene_version},
            )
        saver = DeferredPostgresSaver(self.pool)
        thread = f"{ctx.security.tenant_id}:{ctx.run_id}"
        if signal is not None:
            if self.policy is not None:
                allowed = await self.policy.authorize(
                    ctx.security,
                    "kb:read",
                    f"kb:{self.kb_id}",
                    {"kb_id": self.kb_id},
                )
                if not allowed:
                    return ScenarioOutcome(
                        "failed",
                        candidate_events=(
                            CandidateEvent(
                                "run.failed",
                                {"error_code": AuthorizationError.code},
                            ),
                        ),
                        error_code=AuthorizationError.code,
                    )
            return ScenarioOutcome(
                "succeeded",
                candidate_events=(CandidateEvent("run.succeeded"),),
                result_payload={"scene_version": ctx.snapshot.scene_version},
            )
        return ScenarioOutcome(
            "wait_approval",
            checkpoint_batch=await _batch(saver, thread, checkpoint_id, interrupt_id="interrupt-1"),
            approval_draft=_draft(),
        )


async def _pause_run(worker, ctx, scene_id, scene_version="1"):
    created = await worker.run_service.create_run(
        ctx,
        scene_id=scene_id,
        scene_version=scene_version,
        input_payload={"text": "saved"},
    )
    waiting = await worker.run_service.advance_run(TN, created.run.run_id, owner_id="pause-owner")
    assert waiting.status is RunStatus.WAITING_APPROVAL
    return created, waiting


async def _resume_run(worker, ctx, created, waiting):
    await worker.run_service.submit_approval_decision(
        replace(ctx, principal_id=ACTOR, actor_id=ACTOR),
        run_id=created.run.run_id,
        approval_id=waiting.approval_id,
        decision="approved",
        expected_state_version=waiting.new_state_version,
        interrupt_id="interrupt-1",
    )
    return await worker.run_service.advance_run(TN, created.run.run_id, owner_id="resume-owner")


def _signal_unconsumed(url, run_id):
    with psycopg.connect(url) as conn:
        rows = conn.execute(
            "SELECT consumed_at IS NULL FROM runtime.run_signals WHERE run_id=%s",
            (run_id,),
        ).fetchall()
    return rows == [(True,)]


def _blocked_event(url, run_id):
    with psycopg.connect(url) as conn:
        return conn.execute(
            """SELECT payload_jsonb FROM runtime.run_events
               WHERE run_id=%s AND event_type='run.blocked_version'""",
            (run_id,),
        ).fetchone()


async def test_stock_run_without_control_records_succeeds(migrated_temp_db):
    url = migrated_temp_db
    ctx = _seed(url)
    scenario = VersionedScenario("1")
    worker = _worker(url, {scenario.scene_id: {scenario.scene_version: scenario}})
    scenario.pool = worker.run_pool
    async with worker.worker_runtime.open():
        created = await worker.run_service.create_run(
            ctx, scene_id=scenario.scene_id, input_payload={"ok": True}
        )
        result = await worker.run_service.advance_run(
            TN, created.run.run_id, owner_id="stock-owner"
        )
        assert result.status is RunStatus.SUCCEEDED
        assert (await worker.run_store.get_snapshot(TN, created.run.run_id)).scene_version == "1"


async def test_create_run_rejects_retiring_and_retired_versions(migrated_temp_db):
    url = migrated_temp_db
    ctx = _seed(url)
    v1 = VersionedScenario("1", index_versions={"default": "v1"})
    v2 = VersionedScenario("2", index_versions={"default": "v1"})
    worker = _worker(
        url,
        {v1.scene_id: {"1": v1, "2": v2}},
        default_kb_id=KB,
    )
    async with worker.worker_runtime.open():
        _insert_release(url, v1.scene_id, "1", "retiring")
        with pytest.raises(VersionConflict):
            await worker.run_service.create_run(
                ctx, scene_id=v1.scene_id, scene_version="1", input_payload={}
            )
        _set_release_status(url, v1.scene_id, "1", "retired")
        with pytest.raises(VersionConflict):
            await worker.run_service.create_run(
                ctx, scene_id=v1.scene_id, scene_version="1", input_payload={}
            )
        _insert_release(url, v1.scene_id, "2", "active")
        _insert_index(url, KB, "v1", "retiring")
        with pytest.raises(VersionConflict):
            await worker.run_service.create_run(
                ctx, scene_id=v1.scene_id, scene_version="2", input_payload={}
            )
        _set_index_status(url, KB, "v1", "retired")
        with pytest.raises(VersionConflict):
            await worker.run_service.create_run(
                ctx, scene_id=v1.scene_id, scene_version="2", input_payload={}
            )


async def test_create_run_selects_active_version_when_unspecified(migrated_temp_db):
    url = migrated_temp_db
    ctx = _seed(url)
    v1 = VersionedScenario("1")
    v2 = VersionedScenario("2")
    worker = _worker(url, {v1.scene_id: {"1": v1, "2": v2}})
    async with worker.worker_runtime.open():
        _insert_release(url, v1.scene_id, "1", "retiring")
        _insert_release(url, v1.scene_id, "2", "active")
        created = await worker.run_service.create_run(ctx, scene_id=v1.scene_id, input_payload={})
        assert created.snapshot.scene_version == "2"


async def test_in_flight_v1_resumes_after_v2_publish_and_retiring(migrated_temp_db):
    url = migrated_temp_db
    ctx = _seed(url)
    v1 = VersionedScenario("1", pause=True, index_versions={"default": "v1"})
    v2 = VersionedScenario("2", pause=True, index_versions={"default": "v2"})
    worker = _worker(url, {v1.scene_id: {"1": v1, "2": v2}}, default_kb_id=KB)
    v1.pool = v2.pool = worker.run_pool
    async with worker.worker_runtime.open():
        _insert_release(url, v1.scene_id, "1", "active")
        _insert_index(url, KB, "v1", "active")
        created, waiting = await _pause_run(worker, ctx, v1.scene_id, "1")
        snapshot = await worker.run_store.get_snapshot(TN, created.run.run_id)
        assert snapshot.scene_version == "1"
        _insert_release(url, v1.scene_id, "2", "active")
        _set_release_status(url, v1.scene_id, "1", "retiring")
        _set_index_status(url, KB, "v1", "retiring")
        result = await _resume_run(worker, ctx, created, waiting)
        completed = await worker.run_store.get_run(TN, created.run.run_id)
        assert result.status is RunStatus.SUCCEEDED
        assert completed.result_payload == {"scene_version": "1"}
        assert v1.advanced == 2 and v2.advanced == 0


@pytest.mark.parametrize(
    ("case", "reason"),
    [
        ("retired_scene", "scene_release_retired"),
        ("retired_index", "kb_index_version_retired"),
        ("missing_artifact", "scene_artifact_missing"),
        ("digest", "manifest_digest_mismatch"),
        ("codec", "state_codec_incompatible"),
    ],
)
async def test_resume_blocks_retired_or_incompatible_versions(migrated_temp_db, case, reason):
    url = migrated_temp_db
    ctx = _seed(url)
    v1 = VersionedScenario("1", pause=True, index_versions={"default": "v1"})
    registry = {v1.scene_id: {"1": v1}}
    worker = _worker(url, registry, default_kb_id=KB)
    v1.pool = worker.run_pool
    async with worker.worker_runtime.open():
        _insert_release(url, v1.scene_id, "1", "active")
        _insert_index(url, KB, "v1", "active")
        created, waiting = await _pause_run(worker, ctx, v1.scene_id, "1")
        if case == "retired_scene":
            _set_release_status(url, v1.scene_id, "1", "retired")
        elif case == "retired_index":
            _set_index_status(url, KB, "v1", "retired")
        elif case == "missing_artifact":
            registry[v1.scene_id].pop("1")
        elif case == "digest":
            registry[v1.scene_id]["1"] = VersionedScenario(
                "1", pause=True, index_versions={"default": "v1"}, policy_version="policy/2"
            )
        else:
            registry[v1.scene_id]["1"] = VersionedScenario(
                "1", pause=True, index_versions={"default": "v1"}, codec="state/other"
            )
        result = await _resume_run(worker, ctx, created, waiting)
        completed = await worker.run_store.get_run(TN, created.run.run_id)
        event = _blocked_event(url, created.run.run_id)
        assert result.status is RunStatus.BLOCKED_VERSION
        assert completed.status is RunStatus.BLOCKED_VERSION
        assert event is not None
        assert event[0]["reason"] == reason
        assert _signal_unconsumed(url, created.run.run_id)
        assert v1.advanced == 1


def _grant_kb_read(url):
    with psycopg.connect(url) as conn:
        rules, version = conn.execute(
            "SELECT rules_jsonb, policy_version FROM control.policies "
            "WHERE tenant_id=%s AND active",
            (TN,),
        ).fetchone()
        rules["rules"].append(
            {
                "effect": "allow",
                "roles": ["*"],
                "actions": ["kb:read"],
                "resources": [f"kb:{KB}"],
                "conditions": {"kb_in_allowed_kbs": True},
            }
        )
        conn.execute(
            "UPDATE control.policies SET rules_jsonb=%s WHERE tenant_id=%s AND policy_version=%s",
            (Jsonb(rules), TN, version),
        )


@pytest.mark.parametrize("case", ["disabled", "revoked"])
async def test_resume_rechecks_current_principal_and_policy(migrated_temp_db, case):
    url = migrated_temp_db
    ctx = _seed(url, allowed_kb_ids=(KB,))
    _grant_kb_read(url)
    scenario = VersionedScenario("1", pause=True, policy=None, kb_id=KB)
    worker = _worker(url, {scenario.scene_id: {scenario.scene_version: scenario}})
    scenario.pool = worker.run_pool
    scenario.policy = worker.policy_engine
    async with worker.worker_runtime.open():
        created, waiting = await _pause_run(worker, ctx, scenario.scene_id, "1")
        with psycopg.connect(url) as conn:
            if case == "disabled":
                conn.execute(
                    "UPDATE control.principals SET status='disabled' WHERE principal_id=%s",
                    (OWNER,),
                )
            else:
                conn.execute(
                    "UPDATE control.principals SET allowed_kb_ids='{}' WHERE principal_id=%s",
                    (OWNER,),
                )
        result = await _resume_run(worker, ctx, created, waiting)
        completed = await worker.run_store.get_run(TN, created.run.run_id)
        assert result.status is RunStatus.FAILED
        assert completed.status is RunStatus.FAILED
        if case == "disabled":
            assert scenario.advanced == 1
        else:
            assert scenario.advanced == 2


ADMIN = "cross-version-admin"


def _seed_admin(url):
    with psycopg.connect(url) as conn:
        conn.execute(
            """INSERT INTO control.principals
               (tenant_id, principal_id, principal_kind, username, username_key,
                password_hash, roles, allowed_kb_ids, status)
               VALUES (%s,%s,'user',%s,%s,'unused',%s,%s,'active')""",
            (TN, ADMIN, ADMIN, ADMIN, ["admin"], [KB]),
        )
    now = datetime.now(UTC)
    return SecurityContext(
        TN,
        ADMIN,
        ADMIN,
        frozenset({"admin"}),
        frozenset(),
        frozenset({KB}),
        "request-cross-version-admin",
        now,
        now + timedelta(hours=1),
    )


def _pause_ref_count(run_store):
    original = run_store.count_active_snapshot_refs
    paused = asyncio.Event()
    resume = asyncio.Event()

    async def wrapped(*args, **kwargs):
        result = await original(*args, **kwargs)
        if not paused.is_set():
            paused.set()
            await resume.wait()
        return result

    run_store.count_active_snapshot_refs = wrapped
    return paused, resume, original


async def _assert_retire_race_blocks_advance(
    worker, scenario, created, retire_task, paused, resume
):
    await paused.wait()
    advance_task = asyncio.create_task(
        worker.run_service.advance_run(TN, created.run.run_id, owner_id="race-owner")
    )
    waiter = asyncio.create_task(
        _wait_for_lock_waiters(worker.settings.database_url, query_contains="pg_advisory_xact_lock")
    )
    done, _pending = await asyncio.wait(
        {advance_task, waiter}, return_when=asyncio.FIRST_COMPLETED, timeout=5
    )
    if advance_task in done:
        waiter.cancel()
        await asyncio.gather(waiter, return_exceptions=True)
        result = advance_task.result()
        raise AssertionError(
            "worker finished before retire committed: "
            f"status={result.status} advanced={scenario.advanced}"
        )
    await waiter
    current = await worker.run_store.get_run(TN, created.run.run_id)
    assert current.status is RunStatus.RUNNING
    assert scenario.advanced == 0
    resume.set()
    retired = await retire_task
    result = await advance_task
    completed = await worker.run_store.get_run(TN, created.run.run_id)
    event = _blocked_event(worker.settings.database_url, created.run.run_id)
    return retired, result, completed, event


def _runtime_create_counts(url):
    with psycopg.connect(url) as conn:
        runs = conn.execute(
            "SELECT count(*) FROM runtime.runs WHERE tenant_id=%s", (TN,)
        ).fetchone()[0]
        queued = conn.execute(
            """SELECT count(*) FROM runtime.run_events
               WHERE tenant_id=%s AND event_type='run.queued'""",
            (TN,),
        ).fetchone()[0]
        refs = conn.execute(
            "SELECT count(*) FROM runtime.snapshot_refs WHERE tenant_id=%s", (TN,)
        ).fetchone()[0]
    return runs, queued, refs


async def _wait_for_runs_insert(url):
    await _wait_for_lock_waiters(url, query_contains="INSERT INTO runtime.runs")


async def test_retire_release_sees_run_when_create_commits_first(migrated_temp_db):
    url = migrated_temp_db
    ctx = _seed(url)
    admin = _seed_admin(url)
    scenario = VersionedScenario("1", pause=True)
    worker = _worker(url, {scenario.scene_id: {scenario.scene_version: scenario}})
    scenario.pool = worker.run_pool
    async with worker.worker_runtime.open():
        _insert_release(url, scenario.scene_id, "1", "active")
        created = await worker.run_service.create_run(
            ctx, scene_id=scenario.scene_id, scene_version="1", input_payload={"ok": True}
        )
        assert created.created
        with pytest.raises(ActiveReferencesError):
            await worker.release_service.retire_release(
                admin, scene_id=scenario.scene_id, scene_version="1"
            )
        retired = await worker.release_service.retire_release(
            admin, scene_id=scenario.scene_id, scene_version="1", force=True
        )
        assert retired.status == "retiring"
        current = await worker.run_store.get_run(TN, created.run.run_id)
        assert current.status in {RunStatus.QUEUED, RunStatus.WAITING_APPROVAL, RunStatus.RUNNING}


async def test_create_run_rejects_after_release_retire_commits(migrated_temp_db):
    url = migrated_temp_db
    ctx = _seed(url)
    admin = _seed_admin(url)
    scenario = VersionedScenario("1")
    worker = _worker(url, {scenario.scene_id: {scenario.scene_version: scenario}})
    scenario.pool = worker.run_pool
    async with worker.worker_runtime.open():
        _insert_release(url, scenario.scene_id, "1", "active")
        retired = await worker.release_service.retire_release(
            admin, scene_id=scenario.scene_id, scene_version="1"
        )
        assert retired.status == "retired"
        before = _runtime_create_counts(url)
        with pytest.raises(VersionConflict):
            await worker.run_service.create_run(
                ctx, scene_id=scenario.scene_id, scene_version="1", input_payload={"late": True}
            )
        assert _runtime_create_counts(url) == before


async def test_retire_index_sees_default_alias_run_when_create_commits_first(migrated_temp_db):
    url = migrated_temp_db
    ctx = _seed(url)
    admin = _seed_admin(url)
    scenario = VersionedScenario("1", index_versions={"default": "v1"}, pause=True)
    worker = _worker(url, {scenario.scene_id: {scenario.scene_version: scenario}}, default_kb_id=KB)
    worker.kb_service._default_kb_id = KB
    scenario.pool = worker.run_pool
    async with worker.worker_runtime.open():
        _insert_release(url, scenario.scene_id, "1", "active")
        _insert_index(url, KB, "v2", "active")
        _insert_index(url, KB, "v1", "active")
        with psycopg.connect(url) as conn:
            conn.execute(
                """UPDATE control.kbs SET active_index_version='v2', updated_at=clock_timestamp()
                   WHERE tenant_id=%s AND kb_id=%s""",
                (TN, KB),
            )
        created = await worker.run_service.create_run(
            ctx, scene_id=scenario.scene_id, scene_version="1", input_payload={"ok": True}
        )
        assert created.created
        with pytest.raises(ActiveReferencesError):
            await worker.kb_service.retire_index_version(admin, kb_id=KB, index_version="v1")
        retired = await worker.kb_service.retire_index_version(
            admin, kb_id=KB, index_version="v1", force=True
        )
        assert retired.status == "retiring"


async def test_create_run_rejects_after_index_retire_commits(migrated_temp_db):
    url = migrated_temp_db
    ctx = _seed(url)
    admin = _seed_admin(url)
    scenario = VersionedScenario("1", index_versions={"default": "v1"})
    worker = _worker(url, {scenario.scene_id: {scenario.scene_version: scenario}}, default_kb_id=KB)
    worker.kb_service._default_kb_id = KB
    scenario.pool = worker.run_pool
    async with worker.worker_runtime.open():
        _insert_release(url, scenario.scene_id, "1", "active")
        _insert_index(url, KB, "v2", "active")
        _insert_index(url, KB, "v1", "active")
        with psycopg.connect(url) as conn:
            conn.execute(
                """UPDATE control.kbs SET active_index_version='v2', updated_at=clock_timestamp()
                   WHERE tenant_id=%s AND kb_id=%s""",
                (TN, KB),
            )
        retired = await worker.kb_service.retire_index_version(admin, kb_id=KB, index_version="v1")
        assert retired.status == "retired"
        before = _runtime_create_counts(url)
        with pytest.raises(VersionConflict):
            await worker.run_service.create_run(
                ctx, scene_id=scenario.scene_id, scene_version="1", input_payload={"late": True}
            )
        assert _runtime_create_counts(url) == before


async def _assert_create_holds_version_locks_until_insert(worker, ctx, scenario, retire, *, force):
    url = worker.settings.database_url
    locker = psycopg.connect(url)
    create_task = None
    retire_task = None
    try:
        locker.execute("LOCK TABLE runtime.runs IN SHARE MODE")
        create_task = asyncio.create_task(
            worker.run_service.create_run(
                ctx, scene_id=scenario.scene_id, scene_version="1", input_payload={"race": True}
            )
        )
        await _wait_for_runs_insert(url)
        retire_task = asyncio.create_task(retire(force=force))
        await _wait_for_lock_waiters(url, query_contains="pg_advisory_xact_lock")
        assert not retire_task.done()
        locker.rollback()
        created = await create_task
        try:
            retired = await retire_task
        except ActiveReferencesError as exc:
            retired = exc
        return created, retired
    finally:
        if not locker.closed:
            locker.rollback()
            locker.close()
        for task in (create_task, retire_task):
            if task is not None and not task.done():
                task.cancel()
                await asyncio.gather(task, return_exceptions=True)


async def test_release_retire_waits_until_racing_create_commits_refs(migrated_temp_db):
    url = migrated_temp_db
    ctx = _seed(url)
    admin = _seed_admin(url)
    scenario = VersionedScenario("1", pause=True)
    worker = _worker(url, {scenario.scene_id: {scenario.scene_version: scenario}})
    scenario.pool = worker.run_pool
    async with worker.worker_runtime.open():
        _insert_release(url, scenario.scene_id, "1", "active")
        created, retired = await _assert_create_holds_version_locks_until_insert(
            worker,
            ctx,
            scenario,
            lambda force: worker.release_service.retire_release(
                admin, scene_id=scenario.scene_id, scene_version="1", force=force
            ),
            force=False,
        )
        assert created.created
        assert isinstance(retired, ActiveReferencesError)


async def test_index_retire_waits_until_racing_default_alias_create_commits_refs(
    migrated_temp_db,
):
    url = migrated_temp_db
    ctx = _seed(url)
    admin = _seed_admin(url)
    scenario = VersionedScenario("1", index_versions={"default": "v1"}, pause=True)
    worker = _worker(url, {scenario.scene_id: {scenario.scene_version: scenario}}, default_kb_id=KB)
    worker.kb_service._default_kb_id = KB
    scenario.pool = worker.run_pool
    async with worker.worker_runtime.open():
        _insert_release(url, scenario.scene_id, "1", "active")
        _insert_index(url, KB, "v2", "active")
        _insert_index(url, KB, "v1", "active")
        with psycopg.connect(url) as conn:
            conn.execute(
                """UPDATE control.kbs SET active_index_version='v2', updated_at=clock_timestamp()
                   WHERE tenant_id=%s AND kb_id=%s""",
                (TN, KB),
            )
        created, retired = await _assert_create_holds_version_locks_until_insert(
            worker,
            ctx,
            scenario,
            lambda force: worker.kb_service.retire_index_version(
                admin, kb_id=KB, index_version="v1", force=force
            ),
            force=False,
        )
        assert created.created
        assert isinstance(retired, ActiveReferencesError)


async def test_retire_release_race_blocks_new_run_before_scenario(migrated_temp_db):
    url = migrated_temp_db
    ctx = _seed(url)
    admin = _seed_admin(url)
    scenario = VersionedScenario("1")
    worker = _worker(url, {scenario.scene_id: {scenario.scene_version: scenario}})
    scenario.pool = worker.run_pool
    paused, resume, original = _pause_ref_count(worker.run_store)
    async with worker.worker_runtime.open():
        _insert_release(url, scenario.scene_id, "1", "active")
        retire_task = asyncio.create_task(
            worker.release_service.retire_release(
                admin, scene_id=scenario.scene_id, scene_version="1"
            )
        )
        await paused.wait()
        create_task = asyncio.create_task(
            worker.run_service.create_run(
                ctx, scene_id=scenario.scene_id, scene_version="1", input_payload={"race": True}
            )
        )
        try:
            await _wait_for_lock_waiters(url, query_contains="pg_advisory_xact_lock")
            assert not create_task.done()
            before = _runtime_create_counts(url)
            resume.set()
            retired = await retire_task
            with pytest.raises(VersionConflict):
                await create_task
        finally:
            worker.run_store.count_active_snapshot_refs = original
            resume.set()
            if not retire_task.done():
                retire_task.cancel()
                await asyncio.gather(retire_task, return_exceptions=True)
            if not create_task.done():
                create_task.cancel()
                await asyncio.gather(create_task, return_exceptions=True)
        assert retired.status == "retired"
        assert _runtime_create_counts(url) == before
        assert scenario.advanced == 0


async def test_retire_index_race_blocks_new_run_before_scenario(migrated_temp_db):
    url = migrated_temp_db
    ctx = _seed(url)
    admin = _seed_admin(url)
    scenario = VersionedScenario("1", index_versions={"default": "v1"})
    worker = _worker(url, {scenario.scene_id: {scenario.scene_version: scenario}}, default_kb_id=KB)
    worker.kb_service._default_kb_id = KB
    scenario.pool = worker.run_pool
    paused, resume, original = _pause_ref_count(worker.run_store)
    async with worker.worker_runtime.open():
        _insert_release(url, scenario.scene_id, "1", "active")
        _insert_index(url, KB, "v2", "active")
        _insert_index(url, KB, "v1", "active")
        with psycopg.connect(url) as conn:
            conn.execute(
                """UPDATE control.kbs SET active_index_version='v2', updated_at=clock_timestamp()
                   WHERE tenant_id=%s AND kb_id=%s""",
                (TN, KB),
            )
        retire_task = asyncio.create_task(
            worker.kb_service.retire_index_version(admin, kb_id=KB, index_version="v1")
        )
        await paused.wait()
        create_task = asyncio.create_task(
            worker.run_service.create_run(
                ctx, scene_id=scenario.scene_id, scene_version="1", input_payload={"race": True}
            )
        )
        try:
            await _wait_for_lock_waiters(url, query_contains="pg_advisory_xact_lock")
            assert not create_task.done()
            before = _runtime_create_counts(url)
            resume.set()
            retired = await retire_task
            with pytest.raises(VersionConflict):
                await create_task
        finally:
            worker.run_store.count_active_snapshot_refs = original
            resume.set()
            if not retire_task.done():
                retire_task.cancel()
                await asyncio.gather(retire_task, return_exceptions=True)
            if not create_task.done():
                create_task.cancel()
                await asyncio.gather(create_task, return_exceptions=True)
        assert retired.status == "retired"
        assert _runtime_create_counts(url) == before
        assert scenario.advanced == 0


async def test_force_retire_release_race_sees_inflight_create_ref(migrated_temp_db):
    url = migrated_temp_db
    ctx = _seed(url)
    admin = _seed_admin(url)
    scenario = VersionedScenario("1", pause=True)
    worker = _worker(url, {scenario.scene_id: {scenario.scene_version: scenario}})
    scenario.pool = worker.run_pool
    async with worker.worker_runtime.open():
        _insert_release(url, scenario.scene_id, "1", "active")
        first = await worker.run_service.create_run(
            ctx, scene_id=scenario.scene_id, scene_version="1", input_payload={"first": True}
        )
        created, retired = await _assert_create_holds_version_locks_until_insert(
            worker,
            ctx,
            scenario,
            lambda force: worker.release_service.retire_release(
                admin, scene_id=scenario.scene_id, scene_version="1", force=force
            ),
            force=True,
        )
        assert first.created and created.created
        assert retired.status == "retiring"


class _CountingChat:
    def __init__(self):
        self.calls = 0

    async def acomplete(self, request, *, deployment):
        del request, deployment
        self.calls += 1
        return ChatResponse(content="ok", usage=Usage(total_tokens=1))


def _pause_after_first_security(run_service):
    original = run_service._scenario_security
    loaded = asyncio.Event()
    proceed = asyncio.Event()
    seen = {"done": False}

    async def wrapped(run):
        security = await original(run)
        if not seen["done"]:
            seen["done"] = True
            loaded.set()
            await proceed.wait()
        return security

    run_service._scenario_security = wrapped
    return loaded, proceed, original


def _rendezvous_after_first_kb_lock(store):
    original = store.get_kb_index_version
    first_seen = set()
    both_locked = asyncio.Event()
    gate = asyncio.Lock()

    async def wrapped(tenant_id, kb_id, index_version):
        record = await original(tenant_id, kb_id, index_version)
        task = asyncio.current_task()
        first = False
        async with gate:
            if task not in first_seen:
                first_seen.add(task)
                first = True
                if len(first_seen) >= 2:
                    both_locked.set()
        if first:
            await asyncio.wait_for(both_locked.wait(), timeout=5)
        return record

    store.get_kb_index_version = wrapped
    return original


async def _advance_while_retire_holds_second_check(
    worker, created, start_retire, paused, resume, mutate
):
    loaded, proceed, original_security = _pause_after_first_security(worker.run_service)
    advance_task = asyncio.create_task(
        worker.run_service.advance_run(TN, created.run.run_id, owner_id="wait-owner")
    )
    retire_task = None
    try:
        await asyncio.wait_for(loaded.wait(), timeout=5)
        retire_task = start_retire()
        await paused.wait()
        proceed.set()
        waiter = asyncio.create_task(
            _wait_for_lock_waiters(
                worker.settings.database_url, query_contains="pg_advisory_xact_lock"
            )
        )
        done, _pending = await asyncio.wait(
            {advance_task, waiter}, return_when=asyncio.FIRST_COMPLETED, timeout=5
        )
        if advance_task in done:
            waiter.cancel()
            await asyncio.gather(waiter, return_exceptions=True)
            result = advance_task.result()
            raise AssertionError(f"worker finished before retire committed: status={result.status}")
        await waiter
        mutate()
        resume.set()
        retired = await retire_task
        result = await advance_task
        return retired, result
    finally:
        worker.run_service._scenario_security = original_security
        proceed.set()
        resume.set()
        if not advance_task.done():
            advance_task.cancel()
            await asyncio.gather(advance_task, return_exceptions=True)
        if retire_task is not None and not retire_task.done():
            retire_task.cancel()
            await asyncio.gather(retire_task, return_exceptions=True)


async def test_second_version_check_wait_fails_when_principal_disabled(migrated_temp_db):
    url = migrated_temp_db
    ctx = _seed(url)
    admin = _seed_admin(url)
    worker = _worker(url, {})
    provider = _CountingChat()
    route = ModelDeploymentSpec("offline", "chat-default", "fake", "chat-test")
    gateway = ModelGateway(provider, ModelRouter(ModelRouterConfig((route,))))
    paused, resume, original = _pause_ref_count(worker.run_store)
    async with worker.worker_runtime.open():
        saver = DeferredPostgresSaver(worker.run_pool)
        scenario = GeneralChatScenario(gateway, saver)
        worker.run_service.scenario_registry = {"general_chat": {"1": scenario}}
        _insert_release(url, "general_chat", "1", "active")
        created = await worker.run_service.create_run(
            ctx,
            scene_id="general_chat",
            scene_version="1",
            input_payload={"question": "你好"},
        )

        def start_retire():
            return asyncio.create_task(
                worker.release_service.retire_release(
                    admin, scene_id="general_chat", scene_version="1", force=True
                )
            )

        def disable():
            with psycopg.connect(url) as conn:
                conn.execute(
                    "UPDATE control.principals SET status='disabled' WHERE principal_id=%s",
                    (OWNER,),
                )

        try:
            retired, result = await _advance_while_retire_holds_second_check(
                worker, created, start_retire, paused, resume, disable
            )
        finally:
            worker.run_store.count_active_snapshot_refs = original
        completed = await worker.run_store.get_run(TN, created.run.run_id)
        assert retired.status == "retiring"
        assert result.status is RunStatus.FAILED
        assert completed.status is RunStatus.FAILED
        assert provider.calls == 0


async def test_resume_wait_reloads_revoked_kb_allowlist(migrated_temp_db):
    url = migrated_temp_db
    ctx = _seed(url, allowed_kb_ids=(KB,))
    admin = _seed_admin(url)
    _grant_kb_read(url)
    scenario = VersionedScenario("1", pause=True, kb_id=KB)
    worker = _worker(url, {scenario.scene_id: {scenario.scene_version: scenario}})
    scenario.pool = worker.run_pool
    paused, resume, original = _pause_ref_count(worker.run_store)
    async with worker.worker_runtime.open():
        scenario.policy = worker.policy_engine
        _insert_release(url, scenario.scene_id, "1", "active")
        created, waiting = await _pause_run(worker, ctx, scenario.scene_id, "1")
        await worker.run_service.submit_approval_decision(
            replace(ctx, principal_id=ACTOR, actor_id=ACTOR),
            run_id=created.run.run_id,
            approval_id=waiting.approval_id,
            decision="approved",
            expected_state_version=waiting.new_state_version,
            interrupt_id="interrupt-1",
        )

        def start_retire():
            return asyncio.create_task(
                worker.release_service.retire_release(
                    admin, scene_id=scenario.scene_id, scene_version="1", force=True
                )
            )

        def revoke():
            with psycopg.connect(url) as conn:
                conn.execute(
                    "UPDATE control.principals SET allowed_kb_ids='{}' WHERE principal_id=%s",
                    (OWNER,),
                )

        try:
            retired, result = await _advance_while_retire_holds_second_check(
                worker, created, start_retire, paused, resume, revoke
            )
        finally:
            worker.run_store.count_active_snapshot_refs = original
        completed = await worker.run_store.get_run(TN, created.run.run_id)
        assert retired.status == "retiring"
        assert result.status is RunStatus.FAILED
        assert completed.status is RunStatus.FAILED
        assert scenario.advanced == 2


async def _advance_two_scenes_after_first_kb_lock(worker, first_id, second_id):
    original = _rendezvous_after_first_kb_lock(worker.control_store)
    first = asyncio.create_task(worker.run_service.advance_run(TN, first_id, owner_id="lock-a"))
    second = asyncio.create_task(worker.run_service.advance_run(TN, second_id, owner_id="lock-b"))
    try:
        results = await asyncio.gather(first, second, return_exceptions=True)
    finally:
        worker.control_store.get_kb_index_version = original
        for task in (first, second):
            if not task.done():
                task.cancel()
        await asyncio.gather(first, second, return_exceptions=True)
    return results


@pytest.mark.parametrize("fallback", [False, True])
async def test_concurrent_multi_index_advances_share_kb_lock_order(migrated_temp_db, fallback):
    url = migrated_temp_db
    ctx = _seed(url)
    default_kb = "policies"
    scene_a = VersionedScenario(
        "1", scene_id="lock-a", index_versions={"default": "v1", "finance": "v1"}
    )
    scene_b_indexes = {"finance": "v1", "policies": "v1"}
    scene_b = VersionedScenario("1", scene_id="lock-b", index_versions=scene_b_indexes)
    worker = _worker(
        url,
        {
            scene_a.scene_id: {scene_a.scene_version: scene_a},
            scene_b.scene_id: {scene_b.scene_version: scene_b},
        },
        default_kb_id=default_kb,
    )
    async with worker.worker_runtime.open():
        _insert_release(url, scene_a.scene_id, "1", "active")
        _insert_release(url, scene_b.scene_id, "1", "active")
        _insert_index(url, "finance", "v1", "active")
        if fallback:
            _insert_index(url, "default", "v1", "active")
        else:
            _insert_index(url, default_kb, "v1", "active")
        first = await worker.run_service.create_run(
            ctx, scene_id=scene_a.scene_id, scene_version="1", input_payload={"a": True}
        )
        second = await worker.run_service.create_run(
            ctx, scene_id=scene_b.scene_id, scene_version="1", input_payload={"b": True}
        )
        results = await _advance_two_scenes_after_first_kb_lock(
            worker, first.run.run_id, second.run.run_id
        )
        assert all(not isinstance(item, BaseException) for item in results), results
        assert [item.status for item in results] == [
            RunStatus.SUCCEEDED,
            RunStatus.SUCCEEDED,
        ]
        first_run = await worker.run_store.get_run(TN, first.run.run_id)
        second_run = await worker.run_store.get_run(TN, second.run.run_id)
        assert first_run.status is RunStatus.SUCCEEDED
        assert second_run.status is RunStatus.SUCCEEDED
        assert scene_a.advanced == 1 and scene_b.advanced == 1
