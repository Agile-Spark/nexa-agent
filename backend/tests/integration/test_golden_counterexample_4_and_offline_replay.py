from __future__ import annotations

import asyncio
import json
import os
import subprocess
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from pathlib import Path

import psycopg
import pytest
from langgraph.checkpoint.base import empty_checkpoint
from langgraph.graph import END, START, StateGraph
from langgraph.types import Interrupt
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb
from psycopg_pool import AsyncConnectionPool
from tests.integration.test_nexa_knowledge_qa import (
    DOC,
    PASSAGE,
    QUESTION,
    TITLE,
    OfflineProvider,
    _seed_docs,
)
from tests.integration.test_nexa_knowledge_qa import KB as KNOWLEDGE_KB

from nexa.composition import NexaSettings
from nexa.composition.wiring import run_offline_replay, wire_offline_replay, wire_worker
from nexa.contracts.errors import (
    ActiveReferencesError,
    AuthorizationError,
    ControlStoreUnavailableError,
    KnowledgeStoreUnavailableError,
    ReplayBlocked,
    VersionConflict,
)
from nexa.contracts.run import (
    ApprovalDraft,
    CandidateEvent,
    ResumeSignal,
    RunStatus,
    ScenarioManifest,
    ScenarioOutcome,
)
from nexa.contracts.security import SecurityContext
from nexa.l3_scenarios.controlled import ControlledScenario
from nexa.l3_scenarios.langgraph_bridge import LangGraphScenarioBridge
from nexa.l6_adapters.checkpointer import DeferredPostgresSaver
from nexa.l6_adapters.db.transition_transaction import transition_transaction
from nexa.l6_adapters.model_runtime import LiteLLMModelProvider
from nexa.l6_adapters.repositories.control_repo import (
    PostgresControlRepository,
    control_write_transaction,
)

pytestmark = pytest.mark.asyncio

TN = "default"
OWNER = "golden-owner"
ACTOR = "golden-approver"
ADMIN = "golden-admin"
BACKEND = Path(__file__).resolve().parents[2]
CORE_TABLES = (
    "runtime.runs",
    "runtime.run_events",
    "runtime.run_checkpoint_refs",
    "runtime.checkpoints",
    "runtime.checkpoint_blobs",
    "runtime.checkpoint_writes",
    "runtime.run_signals",
    "runtime.approvals",
    "runtime.operation_ledger",
    "control.audit_logs",
)


def _approver(ctx: SecurityContext) -> SecurityContext:
    return replace(ctx, principal_id=ACTOR, actor_id=ACTOR)


def _ctx(principal_id, roles, allowed=()):
    now = datetime.now(UTC)
    return SecurityContext(
        TN,
        principal_id,
        ACTOR if principal_id == OWNER else principal_id,
        frozenset(roles),
        frozenset(),
        frozenset(allowed),
        f"request-{principal_id}",
        now,
        now + timedelta(hours=1),
    )


def _seed_principal(url, principal_id, roles, *, allowed=(), status="active", scopes=()):
    with psycopg.connect(url) as conn:
        conn.execute(
            """INSERT INTO control.principals
               (tenant_id, principal_id, principal_kind, username, username_key,
                password_hash, roles, allowed_kb_ids, scopes, status)
               VALUES (%s,%s,'user',%s,%s,'unused',%s,%s,%s,%s)
               ON CONFLICT (tenant_id, principal_id) DO UPDATE
               SET roles=EXCLUDED.roles, allowed_kb_ids=EXCLUDED.allowed_kb_ids,
                   scopes=EXCLUDED.scopes, status=EXCLUDED.status""",
            (
                TN,
                principal_id,
                principal_id,
                principal_id,
                list(roles),
                list(allowed),
                list(scopes),
                status,
            ),
        )
    return _ctx(principal_id, roles, allowed)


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
    def __init__(self, version, *, scene_id="goldenv1", pause=False, policy=None, kb_id=None):
        self.scene_id = scene_id
        self.scene_version = version
        self.manifest = ScenarioManifest(f"state/{version}", "policy/1", "route/1")
        self.pool = None
        self.pause = pause
        self.policy = policy
        self.kb_id = kb_id
        self.advanced = 0
        self.last_checkpoint_id = None
        self.last_signal = None

    async def _pending_interrupt_ids(self, thread, checkpoint_id):
        saver = DeferredPostgresSaver(self.pool)
        session = saver.open_session(thread, checkpoint_id)
        saved = await session.saver.aget_tuple(_config(thread, checkpoint_id))
        if saved is None:
            return ()
        found = []
        for item in saved.pending_writes or ():
            channel = item[1] if len(item) > 1 else None
            value = item[2] if len(item) > 2 else None
            if channel != "__interrupt__":
                continue
            interrupts = value if isinstance(value, (list, tuple)) else (value,)
            found.extend(getattr(interrupt, "id", None) for interrupt in interrupts)
        return tuple(found)

    async def advance(self, ctx, checkpoint_id, signal):
        self.advanced += 1
        self.last_checkpoint_id = checkpoint_id
        self.last_signal = signal
        if not self.pause:
            return ScenarioOutcome(
                "succeeded",
                candidate_events=(CandidateEvent("run.succeeded"),),
                result_payload={"scene_version": ctx.snapshot.scene_version},
            )
        saver = DeferredPostgresSaver(self.pool)
        thread = f"{ctx.security.tenant_id}:{ctx.run_id}"
        if signal is not None:
            pending = (
                await self._pending_interrupt_ids(thread, checkpoint_id) if checkpoint_id else ()
            )
            if (
                checkpoint_id is None
                or signal.interrupt_id != "interrupt-1"
                or pending != ("interrupt-1",)
            ):
                return ScenarioOutcome(
                    "failed",
                    candidate_events=(
                        CandidateEvent("run.failed", {"error_code": "approval_mismatch"}),
                    ),
                    error_code="approval_mismatch",
                )
            if self.policy is not None:
                allowed = await self.policy.authorize(
                    ctx.security, "kb:read", f"kb:{self.kb_id}", {"kb_id": self.kb_id}
                )
                if not allowed:
                    return ScenarioOutcome(
                        "failed",
                        candidate_events=(
                            CandidateEvent("run.failed", {"error_code": AuthorizationError.code}),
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
            approval_draft=ApprovalDraft(
                "op-1",
                "step-1",
                "controlled.tool",
                "1",
                "controlled:target",
                "hash",
                {},
                interrupt_id="interrupt-1",
            ),
        )


def _worker(url, registry, settings=None):
    container = wire_worker(settings or NexaSettings(database_url=url), scenario_registry=registry)
    return container


async def _pause_run(worker, ctx, scene_id, scene_version="1"):
    created = await worker.run_service.create_run(
        ctx, scene_id=scene_id, scene_version=scene_version, input_payload={"text": "saved"}
    )
    waiting = await worker.run_service.advance_run(TN, created.run.run_id, owner_id="pause-owner")
    assert waiting.status is RunStatus.WAITING_APPROVAL
    return created, waiting


async def _resume_run(worker, ctx, created, waiting):
    await worker.run_service.submit_approval_decision(
        _approver(ctx),
        run_id=created.run.run_id,
        approval_id=waiting.approval_id,
        decision="approved",
        expected_state_version=waiting.new_state_version,
        interrupt_id="interrupt-1",
    )
    return await worker.run_service.advance_run(TN, created.run.run_id, owner_id="resume-owner")


def _grant_kb_read(url, kb_id):
    with psycopg.connect(url) as conn:
        rules, version = conn.execute(
            """SELECT rules_jsonb, policy_version FROM control.policies
               WHERE tenant_id=%s AND active""",
            (TN,),
        ).fetchone()
        rules["rules"].append(
            {
                "effect": "allow",
                "roles": ["*"],
                "actions": ["kb:read"],
                "resources": [f"kb:{kb_id}"],
                "conditions": {"kb_in_allowed_kbs": True},
            }
        )
        conn.execute(
            "UPDATE control.policies SET rules_jsonb=%s WHERE tenant_id=%s AND policy_version=%s",
            (Jsonb(rules), TN, version),
        )


def _deny_kb_read(url, kb_id):
    with psycopg.connect(url) as conn:
        rules, version = conn.execute(
            """SELECT rules_jsonb, policy_version FROM control.policies
               WHERE tenant_id=%s AND active""",
            (TN,),
        ).fetchone()
        rules["rules"].append(
            {
                "effect": "deny",
                "roles": ["*"],
                "actions": ["kb:read"],
                "resources": [f"kb:{kb_id}"],
            }
        )
        conn.execute(
            "UPDATE control.policies SET rules_jsonb=%s WHERE tenant_id=%s AND policy_version=%s",
            (Jsonb(rules), TN, version),
        )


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


def _failed_event(url, run_id):
    with psycopg.connect(url) as conn:
        return conn.execute(
            """SELECT payload_jsonb FROM runtime.run_events
               WHERE run_id=%s AND event_type='run.failed'
               ORDER BY seq DESC LIMIT 1""",
            (run_id,),
        ).fetchone()


def _run_row(url, run_id):
    with psycopg.connect(url) as conn:
        return conn.execute(
            "SELECT status, state_version FROM runtime.runs WHERE run_id=%s",
            (run_id,),
        ).fetchone()


def _model_attempts(url):
    with psycopg.connect(url) as conn:
        return conn.execute(
            "SELECT count(*) FROM control.audit_logs WHERE action='model:attempt'"
        ).fetchone()[0]


def _kb_reads(url):
    with psycopg.connect(url) as conn:
        return conn.execute(
            "SELECT count(*) FROM control.audit_logs WHERE action='kb:read'"
        ).fetchone()[0]


def _table_snapshot(url):
    snapshot = {}
    with psycopg.connect(url) as conn:
        for table in CORE_TABLES:
            rows = conn.execute(f"SELECT * FROM {table}").fetchall()
            snapshot[table] = (len(rows), tuple(sorted(repr(row) for row in rows)))
    return snapshot


def _cli_replay(url, run_id, extra_env=None, pythonpath=None):
    env = os.environ.copy()
    env["DATABASE_URL"] = url
    env["LANGSMITH_TRACING"] = "false"
    if extra_env:
        env.update(extra_env)
    if pythonpath:
        current = env.get("PYTHONPATH", "")
        env["PYTHONPATH"] = pythonpath if not current else f"{pythonpath}{os.pathsep}{current}"
    return subprocess.run(
        [
            "uv",
            "run",
            "python",
            "-m",
            "entrypoints.cli",
            "offline-replay",
            "--tenant-id",
            TN,
            "--run-id",
            run_id,
        ],
        cwd=BACKEND,
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )


async def test_golden_counterexample_4_cross_version_resume_and_x1(migrated_temp_db):
    url = migrated_temp_db
    ctx = _seed_principal(url, OWNER, ("employee",), allowed=("company-policy",))
    admin = _seed_principal(url, ADMIN, ("admin",), allowed=("company-policy",))
    v1 = VersionedScenario("1", pause=True)
    v2 = VersionedScenario("2", pause=True)
    registry = {v1.scene_id: {"1": v1, "2": v2}}
    worker = _worker(url, registry)
    v1.pool = v2.pool = worker.run_pool
    async with worker.worker_runtime.open():
        await worker.release_service.publish_release(
            admin,
            scene_id=v1.scene_id,
            scene_version="1",
            manifest=v1.manifest.document(v1.scene_id, "1"),
        )
        created, waiting = await _pause_run(worker, ctx, v1.scene_id, "1")
        blocked_retired, waiting_retired = await _pause_run(worker, ctx, v1.scene_id, "1")
        missing, waiting_missing = await _pause_run(worker, ctx, v1.scene_id, "1")
        _grant_kb_read(url, "company-policy")
        v1.policy = worker.policy_engine
        v1.kb_id = "company-policy"
        denied, waiting_denied = await _pause_run(worker, ctx, v1.scene_id, "1")
        disabled, waiting_disabled = await _pause_run(worker, ctx, v1.scene_id, "1")
        run = await worker.run_store.get_run(TN, created.run.run_id)
        snapshot = await worker.run_store.get_snapshot(TN, created.run.run_id)
        assert run.status is RunStatus.WAITING_APPROVAL
        assert run.checkpoint_id and snapshot.scene_version == "1"
        paused_checkpoint_id = run.checkpoint_id

        await worker.release_service.publish_release(
            admin,
            scene_id=v1.scene_id,
            scene_version="2",
            manifest=v2.manifest.document(v1.scene_id, "2"),
        )
        with pytest.raises(ActiveReferencesError):
            await worker.release_service.retire_release(
                admin, scene_id=v1.scene_id, scene_version="1", force=False
            )
        retired = await worker.release_service.retire_release(
            admin, scene_id=v1.scene_id, scene_version="1", force=True
        )
        assert retired.status == "retiring"
        with pytest.raises(VersionConflict):
            await worker.run_service.create_run(
                ctx, scene_id=v1.scene_id, scene_version="1", input_payload={}
            )
        newest = await worker.run_service.create_run(ctx, scene_id=v1.scene_id, input_payload={})
        assert newest.snapshot.scene_version == "2"

        resumed = await _resume_run(worker, ctx, created, waiting)
        completed = await worker.run_store.get_run(TN, created.run.run_id)
        assert resumed.status is RunStatus.SUCCEEDED
        assert completed.result_payload == {"scene_version": "1"}
        assert v1.last_checkpoint_id == paused_checkpoint_id
        assert v1.last_signal is not None
        assert v1.last_signal.interrupt_id == "interrupt-1"
        assert v2.advanced == 0

        disabled_advanced = v1.advanced
        with psycopg.connect(url) as conn:
            conn.execute(
                "UPDATE control.principals SET status='disabled' WHERE principal_id=%s",
                (OWNER,),
            )
        disabled_result = await _resume_run(worker, ctx, disabled, waiting_disabled)
        assert disabled_result.status is RunStatus.FAILED
        disabled_run = await worker.run_store.get_run(TN, disabled.run.run_id)
        assert disabled_run.status is RunStatus.FAILED
        assert v1.advanced == disabled_advanced
        assert _failed_event(url, disabled.run.run_id)[0]["error_code"] == AuthorizationError.code
        with psycopg.connect(url) as conn:
            conn.execute(
                "UPDATE control.principals SET status='active' WHERE principal_id=%s",
                (OWNER,),
            )

        _deny_kb_read(url, "company-policy")
        denied_advanced = v1.advanced
        denied_result = await _resume_run(worker, ctx, denied, waiting_denied)
        assert denied_result.status is RunStatus.FAILED
        failed = await worker.run_store.get_run(TN, denied.run.run_id)
        assert failed.status is RunStatus.FAILED
        assert v1.advanced == denied_advanced + 1
        assert _failed_event(url, denied.run.run_id)[0]["error_code"] == AuthorizationError.code

        with psycopg.connect(url) as conn:
            conn.execute(
                """UPDATE control.scene_releases SET status='retired', updated_at=clock_timestamp()
                   WHERE tenant_id=%s AND scene_id=%s AND scene_version='1'""",
                (TN, v1.scene_id),
            )
        retired_advanced = v1.advanced
        retired_v2_advanced = v2.advanced
        await worker.run_service.submit_approval_decision(
            _approver(ctx),
            run_id=blocked_retired.run.run_id,
            approval_id=waiting_retired.approval_id,
            decision="approved",
            expected_state_version=waiting_retired.new_state_version,
            interrupt_id="interrupt-1",
        )
        before_retired = await worker.run_store.get_run(TN, blocked_retired.run.run_id)
        retired_result = await worker.run_service.advance_run(
            TN, blocked_retired.run.run_id, owner_id="resume-owner"
        )
        assert retired_result.status is RunStatus.BLOCKED_VERSION
        retired_run = await worker.run_store.get_run(TN, blocked_retired.run.run_id)
        assert retired_run.status is RunStatus.BLOCKED_VERSION
        assert retired_run.state_version == before_retired.state_version + 1
        assert _run_row(url, blocked_retired.run.run_id) == (
            "blocked_version",
            before_retired.state_version + 1,
        )
        event = _blocked_event(url, blocked_retired.run.run_id)
        assert event[0]["reason"] == "scene_release_retired"
        assert _signal_unconsumed(url, blocked_retired.run.run_id)
        assert v1.advanced == retired_advanced
        assert v2.advanced == retired_v2_advanced

        with psycopg.connect(url) as conn:
            conn.execute(
                """UPDATE control.scene_releases SET status='retiring', updated_at=clock_timestamp()
                   WHERE tenant_id=%s AND scene_id=%s AND scene_version='1'""",
                (TN, v1.scene_id),
            )
        registry[v1.scene_id].pop("1")
        missing_advanced = v1.advanced
        missing_v2_advanced = v2.advanced
        await worker.run_service.submit_approval_decision(
            _approver(ctx),
            run_id=missing.run.run_id,
            approval_id=waiting_missing.approval_id,
            decision="approved",
            expected_state_version=waiting_missing.new_state_version,
            interrupt_id="interrupt-1",
        )
        before_missing = await worker.run_store.get_run(TN, missing.run.run_id)
        missing_result = await worker.run_service.advance_run(
            TN, missing.run.run_id, owner_id="resume-owner"
        )
        assert missing_result.status is RunStatus.BLOCKED_VERSION
        missing_run = await worker.run_store.get_run(TN, missing.run.run_id)
        assert missing_run.status is RunStatus.BLOCKED_VERSION
        assert missing_run.state_version == before_missing.state_version + 1
        assert _blocked_event(url, missing.run.run_id)[0]["reason"] == "scene_artifact_missing"
        assert _signal_unconsumed(url, missing.run.run_id)
        assert v1.advanced == missing_advanced
        assert v2.advanced == missing_v2_advanced


async def test_offline_replay_runtime_check_cli_and_zero_writes(migrated_temp_db):
    url = migrated_temp_db
    ctx = _seed_principal(url, OWNER, ("employee",))
    worker = wire_worker(NexaSettings(database_url=url))
    async with worker.worker_runtime.open():
        created = await worker.run_service.create_run(
            ctx, scene_id="runtime_check", scene_version="1", input_payload={"ok": True}
        )
        result = await worker.run_service.advance_run(TN, created.run.run_id, owner_id="run-owner")
        assert result.status is RunStatus.SUCCEEDED
        run_id = created.run.run_id

    before = _table_snapshot(url)
    report = await run_offline_replay(NexaSettings(database_url=url), tenant_id=TN, run_id=run_id)
    assert report["mode"] == "offline_replay"
    assert report["outcome_kind"] in {"succeeded", "continue", "wait_approval"}
    json.dumps(report)
    cli = _cli_replay(url, run_id)
    assert cli.returncode == 0, cli.stderr
    payload = json.loads(cli.stdout)
    assert payload["run_id"] == run_id
    assert payload["mode"] == "offline_replay"
    assert _table_snapshot(url) == before

    missing = _cli_replay(url, "missing-run")
    assert missing.returncode == 1
    env = os.environ.copy()
    env.pop("DATABASE_URL", None)
    env["LANGSMITH_TRACING"] = "false"
    absent = subprocess.run(
        [
            "uv",
            "run",
            "python",
            "-m",
            "entrypoints.cli",
            "offline-replay",
            "--tenant-id",
            TN,
            "--run-id",
            run_id,
        ],
        cwd=BACKEND,
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )
    assert absent.returncode == 1


async def test_offline_replay_waiting_approval_and_blocked_writes(migrated_temp_db, monkeypatch):
    url = migrated_temp_db
    ctx = _seed_principal(url, OWNER, ("employee",))
    worker = wire_worker(NexaSettings(database_url=url))
    async with worker.worker_runtime.open():
        created = await worker.run_service.create_run(
            ctx,
            scene_id="runtime_check",
            scene_version="1",
            input_payload={"wait_approval": True},
        )
        waiting = await worker.run_service.advance_run(
            TN, created.run.run_id, owner_id="pause-owner"
        )
        run_id = created.run.run_id
        assert waiting.status is RunStatus.WAITING_APPROVAL
        paused = await worker.run_store.get_run(TN, run_id)
        paused_checkpoint = paused.checkpoint_id
        await worker.run_service.submit_approval_decision(
            _approver(ctx),
            run_id=run_id,
            approval_id=waiting.approval_id,
            decision="approved",
            expected_state_version=waiting.new_state_version,
            interrupt_id="interrupt-1",
        )
        assert _signal_unconsumed(url, run_id)

    before = _table_snapshot(url)
    replay = wire_offline_replay(NexaSettings(database_url=url))
    async with replay.run_pool:
        report = await replay.run_service.replay_offline(TN, run_id)
    assert report.outcome_kind == "succeeded"
    assert report.result_payload == {"wait_approval": True}
    cli = _cli_replay(url, run_id)
    assert cli.returncode == 0, cli.stderr
    payload = json.loads(cli.stdout)
    assert payload["outcome_kind"] == "succeeded"
    assert payload["result_payload"] == {"wait_approval": True}
    assert _signal_unconsumed(url, run_id)
    run = None
    replay_check = wire_offline_replay(NexaSettings(database_url=url))
    async with replay_check.run_pool:
        run = await replay_check.run_store.get_run(TN, run_id)
    assert run.checkpoint_id == paused_checkpoint
    assert _table_snapshot(url) == before

    production_calls = {"send": 0, "lookup": 0}
    live_preview = wire_worker(NexaSettings(database_url=url))
    write_cls = type(live_preview.biz_write)
    original_send = write_cls.send
    original_lookup = write_cls.lookup

    async def counted_send(self, ctx, operation_id, target_resource, payload):
        production_calls["send"] += 1
        return await original_send(self, ctx, operation_id, target_resource, payload)

    async def counted_lookup(self, ctx, operation_id):
        production_calls["lookup"] += 1
        return await original_lookup(self, ctx, operation_id)

    monkeypatch.setattr(write_cls, "send", counted_send)
    monkeypatch.setattr(write_cls, "lookup", counted_lookup)

    class SendProbe:
        scene_id = "runtime_check"
        scene_version = "1"
        manifest = ControlledScenario.manifest

        def __init__(self, write):
            self.write = write
            self.entered = 0

        async def advance(self, ctx, checkpoint_id, signal):
            self.entered += 1
            await self.write.send(ctx.security, "op", "resource", {})
            return ScenarioOutcome("succeeded")

    class LookupProbe:
        scene_id = "runtime_check"
        scene_version = "1"
        manifest = ControlledScenario.manifest

        def __init__(self, write):
            self.write = write
            self.entered = 0

        async def advance(self, ctx, checkpoint_id, signal):
            self.entered += 1
            await self.write.lookup(ctx.security, "op")
            return ScenarioOutcome("succeeded")

    live = wire_worker(NexaSettings(database_url=url))
    async with live.worker_runtime.open():
        created = await live.run_service.create_run(
            ctx, scene_id="runtime_check", scene_version="1", input_payload={"probe": True}
        )
        await live.run_service.advance_run(TN, created.run.run_id, owner_id="probe-owner")
        probe_run = created.run.run_id
        await live.biz_write.send(None, "probe-live", "resource", {})
        await live.biz_write.lookup(None, "probe-live")
    assert production_calls == {"send": 1, "lookup": 1}
    production_calls["send"] = 0
    production_calls["lookup"] = 0

    send_replay = wire_offline_replay(NexaSettings(database_url=url))
    send_probe = SendProbe(send_replay.biz_write)
    send_replay = wire_offline_replay(
        NexaSettings(database_url=url),
        scenario_registry={"runtime_check": {"1": send_probe}},
    )
    send_probe.write = send_replay.biz_write
    before_probe = _table_snapshot(url)
    async with send_replay.run_pool:
        with pytest.raises(ReplayBlocked):
            await send_replay.run_service.replay_offline(TN, probe_run)
    assert send_probe.entered == 1
    lookup_replay = wire_offline_replay(NexaSettings(database_url=url))
    lookup_probe = LookupProbe(lookup_replay.biz_write)
    lookup_replay = wire_offline_replay(
        NexaSettings(database_url=url),
        scenario_registry={"runtime_check": {"1": lookup_probe}},
    )
    lookup_probe.write = lookup_replay.biz_write
    async with lookup_replay.run_pool:
        with pytest.raises(ReplayBlocked):
            await lookup_replay.run_service.replay_offline(TN, probe_run)
    assert lookup_probe.entered == 1
    assert production_calls == {"send": 0, "lookup": 0}
    assert _table_snapshot(url) == before_probe


async def test_offline_replay_general_chat_mock_response(migrated_temp_db, tmp_path, monkeypatch):
    url = migrated_temp_db
    ctx = _seed_principal(url, OWNER, ("employee",))
    config = tmp_path / "models.yaml"
    config.write_text(
        """model_list:
  - model_name: chat-default
    litellm_params:
      model: openai/gpt-4o-mini
      api_key: offline
      mock_response: "offline-replay-answer"
""",
        encoding="utf-8",
    )
    settings = NexaSettings(
        database_url=url,
        model_config_path=str(config),
        embedding_provider="litellm",
        chat_model="chat-default",
    )
    chat_env = {
        "RAG_MODEL_CONFIG": str(config),
        "RAG_EMBEDDING_PROVIDER": "litellm",
        "RAG_CHAT_MODEL": "chat-default",
    }
    worker = wire_worker(settings)
    async with worker.worker_runtime.open():
        created = await worker.run_service.create_run(
            ctx,
            scene_id="general_chat",
            scene_version="1",
            input_payload={"question": "hello", "history": []},
        )
        result = await worker.run_service.advance_run(TN, created.run.run_id, owner_id="chat-owner")
        assert result.status is RunStatus.SUCCEEDED
        run_id = created.run.run_id
        queued = await worker.run_service.create_run(
            ctx,
            scene_id="general_chat",
            scene_version="1",
            input_payload={"question": "queued-hello", "history": []},
        )
        queued_id = queued.run.run_id
        attempts_before_live = _model_attempts(url)
        with pytest.raises(ReplayBlocked):
            await worker.run_service.replay_offline(TN, queued_id)
        assert _model_attempts(url) == attempts_before_live

    before = _table_snapshot(url)
    report = await run_offline_replay(settings, tenant_id=TN, run_id=run_id)
    assert report["mode"] == "offline_replay"
    assert report["outcome_kind"] == "succeeded"
    cli = _cli_replay(url, run_id, extra_env=chat_env)
    assert cli.returncode == 0, cli.stderr
    assert json.loads(cli.stdout)["outcome_kind"] == "succeeded"
    assert _table_snapshot(url) == before

    provider_calls = {"n": 0}
    original = LiteLLMModelProvider.acomplete

    async def counted(self, request, *, deployment):
        provider_calls["n"] += 1
        return await original(self, request, deployment=deployment)

    monkeypatch.setattr(LiteLLMModelProvider, "acomplete", counted)
    queued_before = _table_snapshot(url)
    attempts_before = _model_attempts(url)
    queued_report = await run_offline_replay(settings, tenant_id=TN, run_id=queued_id)
    assert queued_report["outcome_kind"] == "succeeded"
    assert queued_report["result_payload"]["answer"] == "offline-replay-answer"
    assert provider_calls["n"] > 0
    assert _model_attempts(url) == attempts_before
    queued_cli = _cli_replay(url, queued_id, extra_env=chat_env)
    assert queued_cli.returncode == 0, queued_cli.stderr
    queued_payload = json.loads(queued_cli.stdout)
    assert queued_payload["outcome_kind"] == "succeeded"
    assert queued_payload["result_payload"]["answer"] == "offline-replay-answer"
    assert _model_attempts(url) == attempts_before
    assert _table_snapshot(url) == queued_before


async def test_offline_replay_knowledge_qa_zero_writes(kb_settings, monkeypatch, tmp_path):
    url = kb_settings.database_url
    ctx = _seed_principal(
        url, OWNER, ("employee",), allowed=(KNOWLEDGE_KB,), scopes=("knowledge:test",)
    )
    _grant_kb_read(url, KNOWLEDGE_KB)
    with psycopg.connect(url) as conn:
        conn.execute(
            """INSERT INTO control.kbs (tenant_id, kb_id, name, active_index_version)
               VALUES (%s,%s,%s,'v1')""",
            (TN, KNOWLEDGE_KB, "policies"),
        )
        conn.execute(
            """INSERT INTO control.kb_index_versions
               (tenant_id,kb_id,index_version,embedding_model,dim,status)
               VALUES (%s,%s,'v1','fake',1024,'active')""",
            (TN, KNOWLEDGE_KB),
        )
    await asyncio.to_thread(_seed_docs, kb_settings, [(DOC, TITLE, "travel", PASSAGE, 1)])
    config = tmp_path / "models.yaml"
    config.write_text(
        """
model_list:
  - model_name: chat-default
    litellm_params: {model: openai/gpt-4o-mini, api_key: offline}
  - model_name: bge-m3
    litellm_params: {model: openai/bge-m3, api_key: offline}
    model_info: {mode: embedding}
  - model_name: rerank
    litellm_params: {model: cohere/rerank-v3.5, api_key: offline}
    model_info: {mode: rerank}
""",
        encoding="utf-8",
    )
    provider = OfflineProvider("standard")

    async def complete(self, request, *, deployment):
        return await provider.acomplete(request, deployment=deployment)

    async def embed(self, request, *, deployment):
        return await provider.aembed(request, deployment=deployment)

    async def rerank(self, request, *, deployment):
        return await provider.arerank(request, deployment=deployment)

    monkeypatch.setattr(LiteLLMModelProvider, "acomplete", complete)
    monkeypatch.setattr(LiteLLMModelProvider, "aembed", embed)
    monkeypatch.setattr(LiteLLMModelProvider, "arerank", rerank)
    settings = NexaSettings(
        database_url=url,
        model_config_path=str(config),
        embedding_provider="litellm",
        knowledge_tenant_id=TN,
        knowledge_kb_id=KNOWLEDGE_KB,
        knowledge_schema=kb_settings.schema,
        knowledge_rerank_model="rerank",
        chat_model="chat-default",
    )
    worker = wire_worker(settings)
    async with worker.worker_runtime.open():
        created = await worker.run_service.create_run(
            ctx,
            scene_id="knowledge_qa",
            scene_version="1",
            input_payload={"question": QUESTION, "history": []},
        )
        result = await worker.run_service.advance_run(TN, created.run.run_id, owner_id="kb-owner")
        run = await worker.run_store.get_run(TN, created.run.run_id)
        assert result.status in {RunStatus.SUCCEEDED, RunStatus.FAILED, RunStatus.WAITING_APPROVAL}
        run_id = created.run.run_id
        assert run is not None
        queued = await worker.run_service.create_run(
            ctx,
            scene_id="knowledge_qa",
            scene_version="1",
            input_payload={"question": QUESTION, "history": []},
        )
        queued_id = queued.run.run_id

    before = _table_snapshot(url)
    report = await run_offline_replay(settings, tenant_id=TN, run_id=run_id)
    assert report["mode"] == "offline_replay"
    assert "outcome_kind" in report
    json.dumps(report)
    assert _table_snapshot(url) == before

    provider.requests.clear()
    queued_before = _table_snapshot(url)
    reads_before = _kb_reads(url)
    attempts_before = _model_attempts(url)
    queued_report = await run_offline_replay(settings, tenant_id=TN, run_id=queued_id)
    assert queued_report["mode"] == "offline_replay"
    assert queued_report["outcome_kind"] == "succeeded"
    assert queued_report["result_payload"]["citations"]
    assert provider.requests
    assert _kb_reads(url) == reads_before
    assert _model_attempts(url) == attempts_before
    hook_dir = tmp_path / "cli-hook"
    hook_dir.mkdir()
    (hook_dir / "sitecustomize.py").write_text(
        "from nexa.l6_adapters.model_runtime import LiteLLMModelProvider\n"
        "from tests.integration.test_nexa_knowledge_qa import OfflineProvider\n"
        "_provider = OfflineProvider('standard')\n"
        "async def _complete(self, request, *, deployment):\n"
        "    return await _provider.acomplete(request, deployment=deployment)\n"
        "async def _embed(self, request, *, deployment):\n"
        "    return await _provider.aembed(request, deployment=deployment)\n"
        "async def _rerank(self, request, *, deployment):\n"
        "    return await _provider.arerank(request, deployment=deployment)\n"
        "LiteLLMModelProvider.acomplete = _complete\n"
        "LiteLLMModelProvider.aembed = _embed\n"
        "LiteLLMModelProvider.arerank = _rerank\n",
        encoding="utf-8",
    )
    queued_cli = _cli_replay(
        url,
        queued_id,
        extra_env={
            "RAG_MODEL_CONFIG": str(config),
            "RAG_EMBEDDING_PROVIDER": "litellm",
            "RAG_CHAT_MODEL": "chat-default",
            "NEXA_KNOWLEDGE_TENANT_ID": TN,
            "NEXA_KNOWLEDGE_KB_ID": KNOWLEDGE_KB,
            "NEXA_KNOWLEDGE_SCHEMA": kb_settings.schema,
            "NEXA_KNOWLEDGE_RERANK_MODEL": "rerank",
        },
        pythonpath=f"{hook_dir}{os.pathsep}{BACKEND}",
    )
    assert queued_cli.returncode == 0, queued_cli.stderr
    cli_payload = json.loads(queued_cli.stdout)
    assert cli_payload["outcome_kind"] == "succeeded"
    assert cli_payload["result_payload"]["citations"]
    assert _kb_reads(url) == reads_before
    assert _model_attempts(url) == attempts_before
    assert _table_snapshot(url) == queued_before


async def test_read_only_control_repo_ignores_live_transactions(migrated_temp_db):
    url = migrated_temp_db
    readonly = PostgresControlRepository(url, read_only=True)
    async with readonly._connection() as conn:
        row = await (await conn.execute("SHOW transaction_read_only")).fetchone()
        assert row["transaction_read_only"] == "on"
        independent = conn
    async with await psycopg.AsyncConnection.connect(url, row_factory=dict_row) as live:
        token = transition_transaction.set((url, live))
        write_token = control_write_transaction.set((url, live))
        try:
            async with readonly._connection() as nested:
                assert nested is not live
                assert nested is not independent
                row = await (await nested.execute("SHOW transaction_read_only")).fetchone()
                assert row["transaction_read_only"] == "on"
            await live.execute("BEGIN")
            before = await (
                await live.execute(
                    """SELECT count(*) AS n FROM pg_locks
                       WHERE locktype = 'advisory' AND pid = pg_backend_pid()"""
                )
            ).fetchone()
            await readonly.get_scene_release(TN, "runtime_check", "1")
            after = await (
                await live.execute(
                    """SELECT count(*) AS n FROM pg_locks
                       WHERE locktype = 'advisory' AND pid = pg_backend_pid()"""
                )
            ).fetchone()
            assert after["n"] == before["n"]
            await live.execute("ROLLBACK")

            async def _inspect_account_lock(store):
                async with store._connection() as nested:
                    assert nested is not live
                    row = await (await nested.execute("SHOW transaction_read_only")).fetchone()
                    assert row["transaction_read_only"] == "on"
                acquired = await (
                    await live.execute(
                        """SELECT pg_try_advisory_xact_lock(
                               hashtextextended('nexa:accounts:' || %s, 0)
                           ) AS locked""",
                        (TN,),
                    )
                ).fetchone()
                return acquired["locked"]

            await live.execute("BEGIN")
            assert await readonly.run_in_account_lock(TN, _inspect_account_lock) is True
            await live.execute("ROLLBACK")
        finally:
            control_write_transaction.reset(write_token)
            transition_transaction.reset(token)


async def test_offline_replay_cli_propagates_graph_blocked_and_store_errors(
    migrated_temp_db, monkeypatch
):
    url = migrated_temp_db
    ctx = _seed_principal(url, OWNER, ("employee",))
    worker = wire_worker(NexaSettings(database_url=url))
    async with worker.worker_runtime.open():
        created = await worker.run_service.create_run(
            ctx, scene_id="runtime_check", scene_version="1", input_payload={"ok": True}
        )
        run_id = created.run.run_id

    class RaisingScenario:
        scene_id = "runtime_check"
        scene_version = "1"
        manifest = ControlledScenario.manifest

        def __init__(self, saver, error):
            self.error = error
            self.bridge = LangGraphScenarioBridge(saver)
            graph = StateGraph(dict)
            graph.add_node("raise_error", self._raise)
            graph.add_edge(START, "raise_error")
            graph.add_edge("raise_error", END)
            self.graph = graph.compile()

        async def _raise(self, state):
            raise self.error

        async def advance(self, ctx, checkpoint_id, signal):
            return await self.bridge.advance(
                self.graph,
                ctx,
                checkpoint_id,
                signal,
                initial_input=lambda: {"ok": True},
                result_payload=lambda state: {"ok": True},
            )

    from entrypoints import cli

    monkeypatch.setenv("DATABASE_URL", url)
    monkeypatch.setenv("LANGSMITH_TRACING", "false")
    for error in (
        ReplayBlocked("offline replay is blocked"),
        ControlStoreUnavailableError("control store unavailable"),
    ):

        async def fake_replay(
            settings,
            *,
            tenant_id,
            run_id,
            checkpoint_id=None,
            scenario_registry=None,
            injected=error,
        ):
            from nexa.composition.wiring import _jsonable_replay

            container = wire_offline_replay(settings)
            scenario = RaisingScenario(container.run_store.saver, injected)
            container.run_service.scenario_registry = {"runtime_check": {"1": scenario}}
            async with container.run_pool:
                result = await container.run_service.replay_offline(
                    tenant_id, run_id, checkpoint_id=checkpoint_id
                )
            return _jsonable_replay(result)

        monkeypatch.setattr(cli, "run_offline_replay", fake_replay)
        monkeypatch.setattr(
            "sys.argv",
            ["cli", "offline-replay", "--tenant-id", TN, "--run-id", run_id],
        )
        assert await asyncio.to_thread(cli.main) == 1


async def test_offline_replay_rejects_live_scenario_registry(migrated_temp_db, tmp_path):
    url = migrated_temp_db
    ctx = _seed_principal(url, OWNER, ("employee",))
    config = tmp_path / "models.yaml"
    config.write_text(
        """model_list:
  - model_name: chat-default
    litellm_params:
      model: openai/gpt-4o-mini
      api_key: offline
      mock_response: "offline-replay-answer"
""",
        encoding="utf-8",
    )
    settings = NexaSettings(
        database_url=url,
        model_config_path=str(config),
        embedding_provider="litellm",
        chat_model="chat-default",
    )
    worker = wire_worker(settings)
    async with worker.worker_runtime.open():
        queued = await worker.run_service.create_run(
            ctx,
            scene_id="general_chat",
            scene_version="1",
            input_payload={"question": "queued-hello", "history": []},
        )
        queued_id = queued.run.run_id
        before = _table_snapshot(url)
        attempts_before = _model_attempts(url)
        with pytest.raises(ReplayBlocked):
            await worker.run_service.replay_offline(TN, queued_id)
        with pytest.raises(ReplayBlocked, match="live write"):
            await run_offline_replay(
                settings,
                tenant_id=TN,
                run_id=queued_id,
                scenario_registry=worker.run_service.scenario_registry,
            )
        assert _model_attempts(url) == attempts_before
        assert _table_snapshot(url) == before


async def test_offline_replay_rejects_slots_wrapped_live_worker_scenario(
    migrated_temp_db, tmp_path
):
    url = migrated_temp_db
    ctx = _seed_principal(url, OWNER, ("employee",))
    config = tmp_path / "models.yaml"
    config.write_text(
        """model_list:
  - model_name: chat-default
    litellm_params:
      model: openai/gpt-4o-mini
      api_key: offline
      mock_response: "offline-replay-answer"
""",
        encoding="utf-8",
    )
    settings = NexaSettings(
        database_url=url,
        model_config_path=str(config),
        embedding_provider="litellm",
        chat_model="chat-default",
    )
    worker = wire_worker(settings)
    async with worker.worker_runtime.open():
        queued = await worker.run_service.create_run(
            ctx,
            scene_id="general_chat",
            scene_version="1",
            input_payload={"question": "queued-hello", "history": []},
        )
        queued_id = queued.run.run_id
        inner = worker.run_service.scenario_registry["general_chat"]["1"]

        class SlotsWrap:
            __slots__ = ("inner", "manifest")
            scene_id = "general_chat"
            scene_version = "1"

            def __init__(self, wrapped):
                self.inner = wrapped
                self.manifest = wrapped.manifest

            async def advance(self, context, checkpoint_id, signal):
                return await self.inner.advance(context, checkpoint_id, signal)

        registry = {"general_chat": {"1": SlotsWrap(inner)}}
        before = _table_snapshot(url)
        attempts_before = _model_attempts(url)
        with pytest.raises(ReplayBlocked, match="live write"):
            wire_offline_replay(settings, scenario_registry=registry)
        with pytest.raises(ReplayBlocked, match="live write"):
            await run_offline_replay(
                settings,
                tenant_id=TN,
                run_id=queued_id,
                scenario_registry=registry,
            )
        assert _model_attempts(url) == attempts_before
        assert _table_snapshot(url) == before


async def test_offline_replay_rejects_private_and_dict_slot_live_worker_scenario(
    migrated_temp_db, tmp_path
):
    url = migrated_temp_db
    ctx = _seed_principal(url, OWNER, ("employee",))
    config = tmp_path / "models.yaml"
    config.write_text(
        """model_list:
  - model_name: chat-default
    litellm_params:
      model: openai/gpt-4o-mini
      api_key: offline
      mock_response: "offline-replay-answer"
""",
        encoding="utf-8",
    )
    settings = NexaSettings(
        database_url=url,
        model_config_path=str(config),
        embedding_provider="litellm",
        chat_model="chat-default",
    )
    worker = wire_worker(settings)
    async with worker.worker_runtime.open():
        queued = await worker.run_service.create_run(
            ctx,
            scene_id="general_chat",
            scene_version="1",
            input_payload={"question": "queued-hello", "history": []},
        )
        queued_id = queued.run.run_id
        inner = worker.run_service.scenario_registry["general_chat"]["1"]

        class PrivateSlotWrap:
            __slots__ = ("__inner", "manifest")
            scene_id = "general_chat"
            scene_version = "1"

            def __init__(self, wrapped):
                self.__inner = wrapped
                self.manifest = wrapped.manifest

            async def advance(self, context, checkpoint_id, signal):
                return await self.__inner.advance(context, checkpoint_id, signal)

        class DictSlotWrap:
            __slots__ = {"inner": "wrapped", "manifest": "doc"}
            scene_id = "general_chat"
            scene_version = "1"

            def __init__(self, wrapped):
                self.inner = wrapped
                self.manifest = wrapped.manifest

            async def advance(self, context, checkpoint_id, signal):
                return await self.inner.advance(context, checkpoint_id, signal)

        before = _table_snapshot(url)
        attempts_before = _model_attempts(url)
        for wrapped in (PrivateSlotWrap(inner), DictSlotWrap(inner)):
            registry = {"general_chat": {"1": wrapped}}
            with pytest.raises(ReplayBlocked, match="live write"):
                wire_offline_replay(settings, scenario_registry=registry)
            with pytest.raises(ReplayBlocked, match="live write"):
                await run_offline_replay(
                    settings,
                    tenant_id=TN,
                    run_id=queued_id,
                    scenario_registry=registry,
                )
            assert _model_attempts(url) == attempts_before
            assert _table_snapshot(url) == before


async def test_offline_replay_accepts_private_and_dict_slot_custom_scenarios(migrated_temp_db):
    url = migrated_temp_db
    ctx = _seed_principal(url, OWNER, ("employee",))
    worker = wire_worker(NexaSettings(database_url=url))
    async with worker.worker_runtime.open():
        created = await worker.run_service.create_run(
            ctx, scene_id="runtime_check", scene_version="1", input_payload={"ok": True}
        )
        run_id = created.run.run_id

    class OfflinePrivateSlots:
        __slots__ = ("__manifest", "__note")
        scene_id = "runtime_check"
        scene_version = "1"

        def __init__(self):
            self.__manifest = ControlledScenario.manifest
            self.__note = "offline-private"

        @property
        def manifest(self):
            return self.__manifest

        async def advance(self, context, checkpoint_id, signal):
            return ScenarioOutcome("succeeded", result_payload={"slot": "private"})

    class OfflineDictSlots:
        __slots__ = {"manifest": "doc", "note": "offline"}
        scene_id = "runtime_check"
        scene_version = "1"

        def __init__(self):
            self.manifest = ControlledScenario.manifest
            self.note = "offline-dict"

        async def advance(self, context, checkpoint_id, signal):
            return ScenarioOutcome("succeeded", result_payload={"slot": "dict"})

    before = _table_snapshot(url)
    attempts_before = _model_attempts(url)
    for scenario, slot in ((OfflinePrivateSlots(), "private"), (OfflineDictSlots(), "dict")):
        registry = {"runtime_check": {"1": scenario}}
        custom = wire_offline_replay(NexaSettings(database_url=url), scenario_registry=registry)
        assert custom.run_service is not None
        assert custom.run_service.offline_replay is True
        if custom.run_pool is not None:
            await custom.run_pool.close()
        report = await run_offline_replay(
            NexaSettings(database_url=url),
            tenant_id=TN,
            run_id=run_id,
            scenario_registry=registry,
        )
        assert report["mode"] == "offline_replay"
        assert report["outcome_kind"] == "succeeded"
        assert report["result_payload"]["slot"] == slot
        assert _model_attempts(url) == attempts_before
        assert _table_snapshot(url) == before


async def test_offline_replay_rejects_container_subclass_slot_live_worker_scenario(
    migrated_temp_db, tmp_path
):
    url = migrated_temp_db
    ctx = _seed_principal(url, OWNER, ("employee",))
    config = tmp_path / "models.yaml"
    config.write_text(
        """model_list:
  - model_name: chat-default
    litellm_params:
      model: openai/gpt-4o-mini
      api_key: offline
      mock_response: "offline-replay-answer"
""",
        encoding="utf-8",
    )
    settings = NexaSettings(
        database_url=url,
        model_config_path=str(config),
        embedding_provider="litellm",
        chat_model="chat-default",
    )
    worker = wire_worker(settings)
    async with worker.worker_runtime.open():
        queued = await worker.run_service.create_run(
            ctx,
            scene_id="general_chat",
            scene_version="1",
            input_payload={"question": "queued-hello", "history": []},
        )
        queued_id = queued.run.run_id
        inner = worker.run_service.scenario_registry["general_chat"]["1"]

        class DictSlotWrap(dict):
            __slots__ = {"inner": "wrapped", "manifest": "doc"}
            scene_id = "general_chat"
            scene_version = "1"

            def __init__(self, wrapped):
                super().__init__()
                self.inner = wrapped
                self.manifest = wrapped.manifest

            async def advance(self, context, checkpoint_id, signal):
                return await self.inner.advance(context, checkpoint_id, signal)

        class ListPrivateSlotWrap(list):
            __slots__ = ("__inner", "manifest")
            scene_id = "general_chat"
            scene_version = "1"

            def __init__(self, wrapped):
                super().__init__()
                self.__inner = wrapped
                self.manifest = wrapped.manifest

            async def advance(self, context, checkpoint_id, signal):
                return await self.__inner.advance(context, checkpoint_id, signal)

        before = _table_snapshot(url)
        attempts_before = _model_attempts(url)
        for wrapped in (DictSlotWrap(inner), ListPrivateSlotWrap(inner)):
            registry = {"general_chat": {"1": wrapped}}
            with pytest.raises(ReplayBlocked, match="live write"):
                wire_offline_replay(settings, scenario_registry=registry)
            with pytest.raises(ReplayBlocked, match="live write"):
                await run_offline_replay(
                    settings,
                    tenant_id=TN,
                    run_id=queued_id,
                    scenario_registry=registry,
                )
            assert _model_attempts(url) == attempts_before
            assert _table_snapshot(url) == before


async def test_offline_replay_accepts_foreign_member_descriptor_custom_scenario(migrated_temp_db):
    url = migrated_temp_db
    ctx = _seed_principal(url, OWNER, ("employee",))
    worker = wire_worker(NexaSettings(database_url=url))
    async with worker.worker_runtime.open():
        created = await worker.run_service.create_run(
            ctx, scene_id="runtime_check", scene_version="1", input_payload={"ok": True}
        )
        run_id = created.run.run_id

    class SlotOwner:
        __slots__ = ("hidden",)

    class OfflineForeignDescriptor:
        __slots__ = ("manifest", "note")
        scene_id = "runtime_check"
        scene_version = "1"
        foreign_member = SlotOwner.hidden

        def __init__(self):
            self.manifest = ControlledScenario.manifest
            self.note = "offline-foreign-descriptor"

        async def advance(self, context, checkpoint_id, signal):
            return ScenarioOutcome("succeeded", result_payload={"slot": "foreign-descriptor"})

    registry = {"runtime_check": {"1": OfflineForeignDescriptor()}}
    before = _table_snapshot(url)
    attempts_before = _model_attempts(url)
    custom = wire_offline_replay(NexaSettings(database_url=url), scenario_registry=registry)
    assert custom.run_service is not None
    assert custom.run_service.offline_replay is True
    if custom.run_pool is not None:
        await custom.run_pool.close()
    report = await run_offline_replay(
        NexaSettings(database_url=url),
        tenant_id=TN,
        run_id=run_id,
        scenario_registry=registry,
    )
    assert report["mode"] == "offline_replay"
    assert report["outcome_kind"] == "succeeded"
    assert report["result_payload"]["slot"] == "foreign-descriptor"
    assert _model_attempts(url) == attempts_before
    assert _table_snapshot(url) == before


async def test_offline_replay_rejects_class_attribute_live_worker_scenario(
    migrated_temp_db, tmp_path
):
    url = migrated_temp_db
    ctx = _seed_principal(url, OWNER, ("employee",))
    config = tmp_path / "models.yaml"
    config.write_text(
        """model_list:
  - model_name: chat-default
    litellm_params:
      model: openai/gpt-4o-mini
      api_key: offline
      mock_response: "offline-replay-answer"
""",
        encoding="utf-8",
    )
    settings = NexaSettings(
        database_url=url,
        model_config_path=str(config),
        embedding_provider="litellm",
        chat_model="chat-default",
    )
    worker = wire_worker(settings)
    async with worker.worker_runtime.open():
        queued = await worker.run_service.create_run(
            ctx,
            scene_id="general_chat",
            scene_version="1",
            input_payload={"question": "queued-hello", "history": []},
        )
        queued_id = queued.run.run_id
        inner = worker.run_service.scenario_registry["general_chat"]["1"]

        class InstanceAttrWrap:
            scene_id = "general_chat"
            scene_version = "1"

            def __init__(self, wrapped):
                self.live = wrapped
                self.manifest = wrapped.manifest

            async def advance(self, context, checkpoint_id, signal):
                return await self.live.advance(context, checkpoint_id, signal)

        class ClassAttrWrap:
            scene_id = "general_chat"
            scene_version = "1"
            live = inner
            manifest = inner.manifest

            async def advance(self, context, checkpoint_id, signal):
                return await self.live.advance(context, checkpoint_id, signal)

        before = _table_snapshot(url)
        attempts_before = _model_attempts(url)
        for wrapped in (InstanceAttrWrap(inner), ClassAttrWrap()):
            registry = {"general_chat": {"1": wrapped}}
            with pytest.raises(ReplayBlocked, match="live write"):
                wire_offline_replay(settings, scenario_registry=registry)
            with pytest.raises(ReplayBlocked, match="live write"):
                await run_offline_replay(
                    settings,
                    tenant_id=TN,
                    run_id=queued_id,
                    scenario_registry=registry,
                )
            assert _model_attempts(url) == attempts_before
            assert _table_snapshot(url) == before


async def test_offline_replay_accepts_class_level_metadata_custom_scenario(migrated_temp_db):
    url = migrated_temp_db
    ctx = _seed_principal(url, OWNER, ("employee",))
    worker = wire_worker(NexaSettings(database_url=url))
    async with worker.worker_runtime.open():
        created = await worker.run_service.create_run(
            ctx, scene_id="runtime_check", scene_version="1", input_payload={"ok": True}
        )
        run_id = created.run.run_id

    class SlotOwner:
        __slots__ = ("hidden",)

    class OfflineClassMetadata:
        __slots__ = ("manifest",)
        scene_id = "runtime_check"
        scene_version = "1"
        note = "offline-class-metadata"
        retries = 3
        enabled = True
        ratio = 1.5
        empty = None
        owner = SlotOwner
        foreign_member = SlotOwner.hidden

        def __init__(self):
            self.manifest = ControlledScenario.manifest

        @staticmethod
        def label():
            return "offline-class-metadata"

        @classmethod
        def kind(cls):
            return cls.scene_id

        @property
        def title(self):
            return self.note

        async def advance(self, context, checkpoint_id, signal):
            return ScenarioOutcome("succeeded", result_payload={"slot": "class-metadata"})

    registry = {"runtime_check": {"1": OfflineClassMetadata()}}
    before = _table_snapshot(url)
    attempts_before = _model_attempts(url)
    custom = wire_offline_replay(NexaSettings(database_url=url), scenario_registry=registry)
    assert custom.run_service is not None
    assert custom.run_service.offline_replay is True
    if custom.run_pool is not None:
        await custom.run_pool.close()
    report = await run_offline_replay(
        NexaSettings(database_url=url),
        tenant_id=TN,
        run_id=run_id,
        scenario_registry=registry,
    )
    assert report["mode"] == "offline_replay"
    assert report["outcome_kind"] == "succeeded"
    assert report["result_payload"]["slot"] == "class-metadata"
    assert _model_attempts(url) == attempts_before
    assert _table_snapshot(url) == before


async def test_offline_replay_rejects_worker_runtime_check_and_reads_readonly_checkpoint(
    migrated_temp_db, monkeypatch
):
    url = migrated_temp_db
    ctx = _seed_principal(url, OWNER, ("employee",))
    worker = wire_worker(NexaSettings(database_url=url))
    async with worker.worker_runtime.open():
        created = await worker.run_service.create_run(
            ctx, scene_id="runtime_check", scene_version="1", input_payload={"ok": True}
        )
        result = await worker.run_service.advance_run(
            TN, created.run.run_id, owner_id="replay-owner"
        )
        assert result.status is RunStatus.SUCCEEDED
        run_id = created.run.run_id
        runtime_check = worker.run_service.scenario_registry["runtime_check"]["1"]
        registry = {"runtime_check": {"1": runtime_check}}
        before = _table_snapshot(url)
        attempts_before = _model_attempts(url)
        with pytest.raises(ReplayBlocked, match="live write"):
            wire_offline_replay(NexaSettings(database_url=url), scenario_registry=registry)
        with pytest.raises(ReplayBlocked, match="live write"):
            await run_offline_replay(
                NexaSettings(database_url=url),
                tenant_id=TN,
                run_id=run_id,
                scenario_registry=registry,
            )
        assert _model_attempts(url) == attempts_before
        assert _table_snapshot(url) == before

    modes: list[str] = []
    original = DeferredPostgresSaver.aget_tuple

    async def probing_aget_tuple(self, config):
        backing = self._backing
        pool = backing
        if not isinstance(pool, AsyncConnectionPool):
            pool = getattr(backing, "conn", None)
        assert isinstance(pool, AsyncConnectionPool)
        async with pool.connection() as conn:
            row = await (await conn.execute("SHOW transaction_read_only")).fetchone()
            modes.append(row["transaction_read_only"])
        return await original(self, config)

    monkeypatch.setattr(DeferredPostgresSaver, "aget_tuple", probing_aget_tuple)
    before = _table_snapshot(url)
    attempts_before = _model_attempts(url)
    report = await run_offline_replay(NexaSettings(database_url=url), tenant_id=TN, run_id=run_id)
    assert report["mode"] == "offline_replay"
    assert report["outcome_kind"] == "succeeded"
    assert modes
    assert set(modes) == {"on"}
    assert _model_attempts(url) == attempts_before
    assert _table_snapshot(url) == before


async def test_live_bridge_control_store_unavailable_fails_run(migrated_temp_db):
    url = migrated_temp_db
    ctx = _seed_principal(url, OWNER, ("employee",))
    worker = wire_worker(NexaSettings(database_url=url))
    async with worker.worker_runtime.open():
        created = await worker.run_service.create_run(
            ctx, scene_id="runtime_check", scene_version="1", input_payload={"ok": True}
        )
        run_id = created.run.run_id

        class RaisingScenario:
            scene_id = "runtime_check"
            scene_version = "1"
            manifest = ControlledScenario.manifest

            def __init__(self, saver):
                self.bridge = LangGraphScenarioBridge(saver)
                graph = StateGraph(dict)
                graph.add_node("raise_error", self._raise)
                graph.add_edge(START, "raise_error")
                graph.add_edge("raise_error", END)
                self.graph = graph.compile()

            async def _raise(self, state):
                raise ControlStoreUnavailableError("control store unavailable")

            async def advance(self, ctx, checkpoint_id, signal):
                return await self.bridge.advance(
                    self.graph,
                    ctx,
                    checkpoint_id,
                    signal,
                    initial_input=lambda: {"ok": True},
                    result_payload=lambda state: {"ok": True},
                )

        worker.run_service.scenario_registry = {
            "runtime_check": {"1": RaisingScenario(worker.run_store.saver)}
        }
        result = await worker.run_service.advance_run(TN, run_id, owner_id="fail-owner")
        assert result.status is RunStatus.FAILED
        run = await worker.run_store.get_run(TN, run_id)
        assert run.status is RunStatus.FAILED
        assert run.state_version == 1
        assert _failed_event(url, run_id)[0]["error_code"] == ControlStoreUnavailableError.code


async def test_offline_replay_cli_knowledge_store_unavailable_exits_one(
    kb_settings, monkeypatch, tmp_path
):
    url = kb_settings.database_url
    ctx = _seed_principal(
        url, OWNER, ("employee",), allowed=(KNOWLEDGE_KB,), scopes=("knowledge:test",)
    )
    _grant_kb_read(url, KNOWLEDGE_KB)
    with psycopg.connect(url) as conn:
        conn.execute(
            """INSERT INTO control.kbs (tenant_id, kb_id, name, active_index_version)
               VALUES (%s,%s,%s,'v1')""",
            (TN, KNOWLEDGE_KB, "policies"),
        )
        conn.execute(
            """INSERT INTO control.kb_index_versions
               (tenant_id,kb_id,index_version,embedding_model,dim,status)
               VALUES (%s,%s,'v1','fake',1024,'active')""",
            (TN, KNOWLEDGE_KB),
        )
    await asyncio.to_thread(_seed_docs, kb_settings, [(DOC, TITLE, "travel", PASSAGE, 1)])
    config = tmp_path / "models.yaml"
    config.write_text(
        """
model_list:
  - model_name: chat-default
    litellm_params: {model: openai/gpt-4o-mini, api_key: offline}
  - model_name: bge-m3
    litellm_params: {model: openai/bge-m3, api_key: offline}
    model_info: {mode: embedding}
  - model_name: rerank
    litellm_params: {model: cohere/rerank-v3.5, api_key: offline}
    model_info: {mode: rerank}
""",
        encoding="utf-8",
    )
    provider = OfflineProvider("standard")

    async def complete(self, request, *, deployment):
        return await provider.acomplete(request, deployment=deployment)

    async def embed(self, request, *, deployment):
        return await provider.aembed(request, deployment=deployment)

    async def rerank(self, request, *, deployment):
        return await provider.arerank(request, deployment=deployment)

    monkeypatch.setattr(LiteLLMModelProvider, "acomplete", complete)
    monkeypatch.setattr(LiteLLMModelProvider, "aembed", embed)
    monkeypatch.setattr(LiteLLMModelProvider, "arerank", rerank)
    settings = NexaSettings(
        database_url=url,
        model_config_path=str(config),
        embedding_provider="litellm",
        knowledge_tenant_id=TN,
        knowledge_kb_id=KNOWLEDGE_KB,
        knowledge_schema=kb_settings.schema,
        knowledge_rerank_model="rerank",
        chat_model="chat-default",
    )
    worker = wire_worker(settings)
    async with worker.worker_runtime.open():
        queued = await worker.run_service.create_run(
            ctx,
            scene_id="knowledge_qa",
            scene_version="1",
            input_payload={"question": QUESTION, "history": []},
        )
        queued_id = queued.run.run_id

    hook_dir = tmp_path / "cli-hook"
    hook_dir.mkdir()
    (hook_dir / "sitecustomize.py").write_text(
        "from nexa.l6_adapters.model_runtime import LiteLLMModelProvider\n"
        "from tests.integration.test_nexa_knowledge_qa import OfflineProvider\n"
        "_provider = OfflineProvider('standard')\n"
        "async def _complete(self, request, *, deployment):\n"
        "    return await _provider.acomplete(request, deployment=deployment)\n"
        "async def _embed(self, request, *, deployment):\n"
        "    return await _provider.aembed(request, deployment=deployment)\n"
        "async def _rerank(self, request, *, deployment):\n"
        "    return await _provider.arerank(request, deployment=deployment)\n"
        "LiteLLMModelProvider.acomplete = _complete\n"
        "LiteLLMModelProvider.aembed = _embed\n"
        "LiteLLMModelProvider.arerank = _rerank\n",
        encoding="utf-8",
    )
    missing_schema = "ingest_test_missing_schema"
    failed = _cli_replay(
        url,
        queued_id,
        extra_env={
            "RAG_MODEL_CONFIG": str(config),
            "RAG_EMBEDDING_PROVIDER": "litellm",
            "RAG_CHAT_MODEL": "chat-default",
            "NEXA_KNOWLEDGE_TENANT_ID": TN,
            "NEXA_KNOWLEDGE_KB_ID": KNOWLEDGE_KB,
            "NEXA_KNOWLEDGE_SCHEMA": missing_schema,
            "NEXA_KNOWLEDGE_RERANK_MODEL": "rerank",
        },
        pythonpath=f"{hook_dir}{os.pathsep}{BACKEND}",
    )
    assert failed.returncode == 1
    assert failed.stdout == ""
    assert failed.stderr
    assert (
        "knowledge" in failed.stderr.lower() or KnowledgeStoreUnavailableError.code in failed.stderr
    )


async def test_runtime_check_failed_mismatch_replays_explicit_resume_signal(migrated_temp_db):
    url = migrated_temp_db
    ctx = _seed_principal(url, OWNER, ("employee",))
    worker = wire_worker(NexaSettings(database_url=url))
    async with worker.worker_runtime.open():
        created = await worker.run_service.create_run(
            ctx,
            scene_id="runtime_check",
            scene_version="1",
            input_payload={"wait_approval": True},
        )
        waiting = await worker.run_service.advance_run(
            TN, created.run.run_id, owner_id="pause-owner"
        )
        run_id = created.run.run_id
        assert waiting.status is RunStatus.WAITING_APPROVAL
        paused = await worker.run_store.get_run(TN, run_id)
        assert paused is not None and paused.checkpoint_id is not None
        approval_checkpoint = paused.checkpoint_id
        queued = await worker.run_service.submit_approval_decision(
            _approver(ctx),
            run_id=run_id,
            approval_id=waiting.approval_id,
            decision="approved",
            expected_state_version=waiting.new_state_version,
            interrupt_id="interrupt-1",
        )
        with psycopg.connect(url) as conn:
            conn.execute(
                """UPDATE runtime.run_signals SET interrupt_id='mismatched'
                   WHERE tenant_id=%s AND run_id=%s AND consumed_at IS NULL""",
                (TN, run_id),
            )
            signal_row = conn.execute(
                """SELECT signal_id, kind, payload_jsonb
                   FROM runtime.run_signals
                   WHERE tenant_id=%s AND run_id=%s
                   ORDER BY created_at DESC LIMIT 1""",
                (TN, run_id),
            ).fetchone()
        failed = await worker.run_service.advance_run(
            TN, run_id, owner_id="mismatch-owner", expected_state_version=queued.new_state_version
        )
        assert failed.status is RunStatus.FAILED
        run = await worker.run_store.get_run(TN, run_id)
        assert run is not None
        assert _failed_event(url, run_id)[0]["error_code"] == "approval_mismatch"

    signal = ResumeSignal(
        signal_row[0],
        signal_row[1],
        "interrupt-1",
        dict(signal_row[2] or {}),
    )
    before = _table_snapshot(url)
    replay = wire_offline_replay(NexaSettings(database_url=url))
    async with replay.run_pool:
        default_failed = await replay.run_service.replay_offline(TN, run_id)
        omitted = await replay.run_service.replay_offline(TN, run_id, signal=signal)
        explicit = await replay.run_service.replay_offline(
            TN, run_id, checkpoint_id=run.checkpoint_id, signal=signal
        )
        original = await replay.run_service.replay_offline(
            TN, run_id, checkpoint_id=approval_checkpoint, signal=signal
        )
    assert default_failed.outcome_kind == "wait_approval"
    assert omitted.outcome_kind == "succeeded"
    assert omitted.result_payload == {"wait_approval": True}
    assert explicit.outcome_kind == "succeeded"
    assert explicit.result_payload == {"wait_approval": True}
    assert original.outcome_kind == "succeeded"
    assert original.result_payload == {"wait_approval": True}
    assert _table_snapshot(url) == before


async def test_runtime_check_failed_mismatch_replays_wait_approval_without_signal(
    migrated_temp_db,
):
    url = migrated_temp_db
    ctx = _seed_principal(url, OWNER, ("employee",))
    worker = wire_worker(NexaSettings(database_url=url))
    async with worker.worker_runtime.open():
        created = await worker.run_service.create_run(
            ctx,
            scene_id="runtime_check",
            scene_version="1",
            input_payload={"wait_approval": True},
        )
        waiting = await worker.run_service.advance_run(
            TN, created.run.run_id, owner_id="pause-owner"
        )
        run_id = created.run.run_id
        assert waiting.status is RunStatus.WAITING_APPROVAL
        queued = await worker.run_service.submit_approval_decision(
            _approver(ctx),
            run_id=run_id,
            approval_id=waiting.approval_id,
            decision="approved",
            expected_state_version=waiting.new_state_version,
            interrupt_id="interrupt-1",
        )
        with psycopg.connect(url) as conn:
            conn.execute(
                """UPDATE runtime.run_signals SET interrupt_id='mismatched'
                   WHERE tenant_id=%s AND run_id=%s AND consumed_at IS NULL""",
                (TN, run_id),
            )
        failed = await worker.run_service.advance_run(
            TN, run_id, owner_id="mismatch-owner", expected_state_version=queued.new_state_version
        )
        assert failed.status is RunStatus.FAILED
        run = await worker.run_store.get_run(TN, run_id)
        assert run is not None and run.checkpoint_id is not None
        assert _failed_event(url, run_id)[0]["error_code"] == "approval_mismatch"

    before = _table_snapshot(url)
    replay = wire_offline_replay(NexaSettings(database_url=url))
    async with replay.run_pool:
        omitted = await replay.run_service.replay_offline(TN, run_id)
        explicit = await replay.run_service.replay_offline(
            TN, run_id, checkpoint_id=run.checkpoint_id
        )
    assert omitted.source_status is RunStatus.FAILED
    assert omitted.outcome_kind == "wait_approval"
    assert explicit.source_status is RunStatus.FAILED
    assert explicit.outcome_kind == "wait_approval"
    assert _table_snapshot(url) == before


@pytest.mark.parametrize(
    "error_code",
    ["replay_blocked", "control_store_unavailable", "knowledge_store_unavailable"],
)
async def test_runtime_check_failed_replay_reraises_scene_errors(
    migrated_temp_db, monkeypatch, error_code
):
    url = migrated_temp_db
    ctx = _seed_principal(url, OWNER, ("employee",))
    worker = wire_worker(NexaSettings(database_url=url))
    async with worker.worker_runtime.open():
        created = await worker.run_service.create_run(
            ctx,
            scene_id="runtime_check",
            scene_version="1",
            input_payload={"wait_approval": True},
        )
        waiting = await worker.run_service.advance_run(
            TN, created.run.run_id, owner_id="pause-owner"
        )
        run_id = created.run.run_id
        queued = await worker.run_service.submit_approval_decision(
            _approver(ctx),
            run_id=run_id,
            approval_id=waiting.approval_id,
            decision="approved",
            expected_state_version=waiting.new_state_version,
            interrupt_id="interrupt-1",
        )
        with psycopg.connect(url) as conn:
            conn.execute(
                """UPDATE runtime.run_signals SET interrupt_id='mismatched'
                   WHERE tenant_id=%s AND run_id=%s AND consumed_at IS NULL""",
                (TN, run_id),
            )
        failed = await worker.run_service.advance_run(
            TN, run_id, owner_id="mismatch-owner", expected_state_version=queued.new_state_version
        )
        assert failed.status is RunStatus.FAILED

    replay = wire_offline_replay(NexaSettings(database_url=url))
    scenario = replay.run_service.scenario_registry["runtime_check"]["1"]

    async def fail_with_code(ctx, checkpoint_id, signal):
        del ctx, checkpoint_id, signal
        return ScenarioOutcome("failed", error_code=error_code)

    monkeypatch.setattr(scenario, "advance", fail_with_code)
    before = _table_snapshot(url)
    expected = {
        "replay_blocked": ReplayBlocked,
        "control_store_unavailable": ControlStoreUnavailableError,
        "knowledge_store_unavailable": KnowledgeStoreUnavailableError,
    }[error_code]
    async with replay.run_pool:
        with pytest.raises(expected):
            await replay.run_service.replay_offline(TN, run_id)
    assert _table_snapshot(url) == before
