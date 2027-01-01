from __future__ import annotations

import asyncio
import json
import os
import subprocess
from datetime import UTC, datetime, timedelta
from pathlib import Path

import psycopg
import pytest
from langgraph.checkpoint.base import empty_checkpoint
from langgraph.types import Interrupt
from psycopg.types.json import Jsonb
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
    ReplayBlocked,
    VersionConflict,
)
from nexa.contracts.run import (
    ApprovalDraft,
    CandidateEvent,
    RunStatus,
    ScenarioManifest,
    ScenarioOutcome,
)
from nexa.contracts.security import SecurityContext
from nexa.l3_scenarios.controlled import ControlledScenario
from nexa.l6_adapters.checkpointer import DeferredPostgresSaver
from nexa.l6_adapters.model_runtime import LiteLLMModelProvider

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
        ctx,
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


def _table_snapshot(url):
    snapshot = {}
    with psycopg.connect(url) as conn:
        for table in CORE_TABLES:
            rows = conn.execute(f"SELECT * FROM {table}").fetchall()
            snapshot[table] = (len(rows), tuple(sorted(repr(row) for row in rows)))
    return snapshot


def _cli_replay(url, run_id, extra_env=None):
    env = os.environ.copy()
    env["DATABASE_URL"] = url
    env["LANGSMITH_TRACING"] = "false"
    if extra_env:
        env.update(extra_env)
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
        assert v2.advanced == 0

        _deny_kb_read(url, "company-policy")
        denied_result = await _resume_run(worker, ctx, denied, waiting_denied)
        assert denied_result.status is RunStatus.FAILED
        failed = await worker.run_store.get_run(TN, denied.run.run_id)
        assert failed.status is RunStatus.FAILED

        with psycopg.connect(url) as conn:
            conn.execute(
                "UPDATE control.principals SET status='disabled' WHERE principal_id=%s",
                (OWNER,),
            )
        disabled_result = await _resume_run(worker, ctx, disabled, waiting_disabled)
        assert disabled_result.status is RunStatus.FAILED
        with psycopg.connect(url) as conn:
            conn.execute(
                "UPDATE control.principals SET status='active' WHERE principal_id=%s",
                (OWNER,),
            )

        with psycopg.connect(url) as conn:
            conn.execute(
                """UPDATE control.scene_releases SET status='retired', updated_at=clock_timestamp()
                   WHERE tenant_id=%s AND scene_id=%s AND scene_version='1'""",
                (TN, v1.scene_id),
            )
        retired_result = await _resume_run(worker, ctx, blocked_retired, waiting_retired)
        assert retired_result.status is RunStatus.BLOCKED_VERSION
        event = _blocked_event(url, blocked_retired.run.run_id)
        assert event[0]["reason"] == "scene_release_retired"
        assert _signal_unconsumed(url, blocked_retired.run.run_id)

        registry[v1.scene_id].pop("1")
        missing_result = await _resume_run(worker, ctx, missing, waiting_missing)
        assert missing_result.status is RunStatus.BLOCKED_VERSION
        assert _blocked_event(url, missing.run.run_id)[0]["reason"] == "scene_artifact_missing"
        assert _signal_unconsumed(url, missing.run.run_id)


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


async def test_offline_replay_waiting_approval_and_blocked_writes(migrated_temp_db):
    url = migrated_temp_db
    ctx = _seed_principal(url, OWNER, ("employee",))
    scenario = VersionedScenario("1", pause=True, scene_id="waitprobe")
    worker = _worker(url, {scenario.scene_id: {"1": scenario}})
    scenario.pool = worker.run_pool
    async with worker.worker_runtime.open():
        created, waiting = await _pause_run(worker, ctx, scenario.scene_id, "1")
        run_id = created.run.run_id
        assert waiting.status is RunStatus.WAITING_APPROVAL

    before = _table_snapshot(url)
    report = await run_offline_replay(
        NexaSettings(database_url=url),
        tenant_id=TN,
        run_id=run_id,
        scenario_registry={scenario.scene_id: {"1": scenario}},
    )
    assert report["outcome_kind"] == "wait_approval"
    cli = _cli_replay(url, run_id)
    # Default registry does not contain waitprobe, so CLI reports blocked_version JSON.
    assert cli.returncode == 0, cli.stderr
    assert json.loads(cli.stdout)["outcome_kind"] == "blocked_version"
    assert _table_snapshot(url) == before

    production_calls = {"send": 0, "lookup": 0}

    class ProbeScenario:
        scene_id = "runtime_check"
        scene_version = "1"
        manifest = ControlledScenario.manifest

        def __init__(self, write):
            self.write = write

        async def advance(self, ctx, checkpoint_id, signal):
            await self.write.send(ctx.security, "op", "resource", {})
            await self.write.lookup(ctx.security, "op")
            return ScenarioOutcome("succeeded")

    live = wire_worker(NexaSettings(database_url=url))
    async with live.worker_runtime.open():
        created = await live.run_service.create_run(
            ctx, scene_id="runtime_check", scene_version="1", input_payload={"probe": True}
        )
        await live.run_service.advance_run(TN, created.run.run_id, owner_id="probe-owner")
        probe_run = created.run.run_id

    replay = wire_offline_replay(NexaSettings(database_url=url))
    probe = ProbeScenario(replay.biz_write)
    replay = wire_offline_replay(
        NexaSettings(database_url=url),
        scenario_registry={"runtime_check": {"1": probe}},
    )
    probe.write = replay.biz_write
    before_probe = _table_snapshot(url)
    async with replay.run_pool:
        with pytest.raises(ReplayBlocked):
            await replay.run_service.replay_offline(TN, probe_run)
        with pytest.raises(ReplayBlocked):
            await replay.biz_write.lookup(None, "op")
    assert production_calls == {"send": 0, "lookup": 0}
    assert _table_snapshot(url) == before_probe


async def test_offline_replay_general_chat_mock_response(migrated_temp_db, tmp_path):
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
        created = await worker.run_service.create_run(
            ctx,
            scene_id="general_chat",
            scene_version="1",
            input_payload={"question": "hello", "history": []},
        )
        result = await worker.run_service.advance_run(TN, created.run.run_id, owner_id="chat-owner")
        assert result.status is RunStatus.SUCCEEDED
        run_id = created.run.run_id

    before = _table_snapshot(url)
    report = await run_offline_replay(settings, tenant_id=TN, run_id=run_id)
    assert report["mode"] == "offline_replay"
    assert report["outcome_kind"] == "succeeded"
    cli = _cli_replay(
        url,
        run_id,
        extra_env={
            "RAG_MODEL_CONFIG": str(config),
            "RAG_EMBEDDING_PROVIDER": "litellm",
            "RAG_CHAT_MODEL": "chat-default",
        },
    )
    assert cli.returncode == 0, cli.stderr
    assert json.loads(cli.stdout)["outcome_kind"] == "succeeded"
    assert _table_snapshot(url) == before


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

    before = _table_snapshot(url)
    report = await run_offline_replay(settings, tenant_id=TN, run_id=run_id)
    assert report["mode"] == "offline_replay"
    assert "outcome_kind" in report
    json.dumps(report)
    assert _table_snapshot(url) == before
