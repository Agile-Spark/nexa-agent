from __future__ import annotations

import asyncio
from collections.abc import Mapping
from copy import deepcopy
from datetime import UTC, datetime, timedelta
from typing import Any, Literal
from uuid import uuid4

from nexa.contracts.errors import ResourceNotFoundError, StaleLease
from nexa.contracts.ports.runstore import RunStorePort
from nexa.contracts.run import (
    ApprovalDecisionCommand,
    CandidateEvent,
    CreateRunResult,
    EnqueueSpec,
    RunRecord,
    RunSnapshot,
    RunStatus,
    Scenario,
    ScenarioOutcome,
    ScenarioRunContext,
    TransitionCommand,
    TransitionResult,
    canonical_digest,
)
from nexa.contracts.security import SecurityContext

from .event_relay import EventRelay
from .session_service import SessionService

_STATUSES = {
    "continue": RunStatus.QUEUED,
    "wait_approval": RunStatus.WAITING_APPROVAL,
    "reconcile": RunStatus.RECONCILING,
    "manual_review": RunStatus.MANUAL_REVIEW,
    "succeeded": RunStatus.SUCCEEDED,
    "failed": RunStatus.FAILED,
    "blocked_version": RunStatus.BLOCKED_VERSION,
}


def _advance_job(tenant_id: str, run_id: str, version: int) -> EnqueueSpec:
    return EnqueueSpec(
        "interactive",
        "nexa.advance_run",
        {"tenant_id": tenant_id, "run_id": run_id, "expected_state_version": version},
        f"advance:{tenant_id}:{run_id}:v{version}",
    )


class RunService:
    def __init__(
        self,
        run_store: RunStorePort,
        session_service: SessionService,
        event_relay: EventRelay,
        *,
        scenario_registry: Mapping[str, Mapping[str, Scenario]],
        lease_ttl_seconds: float = 30.0,
    ):
        self.run_store = run_store
        self.session_service = session_service
        self.event_relay = event_relay
        self.scenario_registry = scenario_registry
        self.lease_ttl_seconds = lease_ttl_seconds

    async def get_run(self, tenant_id: str, run_id: str) -> RunRecord | None:
        return await self.run_store.get_run(tenant_id, run_id)

    async def create_run(
        self,
        ctx: SecurityContext,
        *,
        scene_id: str,
        input_payload: Mapping[str, Any],
        scene_version: str | None = None,
        session_id: str | None = None,
        idempotency_key: str | None = None,
    ) -> CreateRunResult:
        versions = self.scenario_registry.get(scene_id, {})
        version = scene_version or next(iter(versions), None)
        request_digest = canonical_digest(
            {
                "principal_id": ctx.principal_id,
                "scene_id": scene_id,
                "scene_version": scene_version,
                "session_id": session_id,
                "input": dict(input_payload),
            }
        )
        if idempotency_key is not None:
            replay = await self.run_store.replay_run(
                ctx.tenant_id, ctx.principal_id, idempotency_key, request_digest
            )
            if replay is not None:
                return replay
        scenario = versions.get(version) if version is not None else None
        if scenario is None:
            raise ResourceNotFoundError("scene version not found")
        session = await self.session_service.ensure_session(ctx, session_id)
        run_id = f"run_{uuid4().hex}"
        manifest = scenario.manifest.document(scene_id, scenario.scene_version)
        snapshot = RunSnapshot(
            snapshot_id=f"snap_{uuid4().hex}",
            tenant_id=ctx.tenant_id,
            run_id=run_id,
            **manifest,
            manifest_digest=canonical_digest(manifest),
            request_digest=request_digest,
            input_payload=deepcopy(dict(input_payload)),
            snapshot_refs=scenario.manifest.references(scene_id, scenario.scene_version),
        )
        result = await self.run_store.create_run_with_snapshot(
            snapshot=snapshot,
            session=session,
            create_session=session_id is None,
            idempotency_key=idempotency_key,
            next_job=_advance_job(ctx.tenant_id, run_id, 0),
        )
        if result.created:
            await self.event_relay.notify_committed(result.events)
        return result

    async def _heartbeat(self, run: RunRecord, owner_id: str) -> None:
        while True:
            await asyncio.sleep(self.lease_ttl_seconds / 3)
            try:
                renewed = await self.run_store.renew_lease(
                    run.tenant_id,
                    run.run_id,
                    owner_id,
                    run.fencing_token,
                    self.lease_ttl_seconds,
                )
            except Exception as exc:
                raise StaleLease("lease renewal failed") from exc
            if not renewed:
                raise StaleLease("lease lost")

    async def advance_run(
        self,
        tenant_id: str,
        run_id: str,
        *,
        owner_id: str,
        expected_state_version: int | None = None,
    ) -> TransitionResult:
        run = await self.run_store.acquire_lease(
            tenant_id,
            run_id,
            owner_id,
            self.lease_ttl_seconds,
            expected_state_version,
        )
        snapshot = await self.run_store.get_snapshot(tenant_id, run_id)
        if snapshot is None:
            raise ResourceNotFoundError("run snapshot not found")
        signals = await self.run_store.list_unconsumed_signals(tenant_id, run_id, limit=1)
        signal = signals[0] if signals else None
        scenario = self.scenario_registry.get(snapshot.scene_id, {}).get(snapshot.scene_version)
        if scenario is None or (
            canonical_digest(scenario.manifest.document(snapshot.scene_id, snapshot.scene_version))
            != snapshot.manifest_digest
        ):
            outcome = ScenarioOutcome(
                "blocked_version", candidate_events=(CandidateEvent("run.blocked_version"),)
            )
        else:
            now = datetime.now(UTC)
            context = ScenarioRunContext(
                "resume" if run.checkpoint_id is not None else run.mode,
                SecurityContext(
                    tenant_id=tenant_id,
                    principal_id=run.principal_id,
                    actor_id=run.principal_id,
                    roles=frozenset(),
                    scopes=frozenset(),
                    allowed_kb_ids=frozenset(),
                    request_id=f"run:{run_id}",
                    issued_at=now,
                    expires_at=now + timedelta(hours=1),
                ),
                snapshot,
                run_id,
                run.session_id,
            )
            heartbeat = asyncio.create_task(self._heartbeat(run, owner_id))
            advance = asyncio.create_task(scenario.advance(context, run.checkpoint_id, signal))
            try:
                done, _ = await asyncio.wait(
                    (advance, heartbeat), return_when=asyncio.FIRST_COMPLETED
                )
                if heartbeat in done:
                    heartbeat.result()
                outcome = advance.result()
            finally:
                heartbeat.cancel()
                advance.cancel()
                await asyncio.gather(heartbeat, advance, return_exceptions=True)
        result = await self.run_store.commit_transition(
            TransitionCommand(
                tenant_id,
                run_id,
                run.state_version,
                owner_id,
                run.fencing_token,
                _STATUSES[outcome.kind],
                outcome.checkpoint_batch,
                outcome.checkpoint_id,
                outcome.approval_draft,
                consumed_signal_ids=(signal.signal_id,)
                if signal is not None and scenario is not None and outcome.kind != "blocked_version"
                else (),
                candidate_events=outcome.candidate_events,
                result_payload=outcome.result_payload,
                next_job=_advance_job(tenant_id, run_id, run.state_version + 1)
                if outcome.kind == "continue"
                else None,
            )
        )
        await self.event_relay.notify_committed(result.events)
        return result

    async def submit_approval_decision(
        self,
        ctx: SecurityContext,
        *,
        run_id: str,
        approval_id: str,
        decision: Literal["approved", "rejected"],
        expected_state_version: int,
        interrupt_id: str,
        payload: Mapping[str, Any] | None = None,
    ) -> TransitionResult:
        result = await self.run_store.record_approval_decision(
            ApprovalDecisionCommand(
                tenant_id=ctx.tenant_id,
                run_id=run_id,
                approval_id=approval_id,
                actor_id=ctx.actor_id,
                decision=decision,
                expected_state_version=expected_state_version,
                interrupt_id=interrupt_id,
                payload=payload or {},
                next_job=_advance_job(ctx.tenant_id, run_id, expected_state_version + 1),
            )
        )
        await self.event_relay.notify_committed(result.events)
        return result
