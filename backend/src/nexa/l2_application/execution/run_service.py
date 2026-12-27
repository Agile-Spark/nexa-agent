# ruff: noqa: E501,E701,E702,E401,E402,F401,F403,F405,I001
from __future__ import annotations
import asyncio, hashlib, json
from uuid import uuid4
from nexa.contracts.errors import StaleLease, ResourceNotFoundError
from nexa.contracts.security import SecurityContext
from datetime import UTC, datetime, timedelta
from nexa.contracts.run import *


class RunService:
    def __init__(
        self,
        run_store,
        session_service,
        event_relay,
        *,
        scenario_registry=None,
        lease_ttl_seconds=30.0,
    ):
        self.run_store, self.session_service, self.event_relay = (
            run_store,
            session_service,
            event_relay,
        )
        self.scenario_registry, self.lease_ttl_seconds = scenario_registry or {}, lease_ttl_seconds

    async def create_run(
        self,
        ctx,
        *,
        scene_id,
        scene_version=None,
        session_id=None,
        input_payload,
        idempotency_key=None,
    ):
        session = await self.session_service.ensure_session(ctx, session_id)
        run_id, snapshot_id = f"run_{uuid4().hex}", f"snap_{uuid4().hex}"
        digest = hashlib.sha256(
            json.dumps(input_payload, sort_keys=True, separators=(",", ":")).encode()
        ).hexdigest()
        snapshot = RunSnapshot(
            snapshot_id,
            ctx.tenant_id,
            run_id,
            scene_id,
            scene_version or "default",
            manifest_digest=digest,
        )
        result = await self.run_store.create_run_with_snapshot(
            tenant_id=ctx.tenant_id,
            principal_id=ctx.principal_id,
            run_id=run_id,
            snapshot=snapshot,
            session=session,
            input_payload=input_payload,
            idempotency_key=idempotency_key,
            next_job=EnqueueSpec(
                "interactive",
                "nexa.advance_run",
                {"tenant_id": ctx.tenant_id, "run_id": run_id},
                f"advance:{ctx.tenant_id}:{run_id}:v0",
            ),
        )
        if result.created:
            await self.event_relay.notify_committed(result.events)
        return result

    async def advance_run(self, tenant_id, run_id, *, owner_id, expected_state_version=None):
        run = await self.run_store.acquire_lease(
            tenant_id, run_id, owner_id, self.lease_ttl_seconds, expected_state_version
        )
        snapshot = await self.run_store.get_snapshot(tenant_id, run_id)
        if snapshot is None:
            raise ResourceNotFoundError("run snapshot not found")
        scenario = self.scenario_registry.get(snapshot.scene_id)
        if scenario is None:
            return None
        lost = asyncio.Event()

        async def heartbeat():
            while True:
                await asyncio.sleep(self.lease_ttl_seconds / 3)
                if not await self.run_store.renew_lease(
                    tenant_id, run_id, owner_id, run.fencing_token, self.lease_ttl_seconds
                ):
                    lost.set()
                    return

        hb = asyncio.create_task(heartbeat())
        task = asyncio.create_task(
            scenario.advance(
                ScenarioRunContext(
                    "live",
                    SecurityContext(
                        tenant_id=tenant_id,
                        principal_id=run.principal_id,
                        actor_id=run.principal_id,
                        roles=frozenset(),
                        scopes=frozenset(),
                        allowed_kb_ids=frozenset(),
                        request_id=f"run:{run_id}",
                        issued_at=datetime.now(UTC),
                        expires_at=datetime.now(UTC) + timedelta(hours=1),
                    ),
                    snapshot,
                    run_id,
                    run.session_id,
                ),
                run.checkpoint_id,
                None,
            )
        )
        done, _ = await asyncio.wait({task, hb}, return_when=asyncio.FIRST_COMPLETED)
        if hb in done and lost.is_set() and not task.done():
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
            raise StaleLease("lease lost")
        hb.cancel()
        await asyncio.gather(hb, return_exceptions=True)
        if lost.is_set():
            raise StaleLease("lease lost")
        outcome = task.result()
        statuses = {
            "continue": RunStatus.QUEUED,
            "wait_approval": RunStatus.WAITING_APPROVAL,
            "reconcile": RunStatus.RECONCILING,
            "manual_review": RunStatus.MANUAL_REVIEW,
            "succeeded": RunStatus.SUCCEEDED,
            "failed": RunStatus.FAILED,
            "blocked_version": RunStatus.BLOCKED_VERSION,
        }
        cmd = TransitionCommand(
            tenant_id,
            run_id,
            run.state_version,
            owner_id,
            run.fencing_token,
            statuses[outcome.kind],
            outcome.checkpoint_batch,
            outcome.checkpoint_id,
            outcome.approval_draft,
            candidate_events=outcome.candidate_events,
            result_payload=outcome.result_payload,
            next_job=EnqueueSpec(
                "interactive",
                "nexa.advance_run",
                {"tenant_id": tenant_id, "run_id": run_id},
                f"advance:{tenant_id}:{run_id}:v{run.state_version + 1}",
            )
            if outcome.kind == "continue"
            else None,
        )
        result = await self.run_store.commit_transition(cmd)
        await self.event_relay.notify_committed(result.events)
        return result

    async def submit_approval_decision(
        self,
        ctx,
        *,
        run_id,
        approval_id,
        decision,
        expected_state_version,
        interrupt_id,
        payload=None,
    ):
        cmd = ApprovalDecisionCommand(
            tenant_id=ctx.tenant_id,
            run_id=run_id,
            approval_id=approval_id,
            actor_id=ctx.principal_id,
            decision=decision,
            expected_state_version=expected_state_version,
            interrupt_id=interrupt_id,
            payload=payload or {},
            next_job=EnqueueSpec(
                "interactive",
                "nexa.advance_run",
                {"tenant_id": ctx.tenant_id, "run_id": run_id},
                f"advance:{ctx.tenant_id}:{run_id}:v{expected_state_version + 1}",
            ),
        )
        result = await self.run_store.record_approval_decision(cmd)
        await self.event_relay.notify_committed(result.events)
        return result
