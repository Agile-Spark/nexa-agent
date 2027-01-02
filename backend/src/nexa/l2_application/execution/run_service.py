from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable, Mapping
from copy import deepcopy
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from typing import Any, Literal
from uuid import uuid4

from nexa.contracts.control import KBIndexVersionRecord
from nexa.contracts.errors import (
    AuthorizationError,
    ControlStoreUnavailableError,
    KnowledgeStoreUnavailableError,
    ReplayBlocked,
    ResourceNotFoundError,
    StaleLease,
    VersionConflict,
)
from nexa.contracts.ports.control import AuditLogPort, ControlStorePort
from nexa.contracts.ports.runstore import RunStorePort
from nexa.contracts.run import (
    ApprovalDecisionCommand,
    CandidateEvent,
    ChatSessionRecord,
    CreateRunResult,
    EnqueueSpec,
    LeaseToken,
    OfflineReplayResult,
    ResumeSignal,
    RunRecord,
    RunSnapshot,
    RunStatus,
    Scenario,
    ScenarioOutcome,
    ScenarioRunContext,
    TransitionCommand,
    TransitionResult,
    canonical_digest,
    validate_persistable_string,
)
from nexa.contracts.security import SecurityContext
from nexa.contracts.tool import ApprovalView

from .event_relay import EventRelay
from .session_service import SessionService

_PG_BIGINT_MAX = 2**63 - 1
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


def _require_incrementable_state_version(version: int) -> int:
    if type(version) is not int or version < 0 or version >= _PG_BIGINT_MAX:
        raise VersionConflict("state version mismatch")
    return version


class RunService:
    def __init__(
        self,
        run_store: RunStorePort,
        session_service: SessionService,
        event_relay: EventRelay,
        *,
        scenario_registry: Mapping[str, Mapping[str, Scenario]],
        lease_ttl_seconds: float = 30.0,
        control_store: ControlStorePort | None = None,
        default_kb_id: str | None = None,
        offline_replay: bool = False,
        audit_log: AuditLogPort | None = None,
    ):
        self.run_store = run_store
        self.session_service = session_service
        self.event_relay = event_relay
        self.scenario_registry = scenario_registry
        self.lease_ttl_seconds = lease_ttl_seconds
        self.control_store = control_store
        self.default_kb_id = default_kb_id
        self.offline_replay = offline_replay
        self.audit_log = audit_log

    def _index_lock_keys(self, snapshot: RunSnapshot) -> tuple[tuple[str, str], ...]:
        return self._index_lock_keys_from_versions(snapshot.index_versions)

    def _index_lock_keys_from_versions(
        self, index_versions: Mapping[str, str]
    ) -> tuple[tuple[str, str], ...]:
        keys: set[tuple[str, str]] = set()
        for ref_key, index_version in index_versions.items():
            if ref_key == "default" and self.default_kb_id is not None:
                keys.add((self.default_kb_id, index_version))
                if self.default_kb_id != "default":
                    # Configured KB miss falls back to the literal default row,
                    # so both lock resources must follow the same global order.
                    keys.add(("default", index_version))
            else:
                keys.add((ref_key, index_version))
        return tuple(sorted(keys))

    async def _lookup_kb_index_version(
        self,
        tenant_id: str,
        ref_key: str,
        index_version: str,
        *,
        store: ControlStorePort | None = None,
    ) -> KBIndexVersionRecord | None:
        control_store = self.control_store if store is None else store
        if control_store is None:
            return None
        if ref_key == "default" and self.default_kb_id is not None:
            record = await control_store.get_kb_index_version(
                tenant_id, self.default_kb_id, index_version
            )
            if record is not None or self.default_kb_id == "default":
                return record
            return await control_store.get_kb_index_version(tenant_id, "default", index_version)
        return await control_store.get_kb_index_version(tenant_id, ref_key, index_version)

    async def _resolve_scenario_for_create(
        self, tenant_id: str, scene_id: str, scene_version: str | None
    ) -> Scenario:
        versions = self.scenario_registry.get(scene_id, {})
        if scene_version is not None:
            scenario = versions.get(scene_version)
            if scenario is None:
                raise ResourceNotFoundError("scene version not found")
            if self.control_store is not None:
                release = await self.control_store.get_scene_release(
                    tenant_id, scene_id, scene_version
                )
                if release is not None and release.status != "active":
                    raise VersionConflict("scene release is not available")
            return scenario
        if not versions:
            raise ResourceNotFoundError("scene version not found")
        if self.control_store is not None:
            releases = await self.control_store.list_scene_releases(tenant_id, scene_id)
            if releases:
                for release in releases:
                    if release.status == "active" and release.scene_version in versions:
                        return versions[release.scene_version]
                raise VersionConflict("scene release is not available")
        scenario = versions.get(next(iter(versions)))
        if scenario is None:
            raise ResourceNotFoundError("scene version not found")
        return scenario

    async def _assert_index_versions_available(
        self,
        tenant_id: str,
        scenario: Scenario,
        *,
        store: ControlStorePort | None = None,
    ) -> None:
        control_store = self.control_store if store is None else store
        if control_store is None:
            return
        for ref_key, index_version in scenario.manifest.index_versions.items():
            record = await self._lookup_kb_index_version(
                tenant_id, ref_key, index_version, store=control_store
            )
            if record is not None and record.status != "active":
                raise VersionConflict("kb index version is not available")

    async def _recheck_create_versions(
        self,
        store: ControlStorePort,
        tenant_id: str,
        scene_id: str,
        scenario: Scenario,
    ) -> None:
        # Lock the scene release first, then mapped KB rows in global order so
        # create_run serializes with retire_* on the same advisory keys.
        release = await store.get_scene_release(tenant_id, scene_id, scenario.scene_version)
        if release is not None and release.status != "active":
            raise VersionConflict("scene release is not available")
        for kb_id, index_version in self._index_lock_keys_from_versions(
            scenario.manifest.index_versions
        ):
            await store.get_kb_index_version(tenant_id, kb_id, index_version)
        await self._assert_index_versions_available(tenant_id, scenario, store=store)

    async def _check_snapshot_compatibility(
        self, snapshot: RunSnapshot
    ) -> tuple[Scenario | None, str | None]:
        scenario = self.scenario_registry.get(snapshot.scene_id, {}).get(snapshot.scene_version)
        if scenario is None:
            return None, "scene_artifact_missing"
        if scenario.manifest.state_codec_version != snapshot.state_codec_version:
            return None, "state_codec_incompatible"
        digest = canonical_digest(
            scenario.manifest.document(snapshot.scene_id, snapshot.scene_version)
        )
        if digest != snapshot.manifest_digest:
            return None, "manifest_digest_mismatch"
        if self.control_store is not None:
            return await self.control_store.run_in_control_write(
                snapshot.tenant_id,
                lambda store: self._inspect_control_versions(store, snapshot, scenario),
            )
        return scenario, None

    async def _inspect_control_versions(
        self,
        store: ControlStorePort,
        snapshot: RunSnapshot,
        scenario: Scenario,
    ) -> tuple[Scenario | None, str | None]:
        release = await store.get_scene_release(
            snapshot.tenant_id, snapshot.scene_id, snapshot.scene_version
        )
        if release is not None and release.status == "retired":
            return None, "scene_release_retired"
        # Acquire every mapped KB lock in actual resource order before reads.
        # default maps to default_kb_id (and may fall back to literal default),
        # so sorting by the original ref_key can invert lock order across scenes.
        for kb_id, index_version in self._index_lock_keys(snapshot):
            await store.get_kb_index_version(snapshot.tenant_id, kb_id, index_version)
        for ref_key, index_version in sorted(snapshot.index_versions.items()):
            record = await self._lookup_kb_index_version(
                snapshot.tenant_id, ref_key, index_version, store=store
            )
            if record is not None and record.status == "retired":
                return None, "kb_index_version_retired"
        return scenario, None

    async def get_run(self, tenant_id: str, run_id: str) -> RunRecord | None:
        return await self.run_store.get_run(tenant_id, run_id)

    async def get_approval(self, tenant_id: str, approval_id: str) -> ApprovalView | None:
        return await self.run_store.get_approval(tenant_id, approval_id)

    async def list_approvals(
        self,
        tenant_id: str,
        *,
        run_id: str | None = None,
        principal_id: str | None = None,
        status: str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> tuple[tuple[ApprovalView, ...], int]:
        return await self.run_store.list_approvals(
            tenant_id,
            run_id=run_id,
            principal_id=principal_id,
            status=status,
            limit=limit,
            offset=offset,
        )

    async def list_visible_approvals(
        self,
        tenant_id: str,
        *,
        run_id: str | None = None,
        principal_id: str | None = None,
        status: str | None = None,
        limit: int = 50,
        offset: int = 0,
        is_visible: Callable[[str, str, str], bool] | None = None,
    ) -> tuple[tuple[ApprovalView, ...], int]:
        return await self.run_store.list_visible_approvals(
            tenant_id,
            run_id=run_id,
            principal_id=principal_id,
            status=status,
            limit=limit,
            offset=offset,
            is_visible=is_visible,
        )

    async def _audit_approval(
        self,
        ctx: SecurityContext,
        approval_id: str,
        result: str,
        payload: Mapping[str, Any] | None = None,
    ) -> None:
        if self.audit_log is None:
            return
        await self.audit_log.append(
            ctx,
            {
                "audit_id": uuid4().hex,
                "tenant_id": ctx.tenant_id,
                "principal_id": ctx.principal_id,
                "actor_id": ctx.actor_id,
                "action": "approvals:decide",
                "target": f"approval:{approval_id}",
                "result": result,
                "request_id": ctx.request_id,
                "payload_jsonb": dict(payload or {}),
            },
        )

    async def create_run(
        self,
        ctx: SecurityContext,
        *,
        scene_id: str,
        input_payload: Mapping[str, Any],
        scene_version: str | None = None,
        session_id: str | None = None,
        idempotency_key: str | None = None,
        chat_compat: bool = False,
        legacy_chat_history: Callable[[], Awaitable[list[dict[str, Any]] | None]] | None = None,
    ) -> CreateRunResult:
        payload = dict(input_payload)
        request_digest = canonical_digest(
            {
                "principal_id": ctx.principal_id,
                "scene_id": scene_id,
                "scene_version": scene_version,
                "session_id": session_id,
                "input": payload,
            }
        )
        frozen_payload = deepcopy(payload)
        if idempotency_key is not None:
            validate_persistable_string(idempotency_key)
            replay = await self.run_store.replay_run(
                ctx.tenant_id, ctx.principal_id, idempotency_key, request_digest
            )
            if replay is not None:
                return replay

        async def replay_committed_run() -> CreateRunResult | None:
            if idempotency_key is None:
                return None
            return await self.run_store.replay_run(
                ctx.tenant_id, ctx.principal_id, idempotency_key, request_digest
            )

        try:
            scenario = await self._resolve_scenario_for_create(
                ctx.tenant_id, scene_id, scene_version
            )
            await self._assert_index_versions_available(ctx.tenant_id, scenario)
            if chat_compat and session_id is not None:
                # Repository checks ownership and can attach a visible legacy session atomically.
                session = ChatSessionRecord(ctx.tenant_id, session_id, ctx.principal_id)
            else:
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
                input_payload=frozen_payload,
                snapshot_refs=scenario.manifest.references(scene_id, scenario.scene_version),
            )

            async def persist() -> CreateRunResult:
                return await self.run_store.create_run_with_snapshot(
                    snapshot=snapshot,
                    session=session,
                    create_session=session_id is None,
                    idempotency_key=idempotency_key,
                    next_job=_advance_job(ctx.tenant_id, run_id, 0),
                    chat_compat=chat_compat,
                    legacy_chat_history=legacy_chat_history,
                )

            if self.control_store is None:
                result = await persist()
            else:

                async def persist_under_version_locks(store: ControlStorePort) -> CreateRunResult:
                    replay = await replay_committed_run()
                    if replay is not None:
                        return replay
                    # Recheck while holding the same write locks retire uses, and
                    # keep them until snapshot refs are committed on the runtime txn.
                    await self._recheck_create_versions(store, ctx.tenant_id, scene_id, scenario)
                    return await persist()

                result = await self.control_store.run_in_control_write(
                    ctx.tenant_id, persist_under_version_locks
                )
        except VersionConflict:
            # A concurrent same-key create may commit before forced retirement.
            # Recheck the committed Run before surfacing the version conflict so
            # the retry still returns the original idempotent result.
            replay = await replay_committed_run()
            if replay is not None:
                return replay
            raise
        if result.created:
            await self.event_relay.notify_committed(result.events)
        return result

    async def _heartbeat(
        self, run: RunRecord, owner_id: str, watchdog: asyncio.Timeout, prepared: asyncio.Event
    ) -> None:
        loop = asyncio.get_running_loop()
        while not prepared.is_set():
            try:
                await asyncio.wait_for(prepared.wait(), timeout=self.lease_ttl_seconds / 3)
                return
            except TimeoutError:
                if prepared.is_set():
                    return
            started = loop.time()
            deadline = watchdog.when()
            assert deadline is not None
            try:
                renewed = await asyncio.wait_for(
                    self.run_store.renew_lease(
                        run.tenant_id,
                        run.run_id,
                        owner_id,
                        run.fencing_token,
                        self.lease_ttl_seconds,
                    ),
                    timeout=deadline - started,
                )
            except Exception as exc:
                raise StaleLease("lease renewal failed") from exc
            if not renewed or loop.time() >= deadline:
                raise StaleLease("lease lost")
            # PostgreSQL set the new expiry after this call started.
            watchdog.reschedule(started + self.lease_ttl_seconds)

    async def advance_run(
        self,
        tenant_id: str,
        run_id: str,
        *,
        owner_id: str,
        expected_state_version: int | None = None,
    ) -> TransitionResult:
        loop = asyncio.get_running_loop()
        started = loop.time()
        run = await self.run_store.acquire_lease(
            tenant_id,
            run_id,
            owner_id,
            self.lease_ttl_seconds,
            expected_state_version,
        )
        deadline = started + self.lease_ttl_seconds
        if loop.time() >= deadline:
            raise StaleLease("lease expired during acquisition")
        watchdog = asyncio.timeout_at(deadline)
        prepared = asyncio.Event()
        heartbeat = asyncio.create_task(self._heartbeat(run, owner_id, watchdog, prepared))
        advance = asyncio.create_task(self._prepare_transition(run, owner_id))
        try:
            async with watchdog:
                done, _ = await asyncio.wait(
                    (advance, heartbeat), return_when=asyncio.FIRST_COMPLETED
                )
                if heartbeat in done:
                    heartbeat.result()
                command = advance.result()
                prepared.set()
                await heartbeat
        except TimeoutError as exc:
            if watchdog.expired():
                raise StaleLease("lease expired before renewal was confirmed") from exc
            raise
        finally:
            heartbeat.cancel()
            advance.cancel()
            await asyncio.gather(heartbeat, advance, return_exceptions=True)
        deadline = watchdog.when()
        assert deadline is not None
        if loop.time() >= deadline:
            raise StaleLease("lease expired before transition")
        result = await self.run_store.commit_transition(command)
        await self.event_relay.notify_committed(result.events)
        return result

    async def _prepare_transition(self, run: RunRecord, owner_id: str) -> TransitionCommand:
        tenant_id, run_id = run.tenant_id, run.run_id
        snapshot = await self.run_store.get_snapshot(tenant_id, run_id)
        if snapshot is None:
            raise ResourceNotFoundError("run snapshot not found")
        signals = await self.run_store.list_unconsumed_signals(tenant_id, run_id, limit=1)
        signal = signals[0] if signals else None
        scenario, blocked_reason = await self._check_snapshot_compatibility(snapshot)
        security = None
        if blocked_reason is None:
            security = await self._scenario_security(run)
            if security is not None:
                # Re-check after principal load so an in-flight retire that
                # started after the first read still serializes before advance.
                scenario, blocked_reason = await self._check_snapshot_compatibility(snapshot)
                if blocked_reason is None:
                    # The final version check may wait on a retire transaction.
                    # Reload the live principal after those locks are released
                    # so a disable or allowlist revoke committed in that window
                    # is visible before scenario.advance.
                    security = await self._scenario_security(run)
        if blocked_reason is not None:
            outcome = ScenarioOutcome(
                "blocked_version",
                candidate_events=(
                    CandidateEvent(
                        "run.blocked_version",
                        {
                            "reason": blocked_reason,
                            "scene_id": snapshot.scene_id,
                            "scene_version": snapshot.scene_version,
                            "state_codec_version": snapshot.state_codec_version,
                        },
                    ),
                ),
                error_code="blocked_version",
            )
        elif security is None:
            code = AuthorizationError.code
            outcome = ScenarioOutcome(
                "failed",
                candidate_events=(CandidateEvent("run.failed", {"error_code": code}),),
                error_code=code,
            )
        else:
            assert scenario is not None
            lease = LeaseToken(
                run.tenant_id,
                run.run_id,
                owner_id,
                run.fencing_token,
                run.state_version,
                run.lease_until,
            )
            context = ScenarioRunContext(
                "resume" if run.checkpoint_id is not None else run.mode,
                security,
                snapshot,
                run_id,
                run.session_id,
                lease,
            )
            outcome = await scenario.advance(context, run.checkpoint_id, signal)
        return TransitionCommand(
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
            if signal is not None and outcome.kind != "blocked_version"
            else (),
            candidate_events=outcome.candidate_events,
            result_payload=outcome.result_payload,
            next_job=_advance_job(tenant_id, run_id, run.state_version + 1)
            if outcome.kind in ("continue", "reconcile")
            else None,
            finalize_success=self._terminal_finalize(run, outcome.finalize_success),
            invalidated_approval_id=outcome.invalidated_approval_id,
            invalidated_approval_status=outcome.invalidated_approval_status,
        )

    def _terminal_finalize(
        self, run: RunRecord, finalize_success: Callable[[], Awaitable[Any]] | None
    ) -> Callable[[], Awaitable[Any]] | None:
        if finalize_success is None:
            return None

        async def finalize() -> Any:
            if self.control_store is not None:
                security = await self._scenario_security(run)
                if security is None:
                    raise AuthorizationError("knowledge index is not accessible")
            return await finalize_success()

        return finalize

    async def _scenario_security(self, run: RunRecord) -> SecurityContext | None:
        now = datetime.now(UTC)
        context = SecurityContext(
            tenant_id=run.tenant_id,
            principal_id=run.principal_id,
            actor_id=run.principal_id,
            roles=frozenset(),
            scopes=frozenset(),
            allowed_kb_ids=frozenset(),
            request_id=f"run:{run.run_id}",
            issued_at=now,
            expires_at=now + timedelta(hours=1),
        )
        if self.control_store is None:
            return context
        principal = await self.control_store.get_principal(run.tenant_id, run.principal_id)
        if principal is None or principal.status != "active":
            return None
        return replace(
            context,
            principal_kind=principal.principal_kind,
            roles=principal.roles,
            scopes=principal.scopes,
            allowed_kb_ids=principal.allowed_kb_ids,
        )

    def _offline_result(
        self,
        run: RunRecord,
        snapshot: RunSnapshot,
        *,
        outcome_kind: Literal[
            "continue",
            "wait_approval",
            "reconcile",
            "manual_review",
            "succeeded",
            "failed",
            "blocked_version",
        ],
        result_payload: Mapping[str, Any] | None = None,
        error_code: str | None = None,
        candidate_events: tuple[CandidateEvent | Mapping[str, Any], ...] = (),
        blocked_reason: str | None = None,
    ) -> OfflineReplayResult:
        return OfflineReplayResult(
            tenant_id=run.tenant_id,
            run_id=run.run_id,
            snapshot_id=snapshot.snapshot_id,
            scene_id=snapshot.scene_id,
            scene_version=snapshot.scene_version,
            manifest_digest=snapshot.manifest_digest,
            mode="offline_replay",
            source_status=run.status,
            outcome_kind=outcome_kind,
            result_payload=result_payload,
            error_code=error_code,
            candidate_events=candidate_events,
            blocked_reason=blocked_reason,
        )

    async def _latest_terminal_error_code(self, run: RunRecord) -> str | None:
        reader = getattr(self.run_store, "list_events_after", None)
        if not callable(reader):
            return None
        after = 0
        last_code = None
        wanted = "run.failed" if run.status is RunStatus.FAILED else "run.manual_review"
        while True:
            page = await reader(run.tenant_id, run.run_id, after, limit=100)
            if not page:
                break
            for event in page:
                if event.event_type != wanted:
                    continue
                payload = event.payload or {}
                code = payload.get("error_code")
                if isinstance(code, str) and code:
                    last_code = code
            after = page[-1].seq
            if len(page) < 100:
                break
        return last_code

    async def replay_offline(
        self,
        tenant_id: str,
        run_id: str,
        *,
        checkpoint_id: str | None = None,
        signal: ResumeSignal | None = None,
    ) -> OfflineReplayResult:
        if not self.offline_replay:
            raise ReplayBlocked("offline replay requires an offline_replay assembled RunService")
        run = await self.run_store.get_run(tenant_id, run_id)
        snapshot = await self.run_store.get_snapshot(tenant_id, run_id)
        if run is None or snapshot is None:
            raise ResourceNotFoundError("run or snapshot not found")
        target_checkpoint_id = checkpoint_id if checkpoint_id is not None else run.checkpoint_id
        target_signal = signal
        if target_signal is None and target_checkpoint_id is not None:
            signals = await self.run_store.list_unconsumed_signals(tenant_id, run_id, limit=1)
            target_signal = signals[0] if signals else None
        scenario, blocked_reason = await self._check_snapshot_compatibility(snapshot)
        if blocked_reason is not None:
            return self._offline_result(
                run,
                snapshot,
                outcome_kind="blocked_version",
                error_code="blocked_version",
                blocked_reason=blocked_reason,
                candidate_events=(
                    CandidateEvent(
                        "run.blocked_version",
                        {
                            "reason": blocked_reason,
                            "scene_id": snapshot.scene_id,
                            "scene_version": snapshot.scene_version,
                            "state_codec_version": snapshot.state_codec_version,
                        },
                    ),
                ),
            )
        security = await self._scenario_security(run)
        if security is None:
            code = AuthorizationError.code
            return self._offline_result(
                run,
                snapshot,
                outcome_kind="failed",
                error_code=code,
                candidate_events=(CandidateEvent("run.failed", {"error_code": code}),),
            )
        assert scenario is not None
        current_checkpoint = checkpoint_id is None or checkpoint_id == run.checkpoint_id
        reuse_committed_terminal = (
            signal is None
            and current_checkpoint
            and run.status in (RunStatus.FAILED, RunStatus.MANUAL_REVIEW)
        )
        committed_error_code = None
        if reuse_committed_terminal:
            committed_error_code = await self._latest_terminal_error_code(run)
        try:
            outcome = await scenario.advance(
                ScenarioRunContext(
                    "offline_replay",
                    security,
                    snapshot,
                    run_id,
                    run.session_id,
                    run_status=run.status if current_checkpoint else None,
                    committed_error_code=committed_error_code,
                    committed_result_payload=(run.result_payload if current_checkpoint else None),
                    committed_checkpoint_id=run.checkpoint_id,
                ),
                target_checkpoint_id,
                target_signal,
            )
        except (ReplayBlocked, ControlStoreUnavailableError, KnowledgeStoreUnavailableError):
            raise
        reused_committed_terminal = reuse_committed_terminal and (
            (
                run.status is RunStatus.FAILED
                and outcome.kind == "failed"
                and outcome.error_code == committed_error_code
            )
            or (run.status is RunStatus.MANUAL_REVIEW and outcome.kind == "manual_review")
        )
        if not reused_committed_terminal:
            if outcome.kind == "failed" and outcome.error_code == ReplayBlocked.code:
                raise ReplayBlocked("offline replay is blocked")
            if outcome.kind == "failed" and outcome.error_code == ControlStoreUnavailableError.code:
                raise ControlStoreUnavailableError(
                    "control store unavailable during offline replay"
                )
            if (
                outcome.kind == "failed"
                and outcome.error_code == KnowledgeStoreUnavailableError.code
            ):
                raise KnowledgeStoreUnavailableError(
                    "knowledge store unavailable during offline replay"
                )
        # Checkpoint writes stay in the DeferredPostgresSaver memory session and
        # are discarded with the replay call. Never flush, lease, or commit.
        return self._offline_result(
            run,
            snapshot,
            outcome_kind=outcome.kind,
            result_payload=outcome.result_payload,
            error_code=outcome.error_code,
            candidate_events=outcome.candidate_events,
        )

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
        run = await self.run_store.get_run(ctx.tenant_id, run_id)
        if run is None:
            raise ResourceNotFoundError("run not found")
        if ctx.actor_id == run.principal_id or ctx.principal_id == run.principal_id:
            await self._audit_approval(
                ctx,
                approval_id,
                "denied",
                {"reason": "self_approval", "run_id": run_id},
            )
            raise AuthorizationError("approver cannot decide own run")
        expected_state_version = _require_incrementable_state_version(expected_state_version)
        ok_audit = None
        if self.audit_log is not None:
            ok_audit = {
                "audit_id": uuid4().hex,
                "tenant_id": ctx.tenant_id,
                "principal_id": ctx.principal_id,
                "actor_id": ctx.actor_id,
                "action": "approvals:decide",
                "target": f"approval:{approval_id}",
                "result": "ok",
                "request_id": ctx.request_id,
                "payload_jsonb": {"run_id": run_id, "decision": decision},
            }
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
                ok_audit=ok_audit,
            )
        )
        await self.event_relay.notify_committed(result.events)
        return result
