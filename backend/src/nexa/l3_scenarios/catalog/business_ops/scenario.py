from collections.abc import Callable, Mapping
from datetime import UTC, datetime, timedelta
from typing import Any, Literal, NotRequired, TypedDict

from langgraph.graph import END, START, StateGraph
from langgraph.runtime import Runtime
from langgraph.types import interrupt

from nexa.contracts.errors import (
    ApprovalMismatch,
    ControlStoreUnavailableError,
    DomainError,
    ReplayBlocked,
)
from nexa.contracts.run import (
    CandidateEvent,
    CheckpointBatchPort,
    ResumeSignal,
    RunStatus,
    ScenarioCheckpointPort,
    ScenarioManifest,
    ScenarioOutcome,
    ScenarioRunContext,
    validate_persistable_string,
)
from nexa.contracts.tool import (
    ReconcileDecision,
    ToolWriteStatus,
    WritePlan,
)
from nexa.l3_scenarios.langgraph_bridge import LangGraphScenarioBridge
from nexa.l4_capabilities.tools.executor import (
    RECONCILE_RESULT_UNCONFIRMED,
    ToolExecutor,
)

ReplanHook = Callable[[WritePlan, int], WritePlan]

_PROJECT_KEY = frozenset("abcdefghijklmnopqrstuvwxyz0123456789_-")
_PRIORITIES = frozenset({"low", "medium", "high", "urgent"})
_TOOL_NAME = "biz_create_ticket"
_TOOL_VERSION = "1"
_TERMINAL_OUTCOMES = frozenset({"succeeded", "failed", "manual_review"})


class BusinessOpsState(TypedDict):
    tool_name: str
    project_key: str
    title: str
    description: str
    priority: str
    reason: NotRequired[str | None]
    expires_in_seconds: NotRequired[int | None]
    revision: int
    logical_step: str
    operation_id: str
    target_resource: str
    arguments: dict[str, Any]
    approval_id: NotRequired[str | None]
    approved_operation_id: NotRequired[str | None]
    approved_logical_step: NotRequired[str | None]
    approved_target_resource: NotRequired[str | None]
    approved_tool_name: NotRequired[str | None]
    approved_tool_version: NotRequired[str | None]
    approved_arguments: NotRequired[dict[str, Any]]
    pending_reconcile_operation_id: NotRequired[str | None]
    needs_reapproval: NotRequired[bool]
    supersedes_approval_id: NotRequired[str | None]
    supersedes_status: NotRequired[Literal["invalidated", "expired"]]
    outcome_kind: NotRequired[str]
    error_code: NotRequired[str | None]
    result_payload: NotRequired[dict[str, Any]]
    candidate_events: NotRequired[list[dict[str, Any]]]
    reused: NotRequired[bool]
    reconciled: NotRequired[bool]


class _ExecutionContext(TypedDict):
    run: ScenarioRunContext
    tool_executor: ToolExecutor | None


def _valid_project_key(value: str) -> bool:
    return (
        bool(value)
        and value[0] in "abcdefghijklmnopqrstuvwxyz0123456789"
        and len(value) <= 64
        and all(char in _PROJECT_KEY for char in value)
    )


def _valid_priority(value: Any) -> bool:
    return isinstance(value, str) and value in _PRIORITIES


def _valid_expires_in_seconds(value: Any) -> bool:
    return isinstance(value, int) and not isinstance(value, bool) and value > 0


def _approval_expires_at(seconds: int) -> datetime:
    try:
        return datetime.now(UTC) + timedelta(seconds=seconds)
    except OverflowError as exc:
        raise DomainError("invalid business ops input", code="invalid_scenario_input") from exc


def _plan_from_state(state: BusinessOpsState, run_id: str) -> WritePlan:
    revision = int(state.get("revision") or 1)
    tool_name = state["tool_name"]
    logical_step = state.get("logical_step")
    operation_id = state.get("operation_id")
    target_resource = state.get("target_resource")
    return WritePlan(
        operation_id=(
            operation_id if operation_id is not None else f"op:{run_id}:{tool_name}:rev{revision}"
        ),
        logical_step=(logical_step if logical_step is not None else f"{tool_name}:rev{revision}"),
        tool_name=tool_name,
        tool_version=_TOOL_VERSION,
        target_resource=(
            target_resource if target_resource is not None else f"ticket:{state['project_key']}"
        ),
        arguments=dict(state.get("arguments") or _arguments(state)),
    )


def _arguments(state: Mapping[str, Any]) -> dict[str, Any]:
    payload = {
        "project_key": state["project_key"],
        "title": state["title"],
        "priority": state["priority"],
    }
    description = state.get("description") or ""
    if description:
        payload["description"] = description
    return payload


def _legal_ticket_target(arguments: Mapping[str, Any], fallback_project_key: str) -> str:
    project_key = arguments.get("project_key")
    if isinstance(project_key, str) and project_key:
        return f"ticket:{project_key}"
    return f"ticket:{fallback_project_key}"


def _plan_target_inconsistent(plan: WritePlan) -> bool:
    project_key = plan.arguments.get("project_key")
    return isinstance(project_key, str) and plan.target_resource != f"ticket:{project_key}"


def _revised_plan(state: BusinessOpsState, run_id: str, revision: int) -> WritePlan:
    tool_name = state["tool_name"]
    arguments = dict(state.get("arguments") or _arguments(state))
    project_key = str(arguments.get("project_key") or state["project_key"])
    expected = _legal_ticket_target(arguments, project_key)
    current_target = state.get("target_resource")
    target = current_target if current_target == expected else expected
    return WritePlan(
        operation_id=f"op:{run_id}:{tool_name}:rev{revision}",
        logical_step=f"{tool_name}:rev{revision}",
        tool_name=tool_name,
        tool_version=_TOOL_VERSION,
        target_resource=target,
        arguments=arguments,
    )


def _reapproval_state(
    state: BusinessOpsState, run_id: str, *, reason: str | None
) -> dict[str, Any]:
    revision = int(state.get("revision") or 1) + 1
    next_plan = _revised_plan(state, run_id, revision)
    return {
        "revision": revision,
        "logical_step": next_plan.logical_step,
        "operation_id": next_plan.operation_id,
        "target_resource": next_plan.target_resource,
        "arguments": dict(next_plan.arguments),
        "project_key": str(next_plan.arguments.get("project_key") or state["project_key"]),
        "needs_reapproval": True,
        "supersedes_approval_id": state.get("approval_id"),
        "supersedes_status": "expired" if reason == "approval_expired" else "invalidated",
        "approval_id": None,
    }


def _published_reconcile_error(result: Any, default: str) -> str:
    reason = getattr(result, "reason", None)
    stored = ToolExecutor.stored_reconcile_reason(getattr(result, "result_payload", None))
    if stored is not None:
        return stored
    if reason in {None, "already_failed", "already_manual_review", "already_succeeded"}:
        return default
    if isinstance(reason, str) and reason:
        return reason
    return default


class BusinessOpsScenario:
    scene_id = "business_ops"
    scene_version = "1"
    manifest = ScenarioManifest(
        state_codec_version="business-ops/1",
        policy_version="v1",
        model_route_version="no-model/1",
        tool_versions={"biz_create_ticket": "1"},
    )

    def __init__(
        self,
        tool_executor: ToolExecutor | None,
        checkpoints: ScenarioCheckpointPort,
        *,
        replan_hook: ReplanHook | None = None,
    ) -> None:
        self._tool_executor = tool_executor
        self._replan_hook = replan_hook
        self._bridge = LangGraphScenarioBridge(checkpoints)
        graph = StateGraph(BusinessOpsState, context_schema=_ExecutionContext)
        graph.add_node("plan_write", self._plan_write)
        graph.add_node("execute_write", self._execute_write)
        graph.add_conditional_edges(
            START,
            self._route_start,
            {"plan_write": "plan_write", "execute_write": "execute_write"},
        )
        graph.add_conditional_edges(
            "plan_write",
            self._after_plan,
            {"execute_write": "execute_write", END: END},
        )
        graph.add_conditional_edges(
            "execute_write",
            self._after_execute,
            {"plan_write": "plan_write", END: END},
        )
        self._graph = graph.compile()

    def graph_nodes(self) -> frozenset[str]:
        return frozenset(self._graph.get_graph().nodes) - {"__start__", "__end__"}

    def _initial_state(self, payload: Mapping[str, Any], run_id: str) -> BusinessOpsState:
        tool_name = payload.get("tool_name", _TOOL_NAME)
        project_key = payload.get("project_key")
        title = payload.get("title")
        description = payload.get("description", "")
        priority = payload.get("priority")
        reason = payload.get("reason")
        expires_in_seconds = payload.get("expires_in_seconds")
        if (
            tool_name != _TOOL_NAME
            or not isinstance(project_key, str)
            or not _valid_project_key(project_key)
            or not isinstance(title, str)
            or not title.strip()
            or len(title) > 200
            or not isinstance(description, str)
            or len(description) > 2000
            or not _valid_priority(priority)
            or (reason is not None and not isinstance(reason, str))
            or (
                expires_in_seconds is not None and not _valid_expires_in_seconds(expires_in_seconds)
            )
        ):
            raise DomainError("invalid business ops input", code="invalid_scenario_input")
        if expires_in_seconds is not None:
            _approval_expires_at(expires_in_seconds)
        try:
            for value in (tool_name, project_key, title, description, priority, reason):
                if value is not None:
                    validate_persistable_string(value)
        except ValueError as exc:
            raise DomainError("invalid business ops input", code="invalid_scenario_input") from exc
        title = title.strip()
        arguments = {
            "project_key": project_key,
            "title": title,
            "priority": priority,
        }
        if description:
            arguments["description"] = description
        revision = 1
        return {
            "tool_name": tool_name,
            "project_key": project_key,
            "title": title,
            "description": description,
            "priority": priority,
            "reason": reason,
            "expires_in_seconds": expires_in_seconds,
            "revision": revision,
            "logical_step": f"{tool_name}:rev{revision}",
            "operation_id": f"op:{run_id}:{tool_name}:rev{revision}",
            "target_resource": f"ticket:{project_key}",
            "arguments": arguments,
        }

    def _route_start(self, state: BusinessOpsState) -> str:
        if state.get("outcome_kind") in _TERMINAL_OUTCOMES:
            return "plan_write"
        if state.get("pending_reconcile_operation_id"):
            return "execute_write"
        return "plan_write"

    def _after_plan(self, state: BusinessOpsState) -> str:
        if state.get("outcome_kind") in {"failed", "manual_review", "succeeded"}:
            return END
        return "execute_write"

    def _after_execute(self, state: BusinessOpsState) -> str:
        if state.get("needs_reapproval"):
            return "plan_write"
        return END

    def _plan_write(
        self, state: BusinessOpsState, runtime: Runtime[_ExecutionContext]
    ) -> dict[str, Any]:
        run = runtime.context["run"]
        plan = _plan_from_state(state, run.run_id)
        payload: dict[str, Any] = {
            "operation_id": plan.operation_id,
            "logical_step": plan.logical_step,
            "tool_name": plan.tool_name,
            "tool_version": plan.tool_version,
            "target_resource": plan.target_resource,
            "arguments": dict(plan.arguments),
            "reason": state.get("reason"),
        }
        expires_in_seconds = state.get("expires_in_seconds")
        if expires_in_seconds is not None:
            if not _valid_expires_in_seconds(expires_in_seconds):
                raise DomainError("invalid business ops input", code="invalid_scenario_input")
            payload["expires_at"] = _approval_expires_at(expires_in_seconds)
        if state.get("needs_reapproval") and state.get("supersedes_approval_id"):
            payload["supersedes_approval_id"] = state["supersedes_approval_id"]
            payload["supersedes_status"] = state.get("supersedes_status") or "invalidated"
        resumed = interrupt(payload)
        if not isinstance(resumed, Mapping):
            raise ApprovalMismatch("invalid approval resume")
        if resumed.get("decision") == "rejected":
            return {
                "outcome_kind": "failed",
                "error_code": "approval_rejected",
                "needs_reapproval": False,
            }
        if resumed.get("decision") != "approved" or not isinstance(resumed.get("approval_id"), str):
            raise ApprovalMismatch("invalid approval resume")
        next_plan = plan
        if self._replan_hook is not None:
            next_plan = self._replan_hook(plan, int(state.get("revision") or 1))
        return {
            "approval_id": resumed["approval_id"],
            "needs_reapproval": False,
            "supersedes_approval_id": None,
            "approved_operation_id": plan.operation_id,
            "approved_logical_step": plan.logical_step,
            "approved_target_resource": plan.target_resource,
            "approved_tool_name": plan.tool_name,
            "approved_tool_version": plan.tool_version,
            "approved_arguments": dict(plan.arguments),
            "operation_id": next_plan.operation_id,
            "logical_step": next_plan.logical_step,
            "target_resource": next_plan.target_resource,
            "arguments": dict(next_plan.arguments),
            "project_key": str(next_plan.arguments.get("project_key") or state["project_key"]),
            "title": str(next_plan.arguments.get("title") or state["title"]),
            "priority": str(next_plan.arguments.get("priority") or state["priority"]),
            "description": str(
                next_plan.arguments.get("description") or state.get("description") or ""
            ),
        }

    async def _execute_write(
        self, state: BusinessOpsState, runtime: Runtime[_ExecutionContext]
    ) -> dict[str, Any]:
        run = runtime.context["run"]
        executor = runtime.context["tool_executor"]
        if executor is None:
            raise DomainError("write executor is not assembled", code="write_executor_missing")
        pending = state.get("pending_reconcile_operation_id")
        if pending and state.get("outcome_kind") not in _TERMINAL_OUTCOMES:
            if run.mode == "offline_replay":
                return await self._replay_pending(state, runtime, pending)
            try:
                result = await executor.reconcile(
                    run.security,
                    state["tool_name"],
                    pending,
                    lease=run.lease,
                    mode=run.mode,
                )
            except ControlStoreUnavailableError as exc:
                if (exc.detail or {}).get("reason") == RECONCILE_RESULT_UNCONFIRMED:
                    return {
                        "pending_reconcile_operation_id": pending,
                        "outcome_kind": "reconcile",
                        "candidate_events": [{"event_type": "run.reconciling"}],
                    }
                raise
            if result.decision is ReconcileDecision.SUCCEEDED:
                payload = self._success_payload(
                    state,
                    result_payload=result.result_payload,
                    reused=True,
                    reconciled=True,
                    operation_id=pending,
                    reconciled_result=result,
                )
                return {
                    "pending_reconcile_operation_id": None,
                    "outcome_kind": "succeeded",
                    "result_payload": payload,
                    "reconciled": True,
                    "reused": True,
                }
            if result.decision is ReconcileDecision.FAILED:
                return {
                    "pending_reconcile_operation_id": None,
                    "outcome_kind": "failed",
                    "error_code": _published_reconcile_error(result, "write_operation_failed"),
                }
            return {
                "pending_reconcile_operation_id": None,
                "outcome_kind": "manual_review",
                "error_code": _published_reconcile_error(result, "manual_review_required"),
            }
        plan = _plan_from_state(state, run.run_id)
        if run.mode != "offline_replay" and _plan_target_inconsistent(plan):
            recovered = await self._recover_inconsistent_target(state, run, executor, plan)
            if recovered is not None:
                return recovered
        try:
            written = await executor.execute(
                run.security,
                plan.tool_name,
                plan.arguments,
                target_resource=plan.target_resource,
                mode=run.mode,
                write_plan=plan,
                approval_id=state.get("approval_id"),
                lease=run.lease,
                run_id=run.run_id,
            )
        except ApprovalMismatch as exc:
            reason = (exc.detail or {}).get("reason")
            approved_operation_id = state.get("approved_operation_id")
            if reason == "operation_id_payload_conflict":
                # Same-run payload drift after consume must reconcile the original
                # ledger row. A swapped occupied id is remapped by the ledger to
                # the current run's approval status before this handler runs.
                reconcile_id = approved_operation_id or plan.operation_id
                return {
                    "pending_reconcile_operation_id": reconcile_id,
                    "outcome_kind": "reconcile",
                    "candidate_events": [{"event_type": "run.reconciling"}],
                    "needs_reapproval": False,
                }
            if reason == "approval_not_approved" and approved_operation_id:
                # Consume already bound this approval to the original ledger row.
                # A swapped operation_id must reconcile that row, not reapprove.
                return {
                    "pending_reconcile_operation_id": approved_operation_id,
                    "outcome_kind": "reconcile",
                    "candidate_events": [{"event_type": "run.reconciling"}],
                    "needs_reapproval": False,
                }
            return _reapproval_state(state, run.run_id, reason=reason)
        if not hasattr(written, "status"):
            raise DomainError("write executor returned an unexpected result", code="write_failed")
        if written.status in (ToolWriteStatus.EXECUTED, ToolWriteStatus.REUSED):
            reused = written.status is ToolWriteStatus.REUSED
            payload = self._success_payload(
                state,
                result_payload=written.result_payload,
                reused=reused,
                reconciled=False,
                operation_id=written.operation_id,
                written=written,
            )
            return {
                "pending_reconcile_operation_id": None,
                "outcome_kind": "succeeded",
                "result_payload": payload,
                "reused": reused,
                "reconciled": False,
            }
        if written.status is ToolWriteStatus.RECONCILE_REQUIRED:
            return {
                "pending_reconcile_operation_id": plan.operation_id,
                "outcome_kind": "reconcile",
                "candidate_events": [{"event_type": "run.reconciling"}],
            }
        return {
            "pending_reconcile_operation_id": None,
            "outcome_kind": "manual_review",
            "error_code": _published_reconcile_error(written, "manual_review_required"),
        }

    async def _recover_inconsistent_target(
        self,
        state: BusinessOpsState,
        run: ScenarioRunContext,
        executor: ToolExecutor,
        plan: WritePlan,
    ) -> dict[str, Any] | None:
        # Keep L4's target/argument consistency check for direct callers. A
        # single-field target drift must still distinguish a consumed write, an
        # expired unused approval, and a still-valid unused approval.
        original_id = state.get("approved_operation_id") or plan.operation_id
        record = await executor.committed_operation(run.security.tenant_id, original_id)
        if record is not None and record.run_id == run.run_id:
            return {
                "pending_reconcile_operation_id": original_id,
                "outcome_kind": "reconcile",
                "candidate_events": [{"event_type": "run.reconciling"}],
                "needs_reapproval": False,
            }
        binding = await executor.approval_binding(run.security.tenant_id, state.get("approval_id"))
        if binding is not None:
            status, expired = binding
            if status == "consumed":
                return {
                    "pending_reconcile_operation_id": original_id,
                    "outcome_kind": "reconcile",
                    "candidate_events": [{"event_type": "run.reconciling"}],
                    "needs_reapproval": False,
                }
            if expired or status == "expired":
                return _reapproval_state(state, run.run_id, reason="approval_expired")
        return _reapproval_state(state, run.run_id, reason="target_resource_mismatch")

    async def _replay_pending(
        self,
        state: BusinessOpsState,
        runtime: Runtime[_ExecutionContext],
        pending: str,
    ) -> dict[str, Any]:
        del state, runtime, pending
        # Unconverged reconciling checkpoints stay blocked. A succeeded ledger
        # row is not a committed Run success and must not be synthesized here.
        raise ReplayBlocked("offline replay forbids external write execution")

    def _success_payload(
        self,
        state: BusinessOpsState,
        *,
        result_payload: Mapping[str, Any] | None,
        reused: bool,
        reconciled: bool,
        operation_id: str,
        written: Any = None,
        reconciled_result: Any = None,
    ) -> dict[str, Any]:
        committed = self._committed_metadata(state)
        # Prefer fields already returned by reserve_once / update_status /
        # reconcile. Extra ledger reads after a committed write must not
        # discard a successful result or publish stale approval metadata.
        source = written if written is not None else reconciled_result
        source_step = None if source is None else getattr(source, "logical_step", None)
        if source is not None and source_step is not None:
            metadata = {
                "operation_id": (
                    source.operation_id
                    if getattr(source, "operation_id", None) is not None
                    else operation_id
                ),
                "logical_step": source_step,
                "tool_name": (
                    source.tool_name
                    if getattr(source, "tool_name", None) is not None
                    else committed["tool_name"]
                ),
                "tool_version": (
                    source.tool_version
                    if getattr(source, "tool_version", None) is not None
                    else committed["tool_version"]
                ),
                "target_resource": (
                    source.target_resource
                    if getattr(source, "target_resource", None) is not None
                    else committed["target_resource"]
                ),
            }
        else:
            metadata = {
                "operation_id": (
                    committed["operation_id"]
                    if committed["operation_id"] is not None
                    else operation_id
                ),
                "logical_step": committed["logical_step"],
                "tool_name": committed["tool_name"],
                "tool_version": committed["tool_version"],
                "target_resource": committed["target_resource"],
            }
        return {
            **metadata,
            "reused": reused,
            "reconciled": reconciled,
            "result": dict(result_payload) if result_payload is not None else None,
        }

    def _committed_metadata(self, state: Mapping[str, Any]) -> dict[str, Any]:
        def _pick(primary: str, fallback: str) -> Any:
            value = state.get(primary)
            return value if value is not None else state.get(fallback)

        return {
            "operation_id": _pick("approved_operation_id", "operation_id"),
            "logical_step": _pick("approved_logical_step", "logical_step"),
            "tool_name": _pick("approved_tool_name", "tool_name"),
            "tool_version": (
                state.get("approved_tool_version")
                if state.get("approved_tool_version") is not None
                else _TOOL_VERSION
            ),
            "target_resource": _pick("approved_target_resource", "target_resource"),
        }

    def _resume_input(
        self, values: Mapping[str, Any], *, mode: str | None = None
    ) -> Mapping[str, Any] | None:
        if values.get("outcome_kind") in _TERMINAL_OUTCOMES:
            return None
        pending = values.get("pending_reconcile_operation_id")
        if not pending:
            return None
        # A committed terminal may still have a reconciling checkpoint whose
        # outcome_kind was cleared when the failed round restarted.
        if values.get("outcome_kind") not in (None, "reconcile"):
            return None
        restarted = dict(values)
        restarted["outcome_kind"] = None
        restarted["candidate_events"] = []
        if mode == "offline_replay":
            restarted["pending_reconcile_operation_id"] = pending
        return restarted

    def _result_payload(self, state: Mapping[str, Any]) -> Mapping[str, Any]:
        payload = state.get("result_payload")
        if isinstance(payload, Mapping):
            return payload
        committed = self._committed_metadata(state)
        return {
            "operation_id": committed["operation_id"],
            "logical_step": committed["logical_step"],
            "tool_name": committed["tool_name"],
            "tool_version": committed["tool_version"],
            "target_resource": committed["target_resource"],
            "reused": bool(state.get("reused")),
            "reconciled": bool(state.get("reconciled")),
            "result": None,
        }

    def _outcome_from_state(
        self, state: Mapping[str, Any], batch: CheckpointBatchPort
    ) -> ScenarioOutcome | None:
        kind = state.get("outcome_kind")
        if kind == "reconcile":
            return ScenarioOutcome(
                "reconcile",
                checkpoint_batch=batch,
                candidate_events=(CandidateEvent("run.reconciling"),),
            )
        if kind == "manual_review":
            code = state.get("error_code") or "manual_review_required"
            return ScenarioOutcome(
                "manual_review",
                checkpoint_batch=batch,
                candidate_events=(CandidateEvent("run.manual_review", {"error_code": code}),),
                error_code=code,
            )
        if kind == "failed":
            code = state.get("error_code") or "write_failed"
            return ScenarioOutcome(
                "failed",
                checkpoint_batch=batch,
                candidate_events=(CandidateEvent("run.failed", {"error_code": code}),),
                error_code=code,
            )
        if kind == "succeeded":
            payload = self._result_payload(state)
            return ScenarioOutcome(
                "succeeded",
                checkpoint_batch=batch,
                candidate_events=(CandidateEvent("run.succeeded", payload),),
                result_payload=payload,
            )
        return None

    def _offline_committed_terminal(
        self,
        ctx: ScenarioRunContext,
        signal: ResumeSignal | None,
        checkpoint_id: str | None,
    ) -> ScenarioOutcome | None:
        if ctx.mode != "offline_replay" or signal is not None:
            return None
        current_checkpoint_id = ctx.committed_checkpoint_id
        if (
            checkpoint_id is not None
            and current_checkpoint_id is not None
            and checkpoint_id != current_checkpoint_id
        ):
            return None
        if ctx.run_status is RunStatus.FAILED:
            code = ctx.committed_error_code
            events = ()
            if code is not None:
                events = (CandidateEvent("run.failed", {"error_code": code}),)
            return ScenarioOutcome(
                "failed",
                candidate_events=events,
                result_payload=ctx.committed_result_payload,
                error_code=code,
            )
        if ctx.run_status is RunStatus.MANUAL_REVIEW:
            code = ctx.committed_error_code or "manual_review_required"
            return ScenarioOutcome(
                "manual_review",
                candidate_events=(CandidateEvent("run.manual_review", {"error_code": code}),),
                result_payload=ctx.committed_result_payload,
                error_code=code,
            )
        return None

    async def advance(
        self, ctx: ScenarioRunContext, checkpoint_id: str | None, signal: ResumeSignal | None
    ) -> ScenarioOutcome:
        committed = self._offline_committed_terminal(ctx, signal, checkpoint_id)
        if committed is not None:
            return committed
        return await self._bridge.advance(
            self._graph,
            ctx,
            checkpoint_id,
            signal,
            initial_input=lambda: self._initial_state(ctx.snapshot.input_payload, ctx.run_id),
            result_payload=self._result_payload,
            graph_context={"run": ctx, "tool_executor": self._tool_executor},
            resume_input=lambda values: self._resume_input(values, mode=ctx.mode),
            outcome_from_state=self._outcome_from_state,
        )


def build_business_ops_graph(
    tool_executor: ToolExecutor | None = None,
    checkpoints: ScenarioCheckpointPort | None = None,
):
    if checkpoints is None:
        raise ValueError("checkpoints are required to build the business ops graph")
    return BusinessOpsScenario(tool_executor, checkpoints)._graph
