import asyncio
import logging
from collections.abc import Mapping
from copy import deepcopy
from typing import Any, Literal

from jsonschema.exceptions import ValidationError as SchemaValidationError
from jsonschema.validators import validator_for
from pydantic import ValidationError

from nexa.contracts.errors import (
    ApprovalMismatch,
    AuthorizationError,
    ControlStoreUnavailableError,
    ReplayBlocked,
    ResourceNotFoundError,
    StaleLease,
    ToolArgumentsValidationError,
    ToolExecutionForbiddenError,
    ToolNotFoundError,
    VersionConflict,
)
from nexa.contracts.ports.control import PolicyEnginePort
from nexa.contracts.ports.runstore import OperationLedgerPort
from nexa.contracts.run import LeaseToken, canonical_digest
from nexa.contracts.security import SecurityContext
from nexa.contracts.tool import (
    OperationRecord,
    ReconcileDecision,
    ReserveDecision,
    ReserveOperationRequest,
    ToolReconcileResult,
    ToolWriteResult,
    ToolWriteStatus,
    WritePlan,
)
from nexa.x1_governance.audit.service import AuditService

from .registry import RegisteredTool, ToolRegistry

logger = logging.getLogger(__name__)

_WRITE_MODES = Literal["live", "resume", "offline_replay"]
_RECONCILE_STATUSES = ("intent", "in_flight", "unknown")
RECONCILE_REASON_KEY = "_nexa_reconcile_reason"
RECONCILE_RESULT_UNCONFIRMED = "reconcile_result_unconfirmed"
_CANONICAL_RECONCILE_REASONS = frozenset(
    {
        "manual_review_required",
        "lookup_unsupported",
        "write_operation_failed",
        "write_not_accepted",
    }
)


class ToolExecutor:
    def __init__(
        self,
        registry: ToolRegistry,
        policy: PolicyEnginePort,
        audit: AuditService,
        *,
        operation_ledger: OperationLedgerPort | None = None,
    ) -> None:
        self._registry = registry
        self._policy = policy
        self._audit = audit
        self._operation_ledger = operation_ledger

    async def execute(
        self,
        ctx: SecurityContext,
        tool_name: str,
        arguments: Mapping[str, Any],
        *,
        target_resource: str | None = None,
        mode: _WRITE_MODES = "live",
        write_plan: WritePlan | None = None,
        approval_id: str | None = None,
        lease: LeaseToken | None = None,
        run_id: str | None = None,
    ) -> Mapping[str, Any] | ToolWriteResult:
        action = f"tool:execute:{tool_name}"
        resource = target_resource or f"tool:{tool_name}"
        audit_fields = {"tool_name": tool_name}
        try:
            tool = self._registry.get(tool_name)
        except ToolNotFoundError as exc:
            await self._audit.append(
                ctx, action, resource, "denied", {**audit_fields, "reason": exc.code}
            )
            raise
        spec = tool.spec
        audit_fields["tool_version"] = spec.version
        if spec.effect == "write":
            return await self._execute_write(
                ctx,
                tool,
                arguments,
                target_resource=target_resource,
                mode=mode,
                write_plan=write_plan,
                approval_id=approval_id,
                lease=lease,
                run_id=run_id,
                action=action,
                audit_fields=audit_fields,
            )
        try:
            if spec.effect != "read":
                raise ToolExecutionForbiddenError("Only read tools can execute.")
            args = deepcopy(dict(arguments))
            schema = spec.input_schema
            try:
                validator_for(schema)(schema).validate(args)
                if tool.args_model is not None:
                    # A before validator can mutate its input. Keep the handler's schema-valid args.
                    tool.args_model.model_validate(deepcopy(args), strict=True)
            except (SchemaValidationError, ValidationError):
                raise ToolArgumentsValidationError("Invalid tool arguments.") from None
            # X1 checks current policy, including explicit grants and denies.
            if not await self._policy.authorize(
                ctx,
                action=action,
                resource=resource,
                attrs={
                    **audit_fields,
                    "effect": spec.effect,
                    "required_scopes": list(spec.required_scopes),
                    "target_tenant_id": ctx.tenant_id,
                },
            ):
                raise AuthorizationError("Tool execution denied.")
        except (ToolNotFoundError, ToolArgumentsValidationError, AuthorizationError) as exc:
            await self._audit.append(
                ctx, action, resource, "denied", {**audit_fields, "reason": exc.code}
            )
            raise
        except Exception:
            await self._audit.append(ctx, action, resource, "error", audit_fields)
            raise

        audit_result = "error"
        handler_cancelled = False
        try:
            result = await tool.handler(ctx, args)
            audit_result = "ok"
            return result
        except asyncio.CancelledError:
            handler_cancelled = True
            raise
        finally:
            # Every entered handler gets one audit attempt. Delay cancellation until it finishes.
            audit = asyncio.create_task(
                self._audit.append(ctx, action, resource, audit_result, audit_fields)
            )
            cancellation = None
            while True:
                try:
                    await asyncio.shield(audit)
                    break
                except asyncio.CancelledError as exc:
                    if audit.cancelled():
                        raise
                    cancellation = cancellation or exc
                except Exception:
                    if not handler_cancelled and cancellation is None:
                        raise
                    logger.exception("Failed to audit cancelled tool execution")
                    break
            if cancellation is not None:
                raise cancellation

    def _write_result(
        self,
        status: ToolWriteStatus,
        write_plan: WritePlan,
        spec_name: str,
        spec_version: str,
        *,
        operation: OperationRecord | None = None,
        result_payload: Mapping[str, Any] | None = None,
        provider_ref: str | None = None,
        reason: str | None = None,
    ) -> ToolWriteResult:
        return ToolWriteResult(
            status=status,
            operation_id=write_plan.operation_id if operation is None else operation.operation_id,
            logical_step=write_plan.logical_step if operation is None else operation.logical_step,
            tool_name=spec_name if operation is None else operation.tool_name,
            tool_version=spec_version if operation is None else operation.tool_version,
            target_resource=(
                write_plan.target_resource if operation is None else operation.target_resource
            ),
            result_payload=result_payload,
            provider_ref=provider_ref,
            reason=reason,
        )

    async def committed_operation(
        self, tenant_id: str, operation_id: str
    ) -> OperationRecord | None:
        if self._operation_ledger is None:
            return None
        return await self._operation_ledger.get_operation(tenant_id, operation_id)

    async def approval_binding(
        self, tenant_id: str, approval_id: str | None
    ) -> tuple[str, bool] | None:
        if not approval_id or self._operation_ledger is None:
            return None
        reader = getattr(self._operation_ledger, "get_approval_binding", None)
        if not callable(reader):
            return None
        return await reader(tenant_id, approval_id)

    @staticmethod
    def stored_reconcile_reason(payload: Mapping[str, Any] | None) -> str | None:
        if not isinstance(payload, Mapping):
            return None
        reason = payload.get(RECONCILE_REASON_KEY)
        if isinstance(reason, str) and reason in _CANONICAL_RECONCILE_REASONS:
            return reason
        return None

    @staticmethod
    def payload_with_reconcile_reason(
        payload: Mapping[str, Any] | None, reason: str
    ) -> dict[str, Any]:
        data = dict(payload) if payload is not None else {}
        data[RECONCILE_REASON_KEY] = reason
        return data

    async def _persist_reconcile_status(self, **kwargs: Any) -> OperationRecord:
        if self._operation_ledger is None:
            raise ToolExecutionForbiddenError("Write tools are not assembled for execution.")
        try:
            return await self._operation_ledger.update_status(**kwargs)
        except StaleLease:
            raise
        except ControlStoreUnavailableError as exc:
            current = None
            try:
                current = await self._operation_ledger.get_operation(
                    kwargs["tenant_id"], kwargs["operation_id"]
                )
            except Exception:
                current = None
            if current is not None and current.status == kwargs.get("next_status"):
                raise
            raise ControlStoreUnavailableError(
                "operation ledger unavailable",
                detail={"reason": RECONCILE_RESULT_UNCONFIRMED},
            ) from exc

    @staticmethod
    def _reconcile_result(
        decision: ReconcileDecision,
        operation: OperationRecord,
        *,
        reason: str | None = None,
        provider_ref: str | None = None,
        result_payload: Mapping[str, Any] | None = None,
    ) -> ToolReconcileResult:
        return ToolReconcileResult(
            decision,
            operation.operation_id,
            provider_ref=operation.provider_ref if provider_ref is None else provider_ref,
            result_payload=(operation.result_payload if result_payload is None else result_payload),
            reason=reason,
            logical_step=operation.logical_step,
            tool_name=operation.tool_name,
            tool_version=operation.tool_version,
            target_resource=operation.target_resource,
        )

    async def _safe_audit(
        self,
        ctx: SecurityContext,
        action: str,
        resource: str,
        result: str,
        payload: Mapping[str, Any],
    ) -> None:
        try:
            await self._audit.append(ctx, action, resource, result, payload)
        except Exception:
            logger.warning(
                "Failed to write tool audit event",
                extra={"action": action, "resource": resource, "result": result},
                exc_info=True,
            )

    def _assert_lease_tenant(self, ctx: SecurityContext, lease: LeaseToken) -> None:
        if lease.tenant_id != ctx.tenant_id:
            raise StaleLease("stale lease or fencing token")

    @staticmethod
    def _replay_owns_record(
        record_run_id: str, *, lease: LeaseToken | None, run_id: str | None
    ) -> bool:
        expected = {value for value in (run_id, None if lease is None else lease.run_id) if value}
        return len(expected) == 1 and record_run_id in expected

    async def _assert_active_lease(self, ctx: SecurityContext, lease: LeaseToken) -> None:
        self._assert_lease_tenant(ctx, lease)
        checker = getattr(self._operation_ledger, "assert_active_lease", None)
        if not callable(checker):
            raise StaleLease("stale lease or fencing token")
        try:
            await checker(
                tenant_id=ctx.tenant_id,
                run_id=lease.run_id,
                lease_owner=lease.owner_id,
                fencing_token=lease.fencing_token,
            )
        except NotImplementedError as exc:
            raise ToolExecutionForbiddenError(
                "operation ledger does not implement assert_active_lease"
            ) from exc

    async def _deny_write(
        self,
        ctx: SecurityContext,
        action: str,
        resource: str,
        audit_fields: Mapping[str, Any],
        exc: Exception,
        *,
        operation_id: str | None = None,
        approval_id: str | None = None,
    ) -> None:
        payload = {**audit_fields, "reason": getattr(exc, "code", type(exc).__name__)}
        if operation_id is not None:
            payload["operation_id"] = operation_id
        if approval_id is not None:
            payload["approval_id"] = approval_id
        detail = getattr(exc, "detail", None)
        if isinstance(detail, Mapping):
            if "reason" in detail:
                payload["reason"] = detail["reason"]
            if "approval_id" in detail:
                payload["approval_id"] = detail["approval_id"]
            if "operation_id" in detail:
                payload["operation_id"] = detail["operation_id"]
        await self._safe_audit(ctx, action, resource, "denied", payload)

    async def _execute_write(
        self,
        ctx: SecurityContext,
        tool: RegisteredTool,
        arguments: Mapping[str, Any],
        *,
        target_resource: str | None,
        mode: _WRITE_MODES,
        write_plan: WritePlan | None,
        approval_id: str | None,
        lease: LeaseToken | None,
        run_id: str | None,
        action: str,
        audit_fields: dict[str, Any],
    ) -> ToolWriteResult:
        spec = tool.spec
        resource = (
            target_resource
            or (write_plan.target_resource if write_plan is not None else None)
            or f"tool:{spec.name}"
        )
        try:
            if mode == "offline_replay":
                return await self._replay_write(
                    ctx,
                    tool,
                    arguments,
                    write_plan,
                    action,
                    resource,
                    audit_fields,
                    target_resource=target_resource,
                    lease=lease,
                    run_id=run_id,
                )
            if (
                self._operation_ledger is None
                or tool.write_command is None
                or write_plan is None
                or lease is None
            ):
                raise ToolExecutionForbiddenError("Write tools are not assembled for execution.")
            self._assert_lease_tenant(ctx, lease)
            if (
                write_plan.tool_name != spec.name
                or write_plan.tool_version != spec.version
                or not write_plan.target_resource
                or (target_resource is not None and target_resource != write_plan.target_resource)
            ):
                raise ToolExecutionForbiddenError("Write plan does not match the tool.")
            args = deepcopy(dict(arguments))
            try:
                validator_for(spec.input_schema)(spec.input_schema).validate(args)
                if tool.args_model is not None:
                    tool.args_model.model_validate(deepcopy(args), strict=True)
                if tool.target_validator is not None:
                    tool.target_validator(args, write_plan.target_resource)
            except (SchemaValidationError, ValidationError, ToolArgumentsValidationError):
                raise ToolArgumentsValidationError("Invalid tool arguments.") from None
            authorize_attrs = {
                **audit_fields,
                "effect": "write",
                "required_scopes": list(spec.required_scopes),
                "target_tenant_id": ctx.tenant_id,
                "target_resource": write_plan.target_resource,
                "operation_id": write_plan.operation_id,
            }
            if not await self._policy.authorize(
                ctx,
                action=action,
                resource=write_plan.target_resource,
                attrs=authorize_attrs,
            ):
                raise AuthorizationError("Tool execution denied.")
            require_approval = await self._require_approval(ctx, spec, write_plan, authorize_attrs)
            args_hash = canonical_digest(args)
            request = ReserveOperationRequest(
                tenant_id=ctx.tenant_id,
                run_id=lease.run_id,
                operation_id=write_plan.operation_id,
                logical_step=write_plan.logical_step,
                tool_name=spec.name,
                tool_version=spec.version,
                target_resource=write_plan.target_resource,
                canonical_args_hash=args_hash,
                principal_id=ctx.principal_id,
                lease_owner=lease.owner_id,
                fencing_token=lease.fencing_token,
                require_approval=require_approval,
                approval_id=approval_id,
            )
            try:
                reserved = await self._operation_ledger.reserve_once(request)
            except (ApprovalMismatch, StaleLease, VersionConflict) as exc:
                await self._deny_write(
                    ctx,
                    action,
                    write_plan.target_resource,
                    audit_fields,
                    exc,
                    operation_id=write_plan.operation_id,
                    approval_id=approval_id,
                )
                raise
            if reserved.decision is ReserveDecision.REUSE:
                await self._safe_audit(
                    ctx,
                    action,
                    write_plan.target_resource,
                    "ok",
                    {**audit_fields, "reused": True, "operation_id": write_plan.operation_id},
                )
                return self._write_result(
                    ToolWriteStatus.REUSED,
                    write_plan,
                    spec.name,
                    spec.version,
                    operation=reserved.operation,
                    result_payload=reserved.operation.result_payload,
                    provider_ref=reserved.operation.provider_ref,
                )
            if reserved.decision is ReserveDecision.RECONCILE:
                if reserved.operation.status == "manual_review":
                    return self._write_result(
                        ToolWriteStatus.MANUAL_REVIEW,
                        write_plan,
                        spec.name,
                        spec.version,
                        operation=reserved.operation,
                        result_payload=reserved.operation.result_payload,
                        reason="already_manual_review",
                    )
                return self._write_result(
                    ToolWriteStatus.RECONCILE_REQUIRED,
                    write_plan,
                    spec.name,
                    spec.version,
                    operation=reserved.operation,
                    reason=f"existing_{reserved.operation.status}",
                )
            await self._assert_active_lease(ctx, lease)
            try:
                outcome = await tool.write_command.send(
                    ctx, write_plan.operation_id, write_plan.target_resource, args
                )
            except asyncio.CancelledError:
                raise
            except Exception:
                unknown = None
                try:
                    unknown = await self._operation_ledger.update_status(
                        tenant_id=ctx.tenant_id,
                        operation_id=write_plan.operation_id,
                        lease_owner=lease.owner_id,
                        fencing_token=lease.fencing_token,
                        expected_statuses=("in_flight",),
                        next_status="unknown",
                    )
                except StaleLease:
                    raise
                except Exception:
                    logger.warning(
                        "Failed to mark write outcome unknown",
                        extra={"operation_id": write_plan.operation_id},
                    )
                await self._safe_audit(
                    ctx,
                    action,
                    write_plan.target_resource,
                    "error",
                    {**audit_fields, "operation_id": write_plan.operation_id},
                )
                return self._write_result(
                    ToolWriteStatus.RECONCILE_REQUIRED,
                    write_plan,
                    spec.name,
                    spec.version,
                    operation=unknown,
                    reason="write_outcome_unknown",
                )
            try:
                updated = await self._operation_ledger.update_status(
                    tenant_id=ctx.tenant_id,
                    operation_id=write_plan.operation_id,
                    lease_owner=lease.owner_id,
                    fencing_token=lease.fencing_token,
                    expected_statuses=("in_flight",),
                    next_status="succeeded",
                    provider_ref=outcome.provider_ref,
                    result_payload=outcome.result_payload,
                )
            except StaleLease:
                raise
            except (ControlStoreUnavailableError, VersionConflict):
                await self._safe_audit(
                    ctx,
                    action,
                    write_plan.target_resource,
                    "error",
                    {**audit_fields, "operation_id": write_plan.operation_id},
                )
                return self._write_result(
                    ToolWriteStatus.RECONCILE_REQUIRED,
                    write_plan,
                    spec.name,
                    spec.version,
                    reason="write_result_unconfirmed",
                )
            except Exception:
                logger.warning(
                    "Failed to persist accepted write result",
                    extra={"operation_id": write_plan.operation_id},
                    exc_info=True,
                )
                await self._safe_audit(
                    ctx,
                    action,
                    write_plan.target_resource,
                    "error",
                    {**audit_fields, "operation_id": write_plan.operation_id},
                )
                return self._write_result(
                    ToolWriteStatus.RECONCILE_REQUIRED,
                    write_plan,
                    spec.name,
                    spec.version,
                    reason="write_result_unconfirmed",
                )
            await self._safe_audit(
                ctx,
                action,
                write_plan.target_resource,
                "ok",
                {**audit_fields, "operation_id": write_plan.operation_id},
            )
            return self._write_result(
                ToolWriteStatus.EXECUTED,
                write_plan,
                spec.name,
                spec.version,
                operation=updated,
                result_payload=updated.result_payload
                if updated.result_payload is not None
                else outcome.result_payload,
                provider_ref=updated.provider_ref
                if updated.provider_ref is not None
                else outcome.provider_ref,
            )
        except ReplayBlocked:
            raise
        except (
            ToolExecutionForbiddenError,
            ToolArgumentsValidationError,
            AuthorizationError,
        ) as exc:
            await self._deny_write(
                ctx,
                action,
                resource,
                audit_fields,
                exc,
                operation_id=None if write_plan is None else write_plan.operation_id,
                approval_id=approval_id,
            )
            raise
        except (ApprovalMismatch, StaleLease, VersionConflict):
            raise
        except Exception:
            await self._safe_audit(ctx, action, resource, "error", audit_fields)
            raise

    async def _require_approval(self, ctx, spec, write_plan, attrs) -> bool:
        if spec.approval_policy == "never":
            return False
        if spec.approval_policy == "always":
            return True
        allowed = await self._policy.authorize(
            ctx,
            action=f"tool:skip_approval:{spec.name}",
            resource=write_plan.target_resource,
            attrs=attrs,
        )
        return not allowed

    async def _replay_write(
        self,
        ctx: SecurityContext,
        tool: RegisteredTool,
        arguments: Mapping[str, Any],
        write_plan: WritePlan | None,
        action: str,
        resource: str,
        audit_fields: Mapping[str, Any],
        *,
        target_resource: str | None,
        lease: LeaseToken | None,
        run_id: str | None,
    ) -> ToolWriteResult:
        if write_plan is None:
            raise ReplayBlocked("offline replay forbids external write execution")
        if (
            write_plan.tool_name != tool.spec.name
            or write_plan.tool_version != tool.spec.version
            or not write_plan.target_resource
            or (target_resource is not None and target_resource != write_plan.target_resource)
        ):
            raise ReplayBlocked("offline replay forbids external write execution")
        if lease is not None:
            self._assert_lease_tenant(ctx, lease)
        args = deepcopy(dict(arguments))
        args_hash = canonical_digest(args)
        record = None
        if self._operation_ledger is not None:
            record = await self._operation_ledger.get_operation(
                ctx.tenant_id, write_plan.operation_id
            )
        if (
            record is None
            or record.status != "succeeded"
            or record.result_payload is None
            or record.canonical_args_hash != args_hash
            or record.tool_name != tool.spec.name
            or record.tool_version != tool.spec.version
            or record.tool_name != write_plan.tool_name
            or record.tool_version != write_plan.tool_version
            or record.target_resource != write_plan.target_resource
            or (
                write_plan.logical_step is not None
                and record.logical_step != write_plan.logical_step
            )
            or not self._replay_owns_record(record.run_id, lease=lease, run_id=run_id)
        ):
            raise ReplayBlocked("offline replay forbids external write execution")
        await self._safe_audit(
            ctx,
            action,
            write_plan.target_resource or resource,
            "ok",
            {**audit_fields, "reused": True, "operation_id": write_plan.operation_id},
        )
        return self._write_result(
            ToolWriteStatus.REUSED,
            write_plan,
            tool.spec.name,
            tool.spec.version,
            operation=record,
            result_payload=record.result_payload,
            provider_ref=record.provider_ref,
        )

    async def reconcile(
        self,
        ctx: SecurityContext,
        tool_name: str,
        operation_id: str,
        *,
        lease: LeaseToken | None,
        mode: _WRITE_MODES = "resume",
    ) -> ToolReconcileResult:
        if mode == "offline_replay":
            raise ReplayBlocked("offline replay forbids production lookup")
        if lease is None or self._operation_ledger is None:
            raise ToolExecutionForbiddenError("Write tools are not assembled for execution.")
        self._assert_lease_tenant(ctx, lease)
        tool = self._registry.get(tool_name)
        spec = tool.spec
        if spec.effect != "write":
            raise ToolExecutionForbiddenError("Only write tools can reconcile.")
        op = await self._operation_ledger.get_operation(ctx.tenant_id, operation_id)
        if op is None:
            raise ResourceNotFoundError("operation not found")
        if (
            op.run_id != lease.run_id
            or op.tool_name != tool_name
            or op.tool_version != spec.version
        ):
            raise VersionConflict(
                "operation does not match the current lease or tool",
                detail={"operation_id": operation_id},
            )
        if op.status == "succeeded":
            return self._reconcile_result(
                ReconcileDecision.SUCCEEDED,
                op,
                reason="already_succeeded",
            )
        if op.status == "failed":
            return self._reconcile_result(
                ReconcileDecision.FAILED,
                op,
                reason="already_failed",
            )
        if op.status == "manual_review":
            return self._reconcile_result(
                ReconcileDecision.MANUAL_REVIEW,
                op,
                reason="already_manual_review",
            )
        action = f"tool:reconcile:{tool_name}"
        resource = op.target_resource
        audit_fields = {
            "tool_name": spec.name,
            "tool_version": spec.version,
            "operation_id": operation_id,
        }
        await self._assert_active_lease(ctx, lease)
        if not spec.supports_lookup:
            updated = await self._persist_reconcile_status(
                tenant_id=ctx.tenant_id,
                operation_id=operation_id,
                lease_owner=lease.owner_id,
                fencing_token=lease.fencing_token,
                expected_statuses=_RECONCILE_STATUSES,
                next_status="manual_review",
                result_payload=self.payload_with_reconcile_reason(None, "lookup_unsupported"),
            )
            await self._safe_audit(
                ctx, action, resource, "ok", {**audit_fields, "reason": "lookup_unsupported"}
            )
            return self._reconcile_result(
                ReconcileDecision.MANUAL_REVIEW,
                updated,
                reason="lookup_unsupported",
            )
        if tool.write_command is None:
            raise ToolExecutionForbiddenError("Write tools are not assembled for execution.")
        try:
            lookup = await tool.write_command.lookup(ctx, operation_id)
        except asyncio.CancelledError:
            raise
        except Exception:
            updated = await self._persist_reconcile_status(
                tenant_id=ctx.tenant_id,
                operation_id=operation_id,
                lease_owner=lease.owner_id,
                fencing_token=lease.fencing_token,
                expected_statuses=_RECONCILE_STATUSES,
                next_status="manual_review",
                result_payload=self.payload_with_reconcile_reason(None, "manual_review_required"),
            )
            await self._safe_audit(
                ctx, action, resource, "error", {**audit_fields, "reason": "lookup_error"}
            )
            return self._reconcile_result(
                ReconcileDecision.MANUAL_REVIEW,
                updated,
                reason="manual_review_required",
            )
        if lookup.status == "succeeded":
            updated = await self._persist_reconcile_status(
                tenant_id=ctx.tenant_id,
                operation_id=operation_id,
                lease_owner=lease.owner_id,
                fencing_token=lease.fencing_token,
                expected_statuses=_RECONCILE_STATUSES,
                next_status="succeeded",
                provider_ref=lookup.provider_ref,
                result_payload=lookup.result_payload,
            )
            await self._safe_audit(ctx, action, resource, "ok", audit_fields)
            return self._reconcile_result(
                ReconcileDecision.SUCCEEDED,
                updated,
            )
        if lookup.status in {"failed", "definitely_not_accepted"}:
            reason = (
                "write_not_accepted"
                if lookup.status == "definitely_not_accepted"
                else "write_operation_failed"
            )
            updated = await self._persist_reconcile_status(
                tenant_id=ctx.tenant_id,
                operation_id=operation_id,
                lease_owner=lease.owner_id,
                fencing_token=lease.fencing_token,
                expected_statuses=_RECONCILE_STATUSES,
                next_status="failed",
                provider_ref=lookup.provider_ref,
                result_payload=self.payload_with_reconcile_reason(lookup.result_payload, reason),
            )
            await self._safe_audit(ctx, action, resource, "ok", {**audit_fields, "reason": reason})
            return self._reconcile_result(
                ReconcileDecision.FAILED,
                updated,
                reason=reason,
            )
        updated = await self._persist_reconcile_status(
            tenant_id=ctx.tenant_id,
            operation_id=operation_id,
            lease_owner=lease.owner_id,
            fencing_token=lease.fencing_token,
            expected_statuses=_RECONCILE_STATUSES,
            next_status="manual_review",
            result_payload=self.payload_with_reconcile_reason(
                lookup.result_payload, "manual_review_required"
            ),
        )
        await self._safe_audit(
            ctx, action, resource, "ok", {**audit_fields, "reason": "manual_review_required"}
        )
        return self._reconcile_result(
            ReconcileDecision.MANUAL_REVIEW,
            updated,
            reason="manual_review_required",
        )
