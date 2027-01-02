# ruff: noqa: B008
from __future__ import annotations

from datetime import datetime
from typing import Literal

from fastapi import APIRouter, Depends, HTTPException, Query, Request
from pydantic import BaseModel, ConfigDict, Field, field_validator

from api.admin.deps import require_login
from api.admin.security import auth_service, load_principal
from nexa.contracts.errors import (
    AuthorizationError,
    ControlStoreUnavailableError,
    ResourceNotFoundError,
    VersionConflict,
)
from nexa.contracts.run import validate_persistable_string
from nexa.contracts.tool import ApprovalView
from nexa.l2_application.execution import RunService

router = APIRouter()

ApprovalStatus = Literal["pending", "approved", "rejected", "expired", "consumed", "invalidated"]


class ApprovalResponse(BaseModel):
    approval_id: str
    run_id: str
    principal_id: str
    tool_name: str
    tool_version: str
    target_resource: str
    canonical_args_hash: str
    operation_id: str
    status: str
    interrupt_id: str | None
    reason: str | None
    run_status: str
    run_state_version: int
    expires_at: datetime
    decided_by: str | None
    decided_at: datetime | None
    created_at: datetime | None
    updated_at: datetime | None


class ApprovalListResponse(BaseModel):
    items: list[ApprovalResponse]
    total: int
    limit: int
    offset: int


class ApprovalDecisionRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    decision: Literal["approved", "rejected"]
    expected_state_version: int = Field(ge=0)
    interrupt_id: str = Field(min_length=1)
    comment: str | None = Field(default=None, max_length=500)

    @field_validator("interrupt_id")
    @classmethod
    def valid_interrupt(cls, value: str) -> str:
        validate_persistable_string(value)
        if not value.strip():
            raise ValueError("interrupt_id must be non-empty")
        return value

    @field_validator("comment")
    @classmethod
    def valid_comment(cls, value: str | None) -> str | None:
        if value is not None:
            validate_persistable_string(value)
        return value


class ApprovalDecisionResponse(BaseModel):
    approval_id: str
    run_id: str
    decision: str
    run_status: str
    state_version: int
    last_seq: int
    enqueued_job_id: int | str | None


def _service(request: Request) -> RunService:
    service = getattr(request.app.state, "run_service", None)
    if service is None:
        raise HTTPException(503, "运行服务尚未初始化")
    return service


def _persistable(value: str, name: str) -> str:
    try:
        validate_persistable_string(value)
    except ValueError as exc:
        raise HTTPException(422, f"非法{name}") from exc
    if not value.strip():
        raise HTTPException(422, f"非法{name}")
    return value


def _approval_response(view: ApprovalView) -> ApprovalResponse:
    approval = view.approval
    return ApprovalResponse(
        approval_id=approval.approval_id,
        run_id=approval.run_id,
        principal_id=approval.principal_id,
        tool_name=approval.tool_name,
        tool_version=approval.tool_version,
        target_resource=approval.target_resource,
        canonical_args_hash=approval.canonical_args_hash,
        operation_id=approval.operation_id,
        status=approval.status,
        interrupt_id=view.interrupt_id,
        reason=view.reason,
        run_status=view.run_status.value,
        run_state_version=view.run_state_version,
        expires_at=approval.expires_at,
        decided_by=approval.decided_by,
        decided_at=approval.decided_at,
        created_at=view.created_at,
        updated_at=view.updated_at,
    )


async def _require_read_login(request: Request) -> None:
    await load_principal(request, csrf=False)
    request.state.authenticated_business_request = True


async def _authorize(
    request: Request,
    action: str,
    resource: str,
    attrs: dict[str, str],
) -> bool:
    try:
        return await auth_service(request).authorize(
            request.state.security_context, action, resource, attrs
        )
    except ControlStoreUnavailableError as exc:
        raise HTTPException(503, str(exc)) from exc


async def _audit(
    request: Request, action: str, target: str, result: str, payload: dict | None = None
) -> None:
    try:
        await auth_service(request).audit(
            request.state.security_context, action, target, result, payload
        )
    except ControlStoreUnavailableError as exc:
        raise HTTPException(503, str(exc)) from exc


@router.get("/approvals", response_model=ApprovalListResponse)
async def list_approvals(
    request: Request,
    run_id: str | None = None,
    status: ApprovalStatus | None = None,
    limit: int = Query(default=50, ge=1, le=200),
    offset: int = Query(default=0, ge=0),
):
    await _require_read_login(request)
    ctx = request.state.security_context
    service = _service(request)
    principal_filter: str | None = None
    if run_id is not None:
        run_id = _persistable(run_id, "run_id")
        try:
            run = await service.get_run(ctx.tenant_id, run_id)
        except ControlStoreUnavailableError as exc:
            raise HTTPException(503, str(exc)) from exc
        if run is None:
            raise HTTPException(404, "run not found")
        allowed = await _authorize(
            request,
            "approvals:read",
            f"run:{run_id}",
            {"target_tenant_id": ctx.tenant_id, "owner_id": run.principal_id, "run_id": run_id},
        )
        if not allowed:
            raise HTTPException(403, "没有权限执行该操作。")
    else:
        tenant_allowed = await _authorize(
            request,
            "approvals:read",
            "approvals",
            {"target_tenant_id": ctx.tenant_id},
        )
        if not tenant_allowed:
            self_allowed = await _authorize(
                request,
                "approvals:read",
                "approvals",
                {"target_tenant_id": ctx.tenant_id, "owner_id": ctx.principal_id},
            )
            if not self_allowed:
                raise HTTPException(403, "没有权限执行该操作。")
            principal_filter = ctx.principal_id
    try:
        items, total = await service.list_approvals(
            ctx.tenant_id,
            run_id=run_id,
            principal_id=principal_filter,
            status=status,
            limit=limit,
            offset=offset,
        )
    except ControlStoreUnavailableError as exc:
        raise HTTPException(503, str(exc)) from exc
    return ApprovalListResponse(
        items=[_approval_response(item) for item in items],
        total=total,
        limit=limit,
        offset=offset,
    )


@router.get("/approvals/{approval_id}", response_model=ApprovalResponse)
async def get_approval(approval_id: str, request: Request):
    await _require_read_login(request)
    approval_id = _persistable(approval_id, "approval_id")
    ctx = request.state.security_context
    try:
        view = await _service(request).get_approval(ctx.tenant_id, approval_id)
    except ControlStoreUnavailableError as exc:
        raise HTTPException(503, str(exc)) from exc
    if view is None:
        raise HTTPException(404, "approval not found")
    allowed = await _authorize(
        request,
        "approvals:read",
        f"approval:{approval_id}",
        {
            "target_tenant_id": ctx.tenant_id,
            "owner_id": view.approval.principal_id,
            "run_id": view.approval.run_id,
        },
    )
    if not allowed:
        raise HTTPException(403, "没有权限执行该操作。")
    return _approval_response(view)


@router.post("/approvals/{approval_id}/decision", response_model=ApprovalDecisionResponse)
async def decide_approval(
    approval_id: str,
    body: ApprovalDecisionRequest,
    request: Request,
    _auth=Depends(require_login),
):
    approval_id = _persistable(approval_id, "approval_id")
    ctx = request.state.security_context
    service = _service(request)
    try:
        view = await service.get_approval(ctx.tenant_id, approval_id)
    except ControlStoreUnavailableError as exc:
        raise HTTPException(503, str(exc)) from exc
    if view is None:
        raise HTTPException(404, "approval not found")
    allowed = await _authorize(
        request,
        "approvals:decide",
        f"approval:{approval_id}",
        {
            "target_tenant_id": ctx.tenant_id,
            "owner_id": view.approval.principal_id,
            "run_id": view.approval.run_id,
        },
    )
    if not allowed:
        await _audit(
            request,
            "approvals:decide",
            f"approval:{approval_id}",
            "denied",
            {"run_id": view.approval.run_id, "reason": "authorization"},
        )
        raise HTTPException(403, "没有权限执行该操作。")
    payload = {} if body.comment is None else {"comment": body.comment}
    try:
        result = await service.submit_approval_decision(
            ctx,
            run_id=view.approval.run_id,
            approval_id=approval_id,
            decision=body.decision,
            expected_state_version=body.expected_state_version,
            interrupt_id=body.interrupt_id,
            payload=payload,
        )
    except AuthorizationError as exc:
        raise HTTPException(403, str(exc)) from exc
    except ResourceNotFoundError as exc:
        raise HTTPException(404, str(exc)) from exc
    except VersionConflict as exc:
        raise HTTPException(409, str(exc)) from exc
    except ControlStoreUnavailableError as exc:
        raise HTTPException(503, str(exc)) from exc
    return ApprovalDecisionResponse(
        approval_id=approval_id,
        run_id=view.approval.run_id,
        decision=body.decision,
        run_status=result.status.value,
        state_version=result.new_state_version,
        last_seq=result.last_seq,
        enqueued_job_id=result.enqueued_job_id,
    )
