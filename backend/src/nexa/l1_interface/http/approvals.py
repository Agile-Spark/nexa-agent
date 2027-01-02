# ruff: noqa: B008
from __future__ import annotations

from datetime import datetime
from typing import Literal

from fastapi import APIRouter, Depends, HTTPException, Request
from fastapi.exceptions import RequestValidationError
from pydantic import BaseModel, ConfigDict, Field, StrictInt, ValidationError, field_validator

from api.admin.deps import require_login
from api.admin.security import auth_service, load_principal
from nexa.contracts.errors import (
    AuthorizationError,
    ControlStoreUnavailableError,
    ResourceNotFoundError,
    VersionConflict,
)
from nexa.contracts.run import validate_persistable_string
from nexa.contracts.security import SecurityContext
from nexa.contracts.tool import ApprovalView
from nexa.l2_application.execution import RunService

router = APIRouter()

ApprovalStatus = Literal["pending", "approved", "rejected", "expired", "consumed", "invalidated"]
_MAX_OFFSET = 2**63 - 1
_SCAN_PAGE = 200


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


class ApprovalListQuery(BaseModel):
    model_config = ConfigDict(extra="forbid")
    run_id: str | None = None
    status: ApprovalStatus | None = None
    limit: int = Field(default=50, ge=1, le=200)
    offset: int = Field(default=0, ge=0, le=_MAX_OFFSET)


class ApprovalDecisionRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    decision: Literal["approved", "rejected"]
    expected_state_version: StrictInt = Field(ge=0)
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


def _is_admin(ctx: SecurityContext) -> bool:
    return "admin" in ctx.roles


def _raise_validation(exc: ValidationError) -> None:
    raise RequestValidationError(exc.errors()) from exc


def _parse_list_query(request: Request) -> ApprovalListQuery:
    try:
        return ApprovalListQuery.model_validate(dict(request.query_params))
    except ValidationError as exc:
        _raise_validation(exc)
        raise


async def _parse_decision_body(request: Request) -> ApprovalDecisionRequest:
    try:
        payload = await request.json()
    except Exception as exc:
        raise RequestValidationError(
            [{"type": "json_invalid", "loc": ("body",), "msg": "JSON decode error", "input": None}]
        ) from exc
    try:
        return ApprovalDecisionRequest.model_validate(payload)
    except ValidationError as exc:
        _raise_validation(exc)
        raise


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


def _approval_attrs(ctx: SecurityContext, view: ApprovalView) -> dict[str, str]:
    return {
        "target_tenant_id": ctx.tenant_id,
        "owner_id": view.approval.principal_id,
        "run_id": view.approval.run_id,
    }


async def _can_read_approval(request: Request, view: ApprovalView) -> bool:
    ctx = request.state.security_context
    if not _is_admin(ctx) and view.approval.principal_id != ctx.principal_id:
        return False
    return await _authorize(
        request,
        "approvals:read",
        f"approval:{view.approval.approval_id}",
        _approval_attrs(ctx, view),
    )


async def _collect_approvals(
    service: RunService,
    tenant_id: str,
    *,
    run_id: str | None,
    principal_id: str | None,
    status: str | None,
) -> list[ApprovalView]:
    collected: list[ApprovalView] = []
    offset = 0
    while True:
        try:
            batch, total = await service.list_approvals(
                tenant_id,
                run_id=run_id,
                principal_id=principal_id,
                status=status,
                limit=_SCAN_PAGE,
                offset=offset,
            )
        except ControlStoreUnavailableError as exc:
            raise HTTPException(503, str(exc)) from exc
        collected.extend(batch)
        offset += _SCAN_PAGE
        if offset >= total or not batch:
            return collected


@router.get("/approvals", response_model=ApprovalListResponse)
async def list_approvals(
    request: Request,
    _auth: None = Depends(_require_read_login),
):
    query = _parse_list_query(request)
    ctx = request.state.security_context
    service = _service(request)
    principal_filter: str | None = None if _is_admin(ctx) else ctx.principal_id
    run_id = query.run_id
    if run_id is not None:
        run_id = _persistable(run_id, "run_id")
        try:
            run = await service.get_run(ctx.tenant_id, run_id)
        except ControlStoreUnavailableError as exc:
            raise HTTPException(503, str(exc)) from exc
        if run is None:
            raise HTTPException(404, "run not found")
        if not _is_admin(ctx) and run.principal_id != ctx.principal_id:
            raise HTTPException(403, "没有权限执行该操作。")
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
    matched = await _collect_approvals(
        service,
        ctx.tenant_id,
        run_id=run_id,
        principal_id=principal_filter,
        status=query.status,
    )
    visible: list[ApprovalView] = []
    for view in matched:
        if await _can_read_approval(request, view):
            visible.append(view)
    page = visible[query.offset : query.offset + query.limit]
    return ApprovalListResponse(
        items=[_approval_response(item) for item in page],
        total=len(visible),
        limit=query.limit,
        offset=query.offset,
    )


@router.get("/approvals/{approval_id}", response_model=ApprovalResponse)
async def get_approval(
    approval_id: str,
    request: Request,
    _auth: None = Depends(_require_read_login),
):
    approval_id = _persistable(approval_id, "approval_id")
    ctx = request.state.security_context
    try:
        view = await _service(request).get_approval(ctx.tenant_id, approval_id)
    except ControlStoreUnavailableError as exc:
        raise HTTPException(503, str(exc)) from exc
    if view is None:
        raise HTTPException(404, "approval not found")
    if not await _can_read_approval(request, view):
        raise HTTPException(403, "没有权限执行该操作。")
    return _approval_response(view)


@router.post("/approvals/{approval_id}/decision", response_model=ApprovalDecisionResponse)
async def decide_approval(
    approval_id: str,
    request: Request,
    _auth: None = Depends(require_login),
):
    body = await _parse_decision_body(request)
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
        _approval_attrs(ctx, view),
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
