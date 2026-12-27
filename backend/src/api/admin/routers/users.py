"""账号与角色管理。"""

from __future__ import annotations

from typing import Annotated, Any, Literal
from uuid import UUID

from fastapi import APIRouter, HTTPException, Path, Query, Request, Response
from pydantic import BaseModel, ConfigDict, Field

from api.admin.security import auth_service
from nexa.contracts.errors import (
    AccountConflictError,
    AuthorizationError,
    ControlStoreUnavailableError,
    LastAdminProtectedError,
    ResourceNotFoundError,
)
from rag_agent.identity.accounts import public_user

router = APIRouter(tags=["users"])
UserIdPath = Annotated[UUID, Path()]


class CreateUserRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    username: str = Field(min_length=1, max_length=64)
    role: Literal["employee", "admin"]
    password: str = Field(min_length=8, max_length=128)


class PatchUserRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    enabled: bool | None = None
    role: Literal["employee", "admin"] | None = None


class ResetPasswordRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    new_password: str = Field(min_length=8, max_length=128)


def _map_error(exc: Exception) -> HTTPException:
    if isinstance(exc, LastAdminProtectedError):
        return HTTPException(status_code=409, detail=str(exc))
    if isinstance(exc, AccountConflictError):
        status = 409 if "已存在" in str(exc) else 422
        return HTTPException(status_code=status, detail=str(exc))
    if isinstance(exc, ResourceNotFoundError):
        return HTTPException(status_code=404, detail=str(exc))
    if isinstance(exc, AuthorizationError):
        return HTTPException(status_code=403, detail=str(exc))
    return HTTPException(status_code=503, detail="认证服务暂不可用。")


@router.get("/users")
async def list_users(
    request: Request,
    page: Annotated[int, Query(ge=1)] = 1,
    page_size: Annotated[int, Query(ge=1, le=200)] = 50,
) -> dict[str, Any]:
    try:
        rows, total = await auth_service(request).list_principals(
            request.state.security_context.tenant_id, limit=page_size, offset=(page - 1) * page_size
        )
    except ControlStoreUnavailableError as exc:
        raise _map_error(exc) from None
    return {
        "items": [public_user(row) for row in rows],
        "total": total,
        "page": page,
        "page_size": page_size,
    }


@router.post("/users", status_code=201)
async def create_user(body: CreateUserRequest, request: Request) -> dict[str, Any]:
    try:
        created = await auth_service(request).create_principal(
            request.state.security_context,
            username=body.username,
            role=body.role,
            password=body.password,
        )
    except (
        AccountConflictError,
        AuthorizationError,
        ResourceNotFoundError,
        ControlStoreUnavailableError,
    ) as exc:
        raise _map_error(exc) from None
    return public_user(created)


@router.patch("/users/{user_id}")
async def patch_user(
    user_id: UserIdPath, body: PatchUserRequest, request: Request
) -> dict[str, Any]:
    try:
        updated = await auth_service(request).patch_principal(
            request.state.security_context,
            str(user_id),
            enabled=body.enabled,
            role=body.role,
        )
    except (
        AccountConflictError,
        AuthorizationError,
        ResourceNotFoundError,
        ControlStoreUnavailableError,
    ) as exc:
        raise _map_error(exc) from None
    return public_user(updated)


@router.post("/users/{user_id}/reset-password", status_code=204)
async def reset_password(
    user_id: UserIdPath, body: ResetPasswordRequest, request: Request
) -> Response:
    try:
        await auth_service(request).reset_password(
            request.state.security_context,
            str(user_id),
            new_password=body.new_password,
        )
    except (
        AccountConflictError,
        AuthorizationError,
        ResourceNotFoundError,
        ControlStoreUnavailableError,
    ) as exc:
        raise _map_error(exc) from None
    return Response(status_code=204)
