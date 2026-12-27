"""登录、当前账号与退出。"""

from __future__ import annotations

from typing import Any

from fastapi import APIRouter, HTTPException, Request, Response
from pydantic import BaseModel, ConfigDict, Field

from api.admin.deps import get_settings
from api.admin.security import (
    LoginLimiter,
    auth_service,
    clear_session_cookie,
    load_principal,
    require_login_headers,
    require_trusted_origin,
    session_token,
    set_session_cookie,
)
from nexa.contracts.errors import AuthenticationError, ControlStoreUnavailableError
from rag_agent.identity.names import UsernameError, normalize_username
from rag_agent.identity.sessions import compatibility_principal

router = APIRouter(tags=["auth"])


class LoginRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    username: str = Field(min_length=1, max_length=64)
    password: str = Field(min_length=1, max_length=128)


def _me_payload(principal) -> dict[str, Any]:
    return {
        "id": str(principal.user_id),
        "username": principal.username,
        "role": principal.role,
        "csrf_token": principal.csrf_token,
    }


@router.post("/auth/login")
async def login(body: LoginRequest, request: Request, response: Response) -> dict[str, Any]:
    settings = get_settings(request)
    require_trusted_origin(request, settings)
    require_login_headers(request)
    limiter: LoginLimiter = request.app.state.login_limiter
    client = request.client.host if request.client else "unknown"
    try:
        _, key = normalize_username(body.username)
    except UsernameError:
        key = body.username.strip().casefold()
    limiter.check(f"{client}:{key}")
    try:
        x1 = auth_service(request)
        issued = await x1.authenticate(
            x1.default_tenant_id,
            body.username,
            body.password,
            request_id=request.headers.get("x-request-id"),
        )
    except AuthenticationError:
        raise HTTPException(status_code=401, detail="用户名或密码不正确。") from None
    except ControlStoreUnavailableError:
        raise HTTPException(status_code=503, detail="认证服务暂不可用。") from None
    set_session_cookie(response, settings, issued.token)
    response.headers["Cache-Control"] = "no-store"
    principal = compatibility_principal(issued)
    request.state.security_context = issued.security_context
    request.state.principal = principal
    return _me_payload(principal)


@router.get("/auth/me")
async def me(request: Request, response: Response) -> dict[str, Any]:
    principal = await load_principal(request, csrf=False)
    response.headers["Cache-Control"] = "no-store"
    return _me_payload(principal)


@router.post("/auth/logout", status_code=204)
async def logout(request: Request) -> Response:
    settings = get_settings(request)
    require_trusted_origin(request, settings)
    await load_principal(request, csrf=True)
    try:
        await auth_service(request).logout(
            session_token(request, settings), request_id=request.state.security_context.request_id
        )
    except AuthenticationError:
        raise HTTPException(status_code=401, detail="未登录或登录已失效。") from None
    except ControlStoreUnavailableError:
        raise HTTPException(status_code=503, detail="认证服务暂不可用。") from None
    response = Response(status_code=204)
    clear_session_cookie(response, settings)
    response.headers["Cache-Control"] = "no-store"
    return response
