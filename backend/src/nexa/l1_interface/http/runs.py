# ruff: noqa: B008
from __future__ import annotations

import re
from datetime import datetime
from typing import Any

from fastapi import APIRouter, Depends, Header, HTTPException, Request, Response
from pydantic import BaseModel, ConfigDict, Field, field_validator

from api.admin.deps import require_runs_write
from nexa.contracts.errors import (
    ControlStoreUnavailableError,
    IdempotencyConflictError,
    ResourceNotFoundError,
    VersionConflict,
)
from nexa.contracts.run import validate_json_input, validate_persistable_string
from nexa.l2_application.execution import RunService

router = APIRouter()
MAX_INPUT_DEPTH = 64


class CreateRunRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    scene_id: str = Field(min_length=1, max_length=128)
    scene_version: str | None = None
    session_id: str | None = None
    input: dict[str, Any]
    idempotency_key: str | None = Field(default=None, min_length=1, max_length=128)

    @field_validator("input")
    @classmethod
    def valid_input(cls, value: dict[str, Any]) -> dict[str, Any]:
        validate_json_input(value, max_depth=MAX_INPUT_DEPTH)
        return value

    @field_validator("scene_id", "idempotency_key")
    @classmethod
    def valid_string(cls, value: str | None) -> str | None:
        if value is not None:
            validate_persistable_string(value)
        return value

    @field_validator("scene_version")
    @classmethod
    def valid_scene_version(cls, value: str | None) -> str | None:
        if value is not None:
            validate_persistable_string(value)
            if not value.strip():
                raise ValueError("scene_version must be non-empty")
        return value

    @field_validator("session_id")
    @classmethod
    def valid_session(cls, value):
        if value is not None and not re.fullmatch(r"[A-Za-z0-9_-]{8,64}", value):
            raise ValueError("invalid session_id")
        return value


class CreateRunResponse(BaseModel):
    run_id: str
    session_id: str | None
    status: str
    state_version: int
    snapshot_id: str | None
    created_at: datetime | None


def _service(request: Request) -> RunService:
    service = getattr(request.app.state, "run_service", None)
    if service is None:
        raise HTTPException(503, "运行服务尚未初始化")
    return service


@router.post(
    "/runs",
    response_model=CreateRunResponse,
    status_code=202,
    responses={200: {"model": CreateRunResponse}},
)
async def create_run(
    body: CreateRunRequest,
    request: Request,
    response: Response,
    _auth=Depends(require_runs_write),
    idempotency_header: str | None = Header(default=None, alias="Idempotency-Key"),
):
    if idempotency_header is not None:
        if not 1 <= len(idempotency_header) <= 128:
            raise HTTPException(400, "非法幂等键")
        try:
            validate_persistable_string(idempotency_header)
        except ValueError as exc:
            raise HTTPException(400, "非法幂等键") from exc
    if (
        idempotency_header is not None
        and body.idempotency_key is not None
        and idempotency_header != body.idempotency_key
    ):
        raise HTTPException(400, "幂等键不一致")
    key = idempotency_header if idempotency_header is not None else body.idempotency_key
    try:
        result = await _service(request).create_run(
            request.state.security_context,
            scene_id=body.scene_id,
            scene_version=body.scene_version,
            session_id=body.session_id,
            input_payload=body.input,
            idempotency_key=key,
        )
    except ResourceNotFoundError as exc:
        raise HTTPException(404, str(exc)) from exc
    except (IdempotencyConflictError, VersionConflict) as exc:
        raise HTTPException(409, str(exc)) from exc
    except ControlStoreUnavailableError as exc:
        raise HTTPException(503, str(exc)) from exc
    if not result.created:
        response.status_code = 200
    return CreateRunResponse(
        run_id=result.run.run_id,
        session_id=result.run.session_id,
        status=result.run.status.value,
        state_version=result.run.state_version,
        snapshot_id=result.run.snapshot_id,
        created_at=result.run.created_at,
    )
