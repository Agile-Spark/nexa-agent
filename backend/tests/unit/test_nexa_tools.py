from dataclasses import replace
from datetime import UTC, datetime, timedelta
from unittest.mock import AsyncMock

import pytest
from pydantic import BaseModel

from nexa.contracts.errors import (
    AuthorizationError,
    ToolArgumentsValidationError,
    ToolExecutionForbiddenError,
    ToolNotFoundError,
)
from nexa.contracts.security import PrincipalKind, SecurityContext
from nexa.contracts.tool import ToolSpec
from nexa.l4_capabilities.tools import ToolExecutor, ToolRegistry
from nexa.x1_governance.audit.service import AuditService

SPEC = ToolSpec(
    "sample",
    "1",
    "sample",
    {
        "type": "object",
        "properties": {"value": {"type": "integer"}},
        "required": ["value"],
        "additionalProperties": False,
    },
    {"type": "object"},
    "read",
    ("kb:read",),
    "never",
    False,
    False,
)


def _security():
    return SecurityContext(
        tenant_id="tenant",
        principal_id="principal",
        request_id="request",
        actor_id="actor",
        principal_kind=PrincipalKind.USER,
        roles=frozenset(),
        scopes=frozenset(),
        allowed_kb_ids=frozenset(),
        issued_at=datetime.now(UTC),
        expires_at=datetime.now(UTC) + timedelta(minutes=1),
    )


class Args(BaseModel):
    value: int


def test_registry():
    registry = ToolRegistry()
    handler = AsyncMock()
    for bad in (replace(SPEC, name=" "), replace(SPEC, version=" ")):
        with pytest.raises(ValueError):
            registry.register(bad, handler)
    registry.register(SPEC, handler)
    with pytest.raises(ValueError):
        registry.register(replace(SPEC, version="2"), handler)
    assert registry.list_specs("read") == (SPEC,)
    assert registry.list_specs("write") == ()
    schema = registry.to_openai_tools()[0]
    assert schema["function"]["parameters"] == SPEC.input_schema
    schema["function"]["parameters"].clear()
    assert registry.get(SPEC.name).spec == SPEC


@pytest.mark.parametrize(
    ("effect", "name", "args", "model", "allowed", "error", "called_policy"),
    [
        ("write", "missing", {}, None, False, ToolNotFoundError, False),
        ("write", "sample", {}, None, False, ToolExecutionForbiddenError, False),
        ("read", "sample", {}, None, False, ToolArgumentsValidationError, False),
        ("read", "sample", {"value": "2"}, None, True, ToolArgumentsValidationError, False),
        ("read", "sample", {"value": True}, None, True, ToolArgumentsValidationError, False),
        (
            "read",
            "sample",
            {"value": 2, "extra": 3},
            None,
            True,
            ToolArgumentsValidationError,
            False,
        ),
        ("read", "sample", {"value": 2.0}, Args, True, ToolArgumentsValidationError, False),
        ("read", "sample", {"value": 2}, None, False, AuthorizationError, True),
    ],
)
async def test_four_gates(effect, name, args, model, allowed, error, called_policy):
    ctx = _security()
    registry = ToolRegistry()
    handler = AsyncMock()
    registry.register(replace(SPEC, effect=effect), handler, args_model=model)
    policy, audit = AsyncMock(), AsyncMock()
    policy.authorize.return_value = allowed
    executor = ToolExecutor(registry, policy, AuditService(audit))
    with pytest.raises(error):
        await executor.execute(ctx, name, args)
    assert policy.authorize.await_count == int(called_policy)
    handler.assert_not_awaited()
    row = audit.append.await_args.args[1]
    assert row["result"] == "denied"
    assert row["payload_jsonb"]["reason"] == error.code


@pytest.mark.parametrize("fail", [True, False])
async def test_handler_and_audit_only_after_realtime_policy(fail):
    ctx = _security()
    registry = ToolRegistry()
    handler = AsyncMock(
        return_value={"output": 2}, side_effect=RuntimeError("private") if fail else None
    )
    registry.register(SPEC, handler, args_model=Args)
    policy, audit = AsyncMock(), AsyncMock()
    policy.authorize.return_value = True
    executor = ToolExecutor(registry, policy, AuditService(audit))
    if fail:
        with pytest.raises(RuntimeError, match="private"):
            await executor.execute(ctx, "sample", {"value": 2}, target_resource="kb:target")
    else:
        assert await executor.execute(ctx, "sample", {"value": 2}, target_resource="kb:target") == {
            "output": 2
        }
    policy.authorize.assert_awaited_once_with(
        ctx,
        action="tool:execute:sample",
        resource="kb:target",
        attrs={
            "tool_name": "sample",
            "tool_version": "1",
            "effect": "read",
            "required_scopes": ["kb:read"],
            "target_tenant_id": "tenant",
        },
    )
    handler.assert_awaited_once_with(ctx, {"value": 2})
    audit.append.assert_awaited_once()
    row = audit.append.await_args.args[1]
    assert (row["target"], row["result"]) == ("kb:target", "error" if fail else "ok")
    assert row["payload_jsonb"] == {"tool_name": "sample", "tool_version": "1"}
