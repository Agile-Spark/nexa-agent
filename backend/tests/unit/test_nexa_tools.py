import asyncio
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from unittest.mock import AsyncMock

import pytest
from pydantic import BaseModel, model_validator

from nexa.contracts.errors import (
    AuthorizationError,
    ToolArgumentsValidationError,
    ToolExecutionForbiddenError,
    ToolNotFoundError,
)
from nexa.contracts.security import PrincipalKind, SecurityContext
from nexa.contracts.tool import ToolSpec
from nexa.l4_capabilities.tools import (
    ToolExecutor,
    ToolRegistry,
    register_business_write_tools,
)
from nexa.l6_adapters.connectors import FaultInjectableTicketConnector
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


async def test_strict_validator_cannot_mutate_arguments_past_json_schema():
    class NormalizingArgs(Args):
        @model_validator(mode="before")
        @classmethod
        def double_value(cls, args):
            args["value"] *= 2
            return args

    schema = {**SPEC.input_schema, "properties": {"value": {"type": "integer", "maximum": 5}}}
    registry = ToolRegistry()
    handler, policy, audit = AsyncMock(), AsyncMock(), AsyncMock()
    policy.authorize.return_value = True
    registry.register(replace(SPEC, input_schema=schema), handler, args_model=NormalizingArgs)
    executor = ToolExecutor(registry, policy, AuditService(audit))
    ctx = _security()
    arguments = {"value": 4}
    await executor.execute(ctx, SPEC.name, arguments)
    handler.assert_awaited_once_with(ctx, {"value": 4})
    assert arguments == {"value": 4}


@pytest.mark.parametrize(
    ("outcome", "audit_result"), [("ok", "ok"), ("error", "error"), ("cancelled", "error")]
)
async def test_tool_outcome_is_audited_even_if_cancellation_repeats(outcome, audit_result):
    entered, auditing, finish_audit = asyncio.Event(), asyncio.Event(), asyncio.Event()

    async def handler(ctx, args):
        entered.set()
        if outcome == "cancelled":
            await asyncio.Future()
        if outcome == "error":
            raise RuntimeError("handler failed")
        return {"output": 2}

    async def append(ctx, row):
        auditing.set()
        await finish_audit.wait()

    registry = ToolRegistry()
    registry.register(SPEC, handler)
    policy, audit = AsyncMock(), AsyncMock()
    policy.authorize.return_value = True
    audit.append.side_effect = append
    executor = ToolExecutor(registry, policy, AuditService(audit))
    task = asyncio.create_task(executor.execute(_security(), SPEC.name, {"value": 1}))
    try:
        async with asyncio.timeout(3):
            await entered.wait()
            if outcome == "cancelled":
                task.cancel()
            await auditing.wait()
            task.cancel()
            await asyncio.sleep(0)
            assert not task.done()
            task.cancel()
            await asyncio.sleep(0)
            assert not task.done()
            finish_audit.set()
            with pytest.raises(asyncio.CancelledError):
                await task
    finally:
        finish_audit.set()
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)

    audit.append.assert_awaited_once()
    row = audit.append.await_args.args[1]
    assert row["result"] == audit_result
    assert row["action"] == "tool:execute:sample"


def test_register_write_and_biz_create_ticket_spec():
    registry = ToolRegistry()
    handler = AsyncMock()
    with pytest.raises(ValueError):
        registry.register_write(SPEC, handler)
    connector = FaultInjectableTicketConnector()
    register_business_write_tools(registry, connector)
    spec = registry.get("biz_create_ticket").spec
    assert spec.version == "1"
    assert spec.effect == "write"
    assert spec.required_scopes == ("biz:ticket:write",)
    assert spec.approval_policy == "always"
    assert spec.supports_idempotency is True
    assert spec.supports_lookup is True
    assert spec.input_schema["additionalProperties"] is False
    assert spec.output_schema["additionalProperties"] is False
    assert registry.list_specs("write") == (spec,)
    tool = registry.get("biz_create_ticket")
    assert tool.write_command is not None
    assert tool.target_validator is not None
    with pytest.raises(ValueError):
        register_business_write_tools(registry, connector)
