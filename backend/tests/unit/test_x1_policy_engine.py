from dataclasses import FrozenInstanceError, replace
from datetime import timedelta
from unittest.mock import AsyncMock, Mock

import pytest

from nexa.contracts.errors import AuthenticationError
from nexa.contracts.ports.control import AuditLogPort, ControlStorePort
from nexa.contracts.security import PolicyRecord, PrincipalKind, PrincipalRecord, SecurityContext
from nexa.x1_governance.api import IDLE_TIMEOUT, X1GovernanceFacade, token_digest
from nexa.x1_governance.identity.clock import FrozenClock
from nexa.x1_governance.identity.passwords import hash_password
from nexa.x1_governance.identity.roles import DEFAULT_ROLE_SCOPES, EMPLOYEE_SCOPES
from nexa.x1_governance.policy.engine import PolicyEngine


async def test_policy_custom_roles_scopes_abac_and_deny_priority() -> None:
    clock = FrozenClock()
    now = clock.now()
    ctx = SecurityContext(
        "tenant",
        "editor",
        "editor",
        frozenset({"kb_editor", "auditor"}),
        frozenset({"audit:read"}),
        frozenset({"handbook"}),
        "request",
        now,
        now + timedelta(minutes=1),
    )
    store = Mock(spec=ControlStorePort)
    rules = {
        "role_scopes": {"kb_editor": ["kb:*"]},
        "rules": [
            {
                "id": "write-owned-kb",
                "effect": "allow",
                "roles": ["kb_editor"],
                "scopes": ["kb:write", "audit:read"],
                "actions": ["kb:*"],
                "resources": ["doc:*"],
                "conditions": {
                    "kb_in_allowed_kbs": True,
                    "owner_only": True,
                    "equals": {"stage": "draft"},
                },
            },
            {
                "id": "deny-locked",
                "effect": "deny",
                "roles": ["*"],
                "actions": ["kb:write"],
                "resources": ["*"],
                "conditions": {"equals": {"locked": True}},
            },
            {
                "id": "audit-read",
                "effect": "allow",
                "roles": ["auditor"],
                "scopes": ["audit:read"],
                "actions": ["audit:read"],
                "resources": ["audit:page"],
            },
        ],
    }
    store.get_active_policy.return_value = PolicyRecord("tenant", "v1", rules, True, now, now)
    engine = PolicyEngine(store, clock=clock)
    attrs = {
        "target_tenant_id": "tenant",
        "kb_id": "handbook",
        "owner_id": "editor",
        "stage": "draft",
    }
    assert await engine.authorize(ctx, "kb:write", "doc:1", attrs)
    assert await engine.authorize(ctx, "audit:read", "audit:page")
    assert await engine.authorize(ctx, "kb:read", "doc:1", {**attrs, "locked": True})
    for change in (
        {"locked": True},
        {"kb_id": "other"},
        {"kb_id": ["handbook"]},
        {"owner_id": "other"},
        {"stage": "published"},
        {"target_tenant_id": "other"},
    ):
        assert not await engine.authorize(ctx, "kb:write", "doc:1", {**attrs, **change})
    assert not await engine.authorize(ctx, "kb:write", "doc", attrs)
    assert not await engine.authorize(replace(ctx, scopes=frozenset()), "kb:write", "doc:1", attrs)
    assert not await engine.authorize(replace(ctx, expires_at=now), "audit:read", "audit:page")
    assert not await engine.authorize(ctx, "unknown", "unknown")
    rules["default_effect"] = "allow"
    assert await engine.authorize(ctx, "unknown", "unknown")
    assert not await engine.authorize(ctx, "unknown", "unknown", {"target_tenant_id": None})
    store.get_active_policy.return_value = None
    assert not await engine.authorize(ctx, "audit:read", "audit:page")


async def test_x1_login_context_session_and_audit() -> None:
    clock = FrozenClock()
    now = clock.now()
    store = Mock(spec=ControlStorePort)
    log = Mock(spec=AuditLogPort)
    record = PrincipalRecord(
        "tenant",
        "user",
        PrincipalKind.USER,
        "Alice",
        "alice",
        hash_password("my-pass-123"),
        frozenset({"employee"}),
        frozenset({"chat:read"}),
        frozenset({"kb1"}),
        {},
        "active",
        now,
        now,
    )
    store.get_tenant.return_value = {"status": "active"}
    store.get_principal_by_username_key.return_value = record
    store.get_principal.return_value = record

    async def locked(tenant_id, callback):
        assert tenant_id == "tenant"
        return await callback(store)

    store.run_in_account_lock.side_effect = locked
    facade = X1GovernanceFacade(store, PolicyEngine(store, clock=clock), log, clock=clock)
    issued = await facade.authenticate("tenant", " Alice ", "my-pass-123", request_id="req-1")
    store.get_principal_by_username_key.assert_awaited_once_with("tenant", "alice")
    session = store.create_auth_session.await_args.args[0]
    assert session.token_digest == token_digest(issued.token) != issued.token
    assert issued.security_context.expires_at == now + IDLE_TIMEOUT
    store.get_auth_session_by_digest.return_value = replace(session, principal=record)
    ctx = await facade.issue_context(issued.token, request_id="req-1")
    assert ctx == issued.security_context
    with pytest.raises(FrozenInstanceError):
        ctx.tenant_id = "other"
    assert issued.token not in repr(ctx) and issued.csrf_token not in repr(ctx)
    assert "my-pass-123" not in repr(ctx) and record.password_hash not in repr(ctx)
    assert facade.csrf_matches(issued.csrf_token, issued.csrf_token)
    assert not facade.csrf_matches(issued.csrf_token, "中文")
    assert log.append.await_args.args[1]["request_id"] == "req-1"

    clock.advance(IDLE_TIMEOUT)
    with pytest.raises(AuthenticationError):
        await facade.issue_context(issued.token, touch=True)
    store.touch_auth_session.assert_not_awaited()


async def test_unknown_account_uses_dummy_hash_and_audits(monkeypatch: pytest.MonkeyPatch) -> None:
    store = Mock(spec=ControlStorePort)
    log = Mock(spec=AuditLogPort)
    store.get_tenant.return_value = {"status": "active"}
    store.get_principal_by_username_key.return_value = None
    dummy = Mock()
    monkeypatch.setattr("nexa.x1_governance.api.verify_dummy", dummy)
    facade = X1GovernanceFacade(store, AsyncMock(), log)
    with pytest.raises(AuthenticationError):
        await facade.authenticate("tenant", "unknown", "my-pass-123", request_id="req-2")
    dummy.assert_called_once_with("my-pass-123")
    ctx, event = log.append.await_args.args
    assert ctx is None
    assert event["tenant_id"] == "tenant" and event["request_id"] == "req-2"
    assert event["result"] == "denied"
    assert "my-pass-123" not in repr(event)


@pytest.mark.parametrize(
    ("expected", "actual", "allowed"),
    [
        (True, 1, False),
        (False, 0.0, False),
        (1, True, False),
        (0, False, False),
        (1, 1.0, True),
        (True, True, True),
        ({"flags": [False]}, {"flags": [0]}, False),
        ({"flags": [False]}, {"flags": [False]}, True),
    ],
)
async def test_policy_equals_uses_json_types(expected, actual, allowed: bool) -> None:
    clock = FrozenClock()
    now = clock.now()
    ctx = SecurityContext(
        "tenant",
        "user",
        "user",
        frozenset({"employee"}),
        frozenset(),
        frozenset(),
        "request",
        now,
        now + timedelta(minutes=1),
    )
    store = Mock(spec=ControlStorePort)
    rules = {
        "rules": [
            {
                "effect": "allow",
                "roles": ["employee"],
                "actions": ["read"],
                "resources": ["*"],
                "conditions": {"equals": {"value": expected}},
            }
        ]
    }
    store.get_active_policy.return_value = PolicyRecord("tenant", "v1", rules, True, now, now)
    assert (
        await PolicyEngine(store, clock=clock).authorize(ctx, "read", "resource", {"value": actual})
        is allowed
    )


async def test_policy_rechecks_expiry_after_reading_policy() -> None:
    clock = FrozenClock()
    now = clock.now()
    ctx = SecurityContext(
        "tenant",
        "user",
        "user",
        frozenset(),
        frozenset(),
        frozenset(),
        "request",
        now,
        now + timedelta(seconds=1),
    )
    store = Mock(spec=ControlStorePort)

    async def read_policy(tenant_id: str) -> PolicyRecord:
        clock.advance(timedelta(seconds=1))
        return PolicyRecord(tenant_id, "v1", {"default_effect": "allow"}, True, now, now)

    store.get_active_policy.side_effect = read_policy
    engine = PolicyEngine(store, clock=clock)
    assert not await engine.authorize(ctx, "read", "resource")
    assert not await engine.authorize(ctx, "read", "resource")
    store.get_active_policy.assert_awaited_once_with("tenant")


def _v1_default_rules() -> dict:
    return {
        "default_effect": "deny",
        "role_scopes": {
            "employee": ["chat:read", "chat:write", "runs:read", "runs:write"],
            "admin": [
                "chat:read",
                "chat:write",
                "runs:read",
                "runs:write",
                "kb:read",
                "kb:write",
                "search:query",
                "settings:read",
                "users:read",
                "users:write",
                "audit:read",
            ],
        },
        "rules": [
            {
                "id": "employee-runs:read",
                "effect": "allow",
                "roles": ["employee"],
                "scopes": ["runs:read"],
                "actions": ["runs:read"],
                "resources": ["*"],
                "conditions": {"owner_only": True},
            }
        ],
    }


def _ctx(clock: FrozenClock, *, principal: str, actor: str, role: str) -> SecurityContext:
    now = clock.now()
    return SecurityContext(
        "tenant",
        principal,
        actor,
        frozenset({role}),
        frozenset(),
        frozenset(),
        "request",
        now,
        now + timedelta(minutes=1),
    )


async def test_default_roles_include_approval_scopes() -> None:
    assert "approvals:read" in EMPLOYEE_SCOPES
    assert "approvals:decide" in DEFAULT_ROLE_SCOPES["admin"]
    assert "approvals:decide" not in EMPLOYEE_SCOPES


async def test_not_owner_requires_distinct_non_empty_owner() -> None:
    clock = FrozenClock()
    store = Mock(spec=ControlStorePort)
    store.get_active_policy.return_value = PolicyRecord(
        "tenant",
        "custom",
        {
            "rules": [
                {
                    "effect": "allow",
                    "roles": ["admin"],
                    "actions": ["approvals:decide"],
                    "resources": ["*"],
                    "conditions": {"not_owner": True},
                }
            ]
        },
        True,
        clock.now(),
        clock.now(),
    )
    engine = PolicyEngine(store, clock=clock)
    admin = _ctx(clock, principal="admin-1", actor="admin-1", role="admin")
    assert await engine.authorize(
        admin, "approvals:decide", "approval:1", {"owner_id": "employee-1"}
    )
    assert not await engine.authorize(
        admin, "approvals:decide", "approval:1", {"owner_id": "admin-1"}
    )
    assert not await engine.authorize(
        replace(admin, actor_id="employee-1"),
        "approvals:decide",
        "approval:1",
        {"owner_id": "employee-1"},
    )
    assert not await engine.authorize(admin, "approvals:decide", "approval:1", {"owner_id": ""})
    assert not await engine.authorize(admin, "approvals:decide", "approval:1", {})


async def test_v1_default_injects_approval_rules_without_mutating_store() -> None:
    clock = FrozenClock()
    rules = _v1_default_rules()
    stored = PolicyRecord("tenant", "v1-default", rules, True, clock.now(), clock.now())
    store = Mock(spec=ControlStorePort)
    store.get_active_policy.return_value = stored
    engine = PolicyEngine(store, clock=clock)
    employee = _ctx(clock, principal="emp", actor="emp", role="employee")
    admin = _ctx(clock, principal="adm", actor="adm", role="admin")
    assert await engine.authorize(
        employee, "approvals:read", "approval:1", {"owner_id": "emp", "target_tenant_id": "tenant"}
    )
    assert not await engine.authorize(
        employee, "approvals:read", "approval:1", {"owner_id": "other"}
    )
    assert not await engine.authorize(
        employee, "approvals:decide", "approval:1", {"owner_id": "other"}
    )
    assert await engine.authorize(
        admin, "approvals:read", "approvals", {"target_tenant_id": "tenant"}
    )
    assert await engine.authorize(admin, "approvals:decide", "approval:1", {"owner_id": "emp"})
    assert not await engine.authorize(admin, "approvals:decide", "approval:1", {"owner_id": "adm"})
    assert "approvals:read" not in rules["role_scopes"]["employee"]
    assert all(rule.get("id") != "admin-approvals:decide" for rule in rules["rules"])


async def test_custom_policy_and_explicit_allow_are_not_overwritten() -> None:
    clock = FrozenClock()
    store = Mock(spec=ControlStorePort)
    custom = {
        "default_effect": "deny",
        "role_scopes": {"employee": ["runs:read"], "admin": ["runs:read"]},
        "rules": [],
    }
    store.get_active_policy.return_value = PolicyRecord(
        "tenant", "custom-v2", custom, True, clock.now(), clock.now()
    )
    engine = PolicyEngine(store, clock=clock)
    admin = _ctx(clock, principal="adm", actor="adm", role="admin")
    employee = _ctx(clock, principal="emp", actor="emp", role="employee")
    assert not await engine.authorize(admin, "approvals:decide", "approval:1", {"owner_id": "emp"})
    assert not await engine.authorize(employee, "approvals:read", "approval:1", {"owner_id": "emp"})

    explicit = _v1_default_rules()
    explicit["role_scopes"]["admin"] = [*explicit["role_scopes"]["admin"], "approvals:decide"]
    explicit["rules"].append(
        {
            "id": "custom-decide",
            "effect": "allow",
            "roles": ["admin"],
            "scopes": ["approvals:decide"],
            "actions": ["approvals:decide"],
            "resources": ["approval:special"],
        }
    )
    store.get_active_policy.return_value = PolicyRecord(
        "tenant", "v1-default", explicit, True, clock.now(), clock.now()
    )
    assert await engine.authorize(
        admin, "approvals:decide", "approval:special", {"owner_id": "adm"}
    )
    assert not await engine.authorize(
        admin, "approvals:decide", "approval:other", {"owner_id": "emp"}
    )


async def test_explicit_deny_still_wins_over_injected_defaults() -> None:
    clock = FrozenClock()
    rules = _v1_default_rules()
    rules["rules"].append(
        {
            "id": "deny-admin-decide",
            "effect": "deny",
            "roles": ["admin"],
            "actions": ["approvals:decide"],
            "resources": ["*"],
        }
    )
    store = Mock(spec=ControlStorePort)
    store.get_active_policy.return_value = PolicyRecord(
        "tenant", "v1-default", rules, True, clock.now(), clock.now()
    )
    engine = PolicyEngine(store, clock=clock)
    admin = _ctx(clock, principal="adm", actor="adm", role="admin")
    assert not await engine.authorize(admin, "approvals:decide", "approval:1", {"owner_id": "emp"})


async def test_snapshot_authorizer_reads_active_policy_once() -> None:
    clock = FrozenClock()
    now = clock.now()
    ctx = SecurityContext(
        "tenant",
        "adm",
        "adm",
        frozenset({"admin"}),
        frozenset(),
        frozenset(),
        "request",
        now,
        now + timedelta(minutes=1),
    )
    store = Mock(spec=ControlStorePort)
    store.get_active_policy.return_value = PolicyRecord(
        "tenant",
        "v1-default",
        _v1_default_rules(),
        True,
        now,
        now,
    )
    engine = PolicyEngine(store, clock=clock)
    authorizer = await engine.snapshot_authorizer(ctx)
    store.get_active_policy.assert_awaited_once_with("tenant")
    for index in range(25):
        assert authorizer.authorize(
            "approvals:read",
            f"approval:{index}",
            {"target_tenant_id": "tenant", "owner_id": "emp", "run_id": f"run-{index}"},
        )
    store.get_active_policy.assert_awaited_once_with("tenant")
    assert await engine.authorize(
        ctx,
        "approvals:read",
        "approval:0",
        {"target_tenant_id": "tenant", "owner_id": "emp", "run_id": "run-0"},
    )
    assert store.get_active_policy.await_count == 2
