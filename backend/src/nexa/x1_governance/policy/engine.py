from collections.abc import Mapping
from typing import Any

from nexa.contracts.ports.control import ControlStorePort
from nexa.contracts.security import PolicyRecord, SecurityContext
from nexa.x1_governance.identity.clock import Clock, SystemClock
from nexa.x1_governance.identity.roles import effective_scopes


def _matches(pattern: str, value: str) -> bool:
    return pattern in {"*", value} or (pattern.endswith(":*") and value.startswith(pattern[:-1]))


def _json_equals(actual: Any, expected: Any) -> bool:
    if isinstance(expected, Mapping):
        return (
            isinstance(actual, Mapping)
            and actual.keys() == expected.keys()
            and all(_json_equals(actual[key], value) for key, value in expected.items())
        )
    if isinstance(expected, (tuple, list)):
        return (
            isinstance(actual, (tuple, list))
            and len(actual) == len(expected)
            and all(_json_equals(a, b) for a, b in zip(actual, expected, strict=True))
        )
    if type(expected) in (int, float):
        return type(actual) in (int, float) and actual == expected
    return type(actual) is type(expected) and actual == expected


def _conditions_match(
    conditions: Mapping[str, Any], ctx: SecurityContext, attrs: Mapping[str, Any]
) -> bool:
    kb_id = attrs.get("kb_id")
    return (
        (
            not conditions.get("kb_in_allowed_kbs")
            or (isinstance(kb_id, str) and kb_id in ctx.allowed_kb_ids)
        )
        and (not conditions.get("owner_only") or attrs.get("owner_id") == ctx.principal_id)
        and (
            not conditions.get("not_owner")
            or (
                isinstance(attrs.get("owner_id"), str)
                and bool(attrs["owner_id"])
                and attrs["owner_id"] != ctx.actor_id
                and attrs["owner_id"] != ctx.principal_id
            )
        )
        and all(
            key in attrs and _json_equals(attrs[key], expected)
            for key, expected in conditions.get("equals", {}).items()
        )
    )


def _strings(values: object) -> bool:
    return isinstance(values, (tuple, list)) and all(isinstance(value, str) for value in values)


def _valid_rule(rule: object) -> bool:
    if not isinstance(rule, Mapping) or rule.get("effect") not in ("allow", "deny"):
        return False
    conditions = rule.get("conditions", {})
    return (
        all(_strings(rule.get(key)) for key in ("roles", "actions", "resources"))
        and _strings(rule.get("scopes", ()))
        and isinstance(conditions, Mapping)
        and conditions.keys() <= {"kb_in_allowed_kbs", "owner_only", "not_owner", "equals"}
        and isinstance(conditions.get("equals", {}), Mapping)
        and isinstance(conditions.get("kb_in_allowed_kbs", False), bool)
        and isinstance(conditions.get("owner_only", False), bool)
        and isinstance(conditions.get("not_owner", False), bool)
    )


_DEFAULT_APPROVAL_READ_RULES = (
    {
        "id": "employee-approvals:read",
        "effect": "allow",
        "roles": ["employee"],
        "scopes": ["approvals:read"],
        "actions": ["approvals:read"],
        "resources": ["*"],
        "conditions": {"owner_only": True},
    },
    {
        "id": "admin-approvals:read",
        "effect": "allow",
        "roles": ["admin"],
        "scopes": ["approvals:read"],
        "actions": ["approvals:read"],
        "resources": ["*"],
    },
)
_DEFAULT_APPROVAL_DECIDE_RULES = (
    {
        "id": "admin-approvals:decide",
        "effect": "allow",
        "roles": ["admin"],
        "scopes": ["approvals:decide"],
        "actions": ["approvals:decide"],
        "resources": ["*"],
        "conditions": {"not_owner": True},
    },
)


def _declares_approval_allow(entries: object, action: str) -> bool:
    if not isinstance(entries, (tuple, list)):
        return False
    for rule in entries:
        if not isinstance(rule, Mapping) or rule.get("effect") != "allow":
            continue
        actions = rule.get("actions", ())
        if not isinstance(actions, (tuple, list)):
            continue
        if any(
            isinstance(pattern, str) and pattern in {action, "approvals:*"} for pattern in actions
        ):
            return True
    return False


def _ensure_role_scope(role_scopes: dict[str, list[str]], role: str, scope: str) -> None:
    current = list(role_scopes.get(role, ()))
    if scope not in current:
        current.append(scope)
    role_scopes[role] = current


def _compatible_v1_default_rules(
    policy_version: str, role_scopes: Mapping[str, Any], entries: object
) -> tuple[Mapping[str, Any], object]:
    if policy_version != "v1-default":
        return role_scopes, entries
    copied_scopes = {role: list(scopes) for role, scopes in role_scopes.items()}
    copied_entries = [dict(rule) if isinstance(rule, Mapping) else rule for rule in entries]
    if not _declares_approval_allow(copied_entries, "approvals:read"):
        copied_entries.extend(dict(rule) for rule in _DEFAULT_APPROVAL_READ_RULES)
        _ensure_role_scope(copied_scopes, "employee", "approvals:read")
        _ensure_role_scope(copied_scopes, "admin", "approvals:read")
    if not _declares_approval_allow(copied_entries, "approvals:decide"):
        copied_entries.extend(dict(rule) for rule in _DEFAULT_APPROVAL_DECIDE_RULES)
        _ensure_role_scope(copied_scopes, "admin", "approvals:decide")
    return copied_scopes, copied_entries


class BoundPolicyAuthorizer:
    """In-memory authorizer bound to one request-scoped policy snapshot."""

    def __init__(
        self,
        engine: "PolicyEngine",
        ctx: SecurityContext,
        policy: PolicyRecord | None,
    ) -> None:
        self._engine = engine
        self._ctx = ctx
        self._policy = policy

    def authorize(
        self,
        action: str,
        resource: str,
        attrs: Mapping[str, Any] | None = None,
    ) -> bool:
        attrs = attrs if attrs is not None else {}
        if self._ctx.expires_at <= self._engine._clock.now() or attrs.get(
            "target_tenant_id", self._ctx.tenant_id
        ) != (self._ctx.tenant_id):
            return False
        return self._engine._authorize_loaded_policy(
            self._ctx, self._policy, action, resource, attrs
        )


class PolicyEngine:
    def __init__(self, store: ControlStorePort, *, clock: Clock | None = None) -> None:
        self._store = store
        self._clock = clock or SystemClock()

    async def snapshot_authorizer(self, ctx: SecurityContext) -> BoundPolicyAuthorizer:
        if ctx.expires_at <= self._clock.now():
            return BoundPolicyAuthorizer(self, ctx, None)
        policy = await self._store.get_active_policy(ctx.tenant_id)
        return BoundPolicyAuthorizer(self, ctx, policy)

    async def authorize(
        self,
        ctx: SecurityContext,
        action: str,
        resource: str,
        attrs: Mapping[str, Any] | None = None,
    ) -> bool:
        attrs = attrs if attrs is not None else {}
        if ctx.expires_at <= self._clock.now() or attrs.get("target_tenant_id", ctx.tenant_id) != (
            ctx.tenant_id
        ):
            return False
        policy = await self._store.get_active_policy(ctx.tenant_id)
        return self._authorize_loaded_policy(ctx, policy, action, resource, attrs)

    def _authorize_loaded_policy(
        self,
        ctx: SecurityContext,
        policy: PolicyRecord | None,
        action: str,
        resource: str,
        attrs: Mapping[str, Any],
    ) -> bool:
        if policy is None or ctx.expires_at <= self._clock.now():
            return False
        rules = policy.rules
        if not isinstance(rules, Mapping):
            return False
        role_scopes = rules.get("role_scopes", {})
        entries = rules.get("rules", ())
        if (
            not isinstance(role_scopes, Mapping)
            or not all(_strings(scopes) for scopes in role_scopes.values())
            or not isinstance(entries, (tuple, list))
            or not all(_valid_rule(rule) for rule in entries)
        ):
            return False
        role_scopes, entries = _compatible_v1_default_rules(
            policy.policy_version, role_scopes, entries
        )
        if (
            not isinstance(role_scopes, Mapping)
            or not all(_strings(scopes) for scopes in role_scopes.values())
            or not isinstance(entries, (tuple, list))
            or not all(_valid_rule(rule) for rule in entries)
        ):
            return False

        scopes = effective_scopes(ctx.roles, ctx.scopes, role_scopes)
        required = attrs.get("required_scopes", ()) if action.startswith("tool:execute:") else ()
        if not _strings(required):
            return False
        # Skip-approval is fail-closed: default_effect=allow is not an explicit
        # grant of tool:skip_approval:<tool>. Only a matching allow rule grants it.
        skip_approval = action.startswith("tool:skip_approval:")
        allowed = (
            not skip_approval
            and rules.get("default_effect") == "allow"
            and all(any(_matches(grant, scope) for grant in scopes) for scope in required)
        )
        for rule in entries:
            if (
                ("*" in rule["roles"] or not ctx.roles.isdisjoint(rule["roles"]))
                and all(
                    any(_matches(grant, required) for grant in scopes)
                    for required in rule.get("scopes", ())
                )
                and any(_matches(pattern, action) for pattern in rule["actions"])
                and any(_matches(pattern, resource) for pattern in rule["resources"])
                and _conditions_match(rule.get("conditions", {}), ctx, attrs)
            ):
                if rule["effect"] == "deny":
                    return False
                allowed = True
        return allowed
