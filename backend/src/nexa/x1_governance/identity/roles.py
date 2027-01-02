from collections.abc import Mapping

EMPLOYEE_SCOPES = frozenset(
    {"chat:read", "chat:write", "runs:read", "runs:write", "approvals:read"}
)
DEFAULT_ROLE_SCOPES = {
    "employee": EMPLOYEE_SCOPES,
    "admin": EMPLOYEE_SCOPES
    | {
        "kb:read",
        "kb:write",
        "search:query",
        "settings:read",
        "users:read",
        "users:write",
        "audit:read",
        "approvals:decide",
    },
}


def effective_scopes(
    roles: frozenset[str], scopes: frozenset[str], role_scopes: Mapping[str, list[str]]
) -> frozenset[str]:
    return scopes.union(*(role_scopes.get(role, ()) for role in roles))
