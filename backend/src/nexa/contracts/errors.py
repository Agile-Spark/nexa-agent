from __future__ import annotations

from collections.abc import Mapping
from typing import Any


class DomainError(Exception):
    code: str = "domain_error"

    def __init__(
        self, message: str, detail: Mapping[str, Any] | None = None, code: str | None = None
    ):
        super().__init__(message)
        self.message = message
        self.detail = detail
        self.code = code or self.code


class StaleLease(DomainError):
    code = "stale_lease"


class VersionConflict(DomainError):
    code = "version_conflict"


class ApprovalMismatch(DomainError):
    code = "approval_mismatch"


class ReplayBlocked(DomainError):
    code = "replay_blocked"
