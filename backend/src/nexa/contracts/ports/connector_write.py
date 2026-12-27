from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from enum import StrEnum
from typing import Any, Protocol

from ..security import SecurityContext


class WriteLookupStatus(StrEnum):
    SUCCEEDED = "succeeded"
    FAILED = "failed"
    DEFINITELY_NOT_ACCEPTED = "definitely_not_accepted"
    INDETERMINATE = "indeterminate"


@dataclass(frozen=True, slots=True)
class WriteLookupResult:
    status: WriteLookupStatus
    provider_ref: str | None = None
    result_payload: Mapping[str, Any] | None = None


class BizWritePort(Protocol):
    async def send(
        self,
        ctx: SecurityContext,
        operation_id: str,
        target_resource: str,
        payload: Mapping[str, Any],
    ) -> Mapping[str, Any]: ...
    async def lookup(self, ctx: SecurityContext, operation_id: str) -> WriteLookupResult: ...
