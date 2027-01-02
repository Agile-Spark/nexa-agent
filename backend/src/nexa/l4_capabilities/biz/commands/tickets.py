from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any, Literal, Protocol

from nexa.contracts.ports.connector_write import BizWritePort, WriteLookupResult, WriteLookupStatus
from nexa.contracts.security import SecurityContext

LookupStatus = Literal["succeeded", "failed", "definitely_not_accepted", "indeterminate"]


@dataclass(frozen=True, slots=True)
class WriteSendOutcome:
    result_payload: Mapping[str, Any]
    provider_ref: str | None = None


@dataclass(frozen=True, slots=True)
class WriteCommandLookupOutcome:
    status: LookupStatus
    provider_ref: str | None = None
    result_payload: Mapping[str, Any] | None = None


class BizWriteCommand(Protocol):
    async def send(
        self,
        ctx: SecurityContext,
        operation_id: str,
        target_resource: str,
        payload: Mapping[str, Any],
    ) -> WriteSendOutcome: ...

    async def lookup(
        self, ctx: SecurityContext, operation_id: str
    ) -> WriteCommandLookupOutcome: ...


def _lookup_status(result: WriteLookupResult) -> LookupStatus:
    status = result.status
    if status is WriteLookupStatus.SUCCEEDED:
        return "succeeded"
    if status is WriteLookupStatus.FAILED:
        return "failed"
    if status is WriteLookupStatus.DEFINITELY_NOT_ACCEPTED:
        return "definitely_not_accepted"
    return "indeterminate"


class CreateTicketCommand:
    def __init__(self, biz_write: BizWritePort) -> None:
        self._biz_write = biz_write

    async def send(
        self,
        ctx: SecurityContext,
        operation_id: str,
        target_resource: str,
        payload: Mapping[str, Any],
    ) -> WriteSendOutcome:
        result = await self._biz_write.send(ctx, operation_id, target_resource, payload)
        ticket_id = result.get("ticket_id")
        return WriteSendOutcome(
            result_payload=dict(result),
            provider_ref=str(ticket_id) if ticket_id is not None else None,
        )

    async def lookup(self, ctx: SecurityContext, operation_id: str) -> WriteCommandLookupOutcome:
        result = await self._biz_write.lookup(ctx, operation_id)
        return WriteCommandLookupOutcome(
            status=_lookup_status(result),
            provider_ref=result.provider_ref,
            result_payload=None if result.result_payload is None else dict(result.result_payload),
        )
