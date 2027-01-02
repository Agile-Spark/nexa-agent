from __future__ import annotations

import asyncio
from collections.abc import Callable, Mapping
from typing import Any, Literal

from nexa.contracts.ports.connector_write import WriteLookupResult, WriteLookupStatus
from nexa.contracts.security import SecurityContext

FaultMode = Literal["succeed", "accepted_then_unknown", "failed", "indeterminate"]
LookupOverride = (
    WriteLookupStatus | Literal["succeeded", "failed", "definitely_not_accepted", "indeterminate"]
)
OperationKey = tuple[str, str]


class FaultInjectableTicketConnector:
    is_production = False

    def __init__(
        self, *, default_mode: FaultMode = "succeed", missing_as_not_accepted: bool = True
    ) -> None:
        self.default_mode = default_mode
        self.missing_as_not_accepted = missing_as_not_accepted
        self.send_calls: list[dict[str, Any]] = []
        self.lookup_calls: list[dict[str, Any]] = []
        self._modes: dict[OperationKey, dict[str, Any]] = {}
        self._accepted: dict[OperationKey, dict[str, Any]] = {}
        self._failed_lookup: dict[OperationKey, WriteLookupStatus] = {}
        self._in_flight: set[OperationKey] = set()
        self._rejected: set[OperationKey] = set()

    @property
    def send_count(self) -> int:
        return len(self.send_calls)

    @property
    def lookup_count(self) -> int:
        return len(self.lookup_calls)

    @staticmethod
    def _tenant_id(ctx: SecurityContext | None) -> str:
        if ctx is None:
            return ""
        return ctx.tenant_id

    @staticmethod
    def _key(tenant_id: str, operation_id: str) -> OperationKey:
        return (tenant_id, operation_id)

    def configure_operation(
        self,
        operation_id: str,
        mode: FaultMode,
        *,
        tenant_id: str,
        lookup_override: LookupOverride | None = None,
        on_before_accept: Callable[[], None] | None = None,
        on_after_accept: Callable[[], None] | None = None,
        error: BaseException | None = None,
    ) -> None:
        if not tenant_id:
            raise ValueError("tenant_id is required for per-operation fault configuration")
        self._modes[self._key(tenant_id, operation_id)] = {
            "mode": mode,
            "lookup_override": lookup_override,
            "on_before_accept": on_before_accept,
            "on_after_accept": on_after_accept,
            "error": error,
        }

    def _config(self, tenant_id: str, operation_id: str) -> dict[str, Any]:
        return self._modes.get(
            self._key(tenant_id, operation_id),
            {
                "mode": self.default_mode,
                "lookup_override": None,
                "on_before_accept": None,
                "on_after_accept": None,
                "error": None,
            },
        )

    @staticmethod
    def _ticket_payload(
        operation_id: str, target_resource: str, payload: Mapping[str, Any]
    ) -> dict[str, Any]:
        project_key = str(payload.get("project_key") or target_resource.removeprefix("ticket:"))
        return {
            "ticket_id": f"TKT-{operation_id}",
            "operation_id": operation_id,
            "project_key": project_key,
            "status": "created",
        }

    @staticmethod
    def _as_lookup_status(value: LookupOverride) -> WriteLookupStatus:
        return value if isinstance(value, WriteLookupStatus) else WriteLookupStatus(value)

    async def send(
        self,
        ctx: SecurityContext,
        operation_id: str,
        target_resource: str,
        payload: Mapping[str, Any],
    ) -> Mapping[str, Any]:
        tenant_id = self._tenant_id(ctx)
        key = self._key(tenant_id, operation_id)
        self.send_calls.append(
            {
                "operation_id": operation_id,
                "target_resource": target_resource,
                "payload": dict(payload),
                "tenant_id": tenant_id,
            }
        )
        if key in self._accepted:
            return dict(self._accepted[key])
        if key in self._rejected:
            raise RuntimeError("ticket write was fenced after a not-accepted lookup")
        config = self._config(tenant_id, operation_id)
        mode = config["mode"]
        error = config["error"]
        self._in_flight.add(key)
        try:
            before = config.get("on_before_accept")
            if before is not None:
                await asyncio.to_thread(before)
            if key in self._rejected:
                raise RuntimeError("ticket write was fenced after a not-accepted lookup")
            if mode == "failed":
                lookup_status = (
                    config["lookup_override"] or WriteLookupStatus.DEFINITELY_NOT_ACCEPTED
                )
                self._failed_lookup[key] = self._as_lookup_status(lookup_status)
                raise error if error is not None else RuntimeError("ticket write failed")
            if mode == "indeterminate":
                raise error if error is not None else TimeoutError("ticket write timed out")
            result = self._ticket_payload(operation_id, target_resource, payload)
            self._accepted[key] = result
            if mode == "accepted_then_unknown":
                callback = config["on_after_accept"]
                if callback is not None:
                    await asyncio.to_thread(callback)
                raise error if error is not None else TimeoutError("ticket write outcome unknown")
            return dict(result)
        finally:
            self._in_flight.discard(key)

    async def lookup(self, ctx: SecurityContext, operation_id: str) -> WriteLookupResult:
        tenant_id = self._tenant_id(ctx)
        key = self._key(tenant_id, operation_id)
        self.lookup_calls.append({"operation_id": operation_id, "tenant_id": tenant_id})
        config = self._config(tenant_id, operation_id)
        accepted = self._accepted.get(key)
        if accepted is not None:
            # Default lookup reuses an accepted write even if send is still
            # finishing (accepted_then_unknown paused after accept).
            override = config["lookup_override"]
            if override is None:
                return WriteLookupResult(
                    WriteLookupStatus.SUCCEEDED,
                    provider_ref=accepted["ticket_id"],
                    result_payload=dict(accepted),
                )
            status = self._as_lookup_status(override)
            result = WriteLookupResult(
                status,
                provider_ref=accepted["ticket_id"],
                result_payload=dict(accepted),
            )
            return self._fence_if_not_accepted(key, result)
        if key in self._in_flight:
            # A late send can still succeed. Do not let lookup_override report a
            # definite failure while the original request is still in flight.
            return WriteLookupResult(WriteLookupStatus.INDETERMINATE)
        if key in self._rejected:
            # A prior lookup already fenced this operation. Keep the known
            # rejection even if a later fenced send was recorded, including
            # when default inference would treat indeterminate send_calls as
            # an unknown outcome.
            return WriteLookupResult(WriteLookupStatus.DEFINITELY_NOT_ACCEPTED)
        override = config["lookup_override"]
        if override is not None:
            status = self._as_lookup_status(override)
            return self._fence_if_not_accepted(key, WriteLookupResult(status))
        if key in self._failed_lookup:
            return self._fence_if_not_accepted(key, WriteLookupResult(self._failed_lookup[key]))
        if config["mode"] == "indeterminate" and any(
            call["operation_id"] == operation_id and call.get("tenant_id", tenant_id) == tenant_id
            for call in self.send_calls
        ):
            return WriteLookupResult(WriteLookupStatus.INDETERMINATE)
        if not self.missing_as_not_accepted:
            # Independent default-assembled instances have no shared downstream
            # record. Missing local state is not authoritative proof of rejection.
            return WriteLookupResult(WriteLookupStatus.INDETERMINATE)
        # No in-flight send and no accepted result: fence late arrivals so a
        # delayed request cannot succeed after this lookup reports not accepted.
        return self._fence_if_not_accepted(
            key, WriteLookupResult(WriteLookupStatus.DEFINITELY_NOT_ACCEPTED)
        )

    def _fence_if_not_accepted(
        self, key: OperationKey, result: WriteLookupResult
    ) -> WriteLookupResult:
        if result.status is WriteLookupStatus.DEFINITELY_NOT_ACCEPTED and key not in self._accepted:
            self._rejected.add(key)
        return result
