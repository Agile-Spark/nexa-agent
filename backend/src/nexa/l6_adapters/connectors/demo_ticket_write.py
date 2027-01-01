from __future__ import annotations

from collections.abc import Callable, Mapping
from typing import Any, Literal

from nexa.contracts.ports.connector_write import WriteLookupResult, WriteLookupStatus
from nexa.contracts.security import SecurityContext

FaultMode = Literal["succeed", "accepted_then_unknown", "failed", "indeterminate"]
LookupOverride = (
    WriteLookupStatus | Literal["succeeded", "failed", "definitely_not_accepted", "indeterminate"]
)


class FaultInjectableTicketConnector:
    is_production = False

    def __init__(self, *, default_mode: FaultMode = "succeed") -> None:
        self.default_mode = default_mode
        self.send_calls: list[dict[str, Any]] = []
        self.lookup_calls: list[dict[str, Any]] = []
        self._modes: dict[str, dict[str, Any]] = {}
        self._accepted: dict[str, dict[str, Any]] = {}
        self._failed_lookup: dict[str, WriteLookupStatus] = {}

    @property
    def send_count(self) -> int:
        return len(self.send_calls)

    @property
    def lookup_count(self) -> int:
        return len(self.lookup_calls)

    def configure_operation(
        self,
        operation_id: str,
        mode: FaultMode,
        *,
        lookup_override: LookupOverride | None = None,
        on_after_accept: Callable[[], None] | None = None,
        error: BaseException | None = None,
    ) -> None:
        self._modes[operation_id] = {
            "mode": mode,
            "lookup_override": lookup_override,
            "on_after_accept": on_after_accept,
            "error": error,
        }

    def _config(self, operation_id: str) -> dict[str, Any]:
        return self._modes.get(
            operation_id,
            {
                "mode": self.default_mode,
                "lookup_override": None,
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
        self.send_calls.append(
            {
                "operation_id": operation_id,
                "target_resource": target_resource,
                "payload": dict(payload),
                "tenant_id": ctx.tenant_id,
            }
        )
        if operation_id in self._accepted:
            return dict(self._accepted[operation_id])
        config = self._config(operation_id)
        mode = config["mode"]
        error = config["error"]
        if mode == "failed":
            lookup_status = config["lookup_override"] or WriteLookupStatus.DEFINITELY_NOT_ACCEPTED
            self._failed_lookup[operation_id] = self._as_lookup_status(lookup_status)
            raise error if error is not None else RuntimeError("ticket write failed")
        if mode == "indeterminate":
            raise error if error is not None else TimeoutError("ticket write timed out")
        result = self._ticket_payload(operation_id, target_resource, payload)
        self._accepted[operation_id] = result
        if mode == "accepted_then_unknown":
            callback = config["on_after_accept"]
            if callback is not None:
                callback()
            raise error if error is not None else TimeoutError("ticket write outcome unknown")
        return dict(result)

    async def lookup(self, ctx: SecurityContext, operation_id: str) -> WriteLookupResult:
        self.lookup_calls.append({"operation_id": operation_id, "tenant_id": ctx.tenant_id})
        config = self._config(operation_id)
        override = config["lookup_override"]
        if override is not None:
            status = self._as_lookup_status(override)
            accepted = self._accepted.get(operation_id)
            return WriteLookupResult(
                status,
                provider_ref=None if accepted is None else accepted["ticket_id"],
                result_payload=None if accepted is None else dict(accepted),
            )
        if operation_id in self._accepted:
            accepted = self._accepted[operation_id]
            return WriteLookupResult(
                WriteLookupStatus.SUCCEEDED,
                provider_ref=accepted["ticket_id"],
                result_payload=dict(accepted),
            )
        if operation_id in self._failed_lookup:
            return WriteLookupResult(self._failed_lookup[operation_id])
        if config["mode"] == "indeterminate" and any(
            call["operation_id"] == operation_id for call in self.send_calls
        ):
            return WriteLookupResult(WriteLookupStatus.INDETERMINATE)
        return WriteLookupResult(WriteLookupStatus.DEFINITELY_NOT_ACCEPTED)
