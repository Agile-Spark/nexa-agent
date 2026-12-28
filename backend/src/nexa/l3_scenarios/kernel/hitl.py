from collections.abc import Mapping
from typing import Any, Protocol

from nexa.contracts.errors import ApprovalMismatch
from nexa.contracts.run import ApprovalDraft, ResumeSignal, canonical_digest


class HitlHook(Protocol):
    def approval_draft(self, payload: object, interrupt_id: str) -> ApprovalDraft: ...

    def resume_payload(
        self, signal: ResumeSignal, pending_interrupt_ids: tuple[str, ...]
    ) -> Mapping[str, Any]: ...


class ApprovalHook:
    def approval_draft(self, payload: object, interrupt_id: str) -> ApprovalDraft:
        if not isinstance(payload, Mapping) or not interrupt_id:
            raise ApprovalMismatch("invalid approval interrupt")
        keys = ("operation_id", "logical_step", "tool_name", "tool_version", "target_resource")
        fields = {key: payload.get(key) for key in keys}
        arguments, reason = payload.get("arguments"), payload.get("reason")
        if (
            not all(isinstance(value, str) and value.strip() for value in fields.values())
            or not isinstance(arguments, Mapping)
            or (reason is not None and not isinstance(reason, str))
        ):
            raise ApprovalMismatch("invalid approval interrupt")
        try:
            args_hash = canonical_digest(arguments)
        except (TypeError, ValueError) as exc:
            raise ApprovalMismatch("invalid approval arguments") from exc
        return ApprovalDraft(
            **fields,
            canonical_args_hash=args_hash,
            arguments=dict(arguments),
            reason=reason,
            interrupt_id=interrupt_id,
        )

    def resume_payload(
        self, signal: ResumeSignal, pending_interrupt_ids: tuple[str, ...]
    ) -> Mapping[str, Any]:
        if (
            signal.kind != "approval"
            or not signal.interrupt_id
            or pending_interrupt_ids != (signal.interrupt_id,)
            or signal.payload.get("decision") not in ("approved", "rejected")
        ):
            raise ApprovalMismatch("approval signal does not match the pending interrupt")
        return signal.payload
