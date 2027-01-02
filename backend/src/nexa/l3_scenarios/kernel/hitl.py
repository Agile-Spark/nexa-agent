from collections.abc import Mapping
from datetime import UTC, datetime
from typing import Any, Protocol

from nexa.contracts.errors import ApprovalMismatch
from nexa.contracts.run import (
    ApprovalDraft,
    ResumeSignal,
    canonical_digest,
    validate_persistable_string,
)


class HitlHook(Protocol):
    def approval_draft(self, payload: object, interrupt_id: str) -> ApprovalDraft: ...

    def resume_payload(
        self, signal: ResumeSignal, pending_interrupt_ids: tuple[str, ...]
    ) -> Mapping[str, Any]: ...


class ApprovalHook:
    def approval_draft(self, payload: object, interrupt_id: str) -> ApprovalDraft:
        if isinstance(payload, ApprovalDraft):
            payload = {
                "operation_id": payload.operation_id,
                "logical_step": payload.logical_step,
                "tool_name": payload.tool_name,
                "tool_version": payload.tool_version,
                "target_resource": payload.target_resource,
                "arguments": payload.arguments,
                "reason": payload.reason,
                "expires_at": payload.expires_at,
                "supersedes_approval_id": payload.supersedes_approval_id,
                "supersedes_status": payload.supersedes_status,
            }
        if (
            not isinstance(payload, Mapping)
            or not isinstance(interrupt_id, str)
            or not interrupt_id
        ):
            raise ApprovalMismatch("invalid approval interrupt")
        keys = ("operation_id", "logical_step", "tool_name", "tool_version", "target_resource")
        fields = {key: payload.get(key) for key in keys}
        arguments, reason = payload.get("arguments"), payload.get("reason")
        expires_at = payload.get("expires_at")
        supersedes_approval_id = payload.get("supersedes_approval_id")
        supersedes_status = payload.get("supersedes_status", "invalidated")
        if (
            not all(isinstance(value, str) and value.strip() for value in fields.values())
            or not isinstance(arguments, Mapping)
            or (reason is not None and not isinstance(reason, str))
            or (
                supersedes_approval_id is not None
                and (
                    not isinstance(supersedes_approval_id, str)
                    or not supersedes_approval_id.strip()
                )
            )
            or supersedes_status not in ("invalidated", "expired")
        ):
            raise ApprovalMismatch("invalid approval interrupt")
        try:
            for value in (*fields.values(), interrupt_id, reason, supersedes_approval_id):
                if value is not None:
                    validate_persistable_string(value)
            arguments = dict(arguments)
            args_hash = canonical_digest(arguments)
            if expires_at is not None:
                if not isinstance(expires_at, datetime) or expires_at.utcoffset() is None:
                    raise ValueError("approval expiration must have a timezone")
                expires_at = expires_at.astimezone(UTC)
        except (TypeError, ValueError, OverflowError, RecursionError) as exc:
            raise ApprovalMismatch("invalid approval payload") from exc
        return ApprovalDraft(
            **fields,
            canonical_args_hash=args_hash,
            arguments=arguments,
            reason=reason,
            expires_at=expires_at,
            interrupt_id=interrupt_id,
            supersedes_approval_id=supersedes_approval_id,
            supersedes_status=supersedes_status,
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
