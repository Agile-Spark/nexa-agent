from __future__ import annotations

from collections.abc import Mapping
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from .model import Usage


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


class ActiveReferencesError(VersionConflict):
    code = "active_references_exist"


class ApprovalMismatch(DomainError):
    code = "approval_mismatch"


class ReplayBlocked(DomainError):
    code = "replay_blocked"


class AuthenticationError(DomainError):
    code = "authentication_error"


class AuthorizationError(DomainError):
    code = "authorization_error"


class AccountConflictError(DomainError):
    code = "account_conflict"


class LastAdminProtectedError(AccountConflictError):
    code = "last_admin_protected"


class ResourceNotFoundError(DomainError):
    code = "resource_not_found"


class ToolNotFoundError(ResourceNotFoundError):
    code = "tool_not_found"


class ToolExecutionForbiddenError(AuthorizationError):
    code = "tool_execution_forbidden"


class ControlStoreUnavailableError(DomainError):
    code = "control_store_unavailable"


class CheckpointEncodingError(DomainError):
    code = "checkpoint_encoding"


class ExactCheckpointRequiredError(DomainError):
    code = "exact_checkpoint_required"


class ExactCheckpointNotFoundError(ExactCheckpointRequiredError):
    code = "exact_checkpoint_not_found"


class IdempotencyConflictError(DomainError):
    code = "idempotency_conflict"


class ChatSessionBusyError(IdempotencyConflictError):
    code = "chat_session_busy"


class InvalidCursorError(DomainError):
    code = "invalid_cursor"


class ModelGatewayError(DomainError):
    code = "model_gateway_error"


class ModelNotRegisteredError(ModelGatewayError):
    code = "model_not_registered"


class ModelUnavailableError(ModelGatewayError):
    code = "model_unavailable"


class ModelTimeoutError(ModelUnavailableError):
    code = "model_timeout"


class ModelRequestError(ModelGatewayError):
    code = "model_request_error"


class ModelResponseError(ModelGatewayError):
    code = "model_response_error"
    observed_provider: str | None = None
    observed_model: str | None = None
    observed_usage: Usage | None = None


class StructuredOutputUnsupportedError(ModelRequestError):
    code = "structured_output_unsupported"


class ToolCallingUnsupportedError(ModelRequestError):
    code = "tool_calling_unsupported"


class StructuredOutputValidationError(ModelResponseError):
    code = "structured_output_validation_error"


class ToolArgumentsValidationError(ModelResponseError):
    code = "tool_arguments_validation_error"


class CircuitBreakerOpenError(ModelUnavailableError):
    code = "circuit_breaker_open"


class KnowledgeStoreUnavailableError(DomainError):
    code = "knowledge_store_unavailable"
