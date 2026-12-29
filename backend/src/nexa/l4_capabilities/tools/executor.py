import asyncio
import logging
from collections.abc import Mapping
from copy import deepcopy
from typing import Any

from jsonschema.exceptions import ValidationError as SchemaValidationError
from jsonschema.validators import validator_for
from pydantic import ValidationError

from nexa.contracts.errors import (
    AuthorizationError,
    ToolArgumentsValidationError,
    ToolExecutionForbiddenError,
    ToolNotFoundError,
)
from nexa.contracts.ports.control import PolicyEnginePort
from nexa.contracts.security import SecurityContext
from nexa.x1_governance.audit.service import AuditService

from .registry import ToolRegistry

logger = logging.getLogger(__name__)


class ToolExecutor:
    def __init__(
        self, registry: ToolRegistry, policy: PolicyEnginePort, audit: AuditService
    ) -> None:
        self._registry = registry
        self._policy = policy
        self._audit = audit

    async def execute(
        self,
        ctx: SecurityContext,
        tool_name: str,
        arguments: Mapping[str, Any],
        *,
        target_resource: str | None = None,
    ) -> Mapping[str, Any]:
        action = f"tool:execute:{tool_name}"
        resource = target_resource or f"tool:{tool_name}"
        audit_fields = {"tool_name": tool_name}
        try:
            tool = self._registry.get(tool_name)
            spec = tool.spec
            audit_fields["tool_version"] = spec.version
            if spec.effect != "read":
                raise ToolExecutionForbiddenError("Only read tools can execute.")
            args = deepcopy(dict(arguments))
            schema = spec.input_schema
            try:
                validator_for(schema)(schema).validate(args)
                if tool.args_model is not None:
                    # A before validator can mutate its input. Keep the handler's schema-valid args.
                    tool.args_model.model_validate(deepcopy(args), strict=True)
            except (SchemaValidationError, ValidationError):
                raise ToolArgumentsValidationError("Invalid tool arguments.") from None
            # X1 checks current policy, including explicit grants and denies.
            if not await self._policy.authorize(
                ctx,
                action=action,
                resource=resource,
                attrs={
                    **audit_fields,
                    "effect": spec.effect,
                    "required_scopes": list(spec.required_scopes),
                    "target_tenant_id": ctx.tenant_id,
                },
            ):
                raise AuthorizationError("Tool execution denied.")
        except (ToolNotFoundError, ToolArgumentsValidationError, AuthorizationError) as exc:
            await self._audit.append(
                ctx, action, resource, "denied", {**audit_fields, "reason": exc.code}
            )
            raise
        except Exception:
            await self._audit.append(ctx, action, resource, "error", audit_fields)
            raise

        try:
            result = await tool.handler(ctx, args)
        except asyncio.CancelledError:
            audit = asyncio.create_task(
                self._audit.append(ctx, action, resource, "error", audit_fields)
            )
            while True:
                try:
                    await asyncio.shield(audit)
                    break
                except asyncio.CancelledError:
                    if audit.cancelled():
                        break
                except Exception:
                    logger.exception("Failed to audit cancelled tool execution")
                    break
            raise
        except Exception:
            await self._audit.append(ctx, action, resource, "error", audit_fields)
            raise
        await self._audit.append(ctx, action, resource, "ok", audit_fields)
        return result
