import re
from collections.abc import Mapping
from typing import Any

from nexa.contracts.errors import KnowledgeStoreUnavailableError, ToolArgumentsValidationError
from nexa.contracts.ports.knowledge import KnowledgeIndexPort
from nexa.contracts.security import SecurityContext
from nexa.contracts.tool import ToolSpec
from nexa.l4_capabilities.biz.commands import CreateTicketCommand

from .registry import ToolRegistry

_TICKET_TARGET = re.compile(r"^ticket:[a-z0-9][a-z0-9_-]{0,63}$")
_PROJECT_KEY = re.compile(r"^[a-z0-9][a-z0-9_-]{0,63}$")

_STRING = {"type": "string"}
_STRINGS = {"type": "array", "items": _STRING}


def _spec(name, description, properties, result_key, required=()):
    return ToolSpec(
        name=name,
        version="1",
        description=description,
        input_schema={
            "type": "object",
            "properties": properties,
            "required": list(required),
            "additionalProperties": False,
        },
        output_schema={
            "type": "object",
            "properties": {result_key: {"type": "array", "items": {"type": "object"}}},
            "required": [result_key],
            "additionalProperties": False,
        },
        effect="read",
        required_scopes=("kb:read",),
        approval_policy="never",
        supports_idempotency=False,
        supports_lookup=False,
    )


def register_knowledge_tools(registry: ToolRegistry, knowledge: KnowledgeIndexPort | None) -> None:
    async def search(ctx: SecurityContext, args: Mapping[str, Any]) -> Mapping[str, Any]:
        if knowledge is None:
            raise KnowledgeStoreUnavailableError("Knowledge service is unavailable.")
        hits = await knowledge.search(
            ctx,
            tuple(args.get("kb_ids", ())),
            args["query"],
            category=args.get("category", ""),
            top_k=int(args.get("top_k", 10)),
        )
        return {"hits": [dict(hit) for hit in hits]}

    async def list_documents(ctx: SecurityContext, args: Mapping[str, Any]) -> Mapping[str, Any]:
        if knowledge is None:
            raise KnowledgeStoreUnavailableError("Knowledge service is unavailable.")
        documents = await knowledge.list_documents(
            ctx,
            (),
            category=args.get("category", ""),
            title_keywords=args.get("title_keywords", ()),
        )
        return {"documents": [dict(document) for document in documents]}

    registry.register(
        _spec(
            "kb_search_passages",
            "Search passages in accessible knowledge bases.",
            {
                "query": {"type": "string", "minLength": 1},
                "kb_ids": _STRINGS,
                "category": _STRING,
                "top_k": {"type": "integer", "minimum": 1, "maximum": 20},
            },
            "hits",
            ("query",),
        ),
        search,
    )
    registry.register(
        _spec(
            "kb_list_documents",
            "List documents in accessible knowledge bases.",
            {"category": _STRING, "title_keywords": _STRINGS},
            "documents",
        ),
        list_documents,
    )


def _validate_ticket_target(args: Mapping[str, Any], target_resource: str) -> None:
    project_key = args.get("project_key")
    if (
        not isinstance(project_key, str)
        or _PROJECT_KEY.fullmatch(project_key) is None
        or _TICKET_TARGET.fullmatch(target_resource) is None
        or target_resource != f"ticket:{project_key}"
    ):
        raise ToolArgumentsValidationError("Invalid tool arguments.")


def register_business_write_tools(registry: ToolRegistry, biz_write: Any | None) -> None:
    if biz_write is None:
        return
    spec = ToolSpec(
        name="biz_create_ticket",
        version="1",
        description="Create a ticket in the target project.",
        input_schema={
            "type": "object",
            "properties": {
                "project_key": {"type": "string", "pattern": "^[a-z0-9][a-z0-9_-]{0,63}$"},
                "title": {"type": "string", "minLength": 1, "maxLength": 200},
                "description": {"type": "string", "maxLength": 2000},
                "priority": {"type": "string", "enum": ["low", "medium", "high", "urgent"]},
            },
            "required": ["project_key", "title", "priority"],
            "additionalProperties": False,
        },
        output_schema={
            "type": "object",
            "properties": {
                "ticket_id": {"type": "string", "minLength": 1},
                "operation_id": {"type": "string", "minLength": 1},
                "project_key": {"type": "string", "minLength": 1},
                "status": {"type": "string", "enum": ["created"]},
            },
            "required": ["ticket_id", "operation_id", "project_key", "status"],
            "additionalProperties": False,
        },
        effect="write",
        required_scopes=("biz:ticket:write",),
        approval_policy="always",
        supports_idempotency=True,
        supports_lookup=True,
    )
    registry.register_write(
        spec,
        CreateTicketCommand(biz_write),
        target_validator=_validate_ticket_target,
    )
