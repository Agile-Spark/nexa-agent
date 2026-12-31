from collections.abc import Mapping
from typing import Any

from nexa.contracts.errors import KnowledgeStoreUnavailableError
from nexa.contracts.ports.knowledge import KnowledgeIndexPort
from nexa.contracts.security import SecurityContext
from nexa.contracts.tool import ToolSpec

from .registry import ToolRegistry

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
