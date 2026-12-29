from typing import Any

from nexa.contracts.errors import (
    KnowledgeStoreUnavailableError,
    ModelGatewayError,
    ModelNotRegisteredError,
    ModelRequestError,
)

from .deps import KnowledgeQAExecution
from .planning.types import ACTION_TYPES, TOP_K


def _document_hit(doc: dict[str, Any], scope: dict[str, Any]) -> dict[str, Any]:
    return {
        **doc,
        "evidence_scope": scope,
        "chunk_id": f"{doc['doc_id']}:meta",
        "chunk_index": 0,
        "text": f"文档标题：{doc['title']}；类别：{doc['category']}",
        "metadata": {},
        "score": 1.0,
        "vector_score": 1.0,
    }


def _valid_field_types(action: dict[str, Any]) -> bool:
    return all(
        isinstance(action[field], str) for field in ("query", "category") if field in action
    ) and all(
        isinstance(action[field], list) and all(isinstance(value, str) for value in action[field])
        for field in ("doc_ids", "titles", "title_keywords")
        if field in action
    )


async def aexecute_action(
    deps: KnowledgeQAExecution, action: dict[str, Any], *, category: str, top_k: int = TOP_K
) -> dict[str, Any]:
    hits: list[dict[str, Any]] = []
    documents: list[dict[str, Any]] = []
    error_code = None
    retryable = False
    action_type = action.get("type")
    if action_type not in ACTION_TYPES:
        error_code = "invalid_action_type"
    elif not _valid_field_types(action):
        error_code = "invalid_action_params"
    else:
        scope = category or action.get("category", "")
        try:
            if action_type == "list_documents":
                keywords = action.get("title_keywords", [])
                documents = await deps.documents(category=scope, title_keywords=keywords)
                evidence_scope = {"category": scope, "title_keywords": keywords}
                hits = [_document_hit(doc, evidence_scope) for doc in documents]
            else:
                query = action.get("query", "").strip()
                if not query:
                    raise ValueError("missing action query")
                requested = action.get("doc_ids") or None
                if action_type == "search_in_docs" and not requested:
                    requested = await deps.resolve_titles(action.get("titles", ()), category=scope)
                hits = await deps.search(query, top_k=top_k, category=scope, doc_ids=requested)
        except (ModelRequestError, ModelNotRegisteredError):
            error_code = "model_request_error"
        except ModelGatewayError:
            error_code, retryable = "embedding_unavailable", True
        except KnowledgeStoreUnavailableError:
            error_code, retryable = "tool_connection_error", True
        except ValueError:
            error_code = "invalid_action_params"
    return {
        "ok": bool(hits),
        "hits": hits,
        "documents": documents,
        "error_code": error_code,
        "retryable": retryable,
    }


def action_key(action: dict[str, Any]) -> str | None:
    if not _valid_field_types(action):
        return None
    return repr(
        (
            action.get("type"),
            action.get("query", "").strip(),
            action.get("category", ""),
            action.get("titles", ()),
            action.get("title_keywords", ()),
            action.get("doc_ids", ()),
        )
    )
