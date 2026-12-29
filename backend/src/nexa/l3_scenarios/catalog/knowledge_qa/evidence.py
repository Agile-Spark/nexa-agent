"""把检索命中组装成带引用编号的上下文，并产出对应的引用列表。"""

from __future__ import annotations

from collections.abc import Iterable
from typing import Any

MAX_CONTEXT_CHARS = 6000


def merge_evidence(hits: Iterable[dict[str, Any]]) -> list[dict[str, Any]]:
    merged: dict[str, dict[str, Any]] = {}
    for hit in hits:
        chunk_id = hit["chunk_id"]
        if chunk_id not in merged:
            merged[chunk_id] = hit
            continue
        previous = merged[chunk_id]
        scopes = list(previous.get("evidence_scopes") or [previous["evidence_scope"]])
        for scope in hit.get("evidence_scopes") or [hit["evidence_scope"]]:
            if scope not in scopes:
                scopes.append(scope)
        merged[chunk_id] = {**previous, "evidence_scopes": scopes}
    return list(merged.values())


def _label(hit: dict[str, Any]) -> str:
    metadata = hit.get("metadata") or {}
    label = f"《{hit['title']}》"
    if metadata.get("article_no"):
        label += f" {metadata['article_no']}"
    if metadata.get("page"):
        label += f"（第 {metadata['page']} 页）"
    return label


def assemble_context(
    hits: list[dict[str, Any]], max_chars: int = MAX_CONTEXT_CHARS
) -> tuple[str, list[dict[str, Any]]]:
    """按顺序编号 [1]、[2]…，累计字数超过 max_chars 就停（至少保留 1 条，单条过长则截断）。

    返回 (context, citations)。citations[i]["index"] 就是上下文里的编号，答案里的 [n] 指向它。
    """
    parts: list[str] = []
    citations: list[dict[str, Any]] = []
    used = 0
    for hit in hits:
        number = len(citations) + 1
        body = str(hit["text"]).strip()
        block = f"[{number}] {_label(hit)}\n{body}"
        if citations and used + len(block) > max_chars:
            break
        if len(block) > max_chars:
            body = body[: max(max_chars - len(_label(hit)) - 16, 0)] + "…"
            block = f"[{number}] {_label(hit)}\n{body}"
        metadata = hit.get("metadata") or {}
        parts.append(block)
        used += len(block)
        citations.append(
            {
                "index": number,
                "chunk_id": hit["chunk_id"],
                "doc_id": hit["doc_id"],
                "title": hit["title"],
                "category": hit.get("category", ""),
                "article_no": metadata.get("article_no", ""),
                "page": metadata.get("page"),
                "score": round(float(hit.get("score") or 0.0), 4),
                "text": body,
            }
        )
    return "\n\n".join(parts), citations


def extractive_fallback(citations: list[dict[str, Any]], header: str, limit: int = 3) -> str:
    """答案始终过不了校验时的兜底：直接列出最相关的条文原文，每条带 [编号]。"""
    lines = [header]
    for citation in citations[:limit]:
        snippet = " ".join(str(citation["text"]).split())
        if len(snippet) > 160:
            snippet = snippet[:160] + "…"
        place = f"《{citation['title']}》"
        if citation.get("article_no"):
            place += f" {citation['article_no']}"
        lines.append(f"- {place}：{snippet} [{citation['index']}]")
    return "\n".join(lines)
