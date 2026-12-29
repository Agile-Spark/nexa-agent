from collections.abc import Sequence
from dataclasses import dataclass
from typing import Any

from nexa.contracts.errors import AuthorizationError, ModelTimeoutError, ModelUnavailableError
from nexa.contracts.model import ChatRequest, ChatResponse, Usage
from nexa.contracts.ports.knowledge import KnowledgeIndexPort, SearchMode
from nexa.contracts.ports.model_gateway import ModelGatewayPort, observe_chat_attempts
from nexa.contracts.run import ScenarioRunContext
from nexa.l3_scenarios.catalog.knowledge_qa.messages import PromptMessage as ChatMessage
from nexa.l3_scenarios.kernel.budget import BudgetTracker


@dataclass(frozen=True, slots=True)
class KnowledgeQAExecution:
    ctx: ScenarioRunContext
    knowledge: KnowledgeIndexPort | None
    model_gateway: ModelGatewayPort | None
    budget: BudgetTracker
    kb_ids: tuple[str, ...]
    model: str
    evidence_threshold: float
    judge_timeout_seconds: float
    high_risk_keywords: tuple[str, ...]

    async def complete(
        self,
        messages: Sequence[ChatMessage],
        *,
        temperature: float,
        max_tokens: int | None = None,
        timeout: float | None = None,
    ) -> ChatResponse:
        gateway = self.model_gateway
        if gateway is None:
            raise ModelUnavailableError("knowledge chat model is not configured")
        self.budget.model_call()
        observed = False

        def record(usage: Usage) -> None:
            nonlocal observed
            observed = True
            self.budget.record_usage(usage)

        def remaining_tokens() -> int:
            remaining = self.budget.remaining_tokens()
            return min(remaining, max_tokens) if max_tokens is not None else remaining

        def on_attempt() -> None:
            # The initial call was reserved for gateways that do not emit attempt callbacks.
            if observed:
                self.budget.model_call()

        remaining = self.budget.remaining_seconds()
        request = ChatRequest(
            self.model,
            tuple({"role": message.role, "content": message.content} for message in messages),
            temperature=temperature,
            max_tokens=remaining_tokens(),
            run_id=self.ctx.run_id,
            timeout=min(timeout, remaining) if timeout is not None else remaining,
        )
        with observe_chat_attempts(
            request, record, before_attempt=remaining_tokens, on_attempt=on_attempt
        ):
            try:
                result = await self.budget.wait(lambda: gateway.acomplete(request))
            except ModelTimeoutError:
                self.budget.remaining_seconds()
                raise
        if not observed:
            self.budget.record_usage(result.usage)
        return result

    def _reader(self) -> KnowledgeIndexPort:
        self.budget.tool_call()
        if self.knowledge is None:
            raise AuthorizationError("knowledge index is not accessible")
        return self.knowledge

    async def search(
        self,
        query: str,
        *,
        top_k: int,
        category: str = "",
        doc_ids: Sequence[str] | None = None,
        mode: SearchMode = "hybrid",
    ) -> list[dict[str, Any]]:
        reader = self._reader()
        hits = await self.budget.wait(
            lambda: reader.search(
                self.ctx.security,
                self.kb_ids,
                query,
                self.ctx.snapshot.index_versions,
                top_k,
                category=category,
                doc_ids=doc_ids,
                mode=mode,
                run_id=self.ctx.run_id,
                model_budget=self.budget,
            )
        )
        scope = {"category": category, "doc_ids": list(doc_ids) if doc_ids is not None else None}
        return [{**hit, "evidence_scope": scope} for hit in hits]

    async def recheck_evidence(
        self, hits: list[dict[str, Any]], *, cited_chunk_ids: Sequence[str] = ()
    ) -> list[dict[str, Any]]:
        if not hits:
            return []
        reader = self.knowledge
        if reader is None:
            raise AuthorizationError("knowledge index is not accessible")
        rows = await self.budget.wait(
            lambda: reader.recheck_evidence(
                self.ctx.security,
                self.kb_ids,
                hits,
                index_versions=self.ctx.snapshot.index_versions,
                run_id=self.ctx.run_id,
                cited_chunk_ids=cited_chunk_ids,
            )
        )
        return [dict(row) for row in rows]

    async def documents(
        self, *, category: str, title_keywords: Sequence[str]
    ) -> list[dict[str, Any]]:
        reader = self._reader()
        rows = await self.budget.wait(
            lambda: reader.list_documents(
                self.ctx.security,
                self.kb_ids,
                category=category,
                title_keywords=title_keywords,
                index_versions=self.ctx.snapshot.index_versions,
                run_id=self.ctx.run_id,
            )
        )
        return [dict(row) for row in rows]

    async def resolve_titles(self, titles: Sequence[str], *, category: str) -> Sequence[str]:
        reader = self._reader()
        return await self.budget.wait(
            lambda: reader.resolve_titles(
                self.ctx.security,
                self.kb_ids,
                titles,
                category=category,
                index_versions=self.ctx.snapshot.index_versions,
                run_id=self.ctx.run_id,
            )
        )
