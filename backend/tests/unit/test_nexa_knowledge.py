from dataclasses import replace
from datetime import UTC, datetime, timedelta
from unittest.mock import AsyncMock, Mock

import pytest

from nexa.contracts.errors import AuthorizationError, ModelUnavailableError
from nexa.contracts.model import EmbedResponse, RerankHit, RerankResponse, Usage
from nexa.contracts.security import PrincipalKind, SecurityContext
from nexa.l3_scenarios.kernel.budget import BudgetExceeded, BudgetLimits, BudgetTracker
from nexa.l4_capabilities.knowledge.service import KnowledgeService


@pytest.fixture
def ctx():
    now = datetime.now(UTC)
    return SecurityContext(
        "tenant",
        "one",
        "one",
        frozenset(),
        frozenset(),
        frozenset({"kb"}),
        "req",
        now,
        now + timedelta(minutes=1),
    )


@pytest.fixture
def dependencies():
    reader, policy, gateway, audit = AsyncMock(), AsyncMock(), AsyncMock(), AsyncMock()
    policy.authorize.return_value = True
    gateway.aembed.return_value = EmbedResponse(((1.0, 0.0),), "embed")
    reader.retrieve.return_value = [
        {"doc_id": "a", "chunk_id": "1", "title": "A", "text": "first"},
        {"doc_id": "b", "chunk_id": "2", "title": "B", "text": "second"},
    ]
    reader.documents.return_value = [
        {"doc_id": "a", "title": "制度附录", "category": "policy"},
        {"doc_id": "b", "title": "制度", "category": "policy"},
    ]
    service = KnowledgeService(
        reader,
        policy,
        gateway,
        tenant_id="tenant",
        kb_id="kb",
        embedding_model="embed",
        embedding_dim=2,
        rerank_model="rank",
        audit=audit,
    )
    return service, reader, policy, gateway, audit


@pytest.mark.parametrize(
    "denied", ["tenant", "empty", "mixed", "version", "unknown_version_key", "policy"]
)
@pytest.mark.parametrize("operation", ["search", "list_documents", "resolve_titles"])
async def test_denied_scope_opens_no_read_path(ctx, dependencies, operation, denied):
    service, reader, policy, gateway, audit = dependencies
    kb_ids = ()
    versions = None
    if denied == "tenant":
        ctx = replace(ctx, tenant_id="other")
    elif denied == "empty":
        ctx = replace(ctx, allowed_kb_ids=frozenset())
    elif denied == "mixed":
        kb_ids = ("kb", "unknown")
    elif denied == "version":
        versions = {"default": "v2"}
    elif denied == "unknown_version_key":
        versions = {"unknown": "v1"}
    else:
        policy.authorize.return_value = False
    args = {"search": ("query",), "resolve_titles": (["制度"],), "list_documents": ()}
    with pytest.raises(AuthorizationError):
        await getattr(service, operation)(ctx, kb_ids, *args[operation], index_versions=versions)
    reader.retrieve.assert_not_awaited()
    reader.documents.assert_not_awaited()
    gateway.aembed.assert_not_awaited()
    audit.append.assert_not_awaited()


@pytest.mark.parametrize("mode", ["dense", "sparse", "hybrid"])
@pytest.mark.parametrize("degraded", [False, True])
async def test_search_passes_filters_and_rerank_audits_only_delivered_hits(
    ctx, dependencies, mode, degraded
):
    service, reader, policy, gateway, audit = dependencies
    if degraded:
        gateway.arerank.side_effect = ModelUnavailableError("unavailable")
    else:
        gateway.arerank.return_value = RerankResponse((RerankHit(1, 0.9),), "rank")
    results = await service.search(
        ctx,
        (),
        "query",
        {"default": "v1"},
        1,
        mode=mode,
        category="policy",
        doc_ids=("a", "b"),
        run_id="run",
    )
    policy.authorize.assert_awaited_once_with(ctx, "kb:read", "kb:kb", {"kb_id": "kb"})
    expected_embedding = None if mode == "sparse" else (1.0, 0.0)
    reader.retrieve.assert_awaited_once_with(
        "query", 20, mode=mode, embedding=expected_embedding, category="policy", doc_ids=("a", "b")
    )
    assert gateway.aembed.await_count == int(mode != "sparse")
    assert gateway.arerank.await_args.args[0].run_id == "run"
    (result,) = results
    assert result["doc_id"] == ("a" if degraded else "b")
    assert result.get("rerank_degraded", False) is degraded
    assert audit.append.await_args.args[-1]["document_ids"] == [result["doc_id"]]


async def test_title_matching_prefers_exact_and_reauthorizes_each_operation(ctx, dependencies):
    service, reader, policy, _, audit = dependencies
    assert await service.resolve_titles(ctx, ("kb",), ["制度"], category="policy") == ["b"]
    assert audit.append.await_args.args[-1]["document_ids"] == ["b"]
    policy.authorize.return_value = False
    with pytest.raises(AuthorizationError):
        await service.list_documents(ctx, ("kb",), category="policy", doc_ids=["a"])
    reader.documents.assert_awaited_once_with(category="policy", doc_ids=None)


@pytest.mark.parametrize(
    ("calls", "tokens", "expected_calls", "expected_tokens", "error"),
    [
        (0, 20, 0, 0, "max_model_calls"),
        (1, 20, 1, 4, "max_model_calls"),
        (2, 4, 1, 4, "max_total_tokens"),
        (2, 7, 2, 8, "max_total_tokens"),
        (2, 8, 2, 8, None),
    ],
)
async def test_search_model_budget_with_gateway_port(
    ctx, dependencies, calls, tokens, expected_calls, expected_tokens, error
):
    service, _, _, gateway, audit = dependencies
    budget = BudgetTracker(BudgetLimits(max_model_calls=calls, max_total_tokens=tokens))
    gateway.aembed.return_value = EmbedResponse(((1.0, 0.0),), "embed", usage=Usage(total_tokens=4))
    gateway.arerank.return_value = RerankResponse(
        (RerankHit(0, 0.9),), "rank", usage=Usage(prompt_tokens=4)
    )
    if error is None:
        assert await service.search(ctx, (), "query", model_budget=budget)
        audit.append.assert_awaited_once()
    else:
        with pytest.raises(BudgetExceeded, match=error):
            await service.search(ctx, (), "query", model_budget=budget)
        audit.append.assert_not_awaited()
    assert gateway.aembed.await_count == int(expected_calls >= 1)
    assert gateway.arerank.await_count == int(expected_calls == 2)
    assert budget.model_calls == expected_calls
    assert budget.total_tokens == expected_tokens


def _delivery_hit(**overrides):
    hit = {
        "doc_id": "a",
        "chunk_id": "chunk-1",
        "chunk_index": 0,
        "title": "制度附录",
        "category": "policy",
        "text": "first",
        "metadata": {"page": 2},
        "evidence_scope": {"category": "", "doc_ids": None},
    }
    hit.update(overrides)
    return hit


def _locked_chunk(**overrides):
    chunk = {
        "chunk_id": "chunk-1",
        "doc_id": "a",
        "text": "first",
        "page": 2,
        "chunk_index": 0,
    }
    chunk.update(overrides)
    return chunk


@pytest.mark.parametrize(
    "chunks",
    [
        [],
        [_locked_chunk(text="rewritten")],
        [_locked_chunk(page=9)],
    ],
)
async def test_confirm_delivery_rejects_missing_or_changed_chunks(ctx, dependencies, chunks):
    service, reader, _, _, audit = dependencies
    reader.lock_documents.return_value = [
        {"doc_id": "a", "title": "制度附录", "category": "policy"}
    ]
    reader.lock_chunks.return_value = chunks
    assert (
        await service.confirm_delivery(
            ctx,
            (),
            [_delivery_hit()],
            index_versions={"default": "v1"},
            run_id="run",
            cited_chunk_ids=["chunk-1"],
        )
        == []
    )
    reader.lock_chunks.assert_awaited_once_with(["chunk-1"])
    audit.append.assert_not_awaited()


async def test_confirm_delivery_reloads_latest_principal_permissions(ctx, dependencies):
    service, reader, policy, _, audit = dependencies
    control = AsyncMock()
    service._control_store = control
    reader.lock_documents.return_value = [
        {"doc_id": "a", "title": "制度附录", "category": "policy"}
    ]
    reader.lock_chunks.return_value = [_locked_chunk()]
    control.get_principal.return_value = Mock(
        status="active",
        principal_kind=PrincipalKind.USER,
        roles=frozenset(),
        scopes=frozenset(),
        allowed_kb_ids=frozenset(),
    )
    with pytest.raises(AuthorizationError):
        await service.confirm_delivery(
            ctx,
            (),
            [_delivery_hit()],
            index_versions={"default": "v1"},
            run_id="run",
            cited_chunk_ids=["chunk-1"],
        )
    control.get_principal.assert_awaited_once_with("tenant", "one")
    policy.authorize.assert_not_awaited()
    reader.lock_documents.assert_not_awaited()
    audit.append.assert_not_awaited()

    control.get_principal.return_value = Mock(
        status="disabled",
        principal_kind=PrincipalKind.USER,
        roles=frozenset(),
        scopes=frozenset(),
        allowed_kb_ids=frozenset({"kb"}),
    )
    with pytest.raises(AuthorizationError):
        await service.confirm_delivery(
            ctx,
            (),
            [_delivery_hit()],
            index_versions={"default": "v1"},
            run_id="run",
            cited_chunk_ids=["chunk-1"],
        )


async def test_confirm_delivery_audits_when_locked_chunks_still_match(ctx, dependencies):
    service, reader, _, _, audit = dependencies
    reader.lock_documents.return_value = [
        {"doc_id": "a", "title": "制度附录", "category": "policy"}
    ]
    reader.lock_chunks.return_value = [_locked_chunk()]
    valid = await service.confirm_delivery(
        ctx,
        (),
        [_delivery_hit()],
        index_versions={"default": "v1"},
        run_id="run",
        cited_chunk_ids=["chunk-1"],
    )
    assert [hit["chunk_id"] for hit in valid] == ["chunk-1"]
    audit.append.assert_awaited_once()
