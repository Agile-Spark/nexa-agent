import asyncio

import psycopg
import pytest
from psycopg.types.json import Jsonb
from tests.integration.test_nexa_knowledge_qa import (
    DOC,
    KB,
    PASSAGE,
    QUESTION,
    TITLE,
    OfflineProvider,
    _grant,
    _seed_docs,
)
from tests.integration.test_nexa_knowledge_qa import configured as configured
from tests.integration.test_nexa_knowledge_qa import offline_models as offline_models
from tests.integration.test_runs_api_and_sse import TENANT, _browsers

from nexa.contracts.errors import AuthorizationError

pytestmark = pytest.mark.integration


def _tool_policy(url, effect):
    with psycopg.connect(url) as conn:
        rules = conn.execute(
            "SELECT rules_jsonb FROM control.policies WHERE tenant_id=%s AND active", (TENANT,)
        ).fetchone()[0]
        for name in ("kb_search_passages", "kb_list_documents"):
            rules["rules"].append(
                {
                    "effect": effect,
                    "roles": ["*"],
                    "actions": [f"tool:execute:{name}"],
                    "resources": [f"tool:{name}"],
                    "conditions": {"equals": {"required_scopes": ["kb:read"]}},
                }
            )
        conn.execute(
            "UPDATE control.policies SET rules_jsonb=%s WHERE tenant_id=%s AND active",
            (Jsonb(rules), TENANT),
        )


async def test_builtin_tools_use_realtime_policy_and_audit(configured, offline_models):
    offline_models(OfflineProvider("standard"))
    await asyncio.to_thread(_seed_docs, configured, [(DOC, TITLE, "travel", PASSAGE, 1)])
    url = configured.database_url
    async with _browsers(configured) as (app, employee, _):
        _grant(url)
        cookie = employee.inner.cookies[configured.cookie_name]
        ctx = await app.state.governance.issue_context(cookie, request_id="tools-test")
        executor = app.state.nexa_container.tool_executor
        registry = app.state.nexa_container.tool_registry
        assert [
            (t.name, t.version, t.approval_policy, t.required_scopes)
            for t in registry.list_specs("read")
        ] == [
            ("kb_search_passages", "1", "never", ("kb:read",)),
            ("kb_list_documents", "1", "never", ("kb:read",)),
        ]
        args = {"query": QUESTION, "kb_ids": [KB], "top_k": 1}
        with pytest.raises(AuthorizationError):
            await executor.execute(ctx, "kb_search_passages", args)
        _tool_policy(url, "allow")
        assert (await executor.execute(ctx, "kb_search_passages", args))["hits"][0][
            "text"
        ] == PASSAGE
        assert (
            await executor.execute(
                ctx, "kb_list_documents", {"title_keywords": ["差旅"], "category": "travel"}
            )
        )["documents"][0]["doc_id"] == DOC
        with pytest.raises(AuthorizationError):
            await executor.execute(ctx, "kb_search_passages", {**args, "kb_ids": ["other"]})
        _tool_policy(url, "deny")
        with pytest.raises(AuthorizationError):
            await executor.execute(ctx, "kb_list_documents", {})
        with psycopg.connect(url) as conn:
            audits = conn.execute(
                """SELECT target,result,payload_jsonb FROM control.audit_logs
                   WHERE tenant_id=%s AND principal_id=%s AND request_id=%s
                     AND action LIKE 'tool:execute:%%' ORDER BY created_at""",
                (TENANT, ctx.principal_id, ctx.request_id),
            ).fetchall()
        assert [(target, result) for target, result, _ in audits] == [
            ("tool:kb_search_passages", "denied"),
            ("tool:kb_search_passages", "ok"),
            ("tool:kb_list_documents", "ok"),
            ("tool:kb_search_passages", "error"),
            ("tool:kb_list_documents", "denied"),
        ]
        assert all(
            payload["tool_version"] == "1" and "query" not in payload for _, _, payload in audits
        )
