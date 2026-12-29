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
from nexa.l4_capabilities.tools import ToolExecutor, ToolRegistry
from nexa.x1_governance.audit.service import AuditService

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


@pytest.mark.parametrize(
    ("outcome", "audit_result"), [("ok", "ok"), ("error", "error"), ("cancelled", "error")]
)
async def test_tool_audit_survives_cancellation_while_insert_is_locked(
    configured, offline_models, outcome, audit_result
):
    offline_models(OfflineProvider("standard"))
    url = configured.database_url
    async with _browsers(configured) as (app, employee, _):
        _tool_policy(url, "allow")
        container = app.state.nexa_container
        cookie = employee.inner.cookies[configured.cookie_name]
        ctx = await app.state.governance.issue_context(cookie, request_id="tool-audit-lock")
        name = "kb_list_documents"
        entered = asyncio.Event()

        async def handler(ctx, args):
            entered.set()
            if outcome == "cancelled":
                await asyncio.Future()
            if outcome == "error":
                raise RuntimeError("handler failed")
            return {"documents": []}

        registry = ToolRegistry()
        registry.register(container.tool_registry.get(name).spec, handler)
        executor = ToolExecutor(
            registry, container.policy_engine, AuditService(container.audit_log)
        )
        async with await psycopg.AsyncConnection.connect(url, autocommit=True) as conn:
            task = None
            try:
                async with asyncio.timeout(8), conn.transaction():
                    await conn.execute("LOCK TABLE control.audit_logs IN SHARE MODE")
                    task = asyncio.create_task(executor.execute(ctx, name, {}))
                    await entered.wait()
                    if outcome == "cancelled":
                        task.cancel()
                    while True:
                        waiting = await (
                            await conn.execute(
                                """SELECT 1 FROM pg_locks
                                   WHERE database=(SELECT oid FROM pg_database
                                                  WHERE datname=current_database())
                                     AND relation='control.audit_logs'::regclass
                                     AND mode='RowExclusiveLock' AND NOT granted"""
                            )
                        ).fetchone()
                        if waiting:
                            break
                        await asyncio.sleep(0.02)
                    task.cancel()
                    await asyncio.sleep(0)
                    task.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await asyncio.wait_for(task, timeout=5)
            finally:
                if task is not None:
                    task.cancel()
                    await asyncio.gather(task, return_exceptions=True)

            rows = await (
                await conn.execute(
                    """SELECT result FROM control.audit_logs
                       WHERE tenant_id=%s AND request_id=%s AND action=%s""",
                    (TENANT, ctx.request_id, f"tool:execute:{name}"),
                )
            ).fetchall()
        assert rows == [(audit_result,)]
