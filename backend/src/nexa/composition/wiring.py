# ruff: noqa: E501,E701,E702,E401,E402,F401,F403,F405,I001
from __future__ import annotations

import functools
import sys
import types
from collections.abc import Mapping, Sequence, Set as AbstractSet
from dataclasses import fields, is_dataclass, replace
from enum import Enum
from pathlib import Path
from typing import Any

from langgraph.checkpoint.postgres.aio import AsyncPostgresSaver
from psycopg.rows import dict_row
from psycopg_pool import AsyncConnectionPool

from ..contracts.errors import ModelRequestError, ReplayBlocked
from ..contracts.model import ModelDeploymentSpec
from ..contracts.ports.model_gateway import ModelGatewayPort, RunLedgerHook
from ..contracts.run import Scenario
from ..l5_model_gateway import ModelGateway, ModelHook, ModelRouter
from ..l3_scenarios.catalog.business_ops import BusinessOpsScenario
from ..l3_scenarios.catalog.general_chat import GeneralChatScenario
from ..l3_scenarios.catalog.knowledge_qa import KnowledgeQAScenario
from ..l4_capabilities.knowledge.service import KnowledgeService
from ..l4_capabilities.tools import (
    ToolExecutor,
    ToolRegistry,
    register_business_write_tools,
    register_knowledge_tools,
)
from ..x1_governance.audit.service import AuditService
from ..l3_scenarios.controlled import ControlledScenario
from ..l6_adapters.checkpointer import DeferredPostgresSaver
from ..l6_adapters.queue.procrastinate_queue import ProcrastinateJobQueue
from .worker_runtime import WORKER_CONCURRENCY, WorkerRuntime

from ..l6_adapters.db.alembic_runner import require_alembic_head as require_alembic_head
from ..l6_adapters.db.baseline import verify_db_baseline as verify_db_baseline
from ..l6_adapters.repositories.control_repo import PostgresControlRepository
from ..l6_adapters.repositories.model_ledger import PostgresModelRunLedger
from ..l6_adapters.connectors import FaultInjectableTicketConnector
from ..l6_adapters.repositories.operation_ledger_repo import PostgresOperationLedgerRepository
from ..l6_adapters.repositories.run_repo import PostgresRunRepository
from ..l2_application.admin import KBService, ReleaseService
from ..l2_application.execution import EventRelay, LeaseSweeper, RunService, SessionService
from ..x1_governance.api import X1GovernanceFacade
from ..x1_governance.identity.clock import Clock
from ..x1_governance.policy.engine import PolicyEngine
from .container import (
    AppContainer,
    NoOpAuditLogPort,
    PlaceholderReadPort,
    PlaceholderWritePort,
    ReplayBlockedWritePort,
)
from .settings import NexaSettings, RuntimeRole

_LEGACY_DATA_TENANT_ID = "default"  # Alembic 0003 imports unscoped legacy rows here.


def build_model_gateway(
    settings: NexaSettings,
    *,
    ledger_hook: RunLedgerHook | None = None,
    hooks: Sequence[ModelHook] = (),
    disable_ledger: bool = False,
) -> ModelGatewayPort | None:
    if not settings.model_config_path:
        return None
    if disable_ledger:
        ledger_hook = None
    elif ledger_hook is None and settings.database_url:
        ledger_hook = PostgresModelRunLedger(settings.database_url)
    from ..l6_adapters.model_runtime import (
        LiteLLMModelProvider,
        LocalBgeM3Config,
        LocalBgeM3Embedder,
        load_model_config,
    )

    config = load_model_config(settings.model_config_path)
    local_embedder = None
    deployments = config.router.deployments
    if settings.embedding_provider not in {"local", "litellm"}:
        raise ModelRequestError("Unsupported embedding provider")
    if settings.embedding_provider == "local" and any(
        spec.logical_model == settings.embedding_model
        and spec.capability == "embedding"
        and spec.provider != "local"
        for spec in deployments
    ):
        raise ModelRequestError(
            f"Local embedding model {settings.embedding_model!r} also has a remote deployment"
        )
    if settings.embedding_provider == "local" or any(
        spec.provider == "local" and spec.capability == "embedding" for spec in deployments
    ):
        local_embedder = LocalBgeM3Embedder(
            LocalBgeM3Config(
                model_name=settings.embedding_model,
                model_dir=Path(settings.local_embedding_model_dir)
                if settings.local_embedding_model_dir
                else None,
                device=settings.local_embedding_device,
                dim=settings.local_embedding_dim,
                batch_size=settings.local_embedding_batch_size,
            )
        )
    if settings.embedding_provider == "local" and not any(
        spec.logical_model == settings.embedding_model and spec.capability == "embedding"
        for spec in deployments
    ):
        deployment_id = f"{settings.embedding_model}#local"
        if any(spec.deployment_id == deployment_id for spec in deployments):
            raise ModelRequestError("Local embedding deployment_id is already registered")
        local = ModelDeploymentSpec(
            deployment_id, settings.embedding_model, "local", settings.embedding_model, "embedding"
        )
        config = replace(config, router=replace(config.router, deployments=(*deployments, local)))
    return ModelGateway(
        LiteLLMModelProvider(config, local_embedder=local_embedder),
        ModelRouter(
            config.router,
            local_embedding_model=settings.embedding_model
            if settings.embedding_provider == "local"
            else None,
        ),
        ledger_hook=ledger_hook,
        hooks=hooks,
    )


def build_container(
    role: RuntimeRole,
    settings: NexaSettings | None = None,
    *,
    clock: Clock | None = None,
    legacy_schema: str | None = None,
    chat_schema: str | None = None,
    scenario_registry: Mapping[str, Mapping[str, Scenario]] | None = None,
    biz_write=None,
) -> AppContainer:
    settings = settings or NexaSettings.from_env()
    if legacy_schema is not None:
        settings = replace(settings, default_tenant_id=_LEGACY_DATA_TENANT_ID)
    replay = role == "offline_replay"
    if replay and biz_write is not None and type(biz_write) is not ReplayBlockedWritePort:
        raise ReplayBlocked("offline replay refuses live write connectors")
    # Existing tests monkeypatch build_model_gateway(settings); only replay needs the extra flag.
    model_gateway = (
        build_model_gateway(settings, disable_ledger=True)
        if role == "offline_replay"
        else build_model_gateway(settings)
    )
    store = policy = governance = None
    audit_log = NoOpAuditLogPort() if replay else None
    if settings.database_url:
        store = PostgresControlRepository(
            settings.database_url,
            legacy_schema=legacy_schema,
            default_tenant_id=settings.default_tenant_id,
            read_only=replay,
        )
        policy = PolicyEngine(store, clock=clock)
        governance = X1GovernanceFacade(
            store,
            policy,
            store,
            default_tenant_id=settings.default_tenant_id,
            legacy_user_ids=legacy_schema is not None,
            clock=clock,
        )
        if not replay:
            audit_log = store
    knowledge = None
    release_service = kb_service = None
    run_store = job_queue = session_service = run_service = event_relay = lease_sweeper = (
        worker_runtime
    ) = pool = None
    operation_ledger = None
    write_port = (
        ReplayBlockedWritePort()
        if replay
        else (
            biz_write
            if biz_write is not None
            else FaultInjectableTicketConnector(missing_as_not_accepted=False)
        )
    )
    tool_registry = ToolRegistry()
    register_knowledge_tools(tool_registry, None)
    tool_executor = None
    if settings.database_url and role in {"api", "worker", "offline_replay"}:
        settings.validate_runtime()
        if not replay:
            job_queue = ProcrastinateJobQueue.with_connection(settings.database_url)
        pool_options = "-c search_path=runtime,public"
        if replay:
            pool_options = f"{pool_options} -c default_transaction_read_only=on"
        pool = AsyncConnectionPool(
            settings.database_url,
            open=False,
            min_size=1,
            # Leave room for lease renewal while each job holds a connection.
            max_size=2 * WORKER_CONCURRENCY if role == "worker" else 1,
            timeout=3,
            kwargs={"row_factory": dict_row, "options": pool_options},
        )
        saver = DeferredPostgresSaver(pool)
        run_store = PostgresRunRepository(
            settings.database_url,
            saver=saver,
            job_queue=job_queue,
            pool=pool,
            chat_schema=chat_schema,
            chat_tenant_id=settings.default_tenant_id,
        )
        operation_ledger = PostgresOperationLedgerRepository(
            settings.database_url, pool=pool, read_only=replay
        )
        session_service = SessionService(run_store)
        event_relay = EventRelay(run_store, max_attempts=settings.event_relay_max_attempts)
        if settings.knowledge_schema:
            from ..l6_adapters.knowledge.legacy import LegacyKnowledgeReader

            assert policy is not None and store is not None
            assert settings.knowledge_tenant_id and settings.knowledge_kb_id
            knowledge = KnowledgeService(
                LegacyKnowledgeReader(
                    settings.database_url,
                    settings.knowledge_schema,
                    model_name="BAAI/bge-m3",
                    dim=settings.local_embedding_dim,
                ),
                policy,
                model_gateway,
                tenant_id=settings.knowledge_tenant_id,
                kb_id=settings.knowledge_kb_id,
                embedding_model=settings.embedding_model,
                embedding_dim=settings.local_embedding_dim,
                rerank_model=settings.knowledge_rerank_model,
                audit=None if replay else AuditService(store),
                control_store=store,
            )
        tool_registry = ToolRegistry()
        register_knowledge_tools(tool_registry, knowledge)
        register_business_write_tools(tool_registry, write_port)
        tool_audit = AuditService(audit_log) if replay and audit_log is not None else None
        if policy and store:
            tool_executor = ToolExecutor(
                tool_registry,
                policy,
                tool_audit if replay else AuditService(store),
                operation_ledger=operation_ledger,
            )
        if scenario_registry is None:
            scenarios = (
                ControlledScenario(saver),
                GeneralChatScenario(model_gateway, saver, model=settings.chat_model),
                KnowledgeQAScenario(knowledge, model_gateway, saver, model=settings.chat_model),
                BusinessOpsScenario(tool_executor, saver),
            )
            scenario_registry = {
                scenario.scene_id: {scenario.scene_version: scenario} for scenario in scenarios
            }
        elif replay:
            _reject_live_bound_scenarios(scenario_registry)
        run_service = RunService(
            run_store,
            session_service,
            event_relay,
            scenario_registry=scenario_registry,
            lease_ttl_seconds=settings.run_lease_ttl_seconds,
            control_store=store,
            default_kb_id=settings.knowledge_kb_id,
            offline_replay=replay,
            audit_log=None if replay else store,
        )
        assert store is not None and policy is not None
        if not replay:
            release_service = ReleaseService(store, run_store, policy, store)
            kb_service = KBService(
                store, run_store, policy, store, default_kb_id=settings.knowledge_kb_id
            )
        if role == "worker":
            lease_sweeper = LeaseSweeper(
                run_store,
                job_queue,
                stalled_worker_timeout=settings.stalled_worker_timeout_seconds,
            )
            worker_runtime = WorkerRuntime(
                job_queue, pool, run_service, lease_sweeper, event_relay, settings
            )
    if tool_executor is None:
        tool_registry = ToolRegistry()
        register_knowledge_tools(tool_registry, knowledge)
        register_business_write_tools(tool_registry, write_port)
        tool_audit = AuditService(audit_log) if replay and audit_log is not None else None
        if policy and store:
            tool_executor = ToolExecutor(
                tool_registry,
                policy,
                tool_audit if replay else AuditService(store),
                operation_ledger=operation_ledger,
            )
    return AppContainer(
        role,
        settings,
        PlaceholderReadPort(),
        write_port,
        knowledge=knowledge,
        model_gateway=model_gateway,
        control_store=store,
        policy_engine=policy,
        audit_log=audit_log if replay else store,
        governance=governance,
        run_store=run_store,
        event_stream=run_store,
        job_queue=job_queue,
        session_service=session_service,
        run_service=run_service,
        release_service=release_service,
        kb_service=kb_service,
        event_relay=event_relay,
        lease_sweeper=lease_sweeper,
        worker_runtime=worker_runtime,
        run_pool=pool,
        chat_compat=run_store.chat_compat if run_store else None,
        operation_ledger=operation_ledger,
        tool_registry=tool_registry,
        tool_executor=tool_executor,
    )


def wire_api(settings=None, *, clock=None, legacy_schema=None, chat_schema=None):
    return build_container(
        "api", settings, clock=clock, legacy_schema=legacy_schema, chat_schema=chat_schema
    )


def wire_worker(settings=None, *, scenario_registry=None, biz_write=None):
    return build_container(
        "worker", settings, scenario_registry=scenario_registry, biz_write=biz_write
    )


def wire_cli(settings=None):
    return build_container("cli", settings)


def wire_offline_replay(settings=None, *, scenario_registry=None, biz_write=None):
    return build_container(
        "offline_replay", settings, scenario_registry=scenario_registry, biz_write=biz_write
    )


_LIVE_WALK_SKIP_MODULES = (
    "langgraph",
    "langchain",
    "langchain_core",
    "pydantic",
    "litellm",
    "openai",
    "httpx",
    "psycopg",
    "psycopg_pool",
)
_MISSING = object()
_SKIP_SLOT_NAMES = frozenset({"__dict__", "__weakref__"})
_READ_ONLY_TX_OPTION = "default_transaction_read_only=on"
_PURE_CLASS_METADATA = (str, bytes, bytearray, int, float, bool, type(None), type)
_ATOMIC_CONTAINERS = (str, bytes, bytearray, memoryview)
_SKIP_CLASS_DESCRIPTORS = (
    types.MemberDescriptorType,
    types.GetSetDescriptorType,
    types.WrapperDescriptorType,
    types.MethodDescriptorType,
    types.BuiltinFunctionType,
    types.BuiltinMethodType,
    types.ClassMethodDescriptorType,
    types.MethodWrapperType,
)


def _slot_values(obj: Any) -> tuple[Any, ...]:
    values: list[Any] = []
    owner = type(obj)
    for base in getattr(owner, "__mro__", ()):
        mapping = getattr(base, "__dict__", None)
        if mapping is None or "__slots__" not in mapping:
            continue
        for name, descriptor in tuple(mapping.items()):
            if name in _SKIP_SLOT_NAMES or type(descriptor) is not types.MemberDescriptorType:
                continue
            if getattr(descriptor, "__objclass__", None) is not base:
                continue
            try:
                values.append(descriptor.__get__(obj, owner))
            except AttributeError:
                continue
    return tuple(values)


def _skip_scanned_class(cls: type) -> bool:
    if cls is object:
        return True
    module = getattr(cls, "__module__", "") or ""
    if not isinstance(module, str) or not module:
        return True
    if module.startswith(_LIVE_WALK_SKIP_MODULES):
        return True
    root = module.split(".", 1)[0]
    return root == "builtins" or root in sys.stdlib_module_names


def _class_value_targets(value: Any) -> tuple[Any, ...]:
    if value is None or isinstance(value, _PURE_CLASS_METADATA):
        return ()
    if isinstance(value, _SKIP_CLASS_DESCRIPTORS):
        return ()
    if isinstance(value, staticmethod):
        return (value.__func__,) if value.__func__ is not None else ()
    if isinstance(value, classmethod):
        return (value.__func__,) if value.__func__ is not None else ()
    if isinstance(value, property):
        return tuple(fn for fn in (value.fget, value.fset, value.fdel) if fn is not None)
    if isinstance(value, types.FunctionType):
        if _callable_needs_scan(value):
            return (value,)
        return ()
    if callable(value) and (
        getattr(value, "__wrapped__", None) is not None
        or getattr(value, "__func__", None) is not None
    ):
        return (value,)
    return (value,)


def _callable_needs_scan(value: Any) -> bool:
    seen: set[int] = set()
    current = value
    while current is not None and id(current) not in seen:
        seen.add(id(current))
        if (
            getattr(current, "__closure__", None)
            or getattr(current, "__defaults__", None)
            or getattr(current, "__kwdefaults__", None)
            or getattr(current, "__wrapped__", _MISSING) is not _MISSING
        ):
            return True
        nxt = getattr(current, "__wrapped__", None)
        if nxt is None:
            nxt = getattr(current, "__func__", None)
        current = nxt if nxt is not None else None
    return False


def _class_bound_dependencies(cls: type) -> tuple[Any, ...]:
    found: list[Any] = []
    seen: set[int] = set()
    for base in getattr(cls, "__mro__", ()):
        if _skip_scanned_class(base):
            continue
        mapping = getattr(base, "__dict__", None)
        if mapping is None:
            continue
        for value in tuple(mapping.values()):
            for item in _class_value_targets(value):
                ident = id(item)
                if ident in seen:
                    continue
                seen.add(ident)
                found.append(item)
    return tuple(found)


def _scenario_children(obj: Any) -> tuple[Any, ...]:
    children: list[Any] = []
    if isinstance(obj, Mapping):
        children.extend(tuple(obj.keys()))
        children.extend(tuple(obj.values()))
    elif isinstance(obj, (Sequence, AbstractSet)) and not isinstance(obj, _ATOMIC_CONTAINERS):
        children.extend(tuple(obj))
    if isinstance(obj, functools.partial):
        children.append(obj.func)
        children.extend(obj.args)
        if obj.keywords:
            children.extend(obj.keywords.values())
    method_self = getattr(obj, "__self__", _MISSING)
    if method_self is not _MISSING and method_self is not None:
        children.append(method_self)
    method_func = getattr(obj, "__func__", _MISSING)
    if method_func is not _MISSING and method_func is not None:
        children.append(method_func)
    wrapped = getattr(obj, "__wrapped__", _MISSING)
    if wrapped is not _MISSING:
        children.append(wrapped)
    closure = getattr(obj, "__closure__", None)
    if closure:
        for cell in closure:
            try:
                children.append(cell.cell_contents)
            except ValueError:
                continue
    defaults = getattr(obj, "__defaults__", None)
    if defaults:
        children.extend(defaults)
    kwdefaults = getattr(obj, "__kwdefaults__", None)
    if isinstance(kwdefaults, Mapping):
        children.extend(kwdefaults.values())
    data = getattr(obj, "__dict__", None)
    if isinstance(data, dict):
        children.extend(data.values())
    children.extend(_slot_values(obj))
    children.extend(_class_bound_dependencies(type(obj)))
    return tuple(children)


def _option_blob(obj: Any) -> str:
    parts: list[str] = []
    kwargs = getattr(obj, "kwargs", None)
    if isinstance(kwargs, Mapping):
        parts.append(str(kwargs.get("options") or ""))
        parts.append(str(kwargs.get("conninfo") or ""))
    conninfo = getattr(obj, "conninfo", None)
    if isinstance(conninfo, str):
        parts.append(conninfo)
    options = getattr(obj, "options", None)
    if isinstance(options, str):
        parts.append(options)
    info = getattr(obj, "info", None)
    info_options = getattr(info, "options", None) if info is not None else None
    if isinstance(info_options, str):
        parts.append(info_options)
    return " ".join(parts)


def _has_read_only_transaction(obj: Any) -> bool:
    blob = _option_blob(obj).replace(" ", "")
    return _READ_ONLY_TX_OPTION in blob


def _writable_checkpoint_backend(obj: Any, seen: set[int] | None = None) -> bool:
    if obj is None or isinstance(obj, (str, bytes)):
        if isinstance(obj, str):
            return _READ_ONLY_TX_OPTION not in obj.replace(" ", "")
        return False
    seen = seen if seen is not None else set()
    ident = id(obj)
    if ident in seen:
        return False
    seen.add(ident)
    if isinstance(obj, DeferredPostgresSaver):
        return _writable_checkpoint_backend(obj._backing, seen)
    if isinstance(obj, AsyncPostgresSaver):
        return _writable_checkpoint_backend(obj.conn, seen)
    if isinstance(obj, AsyncConnectionPool):
        return not _has_read_only_transaction(obj)
    return not _has_read_only_transaction(obj)


def _is_explicit_read_only_ledger(obj: Any) -> bool:
    if isinstance(obj, PostgresOperationLedgerRepository):
        return bool(obj._read_only)
    if getattr(obj, "_read_only", None) is True or getattr(obj, "read_only", None) is True:
        return True
    return False


def _is_writable_operation_ledger(obj: Any) -> bool:
    if isinstance(
        obj,
        (
            type,
            types.ModuleType,
            types.FunctionType,
            types.MethodType,
            types.BuiltinFunctionType,
            types.BuiltinMethodType,
        ),
    ):
        return False
    if _is_explicit_read_only_ledger(obj):
        return False
    module = getattr(type(obj), "__module__", "") or ""
    if module.startswith("unittest.mock"):
        return False
    return all(
        callable(getattr(obj, name, None))
        for name in ("get_operation", "reserve_once", "update_status")
    )


def _is_live_write_adapter(obj: Any) -> bool:
    if isinstance(
        obj,
        (
            type,
            types.ModuleType,
            types.FunctionType,
            types.MethodType,
            types.BuiltinFunctionType,
            types.BuiltinMethodType,
        ),
    ):
        return False
    if type(obj) is ReplayBlockedWritePort:
        return False
    if isinstance(obj, ReplayBlockedWritePort):
        return True
    send = getattr(obj, "send", None)
    lookup = getattr(obj, "lookup", None)
    return callable(send) and callable(lookup)


def _binds_live_writes(obj: Any, seen: set[int] | None = None) -> bool:
    if obj is None or isinstance(obj, (str, bytes, bytearray, int, float, bool)):
        return False
    seen = seen if seen is not None else set()
    ident = id(obj)
    if ident in seen:
        return False
    seen.add(ident)
    if isinstance(obj, (DeferredPostgresSaver, AsyncConnectionPool, AsyncPostgresSaver)):
        if _writable_checkpoint_backend(obj):
            return True
        if isinstance(obj, (AsyncConnectionPool, AsyncPostgresSaver)):
            return False
    module = getattr(type(obj), "__module__", "") or ""
    if module.startswith(_LIVE_WALK_SKIP_MODULES):
        return False
    if isinstance(
        obj, (PostgresModelRunLedger, PlaceholderWritePort, FaultInjectableTicketConnector)
    ):
        return True
    if _is_live_write_adapter(obj):
        return True
    if getattr(obj, "is_production", False) is True:
        return True
    if _is_writable_operation_ledger(obj):
        return True
    if isinstance(obj, ModelGateway) and obj._ledger._hook is not None:
        return True
    if isinstance(obj, KnowledgeService) and obj._audit is not None:
        return True
    if isinstance(obj, PostgresControlRepository) and not obj._read_only:
        return True
    return any(_binds_live_writes(child, seen) for child in _scenario_children(obj))


def _reject_live_bound_scenarios(registry: Mapping[str, Mapping[str, Scenario]]) -> None:
    for versions in registry.values():
        for scenario in versions.values():
            if _binds_live_writes(scenario):
                raise ReplayBlocked(
                    "offline replay refuses scenarios bound to live write dependencies"
                )


def _jsonable_replay(value: Any) -> Any:
    if isinstance(value, Mapping):
        converted: dict[str, Any] = {}
        for key, item in value.items():
            if not isinstance(key, str):
                raise TypeError("offline replay JSON object keys must be strings")
            converted[key] = _jsonable_replay(item)
        return converted
    if is_dataclass(value) and not isinstance(value, type):
        return {field.name: _jsonable_replay(getattr(value, field.name)) for field in fields(value)}
    if isinstance(value, (list, tuple)):
        return [_jsonable_replay(item) for item in value]
    if isinstance(value, Enum):
        return _jsonable_replay(value.value)
    if isinstance(value, str):
        value.encode("utf-8")
        return value
    return value


async def run_offline_replay(
    settings: NexaSettings | None = None,
    *,
    tenant_id: str,
    run_id: str,
    checkpoint_id: str | None = None,
    scenario_registry: Mapping[str, Mapping[str, Scenario]] | None = None,
) -> dict[str, Any]:
    container = wire_offline_replay(settings, scenario_registry=scenario_registry)
    if container.run_service is None or container.run_pool is None:
        raise RuntimeError("DATABASE_URL is required for offline replay")
    async with container.run_pool:
        result = await container.run_service.replay_offline(
            tenant_id, run_id, checkpoint_id=checkpoint_id
        )
    return _jsonable_replay(result)


async def prepare_legacy_governance(
    database_url: str, legacy_schema: str, *, clock: Clock
) -> X1GovernanceFacade:
    container = _legacy_container(database_url, legacy_schema, clock)
    assert isinstance(container.control_store, PostgresControlRepository)
    assert container.governance is not None
    await container.control_store.prepare_legacy_identity(legacy_schema)
    return container.governance


def build_legacy_governance(
    database_url: str, legacy_schema: str, *, clock: Clock | None = None
) -> X1GovernanceFacade:
    container = _legacy_container(database_url, legacy_schema, clock)
    assert container.governance is not None
    return container.governance


def _legacy_container(database_url: str, legacy_schema: str, clock: Clock | None) -> AppContainer:
    settings = NexaSettings.from_env()
    return build_container(
        "cli",
        replace(settings, database_url=database_url),
        clock=clock,
        legacy_schema=legacy_schema,
    )


async def run_worker(settings=None):
    container = wire_worker(settings)
    runtime = container.worker_runtime
    if runtime is None:
        raise RuntimeError("DATABASE_URL is required for the runtime worker")
    return await runtime.run()
