from __future__ import annotations

from dataclasses import replace

from ..l6_adapters.db.baseline import verify_db_baseline as verify_db_baseline
from ..l6_adapters.repositories.control_repo import PostgresControlRepository
from ..x1_governance.api import X1GovernanceFacade
from ..x1_governance.identity.clock import Clock
from ..x1_governance.policy.engine import PolicyEngine
from .container import (
    AppContainer,
    PlaceholderReadPort,
    PlaceholderWritePort,
    ReplayBlockedWritePort,
)
from .settings import NexaSettings, RuntimeRole


def build_container(
    role: RuntimeRole,
    settings: NexaSettings | None = None,
    *,
    clock: Clock | None = None,
    legacy_schema: str | None = None,
) -> AppContainer:
    settings = settings or NexaSettings.from_env()
    store = policy = governance = None
    if settings.database_url:
        store = PostgresControlRepository(
            settings.database_url,
            legacy_schema=legacy_schema,
            default_tenant_id=settings.default_tenant_id,
        )
        policy = PolicyEngine(store, clock=clock)
        governance = X1GovernanceFacade(
            store,
            policy,
            store,
            default_tenant_id=settings.default_tenant_id,
            clock=clock,
        )
    return AppContainer(
        role,
        settings,
        PlaceholderReadPort(),
        ReplayBlockedWritePort() if role == "offline_replay" else PlaceholderWritePort(),
        control_store=store,
        policy_engine=policy,
        audit_log=store,
        governance=governance,
    )


def wire_api(settings=None, *, clock=None, legacy_schema=None):
    return build_container("api", settings, clock=clock, legacy_schema=legacy_schema)


def wire_worker(settings=None):
    return build_container("worker", settings)


def wire_cli(settings=None):
    return build_container("cli", settings)


def wire_offline_replay(settings=None):
    return build_container("offline_replay", settings)


def build_legacy_governance(
    database_url: str, legacy_schema: str, *, clock: Clock | None = None
) -> X1GovernanceFacade:
    settings = NexaSettings.from_env()
    container = build_container(
        "api",
        replace(settings, database_url=database_url),
        clock=clock,
        legacy_schema=legacy_schema,
    )
    assert container.governance is not None
    return container.governance
