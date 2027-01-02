from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any

from psycopg_pool import AsyncConnectionPool

from ..contracts.errors import ReplayBlocked
from ..contracts.ports.connector_read import BizReadPort
from ..contracts.ports.connector_write import BizWritePort, WriteLookupResult, WriteLookupStatus
from ..contracts.ports.control import AuditLogPort, ControlStorePort, PolicyEnginePort
from ..contracts.ports.knowledge import KnowledgeIndexPort
from ..contracts.ports.model_gateway import ModelGatewayPort
from ..contracts.ports.queue import JobQueuePort
from ..contracts.ports.runstore import EventStreamPort, OperationLedgerPort, RunStorePort
from ..l2_application.admin import KBService, ReleaseService
from ..l2_application.execution import EventRelay, LeaseSweeper, RunService, SessionService
from ..l4_capabilities.tools import ToolExecutor, ToolRegistry
from ..l6_adapters.repositories.chat_compat import PostgresChatCompatibility
from ..x1_governance.api import X1GovernanceFacade
from .settings import NexaSettings, RuntimeRole
from .worker_runtime import WorkerRuntime


class PlaceholderReadPort:
    async def query(self, ctx, resource, params) -> Mapping[str, Any]:
        return {}


class PlaceholderWritePort:
    is_production = False

    async def send(self, ctx, operation_id, target_resource, payload):
        return {}

    async def lookup(self, ctx, operation_id) -> WriteLookupResult:
        return WriteLookupResult(status=WriteLookupStatus.DEFINITELY_NOT_ACCEPTED)


class ReplayBlockedWritePort:
    is_production = False

    async def send(self, *args, **kwargs):
        raise ReplayBlocked("offline_replay mode forbids production write or lookup")

    async def lookup(self, *args, **kwargs):
        raise ReplayBlocked("offline_replay mode forbids production write or lookup")


class NoOpAuditLogPort:
    async def append(self, ctx, event) -> None:
        return None

    async def persist(self, ctx, event) -> None:
        return None


@dataclass(frozen=True, slots=True)
class ScenarioDependencies:
    mode: str
    biz_read: BizReadPort | None = None
    knowledge: KnowledgeIndexPort | None = None
    model_gateway: ModelGatewayPort | None = None


@dataclass(frozen=True, slots=True)
class AppContainer:
    role: RuntimeRole
    settings: NexaSettings
    biz_read: BizReadPort | None = None
    biz_write: BizWritePort | None = None
    knowledge: KnowledgeIndexPort | None = None
    model_gateway: ModelGatewayPort | None = None

    control_store: ControlStorePort | None = None
    policy_engine: PolicyEnginePort | None = None
    audit_log: AuditLogPort | None = None
    governance: X1GovernanceFacade | None = None
    run_store: RunStorePort | None = None
    event_stream: EventStreamPort | None = None
    job_queue: JobQueuePort | None = None
    session_service: SessionService | None = None
    run_service: RunService | None = None
    release_service: ReleaseService | None = None
    kb_service: KBService | None = None
    event_relay: EventRelay | None = None
    lease_sweeper: LeaseSweeper | None = None
    worker_runtime: WorkerRuntime | None = None
    run_pool: AsyncConnectionPool | None = None
    chat_compat: PostgresChatCompatibility | None = None
    operation_ledger: OperationLedgerPort | None = None
    tool_registry: ToolRegistry | None = None
    tool_executor: ToolExecutor | None = None

    def for_scenario(self) -> ScenarioDependencies:
        return ScenarioDependencies(
            mode="offline_replay" if self.role == "offline_replay" else "live",
            biz_read=self.biz_read,
            knowledge=self.knowledge,
            model_gateway=self.model_gateway,
        )
