from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any

from ..contracts.errors import ReplayBlocked
from ..contracts.ports.connector_read import BizReadPort
from ..contracts.ports.connector_write import BizWritePort, WriteLookupResult, WriteLookupStatus
from ..contracts.ports.control import AuditLogPort, ControlStorePort, PolicyEnginePort
from ..contracts.ports.knowledge import KnowledgeIndexPort
from ..contracts.ports.model_gateway import ModelGatewayPort
from ..x1_governance.api import X1GovernanceFacade
from .settings import NexaSettings, RuntimeRole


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
    run_store: Any | None = None
    event_stream: Any | None = None
    job_queue: Any | None = None
    session_service: Any | None = None
    run_service: Any | None = None
    event_relay: Any | None = None
    lease_sweeper: Any | None = None
    worker_runtime: Any | None = None

    def for_scenario(self) -> ScenarioDependencies:
        return ScenarioDependencies(
            mode="offline_replay" if self.role == "offline_replay" else "live",
            biz_read=self.biz_read,
            knowledge=self.knowledge,
            model_gateway=self.model_gateway,
        )
