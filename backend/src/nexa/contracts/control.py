from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from datetime import datetime
from typing import Any, Literal

SceneReleaseStatus = Literal["draft", "active", "retiring", "retired"]
KBIndexStatus = Literal["building", "active", "retiring", "retired"]


@dataclass(frozen=True, slots=True)
class SceneReleaseRecord:
    tenant_id: str
    scene_id: str
    scene_version: str
    manifest: Mapping[str, Any]
    status: SceneReleaseStatus
    created_at: datetime
    updated_at: datetime


@dataclass(frozen=True, slots=True)
class KBRecord:
    tenant_id: str
    kb_id: str
    name: str
    active_index_version: str | None
    created_at: datetime
    updated_at: datetime


@dataclass(frozen=True, slots=True)
class KBIndexVersionRecord:
    tenant_id: str
    kb_id: str
    index_version: str
    embedding_model: str
    dim: int
    status: KBIndexStatus
    created_at: datetime
    updated_at: datetime
