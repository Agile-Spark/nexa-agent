from __future__ import annotations

import os
from dataclasses import dataclass
from typing import Literal

RuntimeRole = Literal["api", "worker", "cli", "offline_replay"]


@dataclass(frozen=True, slots=True)
class NexaSettings:
    environment: str = "dev"
    database_url: str | None = None
    model_config_path: str | None = None
    enable_production_write_connectors: bool = False

    default_tenant_id: str = "default"

    @classmethod
    def from_env(cls) -> NexaSettings:
        return cls(
            environment=os.getenv("NEXA_ENV", "dev"),
            database_url=os.getenv("DATABASE_URL"),
            default_tenant_id=os.getenv("NEXA_DEFAULT_TENANT_ID", "default"),
            model_config_path=os.getenv("RAG_MODEL_CONFIG"),
            enable_production_write_connectors=os.getenv(
                "NEXA_ENABLE_PRODUCTION_WRITES", "false"
            ).lower()
            in {"1", "true", "yes"},
        )
