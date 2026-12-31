# ruff: noqa: E501,E701,E702,E401,E402,F401,F403,F405,I001
from __future__ import annotations

import math
import os
from dataclasses import dataclass
from pathlib import Path
from typing import Literal

from dotenv import dotenv_values

RuntimeRole = Literal["api", "worker", "cli", "offline_replay"]


@dataclass(frozen=True, slots=True)
class NexaSettings:
    environment: str = "dev"
    database_url: str | None = None
    model_config_path: str | None = None
    chat_model: str = "chat-default"
    enable_production_write_connectors: bool = False
    run_lease_ttl_seconds: float = 30.0
    lease_sweeper_interval_seconds: float = 15.0
    stalled_worker_timeout_seconds: float = 30.0
    event_relay_interval_seconds: float = 5.0
    event_relay_max_attempts: int = 5
    sse_heartbeat_interval_seconds: float = 15.0
    sse_poll_interval_seconds: float = 1.0

    chat_compat_timeout_seconds: float = 60.0

    default_tenant_id: str = "default"

    embedding_provider: str = "local"
    embedding_model: str = "bge-m3"
    local_embedding_model_dir: str | None = None
    local_embedding_device: str = "auto"
    local_embedding_dim: int = 1024
    local_embedding_batch_size: int = 8

    knowledge_tenant_id: str | None = None
    knowledge_kb_id: str | None = None
    knowledge_schema: str | None = None
    knowledge_rerank_model: str | None = None

    def validate_runtime(self) -> None:
        binding = (self.knowledge_tenant_id, self.knowledge_kb_id, self.knowledge_schema)
        if any(binding) and not all(binding):
            raise ValueError("knowledge requires an explicit tenant ID, KB ID and schema")
        intervals = (
            self.run_lease_ttl_seconds,
            self.lease_sweeper_interval_seconds,
            self.stalled_worker_timeout_seconds,
            self.event_relay_interval_seconds,
            self.sse_heartbeat_interval_seconds,
            self.sse_poll_interval_seconds,
            self.chat_compat_timeout_seconds,
        )
        if (
            any(not math.isfinite(value) or value <= 0 for value in intervals)
            or self.event_relay_max_attempts < 1
        ):
            raise ValueError("runtime intervals and relay attempts must be positive")

    @classmethod
    def from_env(cls) -> NexaSettings:
        override = os.getenv("RAG_ENV_FILE", "").strip()
        path = Path(override) if override else Path(__file__).resolve().parents[3] / ".env"
        if override and (not path.is_absolute() or not path.is_file()):
            raise ValueError("RAG_ENV_FILE must point to an existing absolute path")
        file_values = dotenv_values(path) if path.is_file() else {}

        def model_setting(name: str) -> str | None:
            return os.getenv(name, file_values.get(name))

        model_dir = model_setting("RAG_EMBEDDING_MODEL_DIR") or model_setting("RAG_MODEL_DIR")
        if not model_dir and (cache := model_setting("RAG_MODEL_CACHE")):
            model_dir = str(Path(cache.strip()).expanduser() / "BAAI" / "bge-m3")
        if model_dir:
            model_dir = str(Path(model_dir).expanduser())
        model_config = (model_setting("RAG_MODEL_CONFIG") or "").strip()
        return cls(
            environment=os.getenv("NEXA_ENV", "dev"),
            database_url=os.getenv("DATABASE_URL"),
            default_tenant_id=os.getenv("NEXA_DEFAULT_TENANT_ID", "default"),
            model_config_path=str(Path(model_config).expanduser()) if model_config else None,
            chat_model=(model_setting("RAG_CHAT_MODEL") or "").strip() or "chat-default",
            embedding_provider=(model_setting("RAG_EMBEDDING_PROVIDER") or "").strip().lower()
            or "local",
            embedding_model=(model_setting("RAG_EMBEDDING_MODEL") or "").strip() or "bge-m3",
            local_embedding_model_dir=model_dir,
            knowledge_tenant_id=(model_setting("NEXA_KNOWLEDGE_TENANT_ID") or "").strip() or None,
            knowledge_kb_id=(model_setting("NEXA_KNOWLEDGE_KB_ID") or "").strip() or None,
            knowledge_schema=(model_setting("NEXA_KNOWLEDGE_SCHEMA") or "").strip() or None,
            knowledge_rerank_model=(model_setting("NEXA_KNOWLEDGE_RERANK_MODEL") or "").strip()
            or None,
            local_embedding_device=(model_setting("RAG_EMBED_DEVICE") or "").strip().lower()
            or "auto",
            local_embedding_dim=int(model_setting("RAG_EMBEDDING_DIM") or "1024"),
            local_embedding_batch_size=int(
                (model_setting("RAG_EMBED_BATCH_SIZE") or "").strip() or "8"
            ),
            run_lease_ttl_seconds=float(os.getenv("NEXA_RUN_LEASE_TTL_SECONDS", "30")),
            lease_sweeper_interval_seconds=float(
                os.getenv("NEXA_LEASE_SWEEPER_INTERVAL_SECONDS", "15")
            ),
            stalled_worker_timeout_seconds=float(
                os.getenv("NEXA_STALLED_WORKER_TIMEOUT_SECONDS", "30")
            ),
            event_relay_interval_seconds=float(os.getenv("NEXA_EVENT_RELAY_INTERVAL_SECONDS", "5")),
            event_relay_max_attempts=int(os.getenv("NEXA_EVENT_RELAY_MAX_ATTEMPTS", "5")),
            sse_heartbeat_interval_seconds=float(
                os.getenv("NEXA_SSE_HEARTBEAT_INTERVAL_SECONDS", "15")
            ),
            sse_poll_interval_seconds=float(os.getenv("NEXA_SSE_POLL_INTERVAL_SECONDS", "1")),
            chat_compat_timeout_seconds=float(os.getenv("NEXA_CHAT_COMPAT_TIMEOUT_SECONDS", "60")),
            enable_production_write_connectors=os.getenv(
                "NEXA_ENABLE_PRODUCTION_WRITES", "false"
            ).lower()
            in {"1", "true", "yes"},
        )
