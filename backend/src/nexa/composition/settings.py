# ruff: noqa: E501,E701,E702,E401,E402,F401,F403,F405,I001
from __future__ import annotations

import math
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
    run_lease_ttl_seconds: float = 30.0
    lease_sweeper_interval_seconds: float = 15.0
    stalled_worker_timeout_seconds: float = 30.0
    event_relay_interval_seconds: float = 5.0
    event_relay_max_attempts: int = 5
    sse_heartbeat_interval_seconds: float = 15.0
    sse_poll_interval_seconds: float = 1.0

    default_tenant_id: str = "default"

    def validate_runtime(self) -> None:
        intervals = (
            self.run_lease_ttl_seconds,
            self.lease_sweeper_interval_seconds,
            self.stalled_worker_timeout_seconds,
            self.event_relay_interval_seconds,
            self.sse_heartbeat_interval_seconds,
            self.sse_poll_interval_seconds,
        )
        if (
            any(not math.isfinite(value) or value <= 0 for value in intervals)
            or self.event_relay_max_attempts < 1
        ):
            raise ValueError("runtime intervals and relay attempts must be positive")

    @classmethod
    def from_env(cls) -> NexaSettings:
        return cls(
            environment=os.getenv("NEXA_ENV", "dev"),
            database_url=os.getenv("DATABASE_URL"),
            default_tenant_id=os.getenv("NEXA_DEFAULT_TENANT_ID", "default"),
            model_config_path=os.getenv("RAG_MODEL_CONFIG"),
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
            enable_production_write_connectors=os.getenv(
                "NEXA_ENABLE_PRODUCTION_WRITES", "false"
            ).lower()
            in {"1", "true", "yes"},
        )
