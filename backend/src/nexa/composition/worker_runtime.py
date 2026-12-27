from __future__ import annotations

import asyncio
import logging
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from uuid import uuid4

from psycopg_pool import AsyncConnectionPool

from nexa.contracts.errors import StaleLease
from nexa.contracts.run import EnqueueSpec
from nexa.l2_application.execution import EventRelay, LeaseSweeper, RunService
from nexa.l6_adapters.queue.procrastinate_queue import ProcrastinateJobQueue

from .settings import NexaSettings

logger = logging.getLogger(__name__)
WORKER_CONCURRENCY = 4


class WorkerRuntime:
    def __init__(
        self,
        queue: ProcrastinateJobQueue,
        pool: AsyncConnectionPool,
        service: RunService,
        sweeper: LeaseSweeper,
        relay: EventRelay,
        settings: NexaSettings,
    ):
        self.queue, self.pool, self.settings = queue, pool, settings
        self.app = queue.app

        @self.app.task(name="nexa.advance_run", queue="interactive")
        async def advance_run(
            tenant_id: str, run_id: str, expected_state_version: int | None = None
        ):
            try:
                await service.advance_run(
                    tenant_id,
                    run_id,
                    owner_id=f"worker:{uuid4().hex}",
                    expected_state_version=expected_state_version,
                )
            except StaleLease:
                return

        @self.app.task(name="nexa.lease_sweeper", queue="maintenance")
        async def lease_sweeper():
            await sweeper.sweep_once()

        @self.app.task(name="nexa.event_relay", queue="maintenance")
        async def event_relay():
            await relay.flush_pending_events()

    @asynccontextmanager
    async def open(self) -> AsyncIterator[None]:
        async with self.pool, self.app.open_async():
            yield

    async def _schedule(self, name: str, interval: float) -> None:
        while True:
            try:
                await self.queue.enqueue(EnqueueSpec("maintenance", name, {}, name))
            except Exception:
                logger.exception("Could not schedule %s", name)
            await asyncio.sleep(interval)

    async def run(self, *, wait: bool = True) -> None:
        async with self.open():
            periodic = []
            if wait:
                for name, interval in (
                    ("nexa.lease_sweeper", self.settings.lease_sweeper_interval_seconds),
                    ("nexa.event_relay", self.settings.event_relay_interval_seconds),
                ):
                    periodic.append(asyncio.create_task(self._schedule(name, interval)))
            try:
                await self.app.run_worker_async(
                    wait=wait,
                    concurrency=WORKER_CONCURRENCY,
                    install_signal_handlers=wait,
                    stalled_worker_timeout=self.settings.stalled_worker_timeout_seconds,
                    update_heartbeat_interval=self.settings.stalled_worker_timeout_seconds / 3,
                )
            finally:
                for task in periodic:
                    task.cancel()
                await asyncio.gather(*periodic, return_exceptions=True)
