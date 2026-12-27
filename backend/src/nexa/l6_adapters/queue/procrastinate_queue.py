# ruff: noqa: E501
from __future__ import annotations

from typing import Any

from procrastinate import App, PsycopgConnector, exceptions
from psycopg import AsyncConnection

from nexa.contracts.ports.queue import JobQueuePort
from nexa.contracts.run import EnqueueResult, EnqueueSpec


class ProcrastinateJobQueue(JobQueuePort):
    def __init__(self, app: App, tasks: dict[str, Any]) -> None:
        self.app = app
        self.tasks = tasks

    @classmethod
    def with_connection(
        cls, database_url: str, tasks: dict[str, Any], *, schema: str | None = None
    ) -> ProcrastinateJobQueue:
        kwargs = {"options": f'-c search_path="{schema}"'} if schema else {}
        connector = PsycopgConnector(conninfo=database_url, kwargs=kwargs)
        return cls(App(connector=connector), tasks)

    async def defer_in_tx(
        self,
        conn: AsyncConnection[Any],
        *,
        task_name: str,
        payload: dict[str, Any],
        queueing_lock: str | None = None,
    ) -> EnqueueResult:
        task = self.tasks[task_name]
        try:
            async with conn.transaction():
                job_id = await task.configure(
                    connection=conn, queueing_lock=queueing_lock
                ).defer_async(**payload)
            return EnqueueResult(job_id=job_id)
        except exceptions.AlreadyEnqueued:
            return EnqueueResult(job_id=None, deduplicated=True)

    async def enqueue(self, spec: EnqueueSpec) -> EnqueueResult:
        task = self.tasks[spec.task_name]
        try:
            job_id = await task.configure(
                queue=spec.queue, queueing_lock=spec.queueing_lock
            ).defer_async(**dict(spec.payload))
            return EnqueueResult(job_id=job_id)
        except exceptions.AlreadyEnqueued:
            return EnqueueResult(job_id=None, deduplicated=True)

    async def retry_stalled(self, stalled_seconds: float) -> int:
        return 0
