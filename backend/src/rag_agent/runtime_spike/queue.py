# ruff: noqa: E501
from __future__ import annotations

from typing import Any

from procrastinate import App, PsycopgConnector
from psycopg import AsyncConnection, errors

from .contracts import EnqueueResult, JobQueuePort


class ProcrastinateJobQueue(JobQueuePort):
    def __init__(self, app: App, tasks: dict[str, Any]) -> None:
        self.app = app
        self.tasks = tasks

    @classmethod
    def with_connection(
        cls, database_url: str, tasks: dict[str, Any], *, schema: str | None = None
    ) -> ProcrastinateJobQueue:
        options = f'-c search_path="{schema}"' if schema else None
        connector = (
            PsycopgConnector(conninfo=database_url, options=options)
            if options
            else PsycopgConnector(conninfo=database_url)
        )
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
        except (errors.UniqueViolation, errors.RaiseException):
            return EnqueueResult(job_id=None, deduplicated=True)
