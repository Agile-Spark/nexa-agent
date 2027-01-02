from __future__ import annotations

from typing import Any

from procrastinate import App, PsycopgConnector, exceptions
from psycopg import AsyncConnection

from nexa.contracts.errors import ControlStoreUnavailableError
from nexa.contracts.ports.queue import JobQueuePort
from nexa.contracts.run import EnqueueResult, EnqueueSpec


class ProcrastinateJobQueue(JobQueuePort):
    def __init__(self, app: App) -> None:
        self.app = app

    @classmethod
    def with_connection(cls, database_url: str) -> ProcrastinateJobQueue:
        connector = PsycopgConnector(
            conninfo=database_url,
            min_size=1,
            kwargs={"options": "-c search_path=runtime,public"},
        )
        return cls(App(connector=connector))

    async def defer_in_tx(
        self,
        conn: AsyncConnection[Any],
        *,
        task_name: str,
        payload: dict[str, Any],
        queueing_lock: str | None = None,
    ) -> EnqueueResult:
        return await self._defer(task_name, payload, queueing_lock, conn=conn, queue="interactive")

    async def _defer(
        self, task_name, payload, queueing_lock, *, conn=None, queue=None
    ) -> EnqueueResult:
        try:
            options = {"queueing_lock": queueing_lock}
            if queue is not None:
                options["queue"] = queue
            if conn is None:
                job_id = await self.app.configure_task(task_name, **options).defer_async(**payload)
            else:
                async with conn.transaction():
                    job_id = await self.app.configure_task(
                        task_name, connection=conn, **options
                    ).defer_async(**payload)
            return EnqueueResult(job_id=job_id)
        except exceptions.AlreadyEnqueued:
            return EnqueueResult(job_id=None, deduplicated=True)
        except exceptions.ConnectorException as exc:
            raise ControlStoreUnavailableError("run queue unavailable") from exc

    async def enqueue(self, spec: EnqueueSpec) -> EnqueueResult:
        return await self._defer(
            spec.task_name, dict(spec.payload), spec.queueing_lock, queue=spec.queue
        )

    async def retry_stalled(self, conn: AsyncConnection[Any], stalled_seconds: float) -> int:
        await conn.execute(
            """DELETE FROM runtime.procrastinate_workers
               WHERE last_heartbeat < clock_timestamp()-make_interval(secs => %s)""",
            (stalled_seconds,),
        )
        rows = await (
            await conn.execute(
                """SELECT j.id FROM runtime.procrastinate_jobs j JOIN runtime.runs r
                 ON (r.tenant_id, r.run_id) = (j.args->>'tenant_id', j.args->>'run_id')
               WHERE j.task_name='nexa.advance_run' AND j.status='doing' AND j.worker_id IS NULL
                 AND r.status IN ('queued', 'reconciling')
                 AND (r.lease_until IS NULL OR r.lease_until <= clock_timestamp())
               ORDER BY j.id LIMIT 100 FOR UPDATE OF j, r SKIP LOCKED""",
            )
        ).fetchall()
        for row in rows:
            await conn.execute(
                "SELECT runtime.procrastinate_retry_job_v2(%s,clock_timestamp(),NULL,NULL,NULL)",
                (row["id"],),
            )
        return len(rows)
