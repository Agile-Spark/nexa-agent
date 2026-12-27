# ruff: noqa: E501,E701,E702,E401,E402,F401,F403,F405,I001
from __future__ import annotations
from dataclasses import dataclass
from nexa.contracts.run import EnqueueSpec


@dataclass(frozen=True, slots=True)
class SweepSummary:
    expired_requeued: int = 0
    stalled_recovered: int = 0


class LeaseSweeper:
    def __init__(self, run_store, job_queue, *, stalled_worker_timeout: float = 30.0):
        self.run_store, self.job_queue, self._stalled_worker_timeout = (
            run_store,
            job_queue,
            stalled_worker_timeout,
        )

    async def sweep_once(self):
        candidates = await self.run_store.list_expired_running_runs()
        count = 0
        for run in candidates:
            await self.job_queue.enqueue(
                EnqueueSpec(
                    "interactive",
                    "nexa.advance_run",
                    {"tenant_id": run.tenant_id, "run_id": run.run_id},
                    f"recover:{run.tenant_id}:{run.run_id}:v{run.state_version}:f{run.fencing_token}",
                )
            )
            count += 1
        recovered = await self.run_store.recover_stalled_queued_jobs(self._stalled_worker_timeout)
        return SweepSummary(count, recovered)
