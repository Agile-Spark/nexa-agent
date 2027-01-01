from langgraph.checkpoint.base import empty_checkpoint
from langgraph.types import Interrupt

from nexa.contracts.errors import ApprovalMismatch
from nexa.contracts.run import (
    ApprovalDraft,
    CandidateEvent,
    ResumeSignal,
    ScenarioCheckpointPort,
    ScenarioManifest,
    ScenarioOutcome,
    ScenarioRunContext,
)

_WAIT_INTERRUPT = "interrupt-1"


def _config(thread: str, checkpoint_id: str | None = None) -> dict:
    return {
        "configurable": {
            "thread_id": thread,
            "checkpoint_ns": "",
            **({"checkpoint_id": checkpoint_id} if checkpoint_id else {}),
        }
    }


class ControlledScenario:
    """Deterministic execution for checking the runtime without external services."""

    scene_id = "runtime_check"
    scene_version = "1"
    manifest = ScenarioManifest("runtime-check/1", "no-writes/1", "no-model/1")

    def __init__(self, checkpoints: ScenarioCheckpointPort):
        self.checkpoints = checkpoints

    async def _wait_batch(self, thread: str, parent: str | None):
        session = self.checkpoints.open_session(thread, parent)
        saver = session.saver
        checkpoint = empty_checkpoint()
        checkpoint["channel_values"] = {"value": "stored"}
        checkpoint["channel_versions"] = {"value": "1"}
        written = await saver.aput(_config(thread, parent), checkpoint, {"step": 0}, {"value": "1"})
        await saver.aput_writes(written, [("value", "pending")], "completed-task")
        await saver.aput_writes(
            written, [("__interrupt__", [Interrupt("approve", id=_WAIT_INTERRUPT)])], "task-1"
        )
        return session.take_batch(thread_id=thread)

    async def _checkpoint_has_interrupt(self, thread: str, checkpoint_id: str) -> bool:
        session = self.checkpoints.open_session(thread, checkpoint_id)
        saved = await session.saver.aget_tuple(_config(thread, checkpoint_id))
        if saved is None:
            return False
        pending = saved.pending_writes or ()
        for item in pending:
            channel = item[1] if len(item) > 1 else None
            value = item[2] if len(item) > 2 else None
            if channel != "__interrupt__":
                continue
            interrupts = value if isinstance(value, (list, tuple)) else (value,)
            if any(getattr(interrupt, "id", None) == _WAIT_INTERRUPT for interrupt in interrupts):
                return True
        return False

    async def advance(
        self, ctx: ScenarioRunContext, checkpoint_id: str | None, signal: ResumeSignal | None
    ) -> ScenarioOutcome:
        thread = f"{ctx.security.tenant_id}:{ctx.run_id}"
        if ctx.snapshot.input_payload.get("wait_approval"):
            if signal is None:
                return ScenarioOutcome(
                    "wait_approval",
                    checkpoint_batch=await self._wait_batch(thread, checkpoint_id),
                    approval_draft=ApprovalDraft(
                        "op-1",
                        "step-1",
                        "controlled.tool",
                        "1",
                        "controlled:target",
                        "hash",
                        {},
                        interrupt_id=_WAIT_INTERRUPT,
                    ),
                )
            if (
                checkpoint_id is None
                or signal.interrupt_id != _WAIT_INTERRUPT
                or not await self._checkpoint_has_interrupt(thread, checkpoint_id)
            ):
                return ScenarioOutcome(
                    "failed",
                    candidate_events=(
                        CandidateEvent("run.failed", {"error_code": ApprovalMismatch.code}),
                    ),
                    error_code=ApprovalMismatch.code,
                )
            return ScenarioOutcome(
                "succeeded",
                candidate_events=(CandidateEvent("run.succeeded"),),
                result_payload=ctx.snapshot.input_payload,
            )
        batch = await self.checkpoints.stage_checkpoint(thread, checkpoint_id)
        return ScenarioOutcome(
            "succeeded",
            checkpoint_batch=batch,
            candidate_events=(CandidateEvent("run.succeeded"),),
            result_payload=ctx.snapshot.input_payload,
        )
