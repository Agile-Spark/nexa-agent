from nexa.contracts.run import (
    CandidateEvent,
    ResumeSignal,
    ScenarioCheckpointPort,
    ScenarioManifest,
    ScenarioOutcome,
    ScenarioRunContext,
)


class ControlledScenario:
    """Deterministic execution for checking the runtime without external services."""

    scene_id = "runtime_check"
    scene_version = "1"
    manifest = ScenarioManifest("runtime-check/1", "no-writes/1", "no-model/1")

    def __init__(self, checkpoints: ScenarioCheckpointPort):
        self.checkpoints = checkpoints

    async def advance(
        self, ctx: ScenarioRunContext, checkpoint_id: str | None, signal: ResumeSignal | None
    ) -> ScenarioOutcome:
        batch = await self.checkpoints.stage_checkpoint(
            f"{ctx.security.tenant_id}:{ctx.run_id}",
            checkpoint_id,
        )
        return ScenarioOutcome(
            "succeeded",
            checkpoint_batch=batch,
            candidate_events=(CandidateEvent("run.succeeded"),),
            result_payload=ctx.snapshot.input_payload,
        )
