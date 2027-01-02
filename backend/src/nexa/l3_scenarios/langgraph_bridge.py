from collections.abc import Callable, Mapping
from dataclasses import replace
from typing import Any, cast

from langchain_core.runnables import RunnableConfig
from langgraph.checkpoint.base import BaseCheckpointSaver
from langgraph.errors import GraphRecursionError
from langgraph.graph.state import CompiledStateGraph
from langgraph.types import Command, Interrupt

from nexa.contracts.errors import (
    ApprovalMismatch,
    CheckpointEncodingError,
    ControlStoreUnavailableError,
    DomainError,
    KnowledgeStoreUnavailableError,
    ReplayBlocked,
)
from nexa.contracts.run import (
    CandidateEvent,
    CheckpointBatchPort,
    FinalizeSuccess,
    ResumeSignal,
    ScenarioCheckpointPort,
    ScenarioOutcome,
    ScenarioRunContext,
)

from .kernel.hitl import ApprovalHook, HitlHook


class _UncommittedBatch:
    latest_checkpoint_id: str | None = None


class LangGraphScenarioBridge:
    def __init__(
        self, checkpoints: ScenarioCheckpointPort, *, hitl: HitlHook | None = None
    ) -> None:
        self.checkpoints = checkpoints
        self.hitl = hitl if hitl is not None else ApprovalHook()

    async def advance(
        self,
        graph: CompiledStateGraph,
        ctx: ScenarioRunContext,
        checkpoint_id: str | None,
        signal: ResumeSignal | None,
        *,
        initial_input: Callable[[], Mapping[str, Any]],
        result_payload: Callable[[Any], Mapping[str, Any]],
        graph_context: Any = None,
        client_payload: Callable[[Mapping[str, Any]], Mapping[str, Any]] | None = None,
        finalize_success: Callable[[Any, Mapping[str, Any]], FinalizeSuccess | None] | None = None,
        resume_input: Callable[[Mapping[str, Any]], Mapping[str, Any] | None] | None = None,
        outcome_from_state: Callable[[Any, CheckpointBatchPort], ScenarioOutcome | None]
        | None = None,
    ) -> ScenarioOutcome:
        thread_id = f"{ctx.security.tenant_id}:{ctx.run_id}"
        session = self.checkpoints.open_session(thread_id, checkpoint_id)
        saver = cast(BaseCheckpointSaver, session.saver)
        execution = graph.copy({"checkpointer": saver})
        config: RunnableConfig = {
            "configurable": {
                "thread_id": thread_id,
                "checkpoint_ns": "",
                "checkpoint_id": checkpoint_id,
            }
        }
        try:
            if signal is not None:
                if checkpoint_id is None:
                    raise ApprovalMismatch("approval resume requires an exact checkpoint")
                state = await execution.aget_state(config)
                pending_ids = tuple(interruption.id for interruption in state.interrupts)
                interrupt_id = signal.interrupt_id
                if interrupt_id is None or pending_ids != (interrupt_id,):
                    raise ApprovalMismatch("approval signal does not match the pending interrupt")
                payload = self.hitl.resume_payload(signal, pending_ids)
                resume = {interrupt_id: payload}
                try:
                    saver.serde.dumps_typed(resume)
                except (TypeError, ValueError, OverflowError, RecursionError) as exc:
                    raise ApprovalMismatch("approval resume cannot be serialized") from exc
                graph_input = Command(resume=resume)
            elif checkpoint_id is None:
                graph_input = initial_input()
            else:
                graph_input = None
                if resume_input is not None:
                    state = await execution.aget_state(config)
                    if not state.next:
                        graph_input = resume_input(state.values)
            value = None
            interrupts: list[Interrupt] = []
            static_pause = False
            async for part in execution.astream(
                graph_input,
                config,
                context=graph_context,
                stream_mode=["values", "updates"],
                version="v2",
            ):
                if part["type"] == "values":
                    value = part["data"]
                elif "__interrupt__" in part["data"]:
                    interruptions = part["data"]["__interrupt__"]
                    static_pause |= not interruptions
                    interrupts.extend(interruptions)
            if static_pause:
                raise ApprovalMismatch("graph paused without an approval interrupt")
            if interrupts:
                if len(interrupts) != 1:
                    raise ApprovalMismatch("an advance can request one approval")
                interruption = interrupts[0]
                draft = self.hitl.approval_draft(interruption.value, interruption.id)
                return ScenarioOutcome(
                    "wait_approval",
                    checkpoint_batch=session.take_batch(thread_id=thread_id),
                    approval_draft=draft,
                    invalidated_approval_id=draft.supersedes_approval_id,
                    invalidated_approval_status=draft.supersedes_status,
                )
            mapped = None
            if outcome_from_state is not None:
                mapped = outcome_from_state(value, _UncommittedBatch())
            payload = None
            finalizer = None
            if mapped is None:
                payload = result_payload(value)
                finalizer = finalize_success(value, payload) if finalize_success else None
            batch = session.take_batch(thread_id=thread_id)
            if mapped is not None:
                return replace(mapped, checkpoint_batch=batch)
            return ScenarioOutcome(
                "succeeded",
                checkpoint_batch=batch,
                candidate_events=(
                    CandidateEvent(
                        "run.succeeded", client_payload(payload) if client_payload else payload
                    ),
                ),
                result_payload=payload,
                finalize_success=finalizer,
            )
        except (DomainError, GraphRecursionError) as exc:
            if ctx.mode == "offline_replay" and isinstance(
                exc,
                (ReplayBlocked, ControlStoreUnavailableError, KnowledgeStoreUnavailableError),
            ):
                raise
            code = exc.code if isinstance(exc, DomainError) else "graph_recursion_limit"
            # Discard writes that cannot be committed with the terminal event.
            return ScenarioOutcome(
                "failed",
                checkpoint_batch=(
                    None
                    if isinstance(exc, (ApprovalMismatch, CheckpointEncodingError))
                    else session.take_batch(thread_id=thread_id)
                ),
                candidate_events=(CandidateEvent("run.failed", {"error_code": code}),),
                error_code=code,
            )
