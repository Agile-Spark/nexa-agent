from collections.abc import Callable, Mapping
from typing import Any, cast

from langchain_core.runnables import RunnableConfig
from langgraph.checkpoint.base import BaseCheckpointSaver
from langgraph.errors import GraphRecursionError
from langgraph.graph.state import CompiledStateGraph
from langgraph.types import Command

from nexa.contracts.errors import ApprovalMismatch, DomainError
from nexa.contracts.run import (
    CandidateEvent,
    ResumeSignal,
    ScenarioCheckpointPort,
    ScenarioOutcome,
    ScenarioRunContext,
)

from .kernel.hitl import ApprovalHook, HitlHook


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
    ) -> ScenarioOutcome:
        thread_id = f"{ctx.security.tenant_id}:{ctx.run_id}"
        session = self.checkpoints.open_session(thread_id, checkpoint_id)
        execution = graph.copy({"checkpointer": cast(BaseCheckpointSaver, session.saver)})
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
                graph_input = Command(resume=self.hitl.resume_payload(signal, pending_ids))
            else:
                graph_input = initial_input() if checkpoint_id is None else None
            output = await execution.ainvoke(
                graph_input, config, context=graph_context, version="v2"
            )
            if output.interrupts:
                if len(output.interrupts) != 1:
                    raise ApprovalMismatch("an advance can request one approval")
                interruption = output.interrupts[0]
                draft = self.hitl.approval_draft(interruption.value, interruption.id)
                return ScenarioOutcome(
                    "wait_approval",
                    checkpoint_batch=session.take_batch(thread_id=thread_id),
                    approval_draft=draft,
                )
            payload = result_payload(output.value)
            return ScenarioOutcome(
                "succeeded",
                checkpoint_batch=session.take_batch(thread_id=thread_id),
                candidate_events=(CandidateEvent("run.succeeded", payload),),
                result_payload=payload,
            )
        except (DomainError, GraphRecursionError) as exc:
            code = exc.code if isinstance(exc, DomainError) else "graph_recursion_limit"
            return ScenarioOutcome(
                "failed",
                checkpoint_batch=session.take_batch(thread_id=thread_id),
                candidate_events=(CandidateEvent("run.failed", {"error_code": code}),),
                error_code=code,
            )
