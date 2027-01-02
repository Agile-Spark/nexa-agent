import asyncio
from dataclasses import replace
from datetime import UTC, datetime
from typing import NotRequired, TypedDict

import pytest
from langgraph.checkpoint.memory import InMemorySaver
from langgraph.graph import END, START, StateGraph
from langgraph.types import interrupt

from nexa.contracts.errors import (
    ApprovalMismatch,
    ControlStoreUnavailableError,
    DomainError,
    KnowledgeStoreUnavailableError,
    ReplayBlocked,
)
from nexa.contracts.model import Usage
from nexa.contracts.run import ResumeSignal, RunSnapshot, ScenarioRunContext, canonical_digest
from nexa.contracts.security import SecurityContext
from nexa.l3_scenarios.kernel.budget import BudgetExceeded, BudgetLimits, BudgetTracker
from nexa.l3_scenarios.kernel.hitl import ApprovalHook
from nexa.l3_scenarios.kernel.loop import run_steps
from nexa.l3_scenarios.kernel.memory import MemoryAssembler
from nexa.l3_scenarios.kernel.validation import ValidationOutcome, ValidationPipeline
from nexa.l3_scenarios.langgraph_bridge import LangGraphScenarioBridge

APPROVAL = {
    "operation_id": "op",
    "logical_step": "confirm",
    "tool_name": "tool",
    "tool_version": "1",
    "target_resource": "target",
    "arguments": {"id": "123"},
}


@pytest.fixture
def run_context():
    now = datetime.now(UTC)
    return ScenarioRunContext(
        "live",
        SecurityContext(
            "tenant", "owner", "owner", frozenset(), frozenset(), frozenset(), "req", now, now
        ),
        RunSnapshot("snap", "tenant", "run", "scene", "1"),
        "run",
    )


@pytest.mark.parametrize(
    ("operation", "limit"),
    [("step", "max_steps"), ("model_call", "max_model_calls"), ("tool_call", "max_tool_calls")],
)
def test_budget_checks_counts_before_each_operation(operation, limit):
    budget = BudgetTracker(replace(BudgetLimits(), **{limit: 1}))
    getattr(budget, operation)()
    with pytest.raises(BudgetExceeded, match=limit):
        getattr(budget, operation)()


def test_budget_checks_actual_usage_and_wall_time():
    time = [10.0]
    budget = BudgetTracker(
        BudgetLimits(max_total_tokens=5, max_wall_seconds=1), clock=lambda: time[0]
    )
    budget.model_call()
    budget.record_usage(Usage(prompt_tokens=2, completion_tokens=2))
    budget.model_call()
    with pytest.raises(BudgetExceeded, match="max_total_tokens"):
        budget.record_usage(Usage(total_tokens=2))
    assert budget.total_tokens == 6
    with pytest.raises(BudgetExceeded, match="max_total_tokens"):
        budget.tool_call()
    time[0] = 11.0
    with pytest.raises(BudgetExceeded, match="max_wall_seconds"):
        budget.step()


async def test_loop_respects_scene_stop_condition_and_step_budget():
    async def step(state):
        return state + 1

    budget = BudgetTracker(BudgetLimits(max_steps=2))
    assert await run_steps(0, step, lambda state: state == 2, budget) == 2
    assert budget.steps == 2
    with pytest.raises(BudgetExceeded, match="max_steps"):
        await run_steps(0, step, lambda state: state == 1, budget)


def test_memory_filters_before_selecting_latest_eight():
    history = [{"role": "user", "content": f" {i} ", "control": "private"} for i in range(12)]
    history.extend(
        [{"role": "tool", "content": "private"}, {"role": "assistant", "content": " "}, None]
    )
    assert MemoryAssembler().assemble(history) == tuple(
        {"role": "user", "content": str(i)} for i in range(4, 12)
    )
    assert MemoryAssembler(0).assemble(history) == ()


def test_validation_combines_issues_in_order_and_requires_all_failures_retryable():
    def ok(_):
        return ValidationOutcome(True)

    def retryable(_):
        return ValidationOutcome(False, ("format",), True)

    def permanent(_):
        return ValidationOutcome(False, ("policy",), False)

    assert ValidationPipeline((ok,)).validate("answer") == ValidationOutcome(True)
    assert ValidationPipeline((ok, retryable)).validate("answer") == ValidationOutcome(
        False, ("format",), True
    )
    assert ValidationPipeline((retryable, permanent)).validate("answer") == ValidationOutcome(
        False, ("format", "policy"), False
    )


class _Batch:
    latest_checkpoint_id: str | None = None


class MemorySession:
    def __init__(self, saver):
        self.saver = saver

    def take_batch(self, *, thread_id):
        checkpoint = self.saver.get_tuple({"configurable": {"thread_id": thread_id}})
        batch = _Batch()
        if checkpoint:
            batch.latest_checkpoint_id = checkpoint.checkpoint["id"]
        return batch


class MemoryPort:
    def __init__(self):
        self.saver = InMemorySaver()
        self.opened = []

    def open_session(self, thread_id, checkpoint_id):
        self.opened.append((thread_id, checkpoint_id))
        return MemorySession(self.saver)


class ClearingMemorySession(MemorySession):
    def __init__(self, saver):
        super().__init__(saver)
        self._taken = False

    def take_batch(self, *, thread_id):
        if self._taken:
            return _Batch()
        self._taken = True
        return super().take_batch(thread_id=thread_id)


class ClearingMemoryPort(MemoryPort):
    def open_session(self, thread_id, checkpoint_id):
        self.opened.append((thread_id, checkpoint_id))
        return ClearingMemorySession(self.saver)


async def test_bridge_maps_real_graph_interrupt_and_validates_exact_resume(run_context):
    class State(TypedDict):
        question: str
        decision: NotRequired[str]

    def review(state: State):
        resumed = interrupt(APPROVAL)
        return {"decision": resumed["decision"]}

    builder = StateGraph(State)
    builder.add_node("private_node", review)
    builder.add_edge(START, "private_node")
    builder.add_edge("private_node", END)
    graph = builder.compile()
    checkpoints = MemoryPort()
    bridge = LangGraphScenarioBridge(checkpoints)

    async def advance(checkpoint_id=None, signal=None):
        return await bridge.advance(
            graph,
            run_context,
            checkpoint_id,
            signal,
            initial_input=lambda: {"question": "Hi"},
            result_payload=lambda state: {"decision": state["decision"]},
        )

    waiting = await advance()
    assert waiting.kind == "wait_approval"
    draft = waiting.approval_draft
    assert draft.canonical_args_hash == canonical_digest(APPROVAL["arguments"])
    checkpoint_id = waiting.checkpoint_batch.latest_checkpoint_id
    assert checkpoint_id and draft.interrupt_id and graph.checkpointer is None
    wrong = ResumeSignal("first", "approval", "wrong", {"decision": "approved"})
    no_checkpoint = await advance(signal=wrong)
    assert no_checkpoint.kind == "failed"
    mismatch = await advance(checkpoint_id, wrong)
    assert mismatch.kind == "failed"
    assert mismatch.candidate_events[0].payload == {"error_code": "approval_mismatch"}
    done = await advance(checkpoint_id, replace(wrong, interrupt_id=draft.interrupt_id))
    assert done.kind == "succeeded"
    assert done.result_payload == {"decision": "approved"}
    assert done.candidate_events[0].event_type == "run.succeeded"
    assert checkpoints.opened == [
        ("tenant:run", None),
        ("tenant:run", None),
        ("tenant:run", checkpoint_id),
        ("tenant:run", checkpoint_id),
    ]


async def test_loop_cancels_a_step_at_its_wall_deadline():
    cancelled = asyncio.Event()

    async def stalled(_):
        try:
            await asyncio.Future()
        finally:
            cancelled.set()

    budget = BudgetTracker(BudgetLimits(max_wall_seconds=0.02))
    with pytest.raises(BudgetExceeded, match="max_wall_seconds"):
        await asyncio.wait_for(run_steps(0, stalled, lambda _: False, budget), timeout=0.5)
    assert cancelled.is_set()


async def test_loop_preserves_a_step_timeout_inside_the_wall_budget():
    async def timed_out(_):
        raise TimeoutError("step dependency")

    with pytest.raises(TimeoutError, match="step dependency"):
        await run_steps(0, timed_out, lambda _: False, BudgetTracker(BudgetLimits()))


@pytest.mark.parametrize("position", ["before", "after", "nested"])
async def test_bridge_static_interrupt_does_not_publish_success(run_context, position):
    class State(TypedDict):
        text: str

    observed = []

    def child(state: State):
        observed.append(state["text"])
        return state

    builder = StateGraph(State)
    builder.add_node("child", child)
    builder.add_edge(START, "child")
    builder.add_edge("child", END)
    if position == "nested":
        parent = StateGraph(State)
        parent.add_node("nested", builder.compile(interrupt_before=["child"]))
        parent.add_edge(START, "nested")
        parent.add_edge("nested", END)
        graph = parent.compile()
    else:
        graph = builder.compile(**{f"interrupt_{position}": ["child"]})

    outcome = await LangGraphScenarioBridge(MemoryPort()).advance(
        graph,
        run_context,
        None,
        None,
        initial_input=lambda: {"text": "original"},
        result_payload=dict,
    )
    assert outcome.kind == "failed"
    assert outcome.approval_draft is None
    assert outcome.result_payload is None
    assert [event.event_type for event in outcome.candidate_events] == ["run.failed"]
    assert outcome.error_code == "approval_mismatch"
    assert observed == (["original"] if position == "after" else [])


@pytest.mark.parametrize(
    "invalid",
    [
        {"tool_name": "bad\x00name"},
        {"target_resource": "bad\ud800target"},
        {"reason": "bad\x00reason"},
        {"arguments": {"nested": ["bad\ud800argument"]}},
        {"expires_at": "yesterday"},
        {"expires_at": datetime(2026, 12, 28)},
    ],
)
def test_approval_hook_rejects_invalid_persistence_fields(invalid):
    with pytest.raises(ApprovalMismatch):
        ApprovalHook().approval_draft({**APPROVAL, **invalid}, "interrupt")


def test_approval_hook_preserves_mapping_expiry_and_authors_interrupt_id():
    expiry = datetime(2026, 12, 28, tzinfo=UTC)
    draft = ApprovalHook().approval_draft(
        {**APPROVAL, "expires_at": expiry, "reason": "review", "interrupt_id": "untrusted"},
        "actual",
    )
    assert (draft.expires_at, draft.reason, draft.interrupt_id) == (expiry, "review", "actual")


def test_approval_hook_parses_reapproval_supersede_fields():
    draft = ApprovalHook().approval_draft(
        {
            **APPROVAL,
            "supersedes_approval_id": "approval-old",
            "supersedes_status": "expired",
        },
        "interrupt",
    )
    assert draft.supersedes_approval_id == "approval-old"
    assert draft.supersedes_status == "expired"


@pytest.mark.parametrize("status", ["consumed", "rejected", "", 1])
def test_approval_hook_rejects_invalid_supersede_status(status):
    with pytest.raises(ApprovalMismatch):
        ApprovalHook().approval_draft({**APPROVAL, "supersedes_status": status}, "interrupt")


async def test_bridge_maps_reapproval_and_keeps_interrupt_mismatch_failed(run_context):
    class State(TypedDict):
        question: str
        decision: NotRequired[str]

    def review(state: State):
        resumed = interrupt(
            {
                **APPROVAL,
                "supersedes_approval_id": "approval-old",
                "supersedes_status": "invalidated",
            }
        )
        return {"decision": resumed["decision"]}

    builder = StateGraph(State)
    builder.add_node("private_node", review)
    builder.add_edge(START, "private_node")
    builder.add_edge("private_node", END)
    graph = builder.compile()
    bridge = LangGraphScenarioBridge(MemoryPort())
    waiting = await bridge.advance(
        graph,
        run_context,
        None,
        None,
        initial_input=lambda: {"question": "Hi"},
        result_payload=lambda state: {"decision": state["decision"]},
    )
    assert waiting.kind == "wait_approval"
    assert waiting.invalidated_approval_id == "approval-old"
    assert waiting.invalidated_approval_status == "invalidated"
    mismatch = await bridge.advance(
        graph,
        run_context,
        waiting.checkpoint_batch.latest_checkpoint_id,
        ResumeSignal("sig", "approval", "wrong", {"decision": "approved"}),
        initial_input=lambda: {"question": "Hi"},
        result_payload=lambda state: {"decision": state["decision"]},
    )
    assert mismatch.kind == "failed"
    assert mismatch.error_code == "approval_mismatch"


async def test_bridge_resume_input_restarts_completed_reconcile_checkpoint(run_context):
    class State(TypedDict):
        pending: NotRequired[str]
        done: NotRequired[bool]
        resumed: NotRequired[bool]

    def finish(state: State):
        if state.get("resumed"):
            return {"pending": None, "done": True, "resumed": True}
        return {"pending": "op-1", "done": True}

    builder = StateGraph(State)
    builder.add_node("finish", finish)
    builder.add_edge(START, "finish")
    builder.add_edge("finish", END)
    graph = builder.compile()
    checkpoints = MemoryPort()
    bridge = LangGraphScenarioBridge(checkpoints)

    def outcome_from_state(state, batch):
        if state.get("done") and state.get("pending") == "op-1" and not state.get("resumed"):
            from nexa.contracts.run import ScenarioOutcome

            return ScenarioOutcome("reconcile", checkpoint_batch=batch)
        if state.get("resumed"):
            from nexa.contracts.run import CandidateEvent, ScenarioOutcome

            return ScenarioOutcome(
                "succeeded",
                checkpoint_batch=batch,
                candidate_events=(CandidateEvent("run.succeeded", {"ok": True}),),
                result_payload={"ok": True},
            )
        return None

    first = await bridge.advance(
        graph,
        run_context,
        None,
        None,
        initial_input=lambda: {},
        result_payload=dict,
        resume_input=lambda values: (
            {"pending": values.get("pending"), "resumed": True} if values.get("pending") else None
        ),
        outcome_from_state=outcome_from_state,
    )
    assert first.kind == "reconcile"
    checkpoint_id = first.checkpoint_batch.latest_checkpoint_id
    second = await bridge.advance(
        graph,
        run_context,
        checkpoint_id,
        None,
        initial_input=lambda: {},
        result_payload=dict,
        resume_input=lambda values: (
            {"pending": values.get("pending"), "resumed": True} if values.get("pending") else None
        ),
        outcome_from_state=outcome_from_state,
    )
    assert second.kind == "succeeded"
    assert second.result_payload == {"ok": True}


async def test_bridge_maps_manual_review_from_state(run_context):
    async def review(_state):
        return {"outcome_kind": "manual_review", "error_code": "lookup_unsupported"}

    builder = StateGraph(dict)
    builder.add_node("review", review)
    builder.add_edge(START, "review")
    builder.add_edge("review", END)
    graph = builder.compile()

    def outcome_from_state(state, batch):
        from nexa.contracts.run import CandidateEvent, ScenarioOutcome

        if state.get("outcome_kind") == "manual_review":
            return ScenarioOutcome(
                "manual_review",
                checkpoint_batch=batch,
                candidate_events=(
                    CandidateEvent("run.manual_review", {"error_code": state["error_code"]}),
                ),
                error_code=state["error_code"],
            )
        return None

    outcome = await LangGraphScenarioBridge(MemoryPort()).advance(
        graph,
        run_context,
        None,
        None,
        initial_input=lambda: {},
        result_payload=dict,
        outcome_from_state=outcome_from_state,
    )
    assert outcome.kind == "manual_review"
    assert outcome.error_code == "lookup_unsupported"


@pytest.mark.parametrize(
    "error",
    [
        ReplayBlocked("blocked"),
        ControlStoreUnavailableError("control down"),
        KnowledgeStoreUnavailableError("knowledge down"),
    ],
)
async def test_bridge_passthrough_store_errors_only_during_offline_replay(run_context, error):
    async def boom(_state):
        raise error

    builder = StateGraph(dict)
    builder.add_node("raise_error", boom)
    builder.add_edge(START, "raise_error")
    builder.add_edge("raise_error", END)
    graph = builder.compile()
    bridge = LangGraphScenarioBridge(MemoryPort())
    live = await bridge.advance(
        graph,
        run_context,
        None,
        None,
        initial_input=lambda: {"ok": True},
        result_payload=dict,
    )
    assert live.kind == "failed"
    assert live.error_code == error.code
    replay_ctx = replace(run_context, mode="offline_replay")
    with pytest.raises(type(error)):
        await bridge.advance(
            graph,
            replay_ctx,
            None,
            None,
            initial_input=lambda: {"ok": True},
            result_payload=dict,
        )


async def test_bridge_keeps_checkpoint_when_finalizer_raises(run_context):
    async def finish(_state):
        return {"answer": "ok"}

    builder = StateGraph(dict)
    builder.add_node("finish", finish)
    builder.add_edge(START, "finish")
    builder.add_edge("finish", END)
    graph = builder.compile()

    def boom(_state, _payload):
        raise DomainError("step budget exceeded", code="budget_exceeded")

    outcome = await LangGraphScenarioBridge(ClearingMemoryPort()).advance(
        graph,
        run_context,
        None,
        None,
        initial_input=lambda: {},
        result_payload=lambda state: {"answer": state.get("answer")},
        finalize_success=boom,
    )
    assert outcome.kind == "failed"
    assert outcome.error_code == "budget_exceeded"
    assert outcome.checkpoint_batch is not None
    assert outcome.checkpoint_batch.latest_checkpoint_id
