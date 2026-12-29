from collections.abc import Mapping
from typing import Any, NotRequired, TypedDict

from langgraph.graph import END, START, StateGraph
from langgraph.runtime import Runtime

from nexa.contracts.errors import DomainError, ModelTimeoutError, ModelUnavailableError
from nexa.contracts.model import ChatRequest, Usage
from nexa.contracts.ports.model_gateway import ModelGatewayPort, observe_chat_attempts
from nexa.contracts.run import (
    ResumeSignal,
    ScenarioCheckpointPort,
    ScenarioManifest,
    ScenarioOutcome,
    ScenarioRunContext,
    validate_persistable_string,
)

from ...kernel.budget import BudgetLimits, BudgetTracker
from ...kernel.memory import ChatMessage, MemoryAssembler
from ...kernel.validation import ValidationOutcome, ValidationPipeline
from ...langgraph_bridge import LangGraphScenarioBridge

_MAX_QUESTION_LENGTH = 2000
_MAX_ANSWER_LENGTH = 16_000
_SYSTEM_PROMPT = "你是通用对话助手。请用用户使用的语言回答问题。"


class GeneralChatState(TypedDict):
    question: str
    history: tuple[ChatMessage, ...]
    answer: NotRequired[str]


class _ExecutionContext(TypedDict):
    budget: BudgetTracker
    run_id: str


def _validate_answer(answer: str) -> ValidationOutcome:
    if not answer:
        return ValidationOutcome(False, ("empty_answer",), retryable=True)
    if len(answer) > _MAX_ANSWER_LENGTH:
        return ValidationOutcome(False, ("answer_too_long",), retryable=True)
    try:
        validate_persistable_string(answer)
    except ValueError:
        return ValidationOutcome(False, ("invalid_answer_text",), retryable=True)
    return ValidationOutcome(True)


class GeneralChatScenario:
    scene_id = "general_chat"
    scene_version = "1"
    manifest = ScenarioManifest(
        state_codec_version="general-chat/1",
        policy_version="read-only/1",
        model_route_version="chat-default/1",
        prompt_versions={"system": "general-chat-system/1"},
    )

    def __init__(
        self,
        model_gateway: ModelGatewayPort | None,
        checkpoints: ScenarioCheckpointPort,
        budget: BudgetLimits | None = None,
        model: str = "chat-default",
    ) -> None:
        self._model_gateway = model_gateway
        self._model = model
        self._budget = budget if budget is not None else BudgetLimits()
        self._memory = MemoryAssembler()
        self._validation = ValidationPipeline((_validate_answer,))
        self._bridge = LangGraphScenarioBridge(checkpoints)
        graph = StateGraph(GeneralChatState, context_schema=_ExecutionContext)
        graph.add_node("reply", self._reply)
        graph.add_edge(START, "reply")
        graph.add_edge("reply", END)
        self._graph = graph.compile()

    def _initial_state(self, payload: Mapping[str, Any]) -> GeneralChatState:
        question = payload.get("question")
        history = payload.get("history", ())
        if (
            not isinstance(question, str)
            or not question.strip()
            or len(question) > _MAX_QUESTION_LENGTH
            or not isinstance(history, (list, tuple))
        ):
            raise DomainError("invalid general chat input", code="invalid_scenario_input")
        try:
            validate_persistable_string(question)
        except ValueError as exc:
            raise DomainError("invalid general chat input", code="invalid_scenario_input") from exc
        return {"question": question.strip(), "history": self._memory.assemble(history)}

    async def _reply(
        self, state: GeneralChatState, runtime: Runtime[_ExecutionContext]
    ) -> dict[str, str]:
        budget = runtime.context["budget"]
        budget.step()
        gateway = self._model_gateway
        if gateway is None:
            raise ModelUnavailableError("chat model gateway is not configured")
        budget.model_call()
        observed_usage = False

        def record_attempt(usage: Usage) -> None:
            nonlocal observed_usage
            observed_usage = True
            budget.record_usage(usage)

        request = ChatRequest(
            self._model,
            (
                {"role": "system", "content": _SYSTEM_PROMPT},
                *state["history"],
                {"role": "user", "content": state["question"]},
            ),
            max_tokens=budget.remaining_tokens(),
            run_id=runtime.context["run_id"],
            timeout=budget.remaining_seconds(),
        )
        with observe_chat_attempts(request, record_attempt, before_attempt=budget.remaining_tokens):
            try:
                response = await budget.wait(lambda: gateway.acomplete(request))
            except ModelTimeoutError:
                budget.remaining_seconds()
                raise
        if not observed_usage:
            budget.record_usage(response.usage)
        answer = (response.content or "").strip()
        result = self._validation.validate(answer)
        if not result.passed:
            raise DomainError("invalid chat answer", code=result.issues[0])
        return {"answer": answer}

    def _result_payload(self, state: GeneralChatState) -> Mapping[str, Any]:
        return {
            "scene_id": self.scene_id,
            "answer": state["answer"],
            "citations": [],
            "partial": False,
        }

    async def advance(
        self, ctx: ScenarioRunContext, checkpoint_id: str | None, signal: ResumeSignal | None
    ) -> ScenarioOutcome:
        return await self._bridge.advance(
            self._graph,
            ctx,
            checkpoint_id,
            signal,
            initial_input=lambda: self._initial_state(ctx.snapshot.input_payload),
            result_payload=self._result_payload,
            graph_context={"budget": BudgetTracker(self._budget), "run_id": ctx.run_id},
        )
