import asyncio
from collections import deque
from dataclasses import replace

import pytest
from pydantic import BaseModel

from nexa.contracts.errors import (
    CircuitBreakerOpenError,
    ModelNotRegisteredError,
    ModelRequestError,
    ModelTimeoutError,
    ModelUnavailableError,
    StructuredOutputUnsupportedError,
    StructuredOutputValidationError,
    ToolArgumentsValidationError,
    ToolCallingUnsupportedError,
)
from nexa.contracts.model import (
    ChatRequest,
    ChatResponse,
    ChatStreamChunk,
    CircuitBreakerConfig,
    ModelDeploymentSpec,
    ModelRouterConfig,
    ToolCall,
    ToolCallDelta,
    Usage,
)
from nexa.l5_model_gateway import ChatClient, ModelGateway, ModelRouter, NoopModelHook

PRIMARY = ModelDeploymentSpec(
    "one", "chat", "primary", "physical-one", supports_tools=True, supports_structured_output=True
)
BACKUP = replace(
    PRIMARY,
    deployment_id="two",
    logical_model="backup",
    provider="secondary",
    provider_model="physical-two",
)
TOOLS = ({"type": "function", "function": {"name": "lookup"}},)
REQUEST = ChatRequest("chat", ({"role": "user", "content": "hello"},), run_id="run-78")


class Payload(BaseModel):
    count: int


class Provider:
    def __init__(self, *results):
        self.results = deque(results)
        self.calls = []
        self.closed = 0

    async def acomplete(self, request, *, deployment=None):
        self.calls.append((request, deployment))
        item = self.results.popleft()
        if isinstance(item, BaseException):
            raise item
        if callable(item):
            return await item()
        return item

    async def astream(self, request, *, deployment=None):
        self.calls.append((request, deployment))
        try:
            for item in self.results.popleft():
                if isinstance(item, BaseException):
                    raise item
                yield item
        finally:
            self.closed += 1


class Ledger:
    def __init__(self):
        self.records = []

    async def record(self, *args):
        self.records.append(args)


def gateway(provider, *, deployments=(PRIMARY,), ledger=None, hooks=(), clock=None, **settings):
    config = ModelRouterConfig(deployments, **settings)
    router = ModelRouter(config, **({"clock": clock} if clock else {}))
    return ModelGateway(provider, router, ledger_hook=ledger, hooks=hooks)


async def collect(stream):
    return [event async for event in stream]


async def test_acomplete_and_astream_passthrough_tools_and_tool_choice():
    assert ChatClient is ModelGateway
    request = replace(
        REQUEST, tools=TOOLS, tool_choice={"type": "function", "function": {"name": "lookup"}}
    )
    provider = Provider(ChatResponse(), [ChatStreamChunk(finish_reason="stop")])
    client = gateway(provider)
    await client.acomplete(request)
    await collect(client.astream(request))
    assert provider.calls == [(request, "one"), (request, "one")]


async def test_astream_aggregates_fragmented_and_interleaved_tool_calls_by_call_id():
    provider = Provider(
        [
            ChatStreamChunk(
                text_delta="before", tool_call_deltas=(ToolCallDelta(0, "a", "lookup", '{"co'),)
            ),
            ChatStreamChunk(
                tool_call_deltas=(
                    ToolCallDelta(1, "b", "lookup", '{"count":'),
                    ToolCallDelta(0, arguments_delta='unt":'),
                )
            ),
            ChatStreamChunk(
                tool_call_deltas=(
                    ToolCallDelta(1, arguments_delta="2}"),
                    ToolCallDelta(0, "a", arguments_delta="1}"),
                ),
                finish_reason="tool_calls",
            ),
            ChatStreamChunk(usage=Usage(1, 2, 3), model="actual"),
        ]
    )
    client = gateway(provider)
    stream = client.astream(replace(REQUEST, tools=TOOLS), tool_models={"lookup": Payload})
    delta = await anext(stream)
    assert delta.kind == "content_delta" and not delta.tool_calls
    assert provider.closed == 0
    tools, completed = await collect(stream)
    assert tools.kind == "tool_calls"
    assert tools.tool_calls == (
        ToolCall("a", "lookup", {"count": 1}),
        ToolCall("b", "lookup", {"count": 2}),
    )
    assert completed.kind == "completed" and completed.tool_calls == tools.tool_calls
    assert completed.usage == Usage(1, 2, 3)
    assert completed.model == "actual" and completed.finish_reason == "tool_calls"
    assert provider.closed == 1


@pytest.mark.parametrize("invalid", ['{"count":', "[]", "{}", '{"count":"1"}', '{"count":NaN}'])
async def test_tool_arguments_strict_validation_rejects_malformed_or_coerced_types(invalid):
    provider = Provider(
        ChatResponse(
            tool_calls=(ToolCall("a", "lookup", {"count": 1}), ToolCall("b", "lookup", invalid))
        ),
        [
            ChatStreamChunk(
                tool_call_deltas=(
                    ToolCallDelta(0, "a", "lookup", '{"count":1}'),
                    ToolCallDelta(1, "b", "lookup", invalid),
                )
            )
        ],
    )
    client = gateway(provider, num_retries=2)
    request = replace(REQUEST, tools=TOOLS)
    with pytest.raises(ToolArgumentsValidationError):
        await client.acomplete(request, tool_models={"lookup": Payload})
    events = []
    with pytest.raises(ToolArgumentsValidationError):
        async for event in client.astream(request, tool_models={"lookup": Payload}):
            events.append(event)
    assert not events and len(provider.calls) == 2 and provider.closed == 1


@pytest.mark.parametrize(
    "deltas",
    [
        (ToolCallDelta(0, arguments_delta="{}"),),
        (ToolCallDelta(0, "a", arguments_delta="{}"),),
        (ToolCallDelta(0, "a", "lookup", "{"), ToolCallDelta(0, "b", "lookup", "}")),
        (ToolCallDelta(0, "a", "lookup", "{"), ToolCallDelta(0, "a", "other", "}")),
    ],
)
async def test_astream_rejects_conflicting_or_missing_fragment_identity(deltas):
    provider = Provider([ChatStreamChunk(tool_call_deltas=deltas)])
    with pytest.raises(ToolArgumentsValidationError):
        await collect(gateway(provider).astream(replace(REQUEST, tools=TOOLS)))
    assert provider.closed == 1


@pytest.mark.parametrize("request_update", [{"tools": TOOLS}, {"tool_choice": "required"}])
async def test_tools_fail_closed_when_route_unsupported(request_update):
    provider, ledger = Provider(), Ledger()
    unsupported = ModelDeploymentSpec("id", "chat", "p", "m")
    client = gateway(provider, deployments=(unsupported,), ledger=ledger)
    request = replace(REQUEST, **request_update)
    with pytest.raises(ToolCallingUnsupportedError):
        await client.acomplete(request)
    with pytest.raises(ToolCallingUnsupportedError):
        await collect(client.astream(request))
    assert not provider.calls and not ledger.records


async def test_structured_output_acomplete_and_astream_with_response_model_strict():
    provider = Provider(
        ChatResponse('{"count":1}'),
        [ChatStreamChunk(text_delta='{"count":'), ChatStreamChunk(text_delta="2}")],
        ChatResponse('{"count":3}'),
    )
    client = gateway(provider)
    assert (await client.acomplete(REQUEST, response_model=Payload)).parsed == Payload(count=1)
    assert (await collect(client.astream(REQUEST, response_model=Payload)))[-1].parsed == Payload(
        count=2
    )
    fmt = provider.calls[0][0].response_format
    assert fmt == provider.calls[1][0].response_format
    assert fmt["type"] == "json_schema" and fmt["json_schema"]["strict"] is True
    assert fmt["json_schema"]["name"] == "Payload"
    assert fmt["json_schema"]["schema"]["additionalProperties"] is False
    await client.acomplete(replace(REQUEST, response_format=fmt))
    assert provider.calls[-1][0].response_format is fmt


@pytest.mark.parametrize(
    "fmt",
    [
        {"type": "json_object"},
        {"type": "json_schema", "json_schema": {"name": "test", "schema": {}, "strict": False}},
        {"type": "json_schema", "json_schema": {"name": "test", "schema": {}, "strict": 1}},
        {"type": "json_schema", "json_schema": {"name": "", "schema": {}, "strict": True}},
    ],
)
async def test_response_format_rejects_non_json_schema_or_strict_false(fmt):
    provider = Provider()
    client = gateway(provider)
    req = replace(REQUEST, response_format=fmt)
    with pytest.raises(ModelRequestError):
        await client.acomplete(req)
    with pytest.raises(ModelRequestError):
        await collect(client.astream(req))
    assert not provider.calls


@pytest.mark.parametrize(
    "invalid", ['{"count":', '{"count":"1"}', "", "{}", '{"count":1,"ignored":NaN}']
)
async def test_structured_output_validation_error_on_invalid_json_or_strict_type_mismatch(invalid):
    provider = Provider(ChatResponse(invalid), [ChatStreamChunk(text_delta=invalid)])
    ledger = Ledger()
    client = gateway(provider, ledger=ledger, num_retries=1)
    with pytest.raises(StructuredOutputValidationError):
        await client.acomplete(REQUEST, response_model=Payload)
    with pytest.raises(StructuredOutputValidationError):
        await collect(client.astream(REQUEST, response_model=Payload))
    assert [record[-1] for record in ledger.records] == ["error", "error"]
    assert len(provider.calls) == 2


async def test_structured_output_fail_closed_and_never_falls_back_to_unsupported_route():
    unsupported_primary = replace(PRIMARY, supports_structured_output=False)
    unsupported_backup = replace(BACKUP, supports_structured_output=False)
    fallback = {"chat": ("backup",)}
    provider = Provider(ModelUnavailableError("primary failed"))
    client = gateway(
        provider, deployments=(unsupported_primary, unsupported_backup), fallbacks=fallback
    )
    with pytest.raises(StructuredOutputUnsupportedError):
        await client.acomplete(REQUEST, response_model=Payload)
    assert not provider.calls
    client = gateway(provider, deployments=(PRIMARY, unsupported_backup), fallbacks=fallback)
    with pytest.raises(ModelUnavailableError, match="primary failed"):
        await client.acomplete(REQUEST, response_model=Payload)
    assert [deployment for _, deployment in provider.calls] == ["one"]
    assert provider.calls[0][0].response_format is not None


async def test_retry_and_fallback_records_every_attempt_with_shared_call_id():
    usage = Usage(2, 3, 5)
    provider = Provider(
        ModelTimeoutError("first"),
        ModelUnavailableError("retry"),
        ChatResponse("ok", usage=usage, provider="actual", model="reported"),
        ChatResponse("another"),
    )
    ledger = Ledger()
    client = gateway(
        provider,
        deployments=(PRIMARY, BACKUP),
        fallbacks={"chat": ("backup",)},
        num_retries=1,
        ledger=ledger,
    )
    assert (await client.acomplete(REQUEST)).content == "ok"
    call_id = ledger.records[0][1]
    assert call_id
    assert ledger.records == [
        ("run-78", call_id, 1, "primary", "physical-one", Usage(), "timeout"),
        ("run-78", call_id, 2, "primary", "physical-one", Usage(), "error"),
        ("run-78", call_id, 3, "actual", "reported", usage, "success"),
    ]
    assert [deployment for _, deployment in provider.calls] == ["one", "one", "two"]
    await client.acomplete(replace(REQUEST, run_id=None))
    assert ledger.records[-1][0] == "" and ledger.records[-1][1] != call_id


async def test_ledger_records_all_fixed_outcomes_including_cancelled():
    cancelled = asyncio.CancelledError("original")
    provider = Provider(
        [
            ModelTimeoutError("pre-yield"),
        ],
        [
            ChatStreamChunk(text_delta="published", usage=Usage(2, 3, 5)),
            ModelUnavailableError("late"),
        ],
        [cancelled],
        [ChatStreamChunk(finish_reason="stop")],
    )
    ledger = Ledger()
    client = gateway(provider, num_retries=3, ledger=ledger)
    stream = client.astream(REQUEST)
    assert (await anext(stream)).text_delta == "published"
    with pytest.raises(ModelUnavailableError, match="late"):
        await anext(stream)
    assert len(provider.calls) == 2
    assert ledger.records[1][-2] == Usage(2, 3, 5)
    with pytest.raises(asyncio.CancelledError) as error:
        await collect(client.astream(REQUEST))
    assert error.value is cancelled
    await collect(client.astream(REQUEST))
    assert [entry[-1] for entry in ledger.records] == ["timeout", "error", "cancelled", "success"]
    assert provider.closed == 4


async def test_stream_retries_only_before_text_and_discards_previous_tool_fragments():
    provider = Provider(
        [
            ChatStreamChunk(tool_call_deltas=(ToolCallDelta(0, "old", "lookup", "{"),)),
            ModelUnavailableError("early"),
        ],
        [ChatStreamChunk(tool_call_deltas=(ToolCallDelta(0, "new", "lookup", '{"count":2}'),))],
    )
    client = gateway(provider, num_retries=1)
    events = await collect(
        client.astream(replace(REQUEST, tools=TOOLS), tool_models={"lookup": Payload})
    )
    assert events[0].tool_calls == (ToolCall("new", "lookup", {"count": 2}),)
    assert provider.closed == 2


async def test_stream_close_records_cancelled_once():
    provider = Provider([ChatStreamChunk(text_delta="hello"), ChatStreamChunk(text_delta="bye")])
    ledger = Ledger()
    stream = gateway(provider, ledger=ledger).astream(REQUEST)
    await anext(stream)
    await stream.aclose()
    assert provider.closed == 1
    assert len(ledger.records) == 1 and ledger.records[0][-1] == "cancelled"


async def test_circuit_breaker_opens_skips_and_recovers_via_half_open():
    now = 0.0
    started, resume = asyncio.Event(), asyncio.Event()

    async def probe():
        started.set()
        await resume.wait()
        return ChatResponse("recovered")

    provider = Provider(
        ModelUnavailableError("first"),
        ModelUnavailableError("second"),
        ModelUnavailableError("probe failed"),
        probe,
        ChatResponse("closed"),
    )
    ledger = Ledger()
    client = gateway(
        provider, ledger=ledger, clock=lambda: now, circuit_breaker=CircuitBreakerConfig(2, 5)
    )
    for message in ("first", "second"):
        with pytest.raises(ModelUnavailableError, match=message):
            await client.acomplete(REQUEST)
    with pytest.raises(CircuitBreakerOpenError):
        await client.acomplete(REQUEST)
    assert len(ledger.records) == 2
    now = 5
    with pytest.raises(ModelUnavailableError, match="probe failed"):
        await client.acomplete(REQUEST)
    now = 9
    with pytest.raises(CircuitBreakerOpenError):
        await client.acomplete(REQUEST)
    now = 10
    task = asyncio.create_task(client.acomplete(REQUEST))
    await asyncio.wait_for(started.wait(), timeout=1)
    with pytest.raises(CircuitBreakerOpenError):
        await client.acomplete(REQUEST)
    resume.set()
    assert (await task).content == "recovered"
    assert (await client.acomplete(REQUEST)).content == "closed"


async def test_ledger_hook_exception_propagates_without_swallowing():
    error = ModelUnavailableError("ledger failure")

    class FailingLedger:
        async def record(self, *args):
            raise error

    provider = Provider(ModelUnavailableError("attempt failure"), ChatResponse("unused"))
    client = gateway(provider, num_retries=3, ledger=FailingLedger())
    with pytest.raises(ModelUnavailableError) as caught:
        await client.acomplete(REQUEST)
    assert caught.value is error and len(provider.calls) == 1


async def test_round_robin_and_nonretryable_error():
    other = replace(PRIMARY, deployment_id="other")
    provider = Provider(ChatResponse("one"), ChatResponse("two"), ModelRequestError("bad input"))
    client = gateway(
        provider, deployments=(PRIMARY, other), routing_strategy="round-robin", num_retries=2
    )
    await client.acomplete(REQUEST)
    await client.acomplete(REQUEST)
    with pytest.raises(ModelRequestError, match="bad input"):
        await client.acomplete(REQUEST)
    with pytest.raises(ModelNotRegisteredError):
        await client.acomplete(replace(REQUEST, model="unknown"))
    assert [deployment for _, deployment in provider.calls] == ["one", "other", "one"]


async def test_model_hooks_before_request_and_after_response():
    class Hook:
        async def before_request(self, request):
            return replace(request, temperature=0.0)

        async def after_response(self, request, response):
            assert request.temperature == 0.0
            return replace(response, model="rewritten")

    response = ChatResponse("ok")
    noop = NoopModelHook()
    assert await noop.before_request(REQUEST) is REQUEST
    assert await noop.after_response(REQUEST, response) is response
    provider = Provider(response, [ChatStreamChunk(text_delta="yes")])
    client = gateway(provider, hooks=(noop, Hook()))
    assert (await client.acomplete(REQUEST)).model == "rewritten"
    assert (await collect(client.astream(REQUEST)))[-1].model == "rewritten"
    assert [req.temperature for req, _ in provider.calls] == [0.0, 0.0]


async def test_unsupported_request_is_rejected_before_hooks():
    class Hook:
        async def before_request(self, request):
            pytest.fail("unsupported requests must not reach pre-request hooks")

    provider = Provider()
    client = gateway(
        provider, deployments=(replace(PRIMARY, supports_tools=False),), hooks=(Hook(),)
    )
    request = replace(REQUEST, tools=TOOLS)
    with pytest.raises(ToolCallingUnsupportedError):
        await client.acomplete(request)
    with pytest.raises(ToolCallingUnsupportedError):
        await collect(client.astream(request))
    assert not provider.calls
