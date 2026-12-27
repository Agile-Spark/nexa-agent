import asyncio
from collections import deque
from dataclasses import dataclass, replace
from typing import Annotated

import pytest
from pydantic import BaseModel, ConfigDict, Field, RootModel, StringConstraints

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


@dataclass(frozen=True)
class FrozenChild:
    count: int


class NestedPayload(BaseModel):
    child: FrozenChild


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


@pytest.mark.parametrize("streaming", [False, True])
async def test_named_tool_choice_rejects_a_different_executable_tool(streaming):
    response = ChatResponse(tool_calls=(ToolCall("a", "other", {}),), finish_reason="tool_calls")
    provider = Provider(
        [
            ChatStreamChunk(
                tool_call_deltas=(ToolCallDelta(0, "a", "other", "{}"),),
                finish_reason="tool_calls",
            )
        ]
        if streaming
        else response
    )
    request = replace(
        REQUEST, tools=TOOLS, tool_choice={"type": "function", "function": {"name": "lookup"}}
    )
    with pytest.raises(ToolArgumentsValidationError):
        if streaming:
            await collect(gateway(provider).astream(request))
        else:
            await gateway(provider).acomplete(request)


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


@pytest.mark.parametrize(
    ("invalid", "stream_error"),
    [
        ('{"count":', "Invalid stream tool arguments"),
        ("[]", "Stream tool arguments must be a JSON object"),
        ("{}", "Invalid arguments for tool 'lookup'"),
        ('{"count":"1"}', "Invalid arguments for tool 'lookup'"),
        ('{"count":NaN}', "Invalid stream tool arguments"),
    ],
)
async def test_tool_arguments_strict_validation_rejects_malformed_or_coerced_types(
    invalid, stream_error
):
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
    with pytest.raises(ToolArgumentsValidationError, match="Invalid arguments for tool 'lookup'"):
        await client.acomplete(request, tool_models={"lookup": Payload})
    events = []
    with pytest.raises(ToolArgumentsValidationError, match=stream_error):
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


@pytest.mark.parametrize("streaming", [False, True])
async def test_hook_revalidates_nested_dataclass_strictly(streaming):
    class MutatingHook:
        async def before_request(self, request):
            return request

        async def after_response(self, request, response):
            object.__setattr__(response.parsed.child, "count", "2")
            return response

    result = ChatResponse('{"child":{"count":1}}')
    provider = Provider(
        [ChatStreamChunk(text_delta='{"child":{"count":1}}')] if streaming else result
    )
    client = gateway(provider, hooks=(MutatingHook(),))
    with pytest.raises(StructuredOutputValidationError):
        if streaming:
            await collect(client.astream(REQUEST, response_model=NestedPayload))
        else:
            await client.acomplete(REQUEST, response_model=NestedPayload)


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
        [
            ChatStreamChunk(
                tool_call_deltas=(ToolCallDelta(0, "new", "lookup", '{"count":2}'),),
                finish_reason="tool_calls",
            )
        ],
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


@pytest.mark.parametrize("stream", [False, True])
@pytest.mark.parametrize(
    "change", ["strict", "open_schema", "tools", "tool_choice", "mutate_choice"]
)
async def test_inbound_hooks_cannot_weaken_final_native_payload(stream, change):
    class Hook(NoopModelHook):
        async def before_request(self, request):
            if change == "strict":
                request.response_format["json_schema"]["strict"] = False
            elif change == "open_schema":
                request.response_format["json_schema"]["schema"]["additionalProperties"] = True
            elif change == "tools":
                return replace(request, tools=())
            elif change == "tool_choice":
                return replace(request, tool_choice=None)
            else:
                request.tool_choice["function"]["name"] = "other"
            return request

    provider = Provider()
    client = gateway(provider, hooks=(Hook(),))
    request = replace(
        REQUEST, tools=TOOLS, tool_choice={"type": "function", "function": {"name": "lookup"}}
    )
    with pytest.raises(ModelRequestError):
        if stream:
            await collect(client.astream(request, response_model=Payload))
        else:
            await client.acomplete(request, response_model=Payload)
    assert not provider.calls


@pytest.mark.parametrize("reason", ["tool_calls", "length", "content_filter"])
async def test_stream_rejects_tool_finish_without_required_fragments(reason):
    ledger = Ledger()
    provider = Provider([ChatStreamChunk(finish_reason=reason)])
    events = []
    with pytest.raises(ToolArgumentsValidationError):
        async for event in gateway(provider, ledger=ledger).astream(replace(REQUEST, tools=TOOLS)):
            events.append(event)
    assert not events
    assert len(ledger.records) == 1 and ledger.records[0][-1] == "error"


async def test_stream_validates_tool_calls_at_normal_exhaustion_without_finish_reason():
    ledger = Ledger()
    provider = Provider(
        [
            ChatStreamChunk(tool_call_deltas=(ToolCallDelta(0, "a", "lookup", '{"count":'),)),
            ChatStreamChunk(tool_call_deltas=(ToolCallDelta(0, arguments_delta="2}"),)),
        ]
    )
    events = await collect(
        gateway(provider, ledger=ledger).astream(
            replace(REQUEST, tools=TOOLS), tool_models={"lookup": Payload}
        )
    )
    assert [event.kind for event in events] == ["tool_calls", "completed"]
    assert events[0].tool_calls == events[1].tool_calls == (ToolCall("a", "lookup", {"count": 2}),)
    assert len(ledger.records) == 1 and ledger.records[0][-1] == "success"


@pytest.mark.parametrize("reason", ["length", "content_filter"])
async def test_stream_rejects_complete_json_when_tool_calls_were_truncated(reason):
    ledger = Ledger()
    provider = Provider(
        [
            ChatStreamChunk(
                text_delta="Working",
                tool_call_deltas=(ToolCallDelta(0, "a", "lookup", '{"count":1}'),),
            ),
            ChatStreamChunk(finish_reason=reason),
            ChatStreamChunk(usage=Usage(5, 1, 6)),
        ]
    )
    events = []
    with pytest.raises(ToolArgumentsValidationError, match="Incomplete"):
        async for event in gateway(provider, ledger=ledger).astream(
            replace(REQUEST, tools=TOOLS), tool_models={"lookup": Payload}
        ):
            events.append(event)
    assert [event.kind for event in events] == ["content_delta"]
    assert ledger.records[0][-2:] == (Usage(5, 1, 6), "error")


@pytest.mark.parametrize("stream", [False, True])
@pytest.mark.parametrize("change", ["bad_args", "bad_parsed", "bad_content", "valid", "content"])
async def test_outbound_hook_result_is_validated(stream, change):
    class Hook(NoopModelHook):
        async def after_response(self, request, response):
            assert response.parsed == Payload(count=1)
            assert response.tool_calls[0].arguments == {"count": 1}
            if change == "bad_args":
                return replace(response, tool_calls=(ToolCall("a", "lookup", {"count": "2"}),))
            if change == "bad_parsed":
                return replace(response, parsed=Payload.model_construct(count="2"))
            if change == "bad_content":
                return replace(response, content='{"count":"2"}')
            if change == "content":
                return replace(response, content='{"count":2}')
            return replace(
                response,
                parsed=Payload(count=2),
                tool_calls=(ToolCall("a", "lookup", {"count": 2}),),
            )

    provider = Provider(
        [
            ChatStreamChunk(
                text_delta='{"count":1}',
                tool_call_deltas=(ToolCallDelta(0, "a", "lookup", '{"count":1}'),),
                finish_reason="tool_calls",
            )
        ]
        if stream
        else ChatResponse('{"count":1}', (ToolCall("a", "lookup", {"count": 1}),))
    )
    ledger = Ledger()
    client = gateway(provider, hooks=(Hook(),), ledger=ledger)
    events = []

    async def invoke():
        request = replace(REQUEST, tools=TOOLS)
        if stream:
            async for event in client.astream(
                request, response_model=Payload, tool_models={"lookup": Payload}
            ):
                events.append(event)
            return events[-1]
        return await client.acomplete(
            request, response_model=Payload, tool_models={"lookup": Payload}
        )

    if change.startswith("bad_"):
        error = (
            ToolArgumentsValidationError
            if change == "bad_args"
            else StructuredOutputValidationError
        )
        with pytest.raises(error):
            await invoke()
        assert all(event.kind == "content_delta" for event in events)
        assert ledger.records[0][-1] == "error"
    else:
        response = await invoke()
        assert response.parsed == Payload(count=2)
        assert response.tool_calls[0].arguments == {"count": 2 if change == "valid" else 1}
        assert ledger.records[0][-1] == "success"
    assert len(provider.calls) == len(ledger.records) == 1


@pytest.mark.parametrize("stream", [False, True])
@pytest.mark.parametrize(
    "change", ["noop", "mutate", "replace", "clear", "invalid_mutation", "invalid_replacement"]
)
async def test_outbound_hooks_revalidate_excluded_aliased_nested_field(stream, change):
    class Excluded(BaseModel):
        count: int = Field(exclude=True, validation_alias="input_count")

    class Result(BaseModel):
        item: Excluded

    class Hook(NoopModelHook):
        async def after_response(self, request, response):
            assert response.parsed.item.count == 1
            if change == "noop":
                return response
            value = True if change.startswith("invalid") else 2
            if change in ("replace", "invalid_replacement"):
                return replace(
                    response,
                    parsed=Result.model_construct(item=Excluded.model_construct(count=value)),
                )
            response.parsed.item.count = value
            if change == "clear":
                return replace(response, parsed=None)
            return response

    content = '{"item":{"input_count":1}}'
    provider = Provider([ChatStreamChunk(text_delta=content)] if stream else ChatResponse(content))
    ledger = Ledger()
    client = gateway(provider, hooks=(NoopModelHook(), Hook()), ledger=ledger)

    async def invoke():
        if stream:
            return (await collect(client.astream(REQUEST, response_model=Result)))[-1]
        return await client.acomplete(REQUEST, response_model=Result)

    if change.startswith("invalid"):
        with pytest.raises(StructuredOutputValidationError):
            await invoke()
        assert ledger.records[0][-1] == "error"
    else:
        assert (await invoke()).parsed.item.count == (1 if change in ("noop", "clear") else 2)
        assert ledger.records[0][-1] == "success"


@pytest.mark.parametrize("stream", [False, True])
@pytest.mark.parametrize("pair", [(2, "new"), (True, "new"), (2, 3), (2,), (2, "new", "extra")])
async def test_outbound_hook_strictly_revalidates_heterogeneous_tuple(stream, pair):
    class Result(BaseModel):
        pair: tuple[int, str]
        tags: tuple[str, ...]

    class Hook(NoopModelHook):
        async def after_response(self, request, response):
            assert response.parsed == Result(pair=(1, "old"), tags=())
            return replace(response, parsed=Result.model_construct(pair=pair, tags=("tag",)))

    content = '{"pair":[1,"old"],"tags":[]}'
    provider = Provider([ChatStreamChunk(text_delta=content)] if stream else ChatResponse(content))
    ledger = Ledger()
    client = gateway(provider, hooks=(Hook(),), ledger=ledger)

    async def invoke():
        if stream:
            return (await collect(client.astream(REQUEST, response_model=Result)))[-1]
        return await client.acomplete(REQUEST, response_model=Result)

    if pair == (2, "new"):
        assert (await invoke()).parsed == Result(pair=pair, tags=("tag",))
        assert [record[-1] for record in ledger.records] == ["success"]
    else:
        with pytest.raises(StructuredOutputValidationError, match="model hook"):
            await invoke()
        assert [record[-1] for record in ledger.records] == ["error"]


@pytest.mark.parametrize("stream", [False, True])
@pytest.mark.parametrize("count", [2, "2"])
async def test_outbound_hook_revalidates_dataclass_inside_tuple_model(stream, count):
    class Result(BaseModel):
        pair: tuple[int, NestedPayload]

    class Hook(NoopModelHook):
        async def after_response(self, request, response):
            object.__setattr__(response.parsed.pair[1].child, "count", count)
            return response

    content = '{"pair":[1,{"child":{"count":1}}]}'
    provider = Provider([ChatStreamChunk(text_delta=content)] if stream else ChatResponse(content))
    ledger = Ledger()
    client = gateway(provider, hooks=(Hook(),), ledger=ledger)

    async def invoke():
        if stream:
            return (await collect(client.astream(REQUEST, response_model=Result)))[-1]
        return await client.acomplete(REQUEST, response_model=Result)

    if type(count) is int:
        assert (await invoke()).parsed.pair[1].child.count == 2
        assert [record[-1] for record in ledger.records] == ["success"]
    else:
        with pytest.raises(StructuredOutputValidationError, match="model hook"):
            await invoke()
        assert [record[-1] for record in ledger.records] == ["error"]


@pytest.mark.parametrize("stream", [False, True])
async def test_outbound_hook_accepts_none_at_a_fixed_tuple_position(stream):
    class Result(BaseModel):
        pair: tuple[int, None]

    class Hook(NoopModelHook):
        async def after_response(self, request, response):
            return replace(response, parsed=Result.model_validate({"pair": (2, None)}, strict=True))

    content = '{"pair":[1,null]}'
    provider = Provider([ChatStreamChunk(text_delta=content)] if stream else ChatResponse(content))
    ledger = Ledger()
    client = gateway(provider, hooks=(Hook(),), ledger=ledger)
    if stream:
        result = (await collect(client.astream(REQUEST, response_model=Result)))[-1]
    else:
        result = await client.acomplete(REQUEST, response_model=Result)
    assert result.parsed.pair == (2, None)
    assert [record[-1] for record in ledger.records] == ["success"]


async def test_generated_strict_schema_rejects_open_objects_before_calling_provider():
    class AllowsExtra(BaseModel):
        model_config = ConfigDict(extra="allow")
        count: int

    class HasMapping(BaseModel):
        items: list[dict[str, int]]

    class NestedAllowsExtra(BaseModel):
        item: AllowsExtra

    class PatternKeys(BaseModel):
        items: list[dict[Annotated[str, StringConstraints(pattern="^k")], int]]

    class Closed(BaseModel):
        model_config = ConfigDict(extra="forbid")
        item: Payload

    provider = Provider(ChatResponse('{"item":{"count":1}}'))
    client = gateway(provider)
    for invalid in (AllowsExtra, HasMapping, NestedAllowsExtra):
        with pytest.raises(ModelRequestError, match="additional object properties"):
            await client.acomplete(REQUEST, response_model=invalid)
        with pytest.raises(ModelRequestError, match="additional object properties"):
            await collect(client.astream(REQUEST, response_model=invalid))
    for invalid, error in ((PatternKeys, "patternProperties"), (RootModel[list[int]], "root")):
        with pytest.raises(ModelRequestError, match=error):
            await client.acomplete(REQUEST, response_model=invalid)
        with pytest.raises(ModelRequestError, match=error):
            await collect(client.astream(REQUEST, response_model=invalid))
    assert not provider.calls
    await client.acomplete(REQUEST, response_model=Closed)
    schema = provider.calls[0][0].response_format["json_schema"]["schema"]
    assert (
        schema["additionalProperties"]
        is schema["$defs"]["Payload"]["additionalProperties"]
        is False
    )


async def test_failed_attempts_keep_metadata_observed_before_validation_or_timeout():
    usage = Usage(2, 1, 3)
    provider = Provider(
        ChatResponse("bad", provider="actual", model="snapshot", usage=usage),
        [
            ChatStreamChunk(provider="actual"),
            ChatStreamChunk(model="snapshot", usage=usage),
            ModelTimeoutError("late"),
        ],
        [ChatStreamChunk(model="snapshot"), ModelTimeoutError("late")],
    )
    ledger = Ledger()
    client = gateway(provider, ledger=ledger)
    with pytest.raises(StructuredOutputValidationError):
        await client.acomplete(REQUEST, response_model=Payload)
    for _ in range(2):
        with pytest.raises(ModelTimeoutError):
            await collect(client.astream(REQUEST))
    assert [record[3:] for record in ledger.records] == [
        ("actual", "snapshot", usage, "error"),
        ("actual", "snapshot", usage, "timeout"),
        ("primary", "snapshot", Usage(), "timeout"),
    ]


async def test_nonretryable_half_open_failure_restarts_cooldown_but_cancellation_does_not():
    now = 0
    provider = Provider(
        ModelUnavailableError("open"),
        ModelRequestError("failed probe"),
        asyncio.CancelledError(),
        ChatResponse("recovered"),
    )
    client = gateway(provider, clock=lambda: now, circuit_breaker=CircuitBreakerConfig(1, 5))
    with pytest.raises(ModelUnavailableError, match="open"):
        await client.acomplete(REQUEST)
    now = 5
    with pytest.raises(ModelRequestError, match="failed probe"):
        await client.acomplete(REQUEST)
    for instant in (5, 9):
        now = instant
        with pytest.raises(CircuitBreakerOpenError):
            await client.acomplete(REQUEST)
        assert len(provider.calls) == 2
    now = 10
    with pytest.raises(asyncio.CancelledError):
        await client.acomplete(REQUEST)
    assert (await client.acomplete(REQUEST)).content == "recovered"
    assert len(provider.calls) == 4


@pytest.mark.parametrize("stream", [False, True])
@pytest.mark.parametrize(
    "error_type",
    [StructuredOutputUnsupportedError, ToolCallingUnsupportedError, asyncio.CancelledError],
)
async def test_failed_half_open_preflight_leaves_probe_available(stream, error_type):
    class PreflightProvider(Provider):
        async def validate_chat_request(self, request, *, deployment):
            if request.tools or request.response_format is not None:
                raise error_type("preflight failed")

    now = 0
    failure = ModelUnavailableError("open")
    provider = PreflightProvider(
        *(
            [[failure], [ChatStreamChunk(text_delta="recovered")]]
            if stream
            else [failure, ChatResponse("recovered")]
        )
    )
    ledger = Ledger()
    client = gateway(
        provider, ledger=ledger, clock=lambda: now, circuit_breaker=CircuitBreakerConfig(1, 5)
    )

    async def invoke(request, **kwargs):
        if stream:
            return "".join(
                event.text_delta or "" for event in await collect(client.astream(request, **kwargs))
            )
        return (await client.acomplete(request, **kwargs)).content

    with pytest.raises(ModelUnavailableError, match="open"):
        await invoke(REQUEST)
    now = 5
    with pytest.raises(error_type, match="preflight failed"):
        if error_type is StructuredOutputUnsupportedError:
            await invoke(REQUEST, response_model=Payload)
        else:
            await invoke(replace(REQUEST, tools=TOOLS))
    assert len(provider.calls) == 1
    assert [record[-1] for record in ledger.records] == ["error"]

    assert await invoke(REQUEST) == "recovered"
    assert len(provider.calls) == 2
    assert [record[-1] for record in ledger.records] == ["error", "success"]


@pytest.mark.parametrize("stream", [False, True])
async def test_structured_preflight_rejection_leaves_peer_available_without_retries(stream):
    peer = replace(BACKUP, logical_model=PRIMARY.logical_model)
    checked = []

    class PreflightProvider(Provider):
        async def validate_chat_request(self, request, *, deployment):
            assert request.response_format["json_schema"]["strict"] is True
            checked.append(deployment)
            if deployment == PRIMARY.deployment_id:
                raise StructuredOutputUnsupportedError("unsupported")

    content = '{"count":2}'
    provider = PreflightProvider(
        [ChatStreamChunk(text_delta=content)] if stream else ChatResponse(content)
    )
    ledger = Ledger()
    client = gateway(provider, deployments=(PRIMARY, peer), ledger=ledger, num_retries=0)
    if stream:
        result = (await collect(client.astream(REQUEST, response_model=Payload)))[-1]
    else:
        result = await client.acomplete(REQUEST, response_model=Payload)
    assert result.parsed == Payload(count=2)
    assert checked == [PRIMARY.deployment_id, peer.deployment_id]
    assert [deployment for _, deployment in provider.calls] == [peer.deployment_id]
    assert [(entry[2], entry[-1]) for entry in ledger.records] == [(1, "success")]


@pytest.mark.parametrize("stream", [False, True])
async def test_suspended_preflight_cannot_call_a_deployment_that_opened(stream):
    entered, release = asyncio.Event(), asyncio.Event()

    class PreflightProvider(Provider):
        async def validate_chat_request(self, request, *, deployment):
            if request.run_id == "paused":
                entered.set()
                await release.wait()

    failure = ModelUnavailableError("open")
    provider = PreflightProvider(
        *(
            [[failure], [ChatStreamChunk(text_delta="unexpected")]]
            if stream
            else [failure, ChatResponse("unexpected")]
        )
    )
    ledger = Ledger()
    client = gateway(
        provider, ledger=ledger, clock=lambda: 0, circuit_breaker=CircuitBreakerConfig(1, 5)
    )

    async def invoke(request):
        if stream:
            return await collect(client.astream(request))
        return await client.acomplete(request)

    pending = asyncio.create_task(invoke(replace(REQUEST, run_id="paused")))
    try:
        await asyncio.wait_for(entered.wait(), timeout=5)
        with pytest.raises(ModelUnavailableError, match="open"):
            await invoke(REQUEST)
        with pytest.raises(CircuitBreakerOpenError):
            await invoke(REQUEST)
        release.set()
        with pytest.raises(CircuitBreakerOpenError):
            await pending
    finally:
        if not pending.done():
            pending.cancel()
            await asyncio.gather(pending, return_exceptions=True)
    assert len(provider.calls) == 1
    assert [(entry[0], entry[-1]) for entry in ledger.records] == [(REQUEST.run_id, "error")]
