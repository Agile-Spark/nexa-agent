import ast
import asyncio
import json
import os
import textwrap
from pathlib import Path
from threading import Event
from unittest.mock import AsyncMock

import httpx
import litellm
import openai
import pytest
import yaml
from litellm.types.rerank import RerankResponse as SDKRerankResponse

from nexa.contracts.errors import (
    ModelRequestError,
    ModelResponseError,
    ModelTimeoutError,
    ModelUnavailableError,
    StructuredOutputUnsupportedError,
    ToolArgumentsValidationError,
    ToolCallingUnsupportedError,
)
from nexa.contracts.model import (
    ChatRequest,
    EmbedRequest,
    RerankRequest,
    RerankUsage,
    ToolCall,
    ToolCallDelta,
    Usage,
)
from nexa.l5_model_gateway import ModelGateway, ModelRouter
from nexa.l6_adapters.model_runtime import (
    LiteLLMModelProvider,
    LocalBgeM3Config,
    LocalBgeM3Embedder,
    load_model_config,
)
from nexa.l6_adapters.model_runtime.errors import translate_provider_error


@pytest.fixture
def config_path(tmp_path):
    path = tmp_path / "models.yaml"
    path.write_text(
        textwrap.dedent("""\
        model_list:
          - model_name: chat
            litellm_params:
              model: openai/gpt-4o-mini
              api_base: https://mock.invalid/v1
              api_key: mock-key
              num_retries: 99
              max_retries: 99
              fallbacks: [openai/unexpected]
          - model_name: embed
            model_info: {mode: embedding}
            litellm_params:
              model: openai/text-embedding-3-small
              api_base: https://mock.invalid/v1
              api_key: mock-key
          - model_name: rank
            model_info: {mode: rerank}
            litellm_params:
              model: cohere/rerank-v3.5
              api_base: https://mock.invalid/v1
              api_key: mock-key
        router_settings: {timeout: 10, num_retries: 3}
        """)
    )
    return path


class Stream:
    def __init__(self, *chunks, close_error=None):
        self.items = iter(chunks)
        self.closed = 0
        self.close_error = close_error

    def __aiter__(self):
        return self

    async def __anext__(self):
        item = next(self.items, None)
        if item is None:
            raise StopAsyncIteration
        if isinstance(item, BaseException):
            raise item
        return item

    async def aclose(self):
        self.closed += 1
        if self.close_error:
            raise self.close_error


async def test_litellm_provider_executes_single_physical_attempt_with_num_retries_zero(
    config_path, monkeypatch
):
    provider = LiteLLMModelProvider(load_model_config(config_path))
    streaming = Stream(
        {
            "choices": [
                {
                    "delta": {
                        "content": "hi",
                        "tool_calls": [
                            {
                                "index": 0,
                                "id": "a",
                                "function": {"name": "find", "arguments": "{}"},
                            },
                        ],
                    }
                }
            ],
            "model": "reported",
        },
        {"choices": [{"delta": {}, "finish_reason": "tool_calls"}]},
        {"choices": [], "usage": {"prompt_tokens": 2, "completion_tokens": 1, "total_tokens": 3}},
    )
    completion = AsyncMock(
        side_effect=[
            {
                "choices": [
                    {
                        "message": {
                            "content": "ok",
                            "tool_calls": [
                                {"id": "a", "function": {"name": "find", "arguments": "{}"}},
                            ],
                        }
                    }
                ],
                "model": "reported",
            },
            streaming,
        ]
    )
    embedding = AsyncMock(
        return_value={
            "data": [
                {"index": 1, "embedding": [2.0] * 1024},
                {"index": 0, "embedding": [1.0] * 1024},
            ]
        }
    )
    rerank = AsyncMock(return_value={"results": [{"index": 1, "relevance_score": 0.7}]})
    monkeypatch.setattr(litellm, "acompletion", completion)
    monkeypatch.setattr(litellm, "aembedding", embedding)
    monkeypatch.setattr(litellm, "arerank", rerank)
    request = ChatRequest(
        "chat",
        ({"role": "user", "content": "hello"},),
        tools=({"name": "find"},),
        tool_choice="required",
        response_format={
            "type": "json_schema",
            "json_schema": {"name": "test", "schema": {}, "strict": True},
        },
        temperature=0.0,
        max_tokens=17,
        timeout=1.5,
    )
    response = await provider.acomplete(request)
    assert response.model == "reported" and response.tool_calls[0].arguments == {}
    chunks = [chunk async for chunk in provider.astream(request)]
    assert chunks[0].text_delta == "hi" and chunks[0].model == "reported"
    assert chunks[0].tool_call_deltas == (ToolCallDelta(0, "a", "find", "{}"),)
    assert chunks[1].finish_reason == "tool_calls" and chunks[2].usage == Usage(2, 1, 3)
    assert streaming.closed == 1
    vectors = await provider.aembed(EmbedRequest("embed", ("a", "b")))
    assert vectors.vectors[0][0] == 1.0 and vectors.vectors[1][0] == 2.0
    assert (await provider.arerank(RerankRequest("rank", "q", ("a", "b"), 1))).hits[0].index == 1
    assert completion.await_count == 2
    assert embedding.await_count == rerank.await_count == 1
    for index, call in enumerate(completion.await_args_list):
        assert call.kwargs["fallbacks"] == []
        assert call.kwargs["messages"] == list(request.messages)
        assert call.kwargs["tools"] == list(request.tools)
        for key in ("response_format", "tool_choice", "temperature", "max_tokens", "timeout"):
            assert call.kwargs[key] == getattr(request, key)
        assert call.kwargs["stream"] is bool(index)
    assert completion.await_args.kwargs["stream_options"] == {"include_usage": True}
    assert embedding.await_args.kwargs["input"] == ["a", "b"]
    assert rerank.await_args.kwargs["top_n"] == 1
    for call in [*completion.await_args_list, embedding.await_args, rerank.await_args]:
        assert call.kwargs["num_retries"] == call.kwargs["max_retries"] == 0


@pytest.mark.parametrize("operation", ["chat", "stream", "embed", "rank"])
async def test_openai_http_503_is_requested_once(config_path, monkeypatch, operation):
    provider = LiteLLMModelProvider(load_model_config(config_path))
    requests = []

    async def send(_client, request, **kwargs):
        if request.url.host != "mock.invalid":
            raise AssertionError("Unexpected outbound request")
        requests.append(request)
        return httpx.Response(
            503,
            request=request,
            json={"error": {"message": "unavailable"}},
            headers={"retry-after": "0.001"},
        )

    monkeypatch.setattr(httpx.AsyncClient, "send", send)
    with pytest.raises(ModelUnavailableError):
        if operation == "chat":
            await provider.acomplete(ChatRequest("chat", ({"role": "user", "content": "hello"},)))
        elif operation == "stream":
            async for _ in provider.astream(
                ChatRequest("chat", ({"role": "user", "content": "hello"},))
            ):
                pytest.fail("stream yielded despite HTTP 503")
        elif operation == "embed":
            await provider.aembed(EmbedRequest("embed", ("hello",)))
        else:
            await provider.arerank(RerankRequest("rank", "hello", ("doc",)))
    assert len(requests) == 1


def _response(status):
    return httpx.Response(status, request=httpx.Request("POST", "https://mock.invalid"))


@pytest.mark.parametrize(
    ("error", "expected"),
    [
        (TimeoutError(), ModelTimeoutError),
        (openai.APITimeoutError(_response(504).request), ModelTimeoutError),
        (
            openai.APIStatusError("gateway timeout", response=_response(504), body=None),
            ModelTimeoutError,
        ),
        (
            openai.RateLimitError("limited", response=_response(429), body=None),
            ModelUnavailableError,
        ),
        (
            openai.InternalServerError("failed", response=_response(500), body=None),
            ModelUnavailableError,
        ),
        (openai.APIConnectionError(request=_response(500).request), ModelUnavailableError),
        (
            openai.AuthenticationError("denied", response=_response(401), body=None),
            ModelRequestError,
        ),
        (
            litellm.exceptions.BadRequestError("bad", model="x", llm_provider="openai"),
            ModelRequestError,
        ),
        (
            litellm.exceptions.ServiceUnavailableError("failed", model="x", llm_provider="openai"),
            ModelUnavailableError,
        ),
        (openai.APIResponseValidationError(response=_response(200), body=None), ModelResponseError),
        (asyncio.CancelledError(), asyncio.CancelledError),
        (GeneratorExit(), GeneratorExit),
    ],
)
async def test_translate_litellm_and_openai_errors(config_path, monkeypatch, error, expected):
    translated = translate_provider_error(error)
    assert type(translated) is expected
    assert (translated is error) == isinstance(error, (asyncio.CancelledError, GeneratorExit))
    completion = AsyncMock(side_effect=error)
    monkeypatch.setattr(litellm, "acompletion", completion)
    with pytest.raises(expected) as caught:
        await LiteLLMModelProvider(load_model_config(config_path)).acomplete(
            ChatRequest("chat", ())
        )
    assert type(caught.value) is expected
    assert completion.await_count == 1


@pytest.mark.parametrize(
    ("operation", "raw", "expected"),
    [
        ("acomplete", {"choices": [{}]}, ModelResponseError),
        (
            "acomplete",
            {
                "choices": [
                    {
                        "message": {
                            "tool_calls": [
                                {"id": "a", "function": {"name": "find", "arguments": "[]"}}
                            ],
                        }
                    }
                ]
            },
            ToolArgumentsValidationError,
        ),
        ("aembed", {"data": []}, ModelResponseError),
        ("aembed", {"data": [{"embedding": [1.0]}]}, ModelResponseError),
        ("aembed", {"data": [{"embedding": [float("nan")] * 1024}]}, ModelResponseError),
        ("arerank", {}, ModelResponseError),
        ("arerank", {"results": [{"index": 1, "relevance_score": 0.7}]}, ModelResponseError),
    ],
)
async def test_malformed_provider_responses(config_path, monkeypatch, operation, raw, expected):
    name, request = {
        "acomplete": ("acompletion", ChatRequest("chat", ())),
        "aembed": ("aembedding", EmbedRequest("embed", ("x",))),
        "arerank": ("arerank", RerankRequest("rank", "q", ("x",))),
    }[operation]
    monkeypatch.setattr(litellm, name, AsyncMock(return_value=raw))
    provider = LiteLLMModelProvider(load_model_config(config_path))
    with pytest.raises(expected):
        await getattr(provider, operation)(request)


@pytest.mark.parametrize("invalid", [False, True])
@pytest.mark.parametrize(
    ("fields", "expected"),
    [
        (
            {
                "meta": {
                    "tokens": {"input_tokens": 7, "output_tokens": 2},
                    "billed_units": {"search_units": 3},
                }
            },
            RerankUsage(7, 2, 9, search_units=3),
        ),
        (
            {"usage": {"total_tokens": 1000}, "meta": {"tokens": {"input_tokens": 7}}},
            Usage(prompt_tokens=7, total_tokens=1000),
        ),
        ({"meta": {"billed_units": {"search_units": 3}}}, RerankUsage(search_units=3)),
        ({"usage": {"prompt_tokens": 5, "total_tokens": 6}}, Usage(5, 0, 6)),
    ],
)
async def test_rerank_retains_sdk_usage(config_path, monkeypatch, invalid, fields, expected):
    raw = SDKRerankResponse(results=[{"index": int(invalid), "relevance_score": 0.7}], **fields)
    monkeypatch.setattr(litellm, "arerank", AsyncMock(return_value=raw))
    provider = LiteLLMModelProvider(load_model_config(config_path))
    request = RerankRequest("rank", "q", ("x",))
    if invalid:
        with pytest.raises(ModelResponseError, match="index out of bounds") as error:
            await provider.arerank(request)
        assert error.value.observed_usage == expected
    else:
        assert (await provider.arerank(request)).usage == expected


@pytest.mark.parametrize("index", [0, 1])
@pytest.mark.parametrize(
    ("tokens", "billed", "usage", "expected"),
    [
        (
            {"input_tokens": 991, "output_tokens": 9},
            {"search_units": -1},
            None,
            Usage(991, 9, 1000),
        ),
        (
            {"input_tokens": -1, "output_tokens": 9},
            {"input_tokens": 991, "search_units": 2},
            {"total_tokens": -1},
            RerankUsage(991, 9, 1000, search_units=2),
        ),
        (
            {"input_tokens": 991, "output_tokens": -1},
            {"search_units": 2},
            {"total_tokens": 1000},
            RerankUsage(991, 0, 1000, search_units=2),
        ),
    ],
)
async def test_rerank_observes_valid_counts_with_invalid_usage(
    config_path, monkeypatch, index, tokens, billed, usage, expected
):
    raw = SDKRerankResponse(
        results=[{"index": index, "relevance_score": 0.7}],
        meta={"tokens": tokens, "billed_units": billed},
        usage=usage,
    )
    monkeypatch.setattr(litellm, "arerank", AsyncMock(return_value=raw))
    provider = LiteLLMModelProvider(load_model_config(config_path))

    with pytest.raises(ModelResponseError) as error:
        await provider.arerank(RerankRequest("rank", "q", ("x",)))
    assert error.value.observed_usage == expected


async def test_stream_closes_on_malformed_chunk_cancellation_and_provider_error(
    config_path, monkeypatch
):
    cancelled = asyncio.CancelledError()
    cancelled_stream = Stream(cancelled, close_error=TimeoutError())
    invalid_stream = Stream({"choices": [{"delta": {"content": 3}}]})
    timeout_stream = Stream({"choices": []}, close_error=TimeoutError())
    monkeypatch.setattr(
        litellm,
        "acompletion",
        AsyncMock(side_effect=[cancelled_stream, invalid_stream, timeout_stream]),
    )
    provider = LiteLLMModelProvider(load_model_config(config_path))
    with pytest.raises(asyncio.CancelledError) as caught:
        async for _ in provider.astream(ChatRequest("chat", ())):
            pytest.fail("unexpected cancelled chunk")
    assert caught.value is cancelled
    with pytest.raises(ModelResponseError):
        await anext(provider.astream(ChatRequest("chat", ())))
    with pytest.raises(ModelTimeoutError):
        async for _ in provider.astream(ChatRequest("chat", ())):
            pass
    assert [stream.closed for stream in (cancelled_stream, invalid_stream, timeout_stream)] == [
        1,
        1,
        1,
    ]


@pytest.mark.parametrize("indices", [(0, 1), (0, 0), (1,), (-1,), (True,), ([],), ({},)])
async def test_stream_rejects_multiple_candidates_and_invalid_choice_indices(
    config_path, monkeypatch, indices
):
    stream = Stream(
        {"choices": [{"index": index, "delta": {"content": "candidate"}} for index in indices]}
    )
    completion = AsyncMock(return_value=stream)
    monkeypatch.setattr(litellm, "acompletion", completion)
    provider = LiteLLMModelProvider(load_model_config(config_path))

    with pytest.raises(ModelResponseError):
        await anext(provider.astream(ChatRequest("chat", ())))
    assert stream.closed == 1
    completion.assert_awaited_once()


def test_yaml_config_loading_and_validation(tmp_path, monkeypatch):
    path = tmp_path / "models.yaml"
    path.write_text(
        textwrap.dedent("""\
        model_list:
          - model_name: chat
            litellm_params: {model: openai/gpt-4o-mini, api_key: os.environ/REQ78_TEST_KEY}
          - model_name: alternate
            model_info:
              supports_tools: true
              supports_structured_output: true
              provider: billing
              deployment_id: named
            litellm_params: {model: openai/gpt-4o}
        router_settings:
          num_retries: 2
          timeout: 7.5
          retry_backoff_seconds: 0.25
          routing_strategy: round-robin
          fallbacks: [{chat: [alternate]}]
          circuit_breaker: {failure_threshold: 2, recovery_timeout_seconds: 8}
        """)
    )
    monkeypatch.delenv("REQ78_TEST_KEY", raising=False)
    monkeypatch.setenv("REQ78_TEST_KEY", "process-wins")
    monkeypatch.delenv("REQ78_UNUSED_KEY", raising=False)
    env_file = tmp_path / ".env"
    env_file.write_text("REQ78_TEST_KEY=file-value\nREQ78_UNUSED_KEY=unused\n")
    config = load_model_config(path, env_file=env_file)
    first, second = config.router.deployments
    assert first.deployment_id == "chat#1" and first.provider == "openai"
    assert first.supports_tools is first.supports_structured_output is False
    assert second.supports_tools is second.supports_structured_output is True
    assert second.provider == "billing" and second.deployment_id == "named"
    assert config.router.fallbacks == {"chat": ("alternate",)}
    assert config.router.routing_strategy == "round-robin"
    assert config.router.num_retries == 2 and config.router.timeout == 7.5
    assert config.router.retry_backoff_seconds == 0.25
    assert config.router.circuit_breaker.failure_threshold == 2
    assert config.router.circuit_breaker.recovery_timeout_seconds == 8

    assert os.environ["REQ78_TEST_KEY"] == "process-wins"
    assert "REQ78_UNUSED_KEY" not in os.environ
    monkeypatch.delenv("REQ78_TEST_KEY")
    load_model_config(path, env_file=env_file)
    assert os.environ["REQ78_TEST_KEY"] == "file-value"


@pytest.mark.parametrize(
    "settings",
    [
        "{num_retries: -1}",
        "{num_retries: true}",
        "{timeout: 0}",
        "{timeout: .inf}",
        "{retry_backoff_seconds: -0.1}",
        "{circuit_breaker: {failure_threshold: 0}}",
        "{circuit_breaker: {recovery_timeout_seconds: 0}}",
        "{fallbacks: [{chat: backup}]}",
        "{routing_strategy: random}",
        "{routing_strategy: false}",
        "{routing_strategy: 0}",
        "{routing_strategy: []}",
        "{routing_strategy: ''}",
        "[]",
    ],
)
def test_yaml_invalid_router_config_rejected(config_path, settings):
    original = config_path.read_text().split("router_settings:")[0]
    config_path.write_text(f"{original}router_settings: {settings}\n")
    with pytest.raises(ModelRequestError):
        load_model_config(config_path)


@pytest.mark.parametrize("name", ["supports_structured_output", "supports_tools"])
def test_yaml_non_boolean_capabilities_rejected(tmp_path, name):
    path = tmp_path / "bad.yml"
    path.write_text(f"""model_list:
    - model_name: chat
      litellm_params: {{model: openai/gpt-4o}}
      model_info: {{{name}: "true"}}
    """)
    with pytest.raises(ModelRequestError):
        load_model_config(path)


async def test_local_bge_m3_embedder_config_injection_normalization_and_errors(tmp_path):
    config = LocalBgeM3Config("local", tmp_path, "cpu", dim=2, batch_size=3)

    class Encoder:
        def encode(self, texts, *, batch_size):
            assert texts == ["hello"] and batch_size == 3
            return [[3, 4]]

    def load(path, device):
        assert path == tmp_path and device == "cpu"
        return Encoder()

    request = EmbedRequest("local", ("hello",))
    with pytest.raises(ModelUnavailableError, match="sentence-transformers"):
        await LocalBgeM3Embedder(config, dependency_checker=lambda: False).aembed(request)
    with pytest.raises(ModelUnavailableError, match="weights"):
        await LocalBgeM3Embedder(config, model_loader=load, dependency_checker=lambda: True).aembed(
            request
        )
    for name in ("config.json", "modules.json", "tokenizer.json", "sentencepiece.bpe.model"):
        (tmp_path / name).touch()
    output = await LocalBgeM3Embedder(
        config, model_loader=load, dependency_checker=lambda: True
    ).aembed(request)
    assert output.vectors[0] == pytest.approx((0.6, 0.8))
    assert output.model == "local" and output.provider == "local"
    broken = LocalBgeM3Config("local", tmp_path, "cpu", dim=3, batch_size=3)
    with pytest.raises(ModelResponseError):
        await LocalBgeM3Embedder(broken, model_loader=load, dependency_checker=lambda: True).aembed(
            request
        )


def test_l6_model_runtime_has_no_rag_agent_imports():
    runtime = Path(__file__).parents[2] / "src/nexa/l6_adapters/model_runtime"
    for path in runtime.rglob("*.py"):
        for node in ast.walk(ast.parse(path.read_text())):
            if isinstance(node, ast.Import):
                assert all(alias.name.split(".")[0] != "rag_agent" for alias in node.names)
            elif isinstance(node, ast.ImportFrom):
                assert (node.module or "").split(".")[0] != "rag_agent"


@pytest.mark.parametrize("native_params", ["all", "format_only", "extra_body_override"])
async def test_openai_native_payload_and_referenced_key_reach_wire(
    config_path, monkeypatch, native_params
):
    config = yaml.safe_load(config_path.read_text())
    chat = config["model_list"][0]
    chat["model_info"] = {"supports_structured_output": True, "supports_tools": True}
    params = chat["litellm_params"]
    params["api_key"] = "os.environ/REQ78_WIRE_KEY"
    params["additional_drop_params"] = [
        "response_format",
        "tools",
        "tool_choice",
        "response_format.json_schema",
    ]
    if native_params == "extra_body_override":
        params["extra_body"] = {"response_format": None}
    config_path.write_text(yaml.safe_dump(config))
    monkeypatch.setenv("REQ78_WIRE_KEY", "mock-key-from-env")
    requests = []

    async def send(_client, request, **kwargs):
        assert request.url.host == "mock.invalid"
        requests.append(request)
        return httpx.Response(
            200,
            request=request,
            json={
                "id": "completion",
                "object": "chat.completion",
                "model": "gpt-4o-mini",
                "created": 1,
                "choices": [
                    {
                        "index": 0,
                        "message": {"content": "{}", "role": "assistant"},
                        "finish_reason": "stop",
                    },
                ],
            },
        )

    monkeypatch.setattr(httpx.AsyncClient, "send", send)
    provider = LiteLLMModelProvider(load_model_config(config_path))
    tools = (
        {
            "type": "function",
            "function": {
                "name": "find",
                "parameters": {"type": "object", "properties": {}},
            },
        },
    )
    choice = {"type": "function", "function": {"name": "find"}}
    response_format = {
        "type": "json_schema",
        "json_schema": {
            "name": "Result",
            "schema": {"type": "object", "properties": {}, "additionalProperties": False},
            "strict": True,
        },
    }
    request = ChatRequest(
        "chat",
        ({"role": "user", "content": "hello"},),
        tools=tools if native_params == "all" else (),
        tool_choice=choice if native_params == "all" else None,
        response_format=response_format,
    )
    if native_params == "extra_body_override":
        with pytest.raises(ModelRequestError, match="extra_body"):
            await provider.acomplete(request)
        assert not requests
        return
    response = await provider.acomplete(request)
    assert response.content == "{}"
    (sent,) = requests
    assert sent.headers["authorization"] == "Bearer mock-key-from-env"
    body = json.loads(sent.content)
    assert body["response_format"] == response_format
    if native_params == "all":
        assert body["tools"] == list(tools)
        assert body["tool_choice"] == choice
    else:
        assert "tools" not in body and "tool_choice" not in body


@pytest.mark.parametrize("stream", [False, True])
@pytest.mark.parametrize("explicit_provider", [False, True])
@pytest.mark.parametrize("output_source", ["request", "deployment", "extra_body", "strict_tools"])
async def test_bedrock_native_output_does_not_reach_retrying_http_path(
    tmp_path, monkeypatch, stream, explicit_provider, output_source
):
    model = "converse/anthropic.claude-sonnet-4-5-20250929-v1:0"
    path = tmp_path / "bedrock.yaml"
    path.write_text(
        textwrap.dedent(f"""\
        model_list:
          - model_name: chat
            model_info: {{provider: accounting-alias, supports_structured_output: true}}
            litellm_params:
              model: {"bedrock/" if not explicit_provider else ""}{model}
              {"custom_llm_provider: bedrock" if explicit_provider else ""}
              api_base: https://bedrock.mock.invalid
              aws_region_name: us-east-1
              aws_access_key_id: mock
              aws_secret_access_key: mock
        """)
    )
    config = yaml.safe_load(path.read_text())
    params = config["model_list"][0]["litellm_params"]
    output_config = {"format": {"type": "json_schema", "schema": {"type": "object"}}}
    if output_source == "deployment":
        params["output_config"] = output_config
    elif output_source == "extra_body":
        params["extra_body"] = {"output_config": output_config}
    path.write_text(yaml.safe_dump(config))
    provider = LiteLLMModelProvider(load_model_config(path))
    requests = []

    async def send(_client, request, **kwargs):
        assert request.url.host == "bedrock.mock.invalid"
        requests.append(json.loads(request.content))
        if stream and request.url.path.endswith("/converse-stream"):
            return httpx.Response(
                403,
                request=request,
                json={"message": "Unauthorized for bedrock:InvokeModelWithResponseStream"},
            )
        return httpx.Response(
            400,
            request=request,
            json={"message": "output_config.format: Extra inputs are not permitted"},
        )

    monkeypatch.setattr(httpx.AsyncClient, "send", send)
    request = ChatRequest(
        "chat",
        ({"role": "user", "content": "hello"},),
        tools=({"type": "function", "function": {"name": "lookup", "strict": True}},)
        if output_source == "strict_tools"
        else (),
        response_format={
            "type": "json_schema",
            "json_schema": {"name": "Result", "schema": {"type": "object"}, "strict": True},
        }
        if output_source == "request"
        else None,
    )

    async def invoke(req):
        if stream:
            return [chunk async for chunk in provider.astream(req)]
        return await provider.acomplete(req)

    error = (
        ToolCallingUnsupportedError
        if output_source == "strict_tools"
        else StructuredOutputUnsupportedError
    )
    with pytest.raises(error, match="single native request"):
        await invoke(request)
    assert not requests

    params.pop("output_config", None)
    params.pop("extra_body", None)
    path.write_text(yaml.safe_dump(config))
    provider = LiteLLMModelProvider(load_model_config(path))
    with pytest.raises(ModelRequestError):
        await invoke(ChatRequest("chat", request.messages))
    (body,) = requests
    assert "outputConfig" not in body and "toolConfig" not in body


@pytest.mark.parametrize("stream", [False, True])
@pytest.mark.parametrize(
    ("model", "explicit_provider"),
    [("ollama/llama3", None), ("llama3", "ollama"), ("ollama_chat/llama3", None)],
)
async def test_ollama_routes_that_drop_native_tool_params_never_reach_http(
    config_path, monkeypatch, stream, model, explicit_provider
):
    config = yaml.safe_load(config_path.read_text())
    entry = config["model_list"][0]
    entry["model_info"] = {"provider": "accounting-alias", "supports_tools": True}
    entry["litellm_params"]["model"] = model
    if explicit_provider:
        entry["litellm_params"]["custom_llm_provider"] = explicit_provider
    config_path.write_text(yaml.safe_dump(config))
    send = AsyncMock()
    monkeypatch.setattr(httpx.AsyncClient, "send", send)
    runtime = load_model_config(config_path)
    client = ModelGateway(LiteLLMModelProvider(runtime), ModelRouter(runtime.router))
    request = ChatRequest(
        "chat",
        ({"role": "user", "content": "hello"},),
        tools=({"type": "function", "function": {"name": "lookup"}},),
        tool_choice="required",
    )
    with pytest.raises(ToolCallingUnsupportedError, match="native tool"):
        if stream:
            assert not [event async for event in client.astream(request)]
        else:
            await client.acomplete(request)
    send.assert_not_awaited()


@pytest.mark.parametrize("choice_groups", [((0, 1),), ((0,), (1,)), (([],),), (({},),)])
async def test_openai_stream_rejects_invalid_candidates(config_path, monkeypatch, choice_groups):
    async def send(_client, request, **kwargs):
        assert request.url.host == "mock.invalid"
        payloads = [
            {
                "id": "test-completion",
                "object": "chat.completion.chunk",
                "model": "actual-snapshot",
                "created": 1,
                "choices": [{"index": i, "delta": {"content": "candidate"}} for i in indices],
            }
            for indices in choice_groups
        ]
        return httpx.Response(
            200,
            request=request,
            headers={"content-type": "text/event-stream"},
            text="".join(f"data: {json.dumps(payload)}\n\n" for payload in payloads)
            + "data: [DONE]\n\n",
        )

    monkeypatch.setattr(httpx.AsyncClient, "send", send)
    provider = LiteLLMModelProvider(load_model_config(config_path))
    request = ChatRequest("chat", ({"role": "user", "content": "hello"},))

    with pytest.raises(ModelResponseError):
        _ = [chunk async for chunk in provider.astream(request)]


@pytest.mark.parametrize(
    ("stream", "reason", "arguments", "index", "expected"),
    [
        (False, "length", "{}", 0, ToolArgumentsValidationError),
        (False, "content_filter", "{}", 0, ToolArgumentsValidationError),
        (False, "tool_calls", None, 0, ToolArgumentsValidationError),
        (True, "tool_calls", None, 0, ToolArgumentsValidationError),
        (False, "tool_calls", "{", 0, ToolArgumentsValidationError),
        (True, "tool_calls", "{}", -1, ModelResponseError),
        (False, "tool_calls", "{}", 0, None),
        (True, "tool_calls", "{}", 0, None),
    ],
)
async def test_openai_tool_response_errors_keep_http_metadata(
    config_path, monkeypatch, stream, reason, arguments, index, expected
):
    config = yaml.safe_load(config_path.read_text())
    config["model_list"][0]["model_info"] = {"supports_tools": True}
    config_path.write_text(yaml.safe_dump(config))
    sent = []
    recorded = []

    class Ledger:
        async def record(self, *entry):
            recorded.append(entry)

    async def send(_client, request, **kwargs):
        assert request.url.host == "mock.invalid"
        sent.append(request)
        content = {"role": "assistant"}
        if arguments is not None:
            call = {
                "id": "call_1",
                "type": "function",
                "function": {"name": "lookup", "arguments": arguments},
            }
            if stream:
                call["index"] = index
            content["tool_calls"] = [call]
        usage = {"prompt_tokens": 10, "completion_tokens": 5, "total_tokens": 15}
        payload = {
            "id": "test-completion",
            "object": "chat.completion.chunk" if stream else "chat.completion",
            "model": "actual-snapshot",
            "created": 1,
            "choices": [
                {"index": 0, "finish_reason": reason, "delta" if stream else "message": content}
            ],
            "usage": usage,
        }
        if stream:
            return httpx.Response(
                200,
                request=request,
                headers={"content-type": "text/event-stream"},
                text=f"data: {json.dumps(payload)}\n\ndata: [DONE]\n\n",
            )
        return httpx.Response(200, request=request, json=payload)

    monkeypatch.setattr(httpx.AsyncClient, "send", send)
    runtime = load_model_config(config_path)
    client = ModelGateway(
        LiteLLMModelProvider(runtime), ModelRouter(runtime.router), ledger_hook=Ledger()
    )
    request = ChatRequest(
        "chat",
        ({"role": "user", "content": "hello"},),
        tools=({"type": "function", "function": {"name": "lookup"}},),
    )

    async def invoke():
        if stream:
            return [event async for event in client.astream(request)][-1].tool_calls
        return (await client.acomplete(request)).tool_calls

    if expected:
        with pytest.raises(expected):
            await invoke()
    else:
        assert await invoke() == (ToolCall("call_1", "lookup", {}),)
    assert len(sent) == len(recorded) == 1
    assert recorded[0][2:] == (
        1,
        "openai",
        "actual-snapshot",
        Usage(10, 5, 15),
        "error" if expected else "success",
    )


@pytest.mark.parametrize("queued_abort", ["timeout", "cancel"])
async def test_local_embedding_abandoned_waiters_never_encode(tmp_path, monkeypatch, queued_abort):
    for name in ("config.json", "modules.json", "tokenizer.json", "sentencepiece.bpe.model"):
        (tmp_path / name).touch()
    started, release = Event(), Event()
    encoded = []
    submitted = []
    to_thread = asyncio.to_thread

    async def track_submission(func, request, *args):
        submitted.extend(request.texts)
        return await to_thread(func, request, *args)

    class Encoder:
        def encode(self, texts, *, batch_size):
            encoded.extend(texts)
            if texts == ["running"]:
                started.set()
                assert release.wait(5)
            return [[3, 4]]

    monkeypatch.setattr(asyncio, "to_thread", track_submission)
    provider = LocalBgeM3Embedder(
        LocalBgeM3Config(model_dir=tmp_path, dim=2),
        model_loader=lambda *_: Encoder(),
        dependency_checker=lambda: True,
    )
    running = asyncio.create_task(provider.aembed(EmbedRequest("bge-m3", ("running",))))
    try:
        assert await to_thread(started.wait, 2)
        if queued_abort == "timeout":
            with pytest.raises(ModelTimeoutError):
                await provider.aembed(EmbedRequest("bge-m3", ("queued",), timeout=0.01))
        else:
            queued = asyncio.create_task(provider.aembed(EmbedRequest("bge-m3", ("queued",))))
            await asyncio.sleep(0)
            queued.cancel()
            with pytest.raises(asyncio.CancelledError):
                await queued
        running.cancel()
        with pytest.raises(asyncio.CancelledError):
            await running
        following = asyncio.create_task(provider.aembed(EmbedRequest("bge-m3", ("following",))))
        await asyncio.sleep(0)
        await asyncio.sleep(0)
        assert submitted == encoded == ["running"]
    finally:
        release.set()
    assert (await asyncio.wait_for(following, timeout=2)).vectors[0] == pytest.approx((0.6, 0.8))
    assert submitted == encoded == ["running", "following"]


@pytest.mark.parametrize("stream", [False, True])
@pytest.mark.parametrize("constraint", [{"minLength": 5}, {}])
async def test_anthropic_strict_response_schema_checks_array_item_constraints(
    config_path, monkeypatch, stream, constraint
):
    config = yaml.safe_load(config_path.read_text())
    entry = config["model_list"][0]
    entry["model_info"] = {"supports_structured_output": True}
    entry["litellm_params"]["model"] = "anthropic/claude-sonnet-4-5-20250929"
    config_path.write_text(yaml.safe_dump(config))
    send = AsyncMock()
    monkeypatch.setattr(httpx.AsyncClient, "send", send)
    runtime = load_model_config(config_path)
    provider = LiteLLMModelProvider(runtime)
    client = ModelGateway(provider, ModelRouter(runtime.router))
    request = ChatRequest(
        "chat",
        ({"role": "user", "content": "hello"},),
        response_format={
            "type": "json_schema",
            "json_schema": {
                "name": "Result",
                "strict": True,
                "schema": {
                    "type": "object",
                    "properties": {
                        "values": {"type": "array", "items": {"type": "string", **constraint}}
                    },
                    "required": ["values"],
                    "additionalProperties": False,
                },
            },
        },
    )
    if constraint:
        with pytest.raises(StructuredOutputUnsupportedError, match="weaken response constraints"):
            if stream:
                await anext(client.astream(request))
            else:
                await client.acomplete(request)
    else:
        provider.validate_chat_request(request)
    send.assert_not_awaited()


@pytest.mark.parametrize("stream", [False, True])
async def test_native_tools_skip_ollama_generate_for_openai_peer(config_path, monkeypatch, stream):
    config = yaml.safe_load(config_path.read_text())
    config["router_settings"].update(num_retries=0, routing_strategy="round-robin")
    entry = config["model_list"][0]
    entry["model_info"] = {"supports_tools": True}
    config["model_list"].insert(
        0, {**entry, "litellm_params": {**entry["litellm_params"], "model": "ollama/llama3"}}
    )
    config_path.write_text(yaml.safe_dump(config))
    sent = []
    records = []

    class Ledger:
        async def record(self, *entry):
            records.append(entry)

    async def send(_client, request, **kwargs):
        assert request.url.host == "mock.invalid"
        sent.append(json.loads(request.content))
        call = {
            "id": "call_1",
            "type": "function",
            "function": {"name": "lookup", "arguments": "{}"},
        }
        if stream:
            call["index"] = 0
        payload = {
            "id": "test-completion",
            "object": "chat.completion.chunk" if stream else "chat.completion",
            "model": "actual-snapshot",
            "created": 1,
            "choices": [
                {
                    "index": 0,
                    "finish_reason": "tool_calls",
                    "delta" if stream else "message": {"role": "assistant", "tool_calls": [call]},
                }
            ],
        }
        if stream:
            return httpx.Response(
                200,
                request=request,
                headers={"content-type": "text/event-stream"},
                text=f"data: {json.dumps(payload)}\n\ndata: [DONE]\n\n",
            )
        return httpx.Response(200, request=request, json=payload)

    monkeypatch.setattr(httpx.AsyncClient, "send", send)
    runtime = load_model_config(config_path)
    client = ModelGateway(
        LiteLLMModelProvider(runtime), ModelRouter(runtime.router), ledger_hook=Ledger()
    )
    tools = ({"type": "function", "function": {"name": "lookup"}},)
    request = ChatRequest(
        "chat", ({"role": "user", "content": "hello"},), tools=tools, tool_choice="required"
    )
    if stream:
        result = [event async for event in client.astream(request)][-1]
    else:
        result = await client.acomplete(request)
    assert result.tool_calls == (ToolCall("call_1", "lookup", {}),)
    (body,) = sent
    assert body["model"] == "gpt-4o-mini"
    assert body["tools"] == list(tools) and body["tool_choice"] == "required"
    assert [(entry[2], entry[3], entry[-1]) for entry in records] == [(1, "openai", "success")]


@pytest.mark.parametrize("choice", [None, {"index": 0, "delta": 42}, {"index": 0}])
async def test_openai_malformed_sse_choice_is_nonretryable(config_path, monkeypatch, choice):
    config = yaml.safe_load(config_path.read_text())
    config["router_settings"]["num_retries"] = 2
    config_path.write_text(yaml.safe_dump(config))
    sent = []
    records = []

    class Ledger:
        async def record(self, *entry):
            records.append(entry)

    async def send(_client, request, **kwargs):
        assert request.url.host == "mock.invalid"
        sent.append(request)
        payload = {
            "id": "test-completion",
            "object": "chat.completion.chunk",
            "model": "actual-snapshot",
            "created": 1,
            "choices": [choice],
        }
        final = {**payload, "choices": [{"index": 0, "delta": {}, "finish_reason": "stop"}]}
        return httpx.Response(
            200,
            request=request,
            headers={"content-type": "text/event-stream"},
            text=f"data: {json.dumps(payload)}\n\ndata: {json.dumps(final)}\n\ndata: [DONE]\n\n",
        )

    monkeypatch.setattr(httpx.AsyncClient, "send", send)
    runtime = load_model_config(config_path)
    client = ModelGateway(
        LiteLLMModelProvider(runtime), ModelRouter(runtime.router), ledger_hook=Ledger()
    )
    request = ChatRequest("chat", ({"role": "user", "content": "hello"},))
    events = []
    with pytest.raises(ModelResponseError):
        async for event in client.astream(request):
            events.append(event)
    assert not events
    assert len(sent) == 1
    assert [(entry[2], entry[-1]) for entry in records] == [(1, "error")]
