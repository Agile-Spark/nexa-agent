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

from nexa.contracts.errors import (
    ModelRequestError,
    ModelResponseError,
    ModelTimeoutError,
    ModelUnavailableError,
    StructuredOutputUnsupportedError,
    ToolArgumentsValidationError,
)
from nexa.contracts.model import ChatRequest, EmbedRequest, RerankRequest, ToolCallDelta, Usage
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
async def test_bedrock_native_output_does_not_reach_retrying_http_path(
    tmp_path, monkeypatch, stream, explicit_provider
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
    provider = LiteLLMModelProvider(load_model_config(path))
    requests = []

    async def send(_client, request, **kwargs):
        assert request.url.host == "bedrock.mock.invalid"
        requests.append(json.loads(request.content))
        return httpx.Response(
            400,
            request=request,
            json={"message": "output_config.format: Extra inputs are not permitted"},
        )

    monkeypatch.setattr(httpx.AsyncClient, "send", send)
    request = ChatRequest(
        "chat",
        ({"role": "user", "content": "hello"},),
        response_format={
            "type": "json_schema",
            "json_schema": {"name": "Result", "schema": {"type": "object"}, "strict": True},
        },
    )

    async def invoke(req):
        if stream:
            return [chunk async for chunk in provider.astream(req)]
        return await provider.acomplete(req)

    with pytest.raises(StructuredOutputUnsupportedError, match="single native request"):
        await invoke(request)
    assert not requests

    with pytest.raises(ModelRequestError):
        await invoke(ChatRequest("chat", request.messages))
    (body,) = requests
    assert "outputConfig" not in body and "toolConfig" not in body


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
