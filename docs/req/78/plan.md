risk: low

# 需求 78 实现方案：`[Phase 1 · I-4]` 升级 L5 ModelGateway 与 L6 LiteLLM 适配支持原生 Tool Calling 与 Structured Output

- 规格依据：[docs/req/78/spec.md](../../docs/req/78/spec.md)（commit `0ceb84847768f9b989ee892e7a6185e1a5d81599`，严禁修改）
- 风险评估：`risk: low`（不触及 `.devflow/project.yaml` 中任何 `approval_required_paths`，无数据库迁移、无鉴权/权限逻辑变更、无外部 HTTP/SSE/前端接口变更，不改动 `rag_agent/model_gateway/` 与 `frontend/`；`nexa/contracts/` 最小修订与 `pydantic>=2` 显式依赖声明已在规格中确认）。

---

## 一、依赖变更与架构防腐红线

### 1.1 新增/显式声明依赖（`backend/pyproject.toml`）
- **新增直接依赖**：`"pydantic>=2"`（添加到 `[project].dependencies`）。
  - **理由**：L5 `nexa/l5_model_gateway/gateway.py` 直接导入 `pydantic.BaseModel` 与 `pydantic.ValidationError` 执行 Structured Output 与 Tool Calling 参数的 `strict=True` 校验；当前 `pydantic` 仅作为 `fastapi` / `pydantic-settings` 的传递依赖存在，必须显式声明为直接依赖。
- **严禁引入**：`pydantic-ai`、`instructor` 及任何第三方重试/编排包装库。
- **静态门禁加固（`backend/pyproject.toml`）**：
  - 在 `[tool.ruff.lint.flake8-tidy-imports.banned-api]` 补充 `"openai".msg = "Use ModelProviderPort through l6_adapters."`；
  - 在 `[tool.importlinter.contracts]` 的 `contracts-zero-internal-and-driver-deps` 与 `no-external-drivers-outside-l6` 补充 `"openai"`，与既有 `"litellm"` 一并静态封禁 `nexa/contracts/` 与 `nexa/l5_model_gateway/` 直接导入 `litellm`/`openai`。

### 1.2 架构防腐红线清单
| 红线 | 静态/单测验证手段 |
|---|---|
| `nexa/contracts/` 零第三方依赖（仅标准库与 `nexa.contracts.*`） | `tests/unit/test_nexa_contracts.py` AST 扫描 + `import-linter` |
| `nexa/l5_model_gateway/` 零 `litellm`/`openai`/`l6_adapters`/`composition` 导入 | `ruff` (`TID251`) + `import-linter` + `test_nexa_architecture_gates.py` |
| `nexa/l6_adapters/model_runtime/` 不导入 `rag_agent.config` 及业务层 | `import-linter` (`l6-only-imports-contracts`) + 新增 AST 静态单测检查零 `rag_agent` 导入 |
| 不修改 `backend/src/rag_agent/model_gateway/` 与 `frontend/` | `git diff --name-only main` 核对 |
| 不引入 `pydantic-ai` / `instructor` | `test_nexa_contracts.py` 校验 `pyproject.toml` 依赖声明 |

---

## 二、模块/文件拆分与实现顺序

按自底向上（契约 → L6 适配 → L5 网关 → 装配 → 门禁与测试）分 6 步推进，每步保持最小改动：

| 顺序 | 文件路径 | 操作 | 职责 |
|---|---|---|---|
| **1** | `backend/pyproject.toml` | 修改 | 显式声明 `pydantic>=2`；在 `TID251` 与 `import-linter` 补充封禁 `openai` |
| **2** | `backend/src/nexa/contracts/errors.py` | 修改 | 新增 11 个模型域异常子类（均继承 `DomainError`） |
| **2** | `backend/src/nexa/contracts/model.py` | 修改 | 扩展 `ChatRequest`（`run_id`/`timeout`）；新增 `LedgerOutcome`、`ModelCapability`、`ToolCallDelta`、`ChatStreamChunk`、`ChatStreamEvent`、`EmbedRequest/Response`、`RerankRequest/Hit/Response`、`ModelDeploymentSpec`、`CircuitBreakerConfig`、`ModelRouterConfig` |
| **2** | `backend/src/nexa/contracts/ports/model_provider.py` | 修改 | 去除 `*args/**kwargs` 占位，改为类型化 `acomplete`/`astream`/`aembed`/`arerank` 签名 |
| **2** | `backend/src/nexa/contracts/ports/model_gateway.py` | 修改 | 明确 `ModelGatewayPort.astream` 返回 `AsyncIterator[ChatStreamEvent]`；`RunLedgerHook.record` 的 `outcome` 收敛为 `LedgerOutcome` |
| **2** | `backend/tests/unit/test_nexa_contracts.py` | 修改 | 同步更新新增 DTO/异常/端口签名断言与 `pyproject.toml` 依赖红线断言 |
| **3** | `backend/src/nexa/l6_adapters/model_runtime/errors.py` | 新建 | `translate_provider_error`：统一翻译 `litellm`/`openai`/超时异常，原样保留 `CancelledError` |
| **3** | `backend/src/nexa/l6_adapters/model_runtime/config.py` | 新建 | `RAG_MODEL_CONFIG` YAML 解析、环境变量导出（无 `rag_agent.config` 依赖）、能力与熔断配置严格校验 |
| **3** | `backend/src/nexa/l6_adapters/model_runtime/local_bge_m3.py` | 新建 | `LocalBgeM3Config` 与 `LocalBgeM3Embedder`：显式参数注入、缺依赖/权重报 `ModelUnavailableError`、L2 归一化与维度校验 |
| **3** | `backend/src/nexa/l6_adapters/model_runtime/litellm_provider.py` | 新建 | `LiteLLMModelProvider`（实现 `ModelProviderPort`）：单次物理尝试（`num_retries=0`）、原生参数透传、流式增量提取与安全关闭、本地 BGE-M3 分发 |
| **3** | `backend/src/nexa/l6_adapters/model_runtime/__init__.py` | 修改 | 导出 L6 模型运行时公开类型与配置加载函数 |
| **3** | `backend/model_config.example.yaml` | 修改 | 补充 `model_info.{supports_structured_output,supports_tools,provider,deployment_id}` 与 `router_settings.{retry_backoff_seconds,circuit_breaker}` 注释示例（向后兼容） |
| **4** | `backend/src/nexa/l5_model_gateway/hooks.py` | 修改 | 定义二期安全拦截 `ModelHook(Protocol)` 与 `NoopModelHook` 占位 |
| **4** | `backend/src/nexa/l5_model_gateway/ledger.py` | 修改 | 实现 `LedgerRecorder`：生成/共享 `call_id`、映射 `LedgerOutcome`、逐尝试调用 `RunLedgerHook.record` 且绝不吞错 |
| **4** | `backend/src/nexa/l5_model_gateway/router.py` | 修改 | 实现 `ModelRouter`：逻辑模型路由、能力 fail-closed 过滤、重试/退避、降级链、部署级三态熔断器 |
| **4** | `backend/src/nexa/l5_model_gateway/gateway.py` | 修改 | 实现 `ModelGateway`（别名 `ChatClient`）：`acomplete`/`astream`/`aembed`/`arerank`、Structured Output strict 校验、Tool Calling 非流式与流式按 `call_id` 聚合 strict 校验、Hook 编排 |
| **4** | `backend/src/nexa/l5_model_gateway/__init__.py` | 修改 | 导出 `ModelGateway`、`ChatClient`、`ModelRouter`、`LedgerRecorder`、`ModelHook`、`NoopModelHook` |
| **5** | `backend/src/nexa/composition/settings.py` | 修改 | 补充可选本地 Embedding 环境变量字段（零 `rag_agent` 导入） |
| **5** | `backend/src/nexa/composition/wiring.py` | 修改 | 新增 `build_model_gateway` 工厂并挂载到 `AppContainer.model_gateway`（未配 `RAG_MODEL_CONFIG` 时返回 `None`） |
| **6** | `backend/tests/unit/test_nexa_model_gateway.py` | 新建 | 覆盖 AC-1、AC-2、AC-3、AC-5(3)（使用假 `ModelProviderPort` 与可控单调时钟） |
| **6** | `backend/tests/unit/test_nexa_model_runtime.py` | 新建 | 覆盖 AC-4（L6 异常映射、单次物理尝试、YAML 校验、本地 BGE-M3 注入与无 `rag_agent` 静态检查） |
| **6** | `backend/tests/unit/test_nexa_composition.py` | 修改 | 补充 `AppContainer.model_gateway` 装配（有/无 `RAG_MODEL_CONFIG` 与 `for_scenario()` 透传）单测 |

---

## 三、精确接口签名设计

### 3.1 `nexa/contracts/errors.py`
```python
class ModelGatewayError(DomainError):
    code = "model_gateway_error"

class ModelNotRegisteredError(ModelGatewayError):
    code = "model_not_registered"

class ModelUnavailableError(ModelGatewayError):
    code = "model_unavailable"

class ModelTimeoutError(ModelUnavailableError):
    code = "model_timeout"

class ModelRequestError(ModelGatewayError):
    code = "model_request_error"

class ModelResponseError(ModelGatewayError):
    code = "model_response_error"

class StructuredOutputUnsupportedError(ModelRequestError):
    code = "structured_output_unsupported"

class ToolCallingUnsupportedError(ModelRequestError):
    code = "tool_calling_unsupported"

class StructuredOutputValidationError(ModelResponseError):
    code = "structured_output_validation_error"

class ToolArgumentsValidationError(ModelResponseError):
    code = "tool_arguments_validation_error"

class CircuitBreakerOpenError(ModelUnavailableError):
    code = "circuit_breaker_open"
```

### 3.2 `nexa/contracts/model.py`（全标准库不可变 DTO）
```python
LedgerOutcome = Literal["success", "error", "timeout", "cancelled"]
ModelCapability = Literal["chat", "embedding", "rerank"]
RoutingStrategy = Literal["sequential", "round-robin", "simple-shuffle"]

_EMPTY_FALLBACKS: Mapping[str, tuple[str, ...]] = MappingProxyType({})

@dataclass(frozen=True, slots=True)
class ChatRequest:
    model: str
    messages: tuple[Mapping[str, Any], ...]
    tools: tuple[Mapping[str, Any], ...] = ()
    tool_choice: str | Mapping[str, Any] | None = None
    response_format: Mapping[str, Any] | None = None
    temperature: float | None = None
    max_tokens: int | None = None
    run_id: str | None = None
    timeout: float | None = None

@dataclass(frozen=True, slots=True)
class ToolCallDelta:
    index: int
    call_id: str | None = None
    name: str | None = None
    arguments_delta: str = ""

@dataclass(frozen=True, slots=True)
class ChatStreamChunk:
    text_delta: str = ""
    tool_call_deltas: tuple[ToolCallDelta, ...] = ()
    usage: Usage | None = None
    provider: str | None = None
    model: str | None = None
    finish_reason: str | None = None

@dataclass(frozen=True, slots=True)
class ChatStreamEvent:
    kind: Literal["content_delta", "tool_calls", "completed"]
    text_delta: str = ""
    tool_calls: tuple[ToolCall, ...] = ()
    parsed: Any | None = None
    usage: Usage = Usage()
    provider: str | None = None
    model: str | None = None
    finish_reason: str | None = None

@dataclass(frozen=True, slots=True)
class EmbedRequest:
    model: str
    texts: tuple[str, ...]
    run_id: str | None = None
    timeout: float | None = None

@dataclass(frozen=True, slots=True)
class EmbedResponse:
    vectors: tuple[tuple[float, ...], ...]
    model: str
    provider: str | None = None
    usage: Usage = Usage()

@dataclass(frozen=True, slots=True)
class RerankRequest:
    model: str
    query: str
    documents: tuple[str, ...]
    top_n: int | None = None
    run_id: str | None = None
    timeout: float | None = None

@dataclass(frozen=True, slots=True)
class RerankHit:
    index: int
    score: float

@dataclass(frozen=True, slots=True)
class RerankResponse:
    hits: tuple[RerankHit, ...]
    model: str
    provider: str | None = None
    usage: Usage = Usage()

@dataclass(frozen=True, slots=True)
class ModelDeploymentSpec:
    deployment_id: str
    logical_model: str
    provider: str
    provider_model: str
    capability: ModelCapability = "chat"
    supports_structured_output: bool = False
    supports_tools: bool = False

@dataclass(frozen=True, slots=True)
class CircuitBreakerConfig:
    failure_threshold: int = 5
    recovery_timeout_seconds: float = 30.0

@dataclass(frozen=True, slots=True)
class ModelRouterConfig:
    deployments: tuple[ModelDeploymentSpec, ...]
    num_retries: int = 0
    timeout: float = 60.0
    retry_backoff_seconds: float = 0.0
    routing_strategy: RoutingStrategy = "sequential"
    fallbacks: Mapping[str, tuple[str, ...]] = _EMPTY_FALLBACKS
    circuit_breaker: CircuitBreakerConfig = CircuitBreakerConfig()
```

### 3.3 `nexa/contracts/ports/model_provider.py` 与 `model_gateway.py`
```python
# nexa/contracts/ports/model_provider.py
class ModelProviderPort(Protocol):
    async def acomplete(
        self, request: ChatRequest, *, deployment: str | None = None
    ) -> ChatResponse: ...

    def astream(
        self, request: ChatRequest, *, deployment: str | None = None
    ) -> AsyncIterator[ChatStreamChunk]: ...

    async def aembed(
        self, request: EmbedRequest, *, deployment: str | None = None
    ) -> EmbedResponse: ...

    async def arerank(
        self, request: RerankRequest, *, deployment: str | None = None
    ) -> RerankResponse: ...

# nexa/contracts/ports/model_gateway.py
class RunLedgerHook(Protocol):
    async def record(
        self,
        run_id: str,
        call_id: str,
        attempt: int,
        provider: str,
        model: str,
        usage: Usage,
        outcome: LedgerOutcome,
    ) -> None: ...

class ModelGatewayPort(Protocol):
    async def acomplete(self, request: ChatRequest) -> ChatResponse: ...

    def astream(self, request: ChatRequest) -> AsyncIterator[ChatStreamEvent]: ...
```
> 说明：`astream` 在两个 Protocol 中均采用标准的 `def astream(...) -> AsyncIterator[...]` 签名，使调用方直接 `async for event in gateway.astream(req):` 无需二次 `await`；同步调整 `test_nexa_contracts.py` 中 `iscoroutinefunction` 白名单为 `{"listen_run_events", "astream"}`。

### 3.4 L5 `ModelGateway` / `ChatClient` 与 `ModelHook`
```python
# nexa/l5_model_gateway/hooks.py
class ModelHook(Protocol):
    async def before_request(self, request: ChatRequest) -> ChatRequest: ...
    async def after_response(self, request: ChatRequest, response: ChatResponse) -> ChatResponse: ...

class NoopModelHook:
    async def before_request(self, request: ChatRequest) -> ChatRequest: return request
    async def after_response(self, request: ChatRequest, response: ChatResponse) -> ChatResponse: return response

# nexa/l5_model_gateway/gateway.py
class ModelGateway:
    def __init__(
        self,
        provider: ModelProviderPort,
        router: ModelRouter,
        *,
        ledger_hook: RunLedgerHook | None = None,
        hooks: Sequence[ModelHook] = (),
    ) -> None: ...

    async def acomplete(
        self,
        request: ChatRequest,
        *,
        response_model: type[BaseModel] | None = None,
        tool_models: Mapping[str, type[BaseModel]] | None = None,
    ) -> ChatResponse: ...

    async def astream(
        self,
        request: ChatRequest,
        *,
        response_model: type[BaseModel] | None = None,
        tool_models: Mapping[str, type[BaseModel]] | None = None,
    ) -> AsyncIterator[ChatStreamEvent]: ...

    async def aembed(self, request: EmbedRequest) -> EmbedResponse: ...
    async def arerank(self, request: RerankRequest) -> RerankResponse: ...

ChatClient = ModelGateway
```

### 3.5 `nexa/composition/wiring.py`
```python
def build_model_gateway(
    settings: NexaSettings,
    *,
    ledger_hook: RunLedgerHook | None = None,
    hooks: Sequence[ModelHook] = (),
) -> ModelGatewayPort | None: ...
```
- `settings.model_config_path` 为 `None` 或空字符串时直接返回 `None`；
- 非空时加载 YAML（按需注入 `LocalBgeM3Config`），构造 `LiteLLMModelProvider` 与 `ModelRouter`，返回 `ModelGateway` 并挂入 `AppContainer.model_gateway`；`AppContainer.for_scenario()` 原有透传保持不变。

---

## 四、核心状态机与关键路径设计

### 4.1 流式工具参数聚合与 Strict 校验状态机（L5 `gateway.py`）

```text
[INIT]
  ├─ 前置请求校验：
  │   ├─ response_format / response_model → 规范化并校验 type=="json_schema" & strict is True，非法即抛 ModelRequestError
  │   ├─ 路由能力检查（fail-closed）：
  │   │   ├─ 需要结构化输出但无部署 supports_structured_output=True → 抛 StructuredOutputUnsupportedError
  │   │   └─ 需要工具调用但无部署 supports_tools=True → 抛 ToolCallingUnsupportedError
  │   └─ 执行 hooks.before_request
  ▼
[STREAMING] (消费 L6 ChatStreamChunk，维护 text_parts / accumulator / latest_usage / emitted_delta)
  ├─ 收到 text_delta 非空 → emitted_delta = True，追加 text_parts，立即 yield ChatStreamEvent(kind="content_delta", ...)
  ├─ 收到 tool_call_deltas → 仅写入 _StreamToolCallAccumulator，【绝不】在流未结束前 yield 任何 ToolCall：
  │   ├─ 若 delta.call_id 非空：
  │   │   ├─ 若 index 已绑定不同 call_id → 抛 ToolArgumentsValidationError
  │   │   └─ 绑定 index_to_call_id[index] = delta.call_id
  │   ├─ 若 delta.call_id 为空：
  │   │   └─ 查 index_to_call_id[index]，缺失 → 抛 ToolArgumentsValidationError
  │   ├─ 若 delta.name 非空且与已记录 name 冲突 → 抛 ToolArgumentsValidationError
  │   └─ 追加 delta.arguments_delta 到该 call_id 缓冲
  └─ 收到流异常：
      ├─ 若 emitted_delta is False 且为可重试错误（ModelUnavailableError/ModelTimeoutError）：
      │   └─ 记账当前尝试 → 重置本尝试缓冲 → 由 router 执行下一次重试/降级
      └─ 否则（已产出内容 / 不可重试错误 / CancelledError）：
          └─ 记账当前尝试 → 直接上抛，绝不静默重放
  ▼
[FINALIZING] (底层流正常迭代结束)
  ├─ 1. 工具参数聚合与校验（全有或全无）：
  │     ├─ 按首次出现顺序遍历每个 call_id 缓冲：检查 name 非空、json.loads("".join(arg_parts)) 为 dict
  │     └─ 若 tool_models 含该 name，执行 tool_models[name].model_validate(args_dict, strict=True)
  │     └─ 任一失败 → 记账 outcome="error" → 抛 ToolArgumentsValidationError（零 tool_calls 事件发出）
  ├─ 2. 结构化输出校验（若提供 response_model）：
  │     ├─ 执行 response_model.model_validate_json("".join(text_parts), strict=True)
  │     └─ 失败或文本为空 → 记账 outcome="error" → 抛 StructuredOutputValidationError
  ├─ 3. 校验全部通过 → 记账 outcome="success" → 执行 hooks.after_response
  ├─ 4. 若 validated_tool_calls 非空 → yield ChatStreamEvent(kind="tool_calls", tool_calls=validated_tool_calls, ...)
  └─ 5. yield ChatStreamEvent(kind="completed", tool_calls=validated_tool_calls, parsed=parsed, usage=usage, ...)
```

> 非流式 `acomplete` 复用同一套 `_prepare_response_format`、`_validate_tool_calls` 与 `_validate_structured_output` 校验逻辑，保证流式与非流式语义完全一致。

### 4.2 路由、重试、降级与熔断状态机（L5 `router.py`）

1. **候选链构建（fail-closed）**：
   - 检查主逻辑模型是否在 `capability` 注册，未注册抛 `ModelNotRegisteredError`；
   - 构造逻辑模型顺序链 `[primary, *fallbacks.get(primary, ())]`；
   - 按 `requires_structured_output` / `requires_tools` 过滤每个逻辑模型的部署列表；
   - 整条链过滤后为空：按缺口分别抛 `StructuredOutputUnsupportedError` 或 `ToolCallingUnsupportedError`（零物理调用，绝不降级到不支持该能力的部署）。
2. **单部署三态熔断器（内存态，支持注入单调时钟 `clock`）**：
   - `CLOSED`：允许尝试；成功清零 `consecutive_failures`；可重试失败（`ModelUnavailableError` / `ModelTimeoutError`）计数 +1，达到 `failure_threshold` → 转 `OPEN` 并记录 `opened_at = clock()`。
   - `OPEN`：`clock() - opened_at < recovery_timeout_seconds` 时跳过该部署（不发起物理调用）；超时后进入 `HALF_OPEN` 并放行单次探测。
   - `HALF_OPEN`：探测成功 → 清零计数并恢复 `CLOSED`；探测遭遇可重试失败 → 立即重新进入 `OPEN` 并刷新 `opened_at = clock()`。
3. **重试与降级规则**：
   - **可重试错误**：`ModelUnavailableError`（含 `ModelTimeoutError`，不含 `CircuitBreakerOpenError`）。对当前逻辑模型在健康部署间最多执行 `1 + num_retries` 次尝试（按 `routing_strategy` 选择顺序，重试间隔 `retry_backoff_seconds > 0` 时 `await asyncio.sleep(...)`）；耗尽后切换下一个降级逻辑模型。
   - **不可重试错误**：`ModelRequestError`、`ModelResponseError`（含 `StructuredOutputValidationError`、`ToolArgumentsValidationError`）、`asyncio.CancelledError` → 立即终止，不重试、不降级、不触发熔断计数。
   - **全熔断结果**：若所有符合能力的候选部署均被 `OPEN` 熔断器跳过（实际发起 0 次物理尝试），抛出 `CircuitBreakerOpenError`。

### 4.3 `RunLedgerHook` 逐尝试记账与异常传播路径（L5 `ledger.py`）

- **标识与计数**：
  - 每次逻辑调用（`acomplete` / `astream`）入口调用 `LedgerRecorder.new_call_id()` 生成唯一 `call_id`（`uuid4().hex`），同一逻辑调用内所有重试与降级尝试共享此 `call_id`；
  - `attempt` 从 `1` 开始，每次实际进入 `ModelProviderPort` 物理调用前自增 `1`（被熔断跳过或前置能力校验拒绝的不递增、不记账）。
- **`outcome` 固定词表映射**：
  - 物理调用成功且响应/Pydantic strict 校验通过 → `"success"`；
  - 抛出 `ModelTimeoutError` → `"timeout"`；
  - 抛出 `asyncio.CancelledError` → `"cancelled"`；
  - 其他异常（`ModelUnavailableError`、`ModelRequestError`、`ModelResponseError`、`StructuredOutputValidationError`、`ToolArgumentsValidationError`）→ `"error"`。
- **字段来源**：
  - `run_id = request.run_id or ""`；
  - `provider` / `model`：优先使用响应返回的实际值，失败/取消时回退本次命中的 `deployment.provider` / `deployment.provider_model`；
  - `usage`：成功或流式已观测到用量时使用实际 `Usage`，否则 `Usage()`。
- **异常传播（绝不吞错）**：
  - `await hook.record(...)` 不包裹吞错 `try/except`；若 `hook.record` 抛出异常，直接中断调用链向上传播给调用方；
  - 捕获 `asyncio.CancelledError` 时先执行 `await ledger.record_attempt(..., outcome="cancelled")`（若此时 `hook.record` 抛错则直接上抛），随后 `raise` 原样重新抛出 `CancelledError`。

### 4.4 L6 LiteLLM 异常映射表（`l6_adapters/model_runtime/errors.py`）

| 来源异常 / 状态码 | 目标领域异常（`nexa.contracts.errors`） | 是否可重试/降级 |
|---|---|---|
| `asyncio.CancelledError` / `GeneratorExit` | **原样上抛（不翻译）** | 否（记 `cancelled`） |
| 已有 `ModelGatewayError` 子类 | **原样返回** | 按子类语义 |
| `asyncio.TimeoutError` / `TimeoutError` / `litellm.exceptions.Timeout` / `openai.APITimeoutError` / HTTP `408`, `504` | `ModelTimeoutError` | 是（记 `timeout`） |
| HTTP `429`, `>=500` / `APIConnectionError` / `RateLimitError` / `ServiceUnavailableError` / `InternalServerError` / `BadGatewayError` / 通用 `openai.APIError` | `ModelUnavailableError` | 是（记 `error`） |
| HTTP `400..499`（除 408/429）/ `AuthenticationError` / `PermissionDeniedError` / `NotFoundError` / `BadRequestError` / `UnprocessableEntityError` / `ContextWindowExceededError` / `ContentPolicyViolationError` / 其他未分类 `litellm.*`/`openai.*` 异常 | `ModelRequestError` | 否（记 `error`） |
| 响应缺少 `choices[0].message` / Embedding 条数或维度不符 / 非有限浮点 / Rerank 缺 `results` 或 `index` 越界 | `ModelResponseError` | 否（记 `error`） |
| 非流式 `tool_calls[*].function.arguments` JSON 解析失败或非对象 | `ToolArgumentsValidationError` | 否（记 `error`） |

> 承诺：所有 `litellm.*` 与 `openai.*` SDK 异常均被 L6 拦截翻译，绝不泄漏到 L5。

### 4.5 本地 BGE-M3 配置注入设计（`l6_adapters/model_runtime/local_bge_m3.py`）

- 独立配置对象 `LocalBgeM3Config(model_name="bge-m3", model_dir=..., device="auto", dim=1024, batch_size=8)`，零 `rag_agent.config` 导入；
- `LocalBgeM3Embedder` 构造时校验 `device in {"auto", "cpu", "mps"}`、`dim >= 1`、`batch_size >= 1`；支持注入 `model_loader` / `dependency_checker` 供单测离线验证；
- `check_available()` 校验 `sentence_transformers` 存在且 `model_dir` 包含 `config.json`、`modules.json`、`tokenizer.json`、`sentencepiece.bpe.model`，缺失即抛 `ModelUnavailableError`；
- 编码后对每个向量执行 L2 归一化，检查条数等于 `len(texts)`、维度等于 `config.dim` 且值有限，不符即抛 `ModelResponseError`；
- `LiteLLMModelProvider.aembed` 当命中 `provider == "local"` 部署时委托给 `LocalBgeM3Embedder.aembed`（`asyncio.to_thread`）。

---

## 五、AC 与测试文件/用例映射清单

| 验收标准 | 测试文件 | 核心测试用例清单 |
|---|---|---|
| **AC-1（原生 Tool Calling 透传、流式按 `call_id` 聚合与 Strict 校验）** | `backend/tests/unit/test_nexa_model_gateway.py` | 1. `test_acomplete_and_astream_passthrough_tools_and_tool_choice`：断言 `tools` 与 `tool_choice` 完整透传至 `ModelProviderPort`<br>2. `test_astream_aggregates_fragmented_and_interleaved_tool_calls_by_call_id`：覆盖跨多 chunk 拆分 JSON、首片带 `call_id` 后续片仅带 `index`、多 `call_id` 交错分片，验证流中不提前发出 `ToolCall`，结束后按顺序输出校验后的 `tool_calls` 与 `completed` 事件<br>3. `test_tool_arguments_strict_validation_rejects_malformed_or_coerced_types`：覆盖 JSON 残缺、非对象、缺失必填字段、`int` 收到 `"1"`（strict 拒强转），非流式与流式均抛 `ToolArgumentsValidationError` 且零可执行 `ToolCall` 返回/发出<br>4. `test_tools_fail_closed_when_route_unsupported`：未声明或 `supports_tools=False` 时抛 `ToolCallingUnsupportedError` 且物理调用次数为 `0` |
| **AC-2（Structured Output Strict 校验与拒绝静默降级）** | `backend/tests/unit/test_nexa_model_gateway.py` | 1. `test_structured_output_acomplete_and_astream_with_response_model_strict`：自动构造 `strict: True` 的 `json_schema` 并在 `ChatResponse.parsed` / 流式 `completed.parsed` 返回 Pydantic 实例<br>2. `test_response_format_rejects_non_json_schema_or_strict_false`：`type != "json_schema"` 或 `strict: False` 抛 `ModelRequestError`<br>3. `test_structured_output_validation_error_on_invalid_json_or_strict_type_mismatch`：非法 JSON、空文本或类型不匹配抛 `StructuredOutputValidationError`<br>4. `test_structured_output_fail_closed_and_never_falls_back_to_unsupported_route`：主路由与不支持结构化输出的备选路由均被拒绝，抛 `StructuredOutputUnsupportedError`，绝不剥离 `response_format` |
| **AC-3（路由/重试/降级/熔断与逐尝试 `RunLedgerHook` 记账）** | `backend/tests/unit/test_nexa_model_gateway.py`<br>`backend/tests/unit/test_nexa_model_runtime.py` | 1. `test_litellm_provider_executes_single_physical_attempt_with_num_retries_zero`：断言每次 L6 调用传 `num_retries=0` 且只执行 1 次物理请求<br>2. `test_retry_and_fallback_records_every_attempt_with_shared_call_id`：「首次失败/超时 → 重试失败 → 降级成功」场景下 `RunLedgerHook.record` 收到 3 条记录，共享 `call_id`、`attempt` 为 `1,2,3`、透传 `run_id`、`provider`/`model`/`usage` 准确<br>3. `test_ledger_records_all_fixed_outcomes_including_cancelled`：覆盖 `success` / `error` / `timeout` / `cancelled` 四种词表；验证流式产出 `content_delta` 后中途失败不再重放重试<br>4. `test_circuit_breaker_opens_skips_and_recovers_via_half_open`：连续失败达阈值进入 `OPEN` 并跳过（全熔断抛 `CircuitBreakerOpenError`），推进单调时钟超冷却期后 `HALF_OPEN` 探测成功恢复 `CLOSED`、失败重回 `OPEN`<br>5. `test_ledger_hook_exception_propagates_without_swallowing`：`hook.record` 抛自定义异常时直接向上传播 |
| **AC-4（L6 异常翻译、本地 BGE-M3 配置注入与 `AppContainer.model_gateway` 装配）** | `backend/tests/unit/test_nexa_model_runtime.py`<br>`backend/tests/unit/test_nexa_composition.py` | 1. `test_translate_litellm_and_openai_errors`：参数化覆盖超时、429、5xx、连接错误、4xx、响应缺字段、`CancelledError` 原样上抛，确认零 SDK 异常泄漏<br>2. `test_yaml_config_loading_and_validation`：覆盖 `supports_structured_output`/`supports_tools` 缺省 fail-closed、非布尔/非法数值报错、`fallbacks` 与 `circuit_breaker` 解析<br>3. `test_local_bge_m3_embedder_config_injection_normalization_and_errors`：显式注入参数，验证 L2 归一化、维度校验报错（`ModelResponseError`）、缺依赖/权重报错（`ModelUnavailableError`）<br>4. `test_l6_model_runtime_has_no_rag_agent_imports`：AST 静态检查 `nexa/l6_adapters/model_runtime/*.py` 零 `rag_agent` 导入<br>5. `test_composition_mounts_model_gateway_and_handles_missing_config`：有 `RAG_MODEL_CONFIG` 时装配 `AppContainer.model_gateway` 并透传 `for_scenario()`；未配置时为 `None` |
| **AC-5（`nexa/contracts` 最小修订、依赖声明与二期 Hook 占位）** | `backend/tests/unit/test_nexa_contracts.py`<br>`backend/tests/unit/test_nexa_model_gateway.py` | 1. `test_core_dtos_are_frozen_dataclasses_and_have_required_fields`、`test_protocol_ports_and_scenario_signatures`、`test_contracts_only_import_stdlib_or_contracts_modules`：同步校验新增 DTO/异常/类型化端口与零第三方依赖<br>2. `test_pyproject_declares_pydantic_and_forbids_pydantic_ai_instructor`：读取 `backend/pyproject.toml` 校验含 `pydantic>=2` 且无 `pydantic-ai`/`instructor`<br>3. `test_model_hooks_before_request_and_after_response`：验证 `NoopModelHook` 默认无副作用及自定义 `ModelHook` 可注入 `ModelGateway` |
| **AC-6（架构防腐门禁与全仓回归）** | 全量命令行验证 + `test_nexa_architecture_gates.py` | 1. `cd backend && uv run ruff check . && uv run ruff format --check . && uv run lint-imports && uv run pytest`<br>2. `cd frontend && npm run lint && npm run typecheck && npm run build`<br>3. `git diff --name-only main` 核对未触碰 `backend/src/rag_agent/model_gateway/` 与 `frontend/` |
