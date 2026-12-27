ui: false

# 需求 78：[Phase 1 · I-4] 升级 L5 ModelGateway 与 L6 LiteLLM 适配支持原生 Tool Calling 与 Structured Output

- Issue：[Agile-Spark/nexa-agent#78](https://github.com/Agile-Spark/nexa-agent/issues/78)
- 基准分支：`main`
- 需求分级：`normal`
- 界面标记说明：`ui: false`（纯后端契约、L5 模型网关、L6 模型运行时适配与装配层改动，不涉及任何前端页面、组件、样式或交互）。

## 背景与目标

本需求为 **Nexa Agent v1 架构重构（6 主层 + 2 实体横切面）** 的 **Phase 1 · I-4**，严格依据《Nexa Agent 顶层分层架构设计规范 v1》与《Nexa Agent v1 详细设计方案》，在 I-1 已落地的 `nexa/` 6+2 模块化单体骨架与防腐门禁之上，落地 L5 模型与推理网关层（`nexa/l5_model_gateway/`）与 L6 模型运行时适配层（`nexa/l6_adapters/model_runtime/`）。

> **技术选型红线**：采用 `LiteLLM` + `Pydantic v2`，**严禁引入 `PydanticAI` 或 `Instructor`**，避免双循环与静默重试。

**目标**：
1. 最小修订 `nexa/contracts/`（保持零第三方依赖、仅依赖 Python 标准库），补齐模型域 DTO（流式事件、Embed/Rerank、可选 `run_id`）、模型域异常子类与类型化 `ModelProviderPort` / `ModelGatewayPort` 签名，并同步更新契约测试。
2. 在 `nexa/l6_adapters/model_runtime/` 实现基于 `LiteLLM` 与本地 `BGE-M3` 的 `ModelProviderPort` 适配：单次仅执行 1 次物理尝试（`num_retries=0`），统一翻译供应商 SDK 异常为 `nexa.contracts.errors` 领域异常，本地 BGE-M3 显式注入配置、不反向依赖 `rag_agent/config`。
3. 在 `nexa/l5_model_gateway/` 实现 `ModelGateway` / `ChatClient`（原生 `tools`、`tool_choice`、`response_format` 透传与 Pydantic v2 strict 校验、流式工具参数按 `call_id` 完整聚合校验、不支持结构化输出或工具调用时显式报错绝不静默降级）、`router.py`（逻辑模型路由、重试、降级与熔断）、`ledger.py`（逐尝试 `RunLedgerHook` 记账）与 `hooks.py`（二期 PII/DLP 拦截 Hook 占位），并保持 L5 零 `litellm` 导入。
4. 在 `nexa/composition/` 接入最小工厂装配 `AppContainer.model_gateway`（供 I-5 使用），同时保持旧 `rag_agent/model_gateway/` 及存量调用方完全不动。

## 范围 / 不做什么

### 范围

- **依赖声明（`backend/pyproject.toml`）**：
  - 显式补充直接依赖 `pydantic>=2`（当前仅作为传递依赖存在）；不引入 `pydantic-ai` 或 `instructor`。
- **共享契约最小修订（`backend/src/nexa/contracts/`，零第三方依赖）**：
  - `model.py`：在 `ChatRequest` 增加可选 `run_id: str | None = None`（及可选 `timeout: float | None = None`）；补齐流式事件 DTO（如 `ToolCallDelta`、`ChatStreamEvent`）以及 Embedding / Rerank 与路由能力元数据 DTO（均使用标准库不可变 `dataclass(frozen=True, slots=True)`）；
  - `errors.py`：补齐模型域异常子类（均继承 `DomainError`）；
  - `ports/model_provider.py`：将 `ModelProviderPort` 的 `*args/**kwargs` 占位升级为类型化异步方法签名（覆盖 `acomplete`、`astream`、`aembed`、`arerank`）；
  - `ports/model_gateway.py`：明确 `ModelGatewayPort.astream` 返回类型注解，保留 `RunLedgerHook.record(run_id, call_id, attempt, provider, model, usage, outcome)` 契约并明确 `outcome` 固定词表类型；
  - 同步更新 `backend/tests/unit/test_nexa_contracts.py`。
- **L6 模型运行时适配（`backend/src/nexa/l6_adapters/model_runtime/`）**：
  - 实现基于 `LiteLLM` 的 `ModelProviderPort` 适配器（覆盖 Chat 非流式/流式、Embedding、Rerank），关闭 LiteLLM 内部重试与降级（单次调用仅执行 1 次物理尝试，`num_retries=0`）；
  - 实现异常翻译层，将 `litellm` / `openai` SDK 异常统一翻译为 `nexa.contracts.errors` 领域异常（区分可重试不可用、超时、不可重试请求错误、响应格式异常），不泄漏供应商 SDK 异常；
  - 实现或封装本地 BGE-M3 Embedding 适配（支持显式注入模型目录、设备、维度、批大小等参数，严禁反向 import `rag_agent.config`）；
  - 扩展 `RAG_MODEL_CONFIG` YAML 解析与配置校验（支持 `model_info.supports_structured_output`、`model_info.supports_tools` 及 `router_settings` 扩展字段，同步更新 `backend/model_config.example.yaml` 注释示例）。
- **L5 模型与推理网关（`backend/src/nexa/l5_model_gateway/`）**：
  - `gateway.py`：实现满足 `ModelGatewayPort` 的 `ModelGateway` / `ChatClient`（`acomplete`、`astream`，以及透传给 I-5/L4 的 `aembed`、`arerank` 入口）；支持原生 `tools`、`tool_choice`、`response_format`（OpenAI `json_schema` 形状且强制 `strict: true`），接受可选 Pydantic v2 `response_model` 与工具参数模型映射执行 `strict=True` 校验；流式工具参数按 `call_id` 聚合后校验，失败抛领域异常并拒绝返回可执行调用；
  - `router.py`：统一编排逻辑模型路由、能力校验（fail-closed）、重试、降级与熔断，通过 `ModelProviderPort` 调用 L6；
  - `ledger.py`：封装逐尝试 `RunLedgerHook` 记账编排（L5 生成并共享 `call_id`、`attempt` 从 1 递增、固定 `outcome` 词表、`hook` 异常直接上抛不吞错）；
  - `hooks.py`：定义二期入站 PII / 出站 DLP 拦截 Hook 的 `Protocol` 与空操作占位实现。
- **装配接入（`backend/src/nexa/composition/`）**：
  - `settings.py`、`container.py`、`wiring.py`：新增 `ModelGateway` 最小工厂并挂载到 `AppContainer.model_gateway`（未配置 `RAG_MODEL_CONFIG` 时平滑返回 `None`，不影响既有 API/Worker 启动与测试）。
- **单元测试与契约回归（`backend/tests/unit/`）**：
  - 覆盖原生 Tool Calling、流式多片工具参数聚合与 Pydantic strict 校验、Structured Output strict 校验与 fail-closed 拒降级、重试/降级/熔断与逐尝试 `RunLedgerHook` 记账、L6 LiteLLM 异常翻译与本地 BGE-M3 配置注入、以及 `AppContainer.model_gateway` 装配测试。

### 不做什么

- 不修改 `backend/src/rag_agent/model_gateway/`（含 `chat.py`、`embedding.py`、`reranker.py`、`registry.py` 等）及任何存量调用方（迁移留待 I-5 与 Phase 2）。
- 不引入 `PydanticAI`、`Instructor` 或任何替代编排/重试框架。
- 不实现二期真实 PII 脱敏 / DLP 拦截引擎或凭证代理（`hooks.py` 仅保留 Protocol 与空占位）。
- 不实现跨请求/跨进程的分布式熔断状态持久化（本需求熔断状态为网关实例内内存状态）。
- 不要求在 CI 中连接真实外部模型供应商 API（测试基于假 `ModelProviderPort` 与离线 mock 完成，不消耗外部额度）。
- 不修改 `frontend/` 下任何源码。

## 已确认的边界决策与设计假设

以下 5 项边界决策已在 Intake 阶段由用户明确确认，设计与实现必须严格遵循：

1. **`nexa/contracts` 最小修订**：允许最小修订 `nexa/contracts/{model,errors,ports/model_provider,ports/model_gateway}.py`（保持零第三方依赖、仅依赖 Python 标准库），补齐流式事件/结构化输出 DTO、模型域异常子类与类型化 `ModelProviderPort` 签名，并同步更新 `tests/unit/test_nexa_contracts.py`。
2. **L5 `ChatClient` 归属与装配**：在 `nexa/l5_model_gateway/` 新建实现 `ModelGatewayPort` 的 `ModelGateway` / `ChatClient` 并接入 `composition/wiring` 的 `AppContainer.model_gateway`（最小工厂，供 I-5 使用）；旧 `rag_agent/model_gateway/chat.py` 与存量调用方保持不动（迁移留给 I-5 / Phase 2）。
3. **Strict 校验接口形态**：`contracts` 仅携带标准库 JSON Schema（`response_format` 使用 OpenAI `json_schema` 形状且强制 `strict: true`）；L5 `ChatClient` 方法接受可选的 Pydantic v2 `response_model` / 工具参数模型映射执行 strict 校验，`ChatResponse.parsed` 返回校验后的模型实例；流式工具参数按 `call_id` 聚合后按对应模型 strict 校验，失败抛领域异常并拒绝返回可执行调用。
4. **路由/重试/降级/熔断与能力声明配置**：沿用扩展现有 `RAG_MODEL_CONFIG` YAML，在 `model_info` 扩展 `supports_structured_output` / `supports_tools`（缺省 fail-closed 视为不支持）并增加路由/重试/降级/熔断配置；L6 LiteLLM 适配单次仅执行 1 次物理尝试（`num_retries=0`），由 L5 `router.py` 统一编排重试/降级/熔断以便逐尝试记账。
5. **逐尝试 `RunLedgerHook` 记账**：在 `ChatRequest` 增加可选 `run_id`，`call_id` 由 L5 生成并在同一逻辑调用的所有尝试间共享，`attempt` 从 1 递增，`outcome` 使用固定词表（`success` / `error` / `timeout` / `cancelled`），`RunLedgerHook.record` 异常直接上抛不吞错。

## 功能与行为规格

### 1. `nexa/contracts` 最小修订（零第三方依赖）

> **硬性约束**：`backend/src/nexa/contracts/` 下全部模块只能导入 Python 标准库与 `nexa.contracts.*`，严禁导入 `pydantic`、`litellm` 或任何其他层级模块。

#### 1.1 模型域异常（`nexa/contracts/errors.py`）
所有新增异常均继承自 `DomainError` 并声明稳定错误码 `code`：
- `ModelGatewayError(DomainError)`（`code = "model_gateway_error"`）：模型网关域异常基类；
- `ModelNotRegisteredError(ModelGatewayError)`（`code = "model_not_registered"`）：逻辑模型未注册或能力不匹配；
- `ModelUnavailableError(ModelGatewayError)`（`code = "model_unavailable"`）：供应商连接失败、限流（429）、服务不可用（5xx）或本地模型权重/依赖缺失（可重试/可降级）；
- `ModelTimeoutError(ModelUnavailableError)`（`code = "model_timeout"`）：模型调用超时（可重试/可降级，且在 `RunLedgerHook` 中单独记为 `outcome="timeout"`）；
- `ModelRequestError(ModelGatewayError)`（`code = "model_request_error"`）：非法请求参数、鉴权失败、超上下文长度等 4xx 错误（不可重试）；
- `ModelResponseError(ModelGatewayError)`（`code = "model_response_error"`）：供应商返回结构缺字段、向量维度不符、非法流式载荷等；
- `StructuredOutputUnsupportedError(ModelRequestError)`（`code = "structured_output_unsupported"`）：所选逻辑模型/部署未声明 `supports_structured_output: true`；
- `ToolCallingUnsupportedError(ModelRequestError)`（`code = "tool_calling_unsupported"`）：所选逻辑模型/部署未声明 `supports_tools: true`；
- `StructuredOutputValidationError(ModelResponseError)`（`code = "structured_output_validation_error"`）：结构化输出 JSON 解析失败或 Pydantic v2 strict 校验失败；
- `ToolArgumentsValidationError(ModelResponseError)`（`code = "tool_arguments_validation_error"`）：工具调用参数 JSON 解析失败、流式工具片段残缺或 Pydantic v2 strict 校验失败；
- `CircuitBreakerOpenError(ModelUnavailableError)`（`code = "circuit_breaker_open"`）：目标部署熔断器处于开启状态且无可用降级目标。

#### 1.2 模型域 DTO（`nexa/contracts/model.py`）
全部为 `@dataclass(frozen=True, slots=True)`：
- 保留 `ToolCall(call_id, name, arguments)`、`Usage(prompt_tokens, completion_tokens, total_tokens)`、`ChatResponse(content, tool_calls, parsed, usage, provider, model)`；
- `ChatRequest` 在既有字段基础上增加可选字段：`run_id: str | None = None`、`timeout: float | None = None`；
- 补充固定结果词表：`LedgerOutcome = Literal["success", "error", "timeout", "cancelled"]`；
- 补充流式事件 DTO：
  - `ToolCallDelta(index: int, call_id: str | None = None, name: str | None = None, arguments_delta: str = "")`；
  - `ChatStreamEvent`（覆盖文本增量 `text_delta`、最终聚合校验通过后的 `tool_calls`、结构化输出校验结果 `parsed`、最终 `usage`、`provider`、`model`、`finish_reason` 及事件类型 `kind: Literal["content_delta", "tool_calls", "completed"]`），保证流式调用方在工具参数未完整聚合并通过 strict 校验前不会收到可执行 `ToolCall`；
- 补充 Embedding / Rerank DTO（供 `ModelProviderPort` 与 `ModelGateway` 统一类型化）：
  - `EmbedRequest(model: str, texts: tuple[str, ...])`、`EmbedResponse(vectors: tuple[tuple[float, ...], ...], model: str, provider: str | None = None, usage: Usage = Usage())`；
  - `RerankRequest(model: str, query: str, documents: tuple[str, ...], top_n: int | None = None)`、`RerankHit(index: int, score: float)`、`RerankResponse(hits: tuple[RerankHit, ...], model: str, provider: str | None = None, usage: Usage = Usage())`。

#### 1.3 端口签名（`ports/model_provider.py` 与 `ports/model_gateway.py`）
- `ModelProviderPort`（`nexa/contracts/ports/model_provider.py`）去除 `*args/**kwargs` 占位，改为类型化签名：
  - `async def acomplete(self, request: ChatRequest, *, deployment: str | None = None) -> ChatResponse: ...`
  - `def astream(self, request: ChatRequest, *, deployment: str | None = None) -> AsyncIterator[ChatStreamChunk]: ...`（或 `async def astream(...) -> AsyncIterator[ChatStreamChunk]`，与 `ModelGatewayPort.astream` 保持一致的异步迭代协议并明确返回注解）；
  - `async def aembed(self, request: EmbedRequest, *, deployment: str | None = None) -> EmbedResponse: ...`
  - `async def arerank(self, request: RerankRequest, *, deployment: str | None = None) -> RerankResponse: ...`
  - 其中 `ChatStreamChunk` 为标准库不可变 DTO，表达底层单次物理尝试产出的文本片段、原始 `ToolCallDelta` 片段、用量与模型/供应商元信息。
- `ModelGatewayPort`（`nexa/contracts/ports/model_gateway.py`）：
  - `async def acomplete(self, request: ChatRequest) -> ChatResponse: ...`
  - `def astream(self, request: ChatRequest) -> AsyncIterator[ChatStreamEvent]: ...`（或 `async def astream(...) -> AsyncIterator[ChatStreamEvent]`，明确返回类型注解）；
- `RunLedgerHook`（`nexa/contracts/ports/model_gateway.py`）：
  - 保留 `async def record(self, run_id: str, call_id: str, attempt: int, provider: str, model: str, usage: Usage, outcome: LedgerOutcome) -> None: ...`。

### 2. 配置扩展规范（沿用 `RAG_MODEL_CONFIG` YAML）

沿用现有 `RAG_MODEL_CONFIG` 环境变量指向的 YAML 文件（兼容现有 `backend/model_config.example.yaml` 格式，不要求破坏已有配置）：

1. **`model_list[*].model_info` 能力声明（fail-closed）**：
   - `mode`：`"chat"`（默认）/ `"embedding"` / `"rerank"`；
   - `supports_structured_output: bool`：缺省为 `False`（fail-closed，未显式声明 `true` 一律视为不支持结构化输出）；
   - `supports_tools: bool`：缺省为 `False`（fail-closed，未显式声明 `true` 一律视为不支持原生 Tool Calling）；
   - 可选 `provider`：显式覆盖记账使用的供应商名称（未配置时从 `litellm_params.model` 前缀如 `openai/gpt-4o-mini` → `openai` 推断）；
   - 可选 `deployment_id`：部署唯一标识（未配置时按 `<model_name>#<index>` 自动生成，用于 L5 精准路由与单部署熔断）。
2. **`router_settings` 路由、重试、降级与熔断配置**：
   - 保留现有 `num_retries`（默认 `0` 或按配置由 L5 执行重试次数）、`timeout`（默认 `60.0` 秒）、`fallbacks`（如 `[{"chat-default": ["chat-backup"]}]`）、`routing_strategy`（支持轮询/顺序等）；
   - 新增可选 `retry_backoff_seconds: float`（默认 `0.0`，非负）；
   - 新增可选 `circuit_breaker` 映射：
     - `failure_threshold: int`（默认 `5`，连续可重试/超时失败达到阈值后打开熔断器）；
     - `recovery_timeout_seconds: float`（默认 `30.0`，熔断开启后经过冷却时间进入半开探测，探测成功关闭熔断器，失败重新开启）。
   - 配置校验：非法数值（如负数 `num_retries`、非正 `timeout`、`failure_threshold < 1`、`recovery_timeout_seconds <= 0` 或非布尔能力声明）在加载配置时显式报错，不静默忽略。

### 3. L6 模型运行时适配规格（`nexa/l6_adapters/model_runtime/`）

> **边界约束**：`nexa/l6_adapters/model_runtime/` 只能导入 `nexa.contracts` 与第三方运行时库（`litellm`、`pyyaml`、可选 `sentence_transformers` 等），严禁导入 `nexa.l5_model_gateway`、`nexa.composition` 或 `rag_agent.config`。

1. **LiteLLM 适配器（实现 `ModelProviderPort`）**：
   - **单次物理尝试约束**：构造或调用 `litellm`（`acompletion` / `aembedding` / `arerank` 或单部署 `Router`）时，强制关闭 LiteLLM 内部重试与降级（`num_retries=0`、无内部 `fallbacks`），确保每次调用严格对应 1 次物理供应商请求；
   - **原生参数透传**：将 `ChatRequest` 的 `messages`、`tools`、`tool_choice`、`response_format`、`temperature`、`max_tokens`、`timeout` 原样透传至目标部署，流式调用附加 `stream=True` 与 `stream_options={"include_usage": True}`；
   - **流式增量提取**：将每个流式 chunk 中的 `delta.content`、`delta.tool_calls`（含 `index`、`id`、`function.name`、`function.arguments`）、`usage`、`finish_reason`、`model` 规范化为 `ChatStreamChunk` 产出；流结束或异常取消时安全关闭底层流；
   - **异常统一翻译**：捕获 `litellm` / `openai` SDK 异常与 `asyncio.TimeoutError`：
     - 超时异常 → `ModelTimeoutError`；
     - 429 / 5xx / 连接错误 / 服务不可用 → `ModelUnavailableError`；
     - 4xx（除 429）/ 鉴权 / 非法参数 / 上下文超限 → `ModelRequestError`；
     - 响应缺关键字段、Embedding 条数或维度不符、Rerank 下标越界 → `ModelResponseError`；
     - 取消（`asyncio.CancelledError`）原样上抛供 L5 记账为 `outcome="cancelled"`，不伪装成普通错误；
     - 严禁向 L5 泄漏任何 `litellm.*` 或 `openai.*` SDK 异常实例。
2. **本地 BGE-M3 适配器**：
   - 在 `nexa/l6_adapters/model_runtime/` 内实现独立的本地 BGE-M3 Embedding 适配（供 `ModelProviderPort.aembed` 路由到本地模型时调用）；
   - 通过显式配置参数注入 `model_name`、`model_dir`（权重路径）、`device`、`dim`（默认 `1024`）、`batch_size` 等，**严禁**反向导入 `rag_agent.config`；
   - 缺少 `sentence-transformers` 依赖或权重目录不可用时抛出 `ModelUnavailableError`；输出向量做 L2 归一化并校验维度等于配置 `dim`，不符抛出 `ModelResponseError`。

### 4. L5 模型与推理网关规格（`nexa/l5_model_gateway/`）

> **边界约束**：`nexa/l5_model_gateway/` 全模块严禁导入 `litellm`、`openai`、`nexa.l6_adapters` 或 `nexa.composition`；允许导入 `pydantic`（v2）执行 strict 校验。

#### 4.1 `gateway.py`（`ModelGateway` / `ChatClient`）
- 实现 `ModelGatewayPort`，并对外提供支持可选 Pydantic v2 strict 校验的扩展参数（保持与 `ModelGatewayPort` 位置/默认参数兼容）：
  - `async def acomplete(self, request: ChatRequest, *, response_model: type[BaseModel] | None = None, tool_models: Mapping[str, type[BaseModel]] | None = None) -> ChatResponse`
  - `async def astream(self, request: ChatRequest, *, response_model: type[BaseModel] | None = None, tool_models: Mapping[str, type[BaseModel]] | None = None) -> AsyncIterator[ChatStreamEvent]`（实现为异步生成器或返回 `AsyncIterator[ChatStreamEvent]`）
  - 同时提供 `aembed(request: EmbedRequest) -> EmbedResponse` 与 `arerank(request: RerankRequest) -> RerankResponse` 委托给路由与 provider。
- **Structured Output Strict 校验规则**：
  1. 当传入 `response_format` 或 `response_model` 时，判定本次请求需要结构化输出：
     - 若仅传入 `response_model` 且未传 `response_format`，L5 自动基于 Pydantic v2 `response_model.model_json_schema()` 构造标准 OpenAI `json_schema` 形状：
       ```python
       {
           "type": "json_schema",
           "json_schema": {
               "name": response_model.__name__,
               "schema": schema,
               "strict": True,
           },
       }
       ```
     - 若显式传入 `response_format`，必须校验其为 `{"type": "json_schema", "json_schema": {"name": <非空str>, "schema": <Mapping>, "strict": True}}` 形状；若 `type != "json_schema"` 或 `strict is not True`，立即抛出 `ModelRequestError` 拒绝请求（禁止隐式放宽为非 strict 或 `json_object`）。
  2. **拒绝静默降级**：在调用任何物理部署前，校验候选部署的 `supports_structured_output is True`；若当前逻辑模型（及所有可用降级目标）均不支持结构化输出，立即抛出 `StructuredOutputUnsupportedError`，**严禁去掉 `response_format` 静默降级为自由文本**。
  3. **Pydantic v2 Strict 校验**：当提供 `response_model` 时，对模型返回的文本载荷（非流式为 `response.content`，流式为聚合后的完整文本）执行 `response_model.model_validate_json(raw_text, strict=True)`（或先 `json.loads` 再 `model_validate(..., strict=True)`）：
     - 校验通过 → `ChatResponse.parsed`（及流式 `completed` 事件的 `parsed`）返回校验后的 Pydantic 模型实例；
     - 文本为空、JSON 语法错误、类型不匹配（例如数字传成字符串，因 `strict=True` 不可隐式强转）或字段缺失 → 抛出 `StructuredOutputValidationError`，**不得返回未校验文本或跳过校验**。
- **原生 Tool Calling 与流式参数聚合 Strict 校验规则**：
  1. **能力校验**：当 `request.tools` 非空或 `request.tool_choice` 非空时，候选部署必须声明 `supports_tools is True`；否则立即抛出 `ToolCallingUnsupportedError`（不静默丢弃 `tools`）。
  2. **非流式工具参数校验**：对每个返回的 `ToolCall`，校验 `call_id` 非空、`name` 非空、`arguments` 为有效 JSON 对象（若是 JSON 字符串则解析为 `dict`，解析失败或非 `dict` 抛出 `ToolArgumentsValidationError`）；若 `tool_models` 中存在对应 `name` 的 Pydantic v2 模型，执行 `tool_models[name].model_validate(args_dict, strict=True)`，校验失败抛出 `ToolArgumentsValidationError` 并拒绝返回任何可执行 `ToolCall`；校验通过时保留规范化后的参数映射。
  3. **流式多片工具参数按 `call_id` 聚合与校验**：
     - 接收 L6 `ChatStreamChunk` 中的 `ToolCallDelta` 序列；
     - 兼容 OpenAI/LiteLLM 流式协议：首片携带 `(index, call_id, name, arguments_delta)`，后续分片可能仅携带 `index` 与 `arguments_delta`（通过 `index -> call_id` 映射关联到同一 `call_id` 缓冲区）；若同一 `call_id` 直接出现在后续分片则直接按 `call_id` 累加 `arguments_delta`；
     - 流式过程**绝不**对外产出未完成或未校验的部分工具调用；
     - 待流结束（收到 finish 或迭代结束）后，按出现顺序对每个 `call_id` 的完整拼接 JSON 字符串执行解析（必须是 JSON object）及 `tool_models[name].model_validate(..., strict=True)`（当 `tool_models` 包含该工具名时）；
     - 若任一工具调用缺少 `call_id` / `name`、拼接 JSON 语法非法、非对象或 strict 校验失败，立即抛出 `ToolArgumentsValidationError`，**拒绝发出 `tool_calls` 事件或返回可执行 `ToolCall`**；
     - 全部校验通过后，先发出包含完整 `tool_calls` 的 `ChatStreamEvent(kind="tool_calls", ...)`（或随 `completed` 事件原子返回），再发出 `completed` 事件。

#### 4.2 `router.py`（逻辑模型路由、重试、降级与熔断）
- 维护逻辑模型到部署列表的注册表与每个部署的内存熔断器状态（`CLOSED` / `OPEN` / `HALF_OPEN`）；
- **能力过滤与 fail-closed**：
  - 按请求所需能力（`requires_structured_output`、`requires_tools`）筛选候选部署；
  - 若逻辑模型未注册，抛出 `ModelNotRegisteredError`；
  - 若逻辑模型已注册但无部署满足 `supports_structured_output` / `supports_tools`，分别抛出 `StructuredOutputUnsupportedError` / `ToolCallingUnsupportedError`（绝不降级到不支持该能力的部署）；
- **重试与降级顺序**：
  - 对每个符合能力要求且熔断器未处于 `OPEN`（或已过 `recovery_timeout_seconds` 允许 `HALF_OPEN` 探测）的部署，通过 `ModelProviderPort` 执行单次物理尝试；
  - 仅对可重试错误（`ModelUnavailableError`、`ModelTimeoutError`）执行重试（最多 `num_retries` 次重试，即单部署最多 `1 + num_retries` 次尝试，或按配置轮换同逻辑模型其他健康部署）；
  - 不可重试错误（`ModelRequestError`、`StructuredOutputValidationError`、`ToolArgumentsValidationError`、`asyncio.CancelledError`）**不触发重试与降级**，立即终止；
  - 当前逻辑模型全部尝试耗尽或均被熔断后，按 `fallbacks` 列表依次尝试声明了同等所需能力的降级逻辑模型；若所有候选部署均因熔断被跳过，抛出 `CircuitBreakerOpenError`；
  - 流式调用（`astream`）：在尚未向调用方产出任何 `content_delta` 前发生可重试错误时允许重试/降级；一旦已向调用方产出增量内容后中途失败，**不再静默重放重试**，直接向上抛错并记录该次尝试账本。
- **熔断器状态转换**：
  - 单部署连续可重试失败次数达到 `failure_threshold` → 进入 `OPEN` 状态并记录 `opened_at`；
  - `OPEN` 期间跳过该部署，不发起物理调用；
  - 超过 `recovery_timeout_seconds` 后进入 `HALF_OPEN`，放行单次探测：成功则清零失败计数并恢复 `CLOSED`，失败则重新进入 `OPEN` 并刷新 `opened_at`。

#### 4.3 `ledger.py`（逐尝试 `RunLedgerHook` 记账）
- 每次逻辑调用（`acomplete` 或 `astream`）开始时，由 L5 生成唯一 `call_id`（如 `uuid4().hex`），该逻辑调用下的**所有物理尝试**（含重试与降级）共享同一个 `call_id`；
- 物理尝试序号 `attempt` 从 `1` 开始，每次实际调用 `ModelProviderPort` 递增 `1`（被熔断跳过或前置能力校验拒绝未发起物理调用的不计入物理尝试）；
- 每次物理尝试结束（成功、失败、超时或被取消）均独立调用 `await hook.record(run_id, call_id, attempt, provider, model, usage, outcome)`：
  - `run_id`：取自 `request.run_id or ""`；
  - `provider` / `model`：取自本次物理尝试实际命中的部署供应商与模型名；
  - `usage`：成功时为实际返回用量，失败/超时/取消时为已观测用量或 `Usage()`；
  - `outcome`：严格使用固定词表：
    - 物理尝试成功且通过响应/校验 → `"success"`；
    - 物理尝试抛出 `ModelTimeoutError` → `"timeout"`；
    - 物理尝试被 `asyncio.CancelledError` 中断 → `"cancelled"`；
    - 其他异常（`ModelUnavailableError`、`ModelRequestError`、`ModelResponseError`、`StructuredOutputValidationError`、`ToolArgumentsValidationError` 等）→ `"error"`；
- **异常不吞错**：`RunLedgerHook.record(...)` 若抛出异常，L5 **必须直接向上传播该异常**，绝不捕获吞错或仅打印日志。

#### 4.4 `hooks.py`（二期安全拦截 Hook 占位）
- 定义 `ModelHook(Protocol)`，提供二期入站 PII 检查/脱敏与出站 DLP 检查的轻量异步钩子签名（如 `before_request(request: ChatRequest) -> ChatRequest`、`after_response(request: ChatRequest, response: ChatResponse) -> ChatResponse`）；
- 提供 `NoopModelHook` 默认空实现；`ModelGateway` 支持可选注入 `hooks: Sequence[ModelHook] = ()`，默认不改变请求与响应行为。

### 5. `composition/wiring` 最小装配规格

- `backend/src/nexa/composition/settings.py`：保留 `model_config_path`（读取 `RAG_MODEL_CONFIG`），补充可选本地 Embedding 配置项（如 `embedding_provider` 读取 `RAG_EMBEDDING_PROVIDER`，`local_embedding_model_dir` 读取 `RAG_EMBEDDING_MODEL_DIR` / `RAG_MODEL_DIR` 等，零反向导入 `rag_agent`）；
- `backend/src/nexa/composition/wiring.py`：提供 `build_model_gateway(settings, *, ledger_hook=None, hooks=()) -> ModelGatewayPort | None` 最小工厂并在 `build_container(...)` 中装配至 `AppContainer.model_gateway`：
  - 当 `settings.model_config_path` 已配置且指向有效 YAML 时，构造 L6 `LiteLLMModelProvider`（及按需本地 BGE-M3 适配）并注入 L5 `ModelGateway`；
  - 当 `settings.model_config_path` 未配置（`None`）时，`AppContainer.model_gateway` 保持 `None`，不阻塞无模型配置下的 API/Worker/测试容器构建；
  - `AppContainer.for_scenario()` 继续将 `self.model_gateway` 透传给 L3 场景（供 I-5 直接使用）。

## 验收标准

- **AC-1（原生 Tool Calling 透传、流式按 `call_id` 聚合与 Pydantic v2 Strict 校验，本地验证）**：运行 `cd backend && uv run pytest tests/unit/` 覆盖以下场景且全部通过：(1) `acomplete` 与 `astream` 完整透传原生 `tools` 与 `tool_choice` 至 `ModelProviderPort`；(2) 流式多片工具调用（含跨多 chunk 拆分的 JSON 参数、首片带 `call_id` 后续片仅带 `index`、多个并发 `call_id` 交错分片）按 `call_id` 完整聚合，并经 Pydantic v2 `strict=True` 校验通过后才输出可执行 `ToolCall`；(3) 参数 JSON 残缺/非法、字段类型不匹配（如 `int` 字段收到字符串 `"1"`）或缺失必填字段时，抛出 `ToolArgumentsValidationError` 且**拒绝返回或发出任何可执行 `ToolCall`**；(4) 请求携带 `tools` 但路由未声明 `supports_tools: true`（含缺省未配置）时，显式抛出 `ToolCallingUnsupportedError` 且不发起物理调用。
- **AC-2（Structured Output Strict 校验与拒绝静默降级，本地验证）**：运行 `cd backend && uv run pytest tests/unit/` 覆盖以下场景且全部通过：(1) `acomplete` 与 `astream` 支持 `response_format`（OpenAI `json_schema` 形状且强制 `strict: true`）与可选 Pydantic v2 `response_model`；`strict: false` 或非 `json_schema` 形状抛出 `ModelRequestError`；(2) 合法 JSON 经 Pydantic v2 `strict=True` 校验后，在 `ChatResponse.parsed`（及流式完成事件 `parsed`）返回校验后的模型实例；非法 JSON 或违反 strict 类型约束时抛出 `StructuredOutputValidationError`；(3) 路由未显式声明 `supports_structured_output: true`（含缺省 fail-closed）时，显式抛出 `StructuredOutputUnsupportedError`，**绝不去掉 `response_format` 静默降级为自由文本**，也不会降级到不支持结构化输出的备选路由。
- **AC-3（路由/重试/降级/熔断与逐尝试 `RunLedgerHook` 记账，本地验证）**：运行 `cd backend && uv run pytest tests/unit/` 覆盖以下场景且全部通过：(1) 验证 L6 LiteLLM 适配单次仅执行 1 次物理尝试（`num_retries=0`），重试、降级与熔断由 L5 `router.py` 统一编排；(2) 在「首次失败/超时 → 重试失败 → 降级至备选逻辑模型成功」场景下，每次物理尝试均独立触发 `RunLedgerHook.record`，共享同一个由 L5 生成的 `call_id`、`attempt` 依次为 `1, 2, 3`、透传 `ChatRequest.run_id`、且每次的 `provider`、`model`、`usage` 与 `outcome`（覆盖 `success`、`error`、`timeout`、`cancelled` 全部固定词表）均准确；(3) 连续失败达到 `failure_threshold` 后触发熔断并跳过该部署（全部熔断且无降级时抛出 `CircuitBreakerOpenError`），超过 `recovery_timeout_seconds` 后半开探测成功恢复；(4) `RunLedgerHook.record` 抛出异常时直接向上传播，不被吞错。
- **AC-4（L6 异常翻译、本地 BGE-M3 配置注入与 `AppContainer.model_gateway` 最小装配，本地验证）**：运行 `cd backend && uv run pytest tests/unit/` 覆盖以下场景且全部通过：(1) L6 LiteLLM 适配将 `litellm`/`openai` 的超时、429/5xx、4xx、响应缺字段等异常统一翻译为 `ModelTimeoutError`、`ModelUnavailableError`、`ModelRequestError`、`ModelResponseError`，不向 L5 泄漏供应商 SDK 异常；(2) 本地 BGE-M3 适配在 `nexa/l6_adapters/model_runtime/` 内通过显式配置注入运行（可单测归一化、维度校验与缺依赖/权重报错），静态检查确认不导入 `rag_agent.config`；(3) `composition/wiring` 可基于 `RAG_MODEL_CONFIG` YAML 构建并挂载 `AppContainer.model_gateway`（未配 `RAG_MODEL_CONFIG` 时为 `None` 不影响容器构建），且 `git diff` 确认未修改 `backend/src/rag_agent/model_gateway/` 下任何存量文件。
- **AC-5（`nexa/contracts` 最小修订、依赖声明与二期 Hook 占位，本地验证）**：运行 `cd backend && uv run pytest tests/unit/test_nexa_contracts.py` 通过，确认：(1) `nexa/contracts/{model,errors,ports/model_provider,ports/model_gateway}.py` 零第三方依赖（仅标准库与 `nexa.contracts.*`）；(2) `backend/pyproject.toml` 已声明直接依赖 `pydantic>=2`，且未引入 `pydantic-ai` 或 `instructor`；(3) `nexa/l5_model_gateway/hooks.py` 提供二期 PII/DLP 拦截 `ModelHook` Protocol 与 `NoopModelHook` 占位并可注入 `ModelGateway`。
- **AC-6（架构防腐门禁与全仓回归，本地验证）**：在 `backend/` 下执行 `uv run ruff check . && uv run ruff format --check . && uv run lint-imports && uv run pytest` 全部退出码为 `0`（验证 `nexa/l5_model_gateway/` 零 `litellm` 导入及全部 `import-linter` 契约通过）；在 `frontend/` 下执行 `npm run lint && npm run typecheck && npm run build` 全部退出码为 `0`；核对 `git diff` 确认未修改 `frontend/` 源码。

## 待确认问题

无。Intake 阶段确认的 5 项边界决策与技术选型红线均已完整写入本规格，无遗留阻塞项。
