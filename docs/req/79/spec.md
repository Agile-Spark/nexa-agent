ui: false

# 需求 79：[Phase 1 · I-5] 落地 L3 轻内核、L4 只读知识/工具路径与 general_chat / knowledge_qa 双场景迁移

- Issue：[Agile-Spark/nexa-agent#79](https://github.com/Agile-Spark/nexa-agent/issues/79)
- 基准分支：`main`
- 需求分级：`high`（涉及 L3 编排轻内核、LangGraph 薄适配、L4 只读知识与工具路径、双场景迁移与旧 `/chat` 兼容映射）
- 界面标记说明：`ui: false`（纯后端分层落地与旧 `/chat` 协议最小降级兼容；旧 `/chat` 默认继续输出 `text/event-stream` 的 `meta` + 终态 `done`/`error` 降级帧，现有 `frontend/src/lib/api.ts` 与 `frontend/src/pages/ChatPage.tsx` 无需改动）。

## 背景与目标

本需求为 **Nexa Agent v1 架构重构（6 主层 + 2 实体横切面）** 的 **Phase 1 · I-5**。在前置依赖 I-1（`nexa/` 6+2 骨架与防腐门禁）、I-3（L2 `RunService` 原子提交、L6 `DeferredPostgresSaver` 与 L1 `/runs` + SSE 续传）、I-4（L5 `ModelGateway` 与 L6 LiteLLM/BGE-M3 适配）均已合入 `main` 的基础上，落地 L3 场景编排轻内核与 L4 只读共享能力路径，并完成 `general_chat` 与 `knowledge_qa` 双业务场景在新分层上的端到端跑通。

**目标**：
1. 在 `nexa/l3_scenarios/` 落地轻内核（`kernel/`：通用循环、预算熔断钩子、记忆装配、HITL 钩子、输出校验）与 LangGraph 薄适配（`langgraph_bridge.py`），实现 L2 与 L3 图节点名的彻底解耦。
2. 在 `nexa/l4_capabilities/` 落地只读知识子域（`knowledge/`，经 `KnowledgeIndexPort` 高复用现有 `rag/` 混合检索、重排与证据审计）与只读工具子域（`tools/`：`ToolRegistry`、`ToolExecutor`、1~2 个只读内置工具与 X1 实时二次授权）。
3. 拆分并落地 `general_chat`（寒暄与通用对话，零知识检索器依赖）与 `knowledge_qa`（完整迁入原 `rag_agent/agent` 的 `rag_qa`/`adaptive`/`agentic` 与 `planning`/`evidence`，移除 `chitchat` 分支，改接 L4 与 L5）双场景，保留旧 `rag_agent/agent/` 与旧回归测试不动。
4. 提供旧 `/chat` 的 L1 最小降级兼容层（内部委托至 L2 `RunService` 并按规则路由至 `general_chat` 或 `knowledge_qa`，实时流式改由 `/runs` + `/runs/{run_id}/events` 承载），在不破坏现有前端工作台与存量回归测试的前提下完成平滑过渡。
5. 按 3 个独立可评审、全门禁绿灯的 PR 递进交付，基于临时真 PG + fake/mock 模型完成离线验收。

## 范围 / 不做什么

### 范围

- **共享契约最小扩展（`backend/src/nexa/contracts/`，零第三方依赖）**：
  - 按需最小补充 L3/L4 所需标准库 DTO、异常与端口协议（如 `ScenarioCheckpointPort` 的 deferred session 协议、`KnowledgeIndexPort` 只读检索/文档查询扩展、`ToolNotFoundError` / `ToolExecutionForbiddenError` 等领域异常），严禁引入任何第三方依赖。
- **L3 场景编排轻内核与 LangGraph 薄适配（`backend/src/nexa/l3_scenarios/`）**：
  - `kernel/`：通用执行循环、预算熔断钩子、对话记忆装配、HITL 暂停/恢复钩子、输出校验框架；各场景保留私有状态，不强造大一统巨型 State；
  - `langgraph_bridge.py`：将任意 LangGraph `CompiledStateGraph` 的执行与 `__interrupt__` 桥接为 `ScenarioOutcome`（仅交候选结果与候选事件，不写库、不发通知、不暴露图节点名给 L2）。
- **L4 共享能力只读路径（`backend/src/nexa/l4_capabilities/` 及配套 L6 存储适配）**：
  - `knowledge/`：基于 `KnowledgeIndexPort` 提供混合检索、RRF 融合、重排（经 L5 `ModelGatewayPort`）、文档只读查询与证据审计；底层涉及 `llama_index` / `psycopg` 的存储访问封装在 `nexa/l6_adapters/knowledge/`，确保 L4 零外部驱动导入；
  - `tools/`：落地 `ToolRegistry`、`ToolExecutor`（注册检查、只读 effect 门禁、Schema 校验、X1 实时二次授权）及 2 个只读内置工具（`kb_search_passages`、`kb_list_documents`）。
- **双业务场景落地（`backend/src/nexa/l3_scenarios/catalog/`）**：
  - `general_chat/`：通用对话与寒暄场景，零知识检索器依赖；
  - `knowledge_qa/`：完整迁入原 `rag_agent/agent/` 的 `graphs/{rag_qa,adaptive,agentic}.py`（移除 `chitchat` 分支）、`planning/`、`nodes/`、`evidence*.py`、`state.py`，全部改接 L4 `KnowledgeIndexPort` 与 L5 `ModelGatewayPort`。
- **L2 权限上下文补齐与装配接线（`nexa/l2_application/`、`nexa/composition/`）**：
  - `RunService._prepare_transition` 支持按 `(tenant_id, principal_id)` 实时加载有效主体权限（`roles`、`scopes`、`allowed_kb_ids`）填入 `ScenarioRunContext.security`，保证 Worker 执行期 L4 知识检索与工具执行的 X1 实时二次授权真实生效；
  - `composition/wiring.py` 装配 `KnowledgeIndexPort`、`ToolRegistry`/`ToolExecutor`，并在 `scenario_registry` 注册 `general_chat` 与 `knowledge_qa`（同时保留 `runtime_check` 供运行态回归使用）。
- **旧 `/chat` 兼容映射（`nexa/l1_interface/http/` 与 `api/admin/routers/chat.py`）**：
  - L1 新增旧 `/chat` 兼容适配器，按规则路由至 `general_chat` 或 `knowledge_qa`，内部委托 `RunService.create_run(...)` 并以最小降级 SSE（或同步 JSON）返回终态结果；
  - 实时增量流式由既有 `POST /runs` + `GET /runs/{run_id}/events` 承载。
- **单元与临时真 PG 集成测试（`backend/tests/unit/`、`backend/tests/integration/`）**：
  - 覆盖 L3 轻内核与 `langgraph_bridge`、L2 零图节点名依赖验证、`general_chat` 零检索依赖静态与运行时验证、L4 只读知识与工具（含 X1 二次授权）单测、`knowledge_qa` 全链路端到端集成测试、旧 `/chat` 兼容层端到端测试。

### 不做什么

- 不删除或破坏 `backend/src/rag_agent/agent/` 及其存量单元/集成回归测试（过渡期并行保留）。
- 不改动 `frontend/` 下任何页面、组件、样式或交互源码（前端仍通过旧 `/chat` 最小降级 SSE 正常工作，后续切 `/runs` 另立前端迭代）。
- 不实现 L4 写工具审批执行、`WritePlan` 审批核对与 `OperationLedger` 查单对账（Phase 1 只读工具执行器强制拒绝 `effect="write"`，写路径留待 Phase 2）。
- 不改造旧 `GET /chat/sessions*`、`DELETE /chat/sessions/{id}`、`GET /chat/traces/{id}`、`GET /chat/usage/stats` 的底层存储模型（过渡期继续读取旧表与旧 checkpointer，确保存量接口零回归）。
- 不在默认 CI 中依赖外部真实模型供应商或本地 BGE-M3 权重文件（`pytest -m model` 默认不跑）。
- 不做数据库破坏性迁移或删除 `ingest_bge_m3_1024` 既有数据。

## 已确认的边界决策与设计假设

以下 5 项边界决策已在 Intake 阶段由用户明确确认，设计与实现必须严格遵循：

1. **旧 `/chat` 兼容映射的协议与流式语义**：实时增量流式改由 `POST /runs` + `GET /runs/{run_id}/events` 替代，旧 `POST /chat` 仅做同步或最小降级兼容（具体兼容契约、响应形态、错误码、降级说明与过渡期开关见下文第 5 节）。
2. **`general_chat` 与 `knowledge_qa` 的分工与路由**：拆分职责——`general_chat` 负责寒暄与通用对话（零检索依赖），`knowledge_qa` 专职知识问答（移除 `chitchat` 分支），由旧 `/chat` 兼容层按确定性规则路由；明确 `scene_id` / `scene_version` / `ScenarioManifest` 及公开事件投影约定。
3. **`knowledge_qa` 迁移范围与旧 `rag_agent/agent` 代码归属**：将 `rag_agent/agent/` 核心编排逻辑完整迁入 `nexa/l3_scenarios/catalog/knowledge_qa/` 并改接 L4 `KnowledgeIndexPort` 与 L5 `ModelGatewayPort`；过渡期保留旧 `rag_agent/agent/` 与全部旧回归测试，另增新路径单元与端到端测试。
4. **L4 只读工具（`ToolRegistry` / `ToolExecutor`）的交付范围**：交付注册/执行框架 + 2 个只读内置工具（`kb_search_passages`、`kb_list_documents`），单测覆盖 schema 校验失败、写工具拒绝、未注册工具拒绝、X1 实时二次授权拒绝/通过，并纳入 **AC-5**。
5. **验收环境与 PR 拆分策略**：使用临时真 PG 集成测试 + LiteLLM `mock_response` / fake provider 离线验收（不依赖真实供应商与 BGE-M3 权重，`pytest -m model` 默认不跑）；拆分为 3 个独立 PR 递进交付（PR1：`L3 kernel + bridge + general_chat`；PR2：`L4 knowledge + knowledge_qa`；PR3：`旧 /chat 兼容映射 + L4 tools`），每个 PR 独立保持全套门禁绿灯。

## 功能与行为规格

### 1. L3 轻内核与 LangGraph 薄适配（`nexa/l3_scenarios/`）

> **架构红线**：`nexa/l3_scenarios/` 严禁导入 `nexa.l1_interface`、`nexa.l2_application`、`nexa.l6_adapters`、`nexa.composition`、`nexa.l4_capabilities.biz.commands`、`nexa.contracts.ports.connector_write`，以及任何外部驱动（`psycopg`、`litellm`、`openai`、`llama_index`、`procrastinate`）。

#### 1.1 轻内核（`nexa/l3_scenarios/kernel/`）
不强造大一统巨型 State，仅抽出跨场景复用的轻量构件：
- **`loop.py`（通用执行循环）**：提供受控步进执行辅助，结合预算钩子控制多步循环上限，支持场景自行定义私有状态与终止条件。
- **`budget.py`（预算熔断钩子）**：定义不可变预算配置 `BudgetLimits(max_steps, max_model_calls, max_tool_calls, max_total_tokens, max_wall_seconds)` 与运行时追踪器 `BudgetTracker`；每次模型/工具/步进前检查余量，超限时抛出领域异常或返回 `BudgetStatus(exceeded=True, reason=...)` 触发场景受控降级或 `failed` 结案。
- **`memory.py`（记忆装配）**：提供 `MemoryAssembler`，将历史消息窗口按上限（默认最近 8 条 / 4 轮）裁剪规范化为模型可消费的 `ChatMessage` 序列，过滤空内容与非对话控制字段。
- **`hitl.py`（HITL 钩子）**：提供 `HitlHook` 协议与默认辅助函数，用于将场景中断负载规范化为 `ApprovalDraft`（输出 `ScenarioOutcome(kind="wait_approval", ...)`）以及在恢复时校验并消费 `ResumeSignal`（Phase 1 只读场景默认不触发写审批，为 Phase 2 预留标准接入点）。
- **`validation.py`（输出校验框架）**：提供 `OutputValidator` 协议与组合校验器 `ValidationPipeline`，返回结构化 `ValidationOutcome(passed, issues, retryable)`，供 `general_chat`（空答复/超长检查）与 `knowledge_qa`（引用合法性、高风险与事实校验）复用。

#### 1.2 LangGraph 薄适配（`nexa/l3_scenarios/langgraph_bridge.py`）
- 提供 `LangGraphScenarioBridge`（或 `run_langgraph_advance(...)`）：
  - **依赖注入**：通过 `nexa.contracts.run` 中零第三方依赖的 `ScenarioCheckpointPort` 扩展会话协议（由 L6 `DeferredPostgresSaver` 实现、经 `composition/wiring` 注入）获取单次 `advance` 独占的延迟缓冲 checkpointer，L3 不直接接触 `DeferredPostgresSaver` 类或数据库连接。
  - **执行与恢复**：
    - `thread_id` 固定采用 `f"{ctx.security.tenant_id}:{ctx.run_id}"`；
    - 首次执行（`checkpoint_id is None`）传入场景构造的初始输入；恢复执行（`checkpoint_id is not None`）必须显式在 `configurable` 中携带精确 `checkpoint_id`，若有 `signal` 则通过 LangGraph `Command(resume=signal.payload)` 恢复；
    - 禁止在 L3 内直接 flush checkpoint 或写 `runs` / `run_events` 表。
  - **结果桥接为 `ScenarioOutcome`**：
    - 正常结束 → 提取 `checkpoint_batch = session.take_batch(thread_id=thread_id)`，经场景提供的结果映射器生成 `ScenarioOutcome(kind="succeeded", checkpoint_batch=batch, candidate_events=..., result_payload=...)`；
    - 捕获 LangGraph `__interrupt__` → 经 `hitl.py` 映射为 `ScenarioOutcome(kind="wait_approval", checkpoint_batch=batch, approval_draft=..., candidate_events=...)`；
    - 预算熔断或受控领域异常 → 映射为 `ScenarioOutcome(kind="failed", checkpoint_batch=batch_or_none, error_code=..., candidate_events=(CandidateEvent("run.failed", ...),))`。
  - **L2/L3 零节点名耦合约定**：
    - `langgraph_bridge.py` 向 L2 返回的 `CandidateEvent` 仅使用稳定业务/运行态事件名（如 `scenario.completed`、`run.succeeded`、`run.failed`），**不向 L2 暴露或要求 L2 解析任何 LangGraph 内部节点名**；
    - L2 `RunService` 与 `EventRelay` 代码中不得出现任何场景图节点名称常量。

### 2. 双业务场景规格（`nexa/l3_scenarios/catalog/`）

#### 2.1 `general_chat` 场景（`nexa/l3_scenarios/catalog/general_chat/`）
- **职责**：专职寒暄、问候与非知识库通用对话，**绝对零知识检索器依赖**。
- **元数据与 Manifest**：
  - `scene_id = "general_chat"`
  - `scene_version = "1"`
  - `manifest = ScenarioManifest(state_codec_version="general-chat/1", policy_version="read-only/1", model_route_version="chat-default/1", prompt_versions={"system": "general-chat-system/1"}, tool_versions={}, index_versions={})`
- **依赖约束**：
  - 构造函数仅接受 `model_gateway: ModelGatewayPort`、`checkpoints: ScenarioCheckpointPort`、可选 `budget: BudgetLimits` 与逻辑模型名（默认 `"chat-default"`）；
  - 静态扫描与运行时依赖检查均确认其不导入也不持有 `KnowledgeIndexPort`、`nexa.l4_capabilities.knowledge` 或 `rag_agent.rag`。
- **执行与输出**：
  - 私有状态 `GeneralChatState` 经 `langgraph_bridge.py` 执行（记忆装配 → L5 `ModelGatewayPort.acomplete` → 输出校验）；
  - 成功时 `result_payload` 规范结构：
    ```json
    {
      "scene_id": "general_chat",
      "answer": "<模型回复文本>",
      "citations": [],
      "partial": false
    }
    ```
  - 公开客户端事件（`visibility="client"`）：`CandidateEvent("run.succeeded", payload={"scene_id": "general_chat", "answer": ..., "citations": [], "partial": False})`。

#### 2.2 `knowledge_qa` 场景（`nexa/l3_scenarios/catalog/knowledge_qa/`）
- **职责**：专职企业知识库问答，**移除原 `rag_qa` 中的 `chitchat` / `reply_chitchat` / `chitchat_fallback` 分支**。
- **元数据与 Manifest**：
  - `scene_id = "knowledge_qa"`
  - `scene_version = "1"`
  - `manifest = ScenarioManifest(state_codec_version="knowledge-qa/1", policy_version="read-only/1", model_route_version="chat-default/1", prompt_versions={"fast_route": "kqa-route/1", "plan": "kqa-plan/1", "answer": "kqa-answer/1"}, tool_versions={"kb_search_passages": "1", "kb_list_documents": "1"}, index_versions={"default": "v1"})`
- **迁移范围与改接**：
  - 完整迁入原 `rag_agent/agent/` 的图编排与辅助逻辑：
    - 主图与子图：原 `graphs/rag_qa.py`（去除 `chitchat` 分支，保留 `out_of_scope` / 证据不足固定回复、`standard`、`adaptive`、`agentic` 三条知识路径）、`graphs/adaptive.py`、`graphs/agentic.py`；
    - 规划与解析：`planning/{types,prompts,parse,validate}.py`；
    - 证据与校验：`evidence.py`、`evidence_audit.py`、复用 `kernel/validation.py` 与 `kernel/budget.py`；
    - 私有状态：`KnowledgeQAState` 留在 `catalog/knowledge_qa/state.py` 中，不泄露到 L2 或 `kernel/`。
  - **依赖改接**：
    - 全部检索/文档查询动作（`dense` / `sparse` / `hybrid` / `list_documents` / `search_in_docs` / `resolve_titles`）改接 L4 `KnowledgeIndexPort`（或经 L4 只读能力门面），彻底消除原 `actions.py` 对 `psycopg` 与 `DocumentStore` 的直接依赖；
    - 全部模型调用（规划、改写、问答生成、语义裁判、重排）改接 L5 `ModelGatewayPort`（传 `run_id=ctx.run_id` 以触发 L5 逐尝试记账），不再导入 `rag_agent.model_gateway`。
  - **执行与输出**：
    - 经 `langgraph_bridge.py` 产出 `ScenarioOutcome`；
    - 成功时 `result_payload` 规范结构：
      ```json
      {
        "scene_id": "knowledge_qa",
        "answer": "<带引用标记的回答>",
        "citations": [{"index": 1, "title": "...", "category": "...", "article_no": "...", "page": 1, "text": "..."}],
        "partial": false,
        "intent": "knowledge_qa",
        "mode": "standard|adaptive|agentic"
      }
      ```
    - 公开客户端事件（`visibility="client"`）：`CandidateEvent("run.succeeded", payload={"scene_id": "knowledge_qa", "answer": ..., "citations": [...], "partial": ...})`，并经白名单投影过滤内部诊断字段。
- **旧代码归属**：
  - 过渡期完整保留 `backend/src/rag_agent/agent/` 与既有测试文件，不删除、不破坏其回归行为。

### 3. L4 只读知识路径（`nexa/l4_capabilities/knowledge/`）

> **架构红线**：`nexa/l4_capabilities/` 严禁导入 `psycopg`、`llama_index`、`litellm`、`openai`、`procrastinate` 或 `nexa.l6_adapters`。

1. **分层协作**：
   - `nexa/l6_adapters/knowledge/`：封装现有 `rag_agent/rag/retrieval/search.py`（`SearchService`）与 `DocumentStore`（同步操作在线程池执行并翻译连接异常为领域异常），向上实现 L4 所需的底层存储/检索读写端口（只读方法）；
   - `nexa/l4_capabilities/knowledge/`：实现 `KnowledgeIndexPort`（`KnowledgeService`），负责：
     - **租户与知识库权限校验**：校验 `SecurityContext` 租户归属与 `allowed_kb_ids`（若 `kb_ids` 非空且存在未授权 KB，或经 X1 `PolicyEnginePort.authorize(ctx, "kb:read", f"kb:{kb_id}")` 拒绝，则 fail-closed 抛出 `AuthorizationError`）；
     - **混合检索与 RRF 融合**：支持 `hybrid` / `dense` / `sparse` 模式，支持按 `category`、`doc_ids` 过滤；
     - **重排接入 L5**：当配置了 rerank 模型时经 L5 `ModelGatewayPort`（`arerank`）执行重排，重排不可用时按配置受控降级并标注；
     - **证据审计与只读文档查询**：封装证据充分性评估与 `list_documents` / `resolve_titles` 只读能力，供 `knowledge_qa` 与 L4 只读工具共同复用。
2. **L2 权限上下文补齐**：
   - `RunService._prepare_transition` 在构造 `ScenarioRunContext.security` 时，若注入了 `ControlStorePort`（默认由 `composition/wiring` 注入），须按 `(run.tenant_id, run.principal_id)` 加载当前有效的 `PrincipalRecord`，填充真实 `roles`、`scopes`、`allowed_kb_ids`；若主体不存在或状态非 `active`，则终止该次执行为 `failed`（`error_code="authorization_error"`）。

### 4. L4 只读工具路径（`nexa/l4_capabilities/tools/`）

1. **`ToolRegistry`**：
   - 管理 `ToolSpec`（`nexa/contracts/tool.py`）与对应异步处理器 `ToolHandler`（签名接收 `(ctx: SecurityContext, args: Mapping[str, Any]) -> Mapping[str, Any]`）；
   - 注册时校验 `name` / `version` 非空且不重复注册同名工具；
   - 提供 `register(spec, handler, *, args_model=None)`、`get(name)`、`list_specs(effect=None)`、`to_openai_tools()`；查询未注册工具抛出 `ToolNotFoundError`（继承 `ResourceNotFoundError`）。
2. **`ToolExecutor`（只读工具执行器）**：
   - 提供 `async def execute(self, ctx: SecurityContext, tool_name: str, arguments: Mapping[str, Any], *, target_resource: str | None = None) -> Mapping[str, Any]`；
   - 执行前严格按顺序执行 4 道 fail-closed 门禁，任一失败立即中止且绝不调用底层 handler：
     1. **注册校验**：`tool_name` 未在 `ToolRegistry` 注册 → 抛出 `ToolNotFoundError`；
     2. **只读门禁**：`spec.effect != "read"`（如 `effect == "write"`）→ 抛出 `ToolExecutionForbiddenError`（继承 `AuthorizationError`，Phase 1 禁止写工具走只读执行器）；
     3. **Schema 校验**：依据 `spec.input_schema`（必填字段、字段类型、`additionalProperties: false`）及可选 Pydantic v2 `strict=True` 模型校验 `arguments`；不合法抛出 `ToolArgumentsValidationError`；
     4. **X1 实时二次授权**：每次执行实时调用 `await policy_engine.authorize(ctx, action=f"tool:execute:{spec.name}", resource=target_resource or f"tool:{spec.name}", attrs={"tool_name": spec.name, "tool_version": spec.version, "effect": spec.effect, "required_scopes": list(spec.required_scopes), "target_tenant_id": ctx.tenant_id})`（同时校验 `spec.required_scopes` 已被 `ctx.scopes` 覆盖或策略允许）；返回 `False` 时记录审计日志（`result="denied"`）并抛出 `AuthorizationError`；返回 `True` 时执行只读 handler 并记录审计日志（`result="ok"` / `"error"`）。
3. **首批只读内置工具（2 个）**：
   - `kb_search_passages`：`effect="read"`，`approval_policy="never"`，`required_scopes=("kb:read",)`，入参 `{query: str, kb_ids?: list[str], category?: str, top_k?: int (1..20)}`，调用 `KnowledgeIndexPort.search` 返回规范化命中列表；
   - `kb_list_documents`：`effect="read"`，`approval_policy="never"`，`required_scopes=("kb:read",)`，入参 `{category?: str, title_keywords?: list[str]}`，调用只读文档查询返回文档摘要列表。

### 5. 旧 `/chat` 兼容映射规格（L1 最小降级兼容）

1. **流式协议分工**：
   - **新实时流式入口**：`POST /runs` + `GET /runs/{run_id}/events`（支持 `Last-Event-ID: run_id:seq` 断线续传、心跳与游标去重）。
   - **旧 `POST /chat` 最小降级兼容**：
     - 保留原有路由 `POST /chat` 与 `POST /api/chat`（策略 `login`，保留 Cookie 认证、Origin/CSRF 防护与并发信号量限制）；
     - 请求体保持向后兼容：`{question: str (1..2000, 非空白), session_id?: str (8..64), category?: str (<=200)}`（继续拒绝 `session_id=null` / `""` 与未知字段）。
2. **规则路由（`general_chat` vs `knowledge_qa`）**：
   - 若 `category.strip()` 非空 → 路由至 `scene_id="knowledge_qa"`；
   - 否则若 `question.strip()` 命中预定义寒暄规则（兼容原 `_CHITCHAT` 正则：你好/您好/hi/hello/谢谢/再见/你是谁/你能做什么 等）→ 路由至 `scene_id="general_chat"`；
   - 其余问题一律路由至 `scene_id="knowledge_qa"`。
3. **内部委托与最小降级响应形态**：
   - L1 兼容层调用 `RunService.create_run(ctx, scene_id=..., input_payload={"question": ..., "category": ...}, session_id=...)`（L1 不持有 Run 租约）；
   - 等待该 Run 经 Worker 推进至终态（通过监听 `EventStreamPort` / 轮询 `RunService.get_run`，设置可配置等待超时 `chat_compat_timeout_seconds`，默认 60s；客户端断连时立即退出等待）：
     - **默认响应形态（`text/event-stream`，最小降级 SSE，兼容现有前端 `chatStream`）**：
       1. 立即或创建 Run 后发出 `event: meta`，负载 `{"request_id": ctx.request_id, "session_id": run.session_id}`；
       2. **降级说明**：不再逐 token 推送 `token` / `reset` 帧；
       3. Run 到达 `succeeded` 时发出终态 `event: done`，负载经白名单投影为 `{"session_id": run.session_id, "trace_id": run.run_id, "latency_ms": ..., "response": {"answer": ..., "citations": [...], "partial": ...}}` 并关闭流；
       4. Run 到达 `failed` / `cancelled` / `blocked_version` 或等待超时时发出终态 `event: error`，负载经白名单投影为 `{"code": "model_unavailable" | "model_error" | "internal", "message": ..., "request_id": ctx.request_id}` 并关闭流。
     - **同步 JSON 响应形态（当请求头 `Accept: application/json` 且不包含 `text/event-stream` 时）**：
       - 成功返回 HTTP `200`，JSON 体为 `{"run_id": ..., "session_id": ..., "scene_id": ..., "status": "succeeded", "response": {"answer": ..., "citations": [...], "partial": ...}}`；
       - 失败映射如下错误码。
4. **错误码契约**：
   - `401`：未登录或会话过期；
   - `403`：CSRF/Origin 校验失败或权限不足；
   - `404`：指定 `session_id` 不存在或不属于当前用户，或目标场景未注册；
   - `409`：同一会话存在并发活跃 Run 或幂等冲突；
   - `422`：请求体校验失败（空问题、非法 `session_id`、多余字段等）；
   - `429`：并发对话数超限（带 `Retry-After: 1`）；
   - `503`：服务停机中、运行服务/存储/模型网关未初始化或不可用；
   - `504`（同步 JSON 模式）或 SSE `event: error`（降级 SSE 模式）：等待 Run 终态超时。
5. **过渡期与存量回归测试共存边界**：
   - `GET /chat/sessions`、`GET /chat/sessions/{id}/messages`、`GET /chat/sessions/{id}/usage`、`DELETE /chat/sessions/{id}`、`GET /chat/traces/{id}`、`GET /chat/usage/stats` 过渡期保持原实现不变；
   - 在 `api/admin/app.py` 的 `create_app(...)` 中：当调用方显式注入旧测试桩（`agent_factory` / `chat_factory` / `rewrite_chat_factory` / `reranker_factory`）时，保持走旧 `rag_agent/agent` 路径以保证存量 `test_chat_api.py` / `test_chat_session_lease.py` 等回归测试零破坏；默认生产/Nexa 路径（及新 `/chat` 兼容集成测试）委托至 `RunService`。

### 6. 3 个独立 PR 的递进拆分规划

本需求按以下 3 个独立 PR 递进合入 `main`，每个 PR 均须独立满足全套 `ruff` / `lint-imports` / `pytest` / `frontend` 构建绿灯：

| PR | 主题 | 核心交付范围 | 对应验收进度 |
|---|---|---|---|
| **PR 1** | `L3 kernel + bridge + general_chat` | `nexa/l3_scenarios/kernel/`（loop/budget/memory/hitl/validation）、`nexa/l3_scenarios/langgraph_bridge.py`、零依赖 `ScenarioCheckpointPort` 最小扩展、`nexa/l3_scenarios/catalog/general_chat/`、`composition/wiring` 注册 `general_chat`、单测 + 临时真 PG 端到端测试 | 完成 **AC-2**，奠定 **AC-1** 与 **AC-4** 基础 |
| **PR 2** | `L4 knowledge + knowledge_qa` | `nexa/l6_adapters/knowledge/`、`nexa/l4_capabilities/knowledge/`（`KnowledgeIndexPort` 实现）、`RunService._prepare_transition` 实时 Principal 权限填充、`nexa/l3_scenarios/catalog/knowledge_qa/`（完整迁移 `rag_qa`/`adaptive`/`agentic`/`planning`/`evidence`，移除 `chitchat`）、`composition/wiring` 注册 `knowledge_qa`、节点重命名解耦测试 + 全链路临时真 PG 端到端测试 | 完成 **AC-1** 与 **AC-3**（新链路部分） |
| **PR 3** | `旧 /chat 兼容映射 + L4 tools` | `nexa/l4_capabilities/tools/`（`ToolRegistry`、`ToolExecutor`、`kb_search_passages`、`kb_list_documents` 与 X1 实时二次授权）、L1 旧 `/chat` 最小降级兼容层（规则路由 + 委托 `RunService` + 降级 SSE / 同步 JSON）、旧回归测试绿灯验证 + 新路径端到端测试 | 完成 **AC-3**（兼容回归）、**AC-4**、**AC-5** 并关闭 Issue #79 |

## 验收标准

全部验收项均在本地离线环境（临时真 PG + fake/mock 模型或 LiteLLM `mock_response`，不依赖外部供应商 API 与真实 BGE-M3 权重，`pytest -m model` 默认不跑）验证，无 post-merge 阻塞项：

- **AC-1（L2/L3 解耦，本地验证）**：执行 `cd backend && uv run pytest tests/unit/ tests/integration/` 中对应解耦与场景测试，确认：(1) `nexa/l2_application/` 全目录静态检查（`grep`/AST 测试）零 `knowledge_qa` 或 `general_chat` LangGraph 节点名依赖、零 `langgraph` 导入；(2) 测试用例中重命名 `knowledge_qa` 内部任意 LangGraph 节点名后，**无需修改 L2 任何代码**，`RunService` 仍正常推进该场景并提交 `ScenarioOutcome` 与客户端可见事件。
- **AC-2（`general_chat` 场景自治与零检索依赖，本地验证）**：执行 `cd backend && uv run pytest tests/unit/ tests/integration/` 中 `general_chat` 单元与临时真 PG 端到端测试，确认：(1) 通过 `POST /runs` 创建 `scene_id="general_chat"` 的 Run，经 Worker 推进完成后在 `GET /runs/{run_id}/events` 收到终态事件并得到非空答复且 `citations == []`；(2) 静态导入测试（AST/`import-linter`）与运行时装配测试（传入 `knowledge=None`）双重验证 `general_chat` 无任何 `KnowledgeIndexPort`、`nexa.l4_capabilities.knowledge` 或 `rag_agent.rag` 依赖。
- **AC-3（`knowledge_qa` 全链路跑通与旧 `/chat` 兼容基线回归，本地验证）**：执行 `cd backend && uv run pytest tests/unit/ tests/integration/`（含临时真 PG 集成测试与 fake/mock 模型），确认：(1) `knowledge_qa` 端到端走通 `L1 (/runs) → L2 (RunService) → L3 (langgraph_bridge + knowledge_qa) → L4 (KnowledgeIndexPort 只读检索/重排) → L5 (ModelGatewayPort) → L6 (PostgresRunRepository + DeferredPostgresSaver + KnowledgeAdapter)`，覆盖无 `chitchat` 分支的问答、证据不足拒答与引用返回；(2) 旧 `POST /chat` 兼容层按规则将寒暄路由至 `general_chat`、将知识问题/带 `category` 请求路由至 `knowledge_qa`，内部委托 `RunService` 并返回符合契约的最小降级 SSE（`meta` + 终态 `done`/`error`）及 `Accept: application/json` 同步响应与约定错误码；(3) 原 `rag_agent/agent/` 问答基线与存量 `/chat` 回归测试（`test_agent_*.py`、`test_qa_branch_baseline.py`、`test_chat_api.py` 等）全部通过。
- **AC-4（架构防腐门禁与全仓绿灯，本地验证）**：每个 PR 合入前及最终验收时，在 `backend/` 下执行 `uv run ruff check . && uv run ruff format --check . && uv run lint-imports && uv run pytest` 全部退出码为 `0`（确认 L3 无写端口/无 L6/无外部驱动导入、L4 无外部驱动/无 L6 导入、L1/L2/L5/L6 单向边界全部通过）；在 `frontend/` 下执行 `npm run lint && npm run typecheck && npm run build` 全部退出码为 `0`，且 `git diff` 确认未改动 `frontend/` 源码。
- **AC-5（L4 只读工具框架、内置只读工具与 X1 实时二次授权，本地验证）**：执行 `cd backend && uv run pytest tests/unit/ tests/integration/` 中 L4 工具专项测试，确认：(1) `ToolRegistry` 正确注册并暴露至少 2 个只读内置工具（`kb_search_passages`、`kb_list_documents`），调用未注册工具时抛出 `ToolNotFoundError` 拒绝执行；(2) `ToolExecutor` 对 `effect="write"` 的写工具直接抛出 `ToolExecutionForbiddenError` 拒绝执行；(3) 入参违反 `input_schema`（缺必填项、类型不符或多余字段）时抛出 `ToolArgumentsValidationError` 且不触发底层 handler；(4) X1 `PolicyEnginePort.authorize` 返回 `False` 时实时拒绝执行并抛出 `AuthorizationError`（同时写审计记录），返回 `True` 时正常执行只读工具并返回结果。

## 待确认问题

无。Intake 阶段确认的 5 项边界决策与 PR 拆分策略均已完整写入本规格，无遗留阻塞项。
