ui: false

# 需求 75：[Phase 1 · I-1] 搭建 `nexa/` 6+2 模块化单体目录、`contracts` 共享内核与 CI 依赖门禁

- Issue：[Agile-Spark/nexa-agent#75](https://github.com/Agile-Spark/nexa-agent/issues/75)
- 基准分支：`main`
- 需求分级：`high`（涉及 `approval_required_paths` 中的 `.github/` CI 门禁配置）
- 界面标记说明：`ui: false`（纯后端目录骨架、领域契约与 CI 防腐门禁建设，不涉及任何前端页面、组件、样式或交互变更）。

## 背景与目标

本需求是 **Nexa Agent v1 架构重构（6 主层 + 2 实体横切面）** 的 **Phase 1 · I-1**，严格依据已定稿的《Nexa Agent 顶层分层架构设计规范 v1》与《Nexa Agent v1 详细设计方案》推进。

在进入数据库三面迁移（I-2）、L2 原子 Run 状态机（I-3）、L5 模型网关升级（I-4）与 L3 场景迁移（I-5）之前，需要先落地模块化单体的目录骨架、零依赖共享内核与自动化架构防腐门禁（顶层契约四），从第一天起通过静态检查与负例测试堵住跨层逆向依赖、L3 直调业务写端口及业务层泄漏底层驱动的回流风险。

**目标**：
1. 在 `backend/src/` 下建立完整的 `entrypoints/` 与 `nexa/` 6+2 模块化单体目录骨架，不改动现网 `rag_agent` / `api` / `worker` 启动方式与 `Dockerfile`。
2. 在零框架/零驱动依赖的共享内核 `nexa/contracts/` 中，按详细设计 v1 冻结本阶段最小领域 DTO、枚举、错误类型与 Port 协议（含拆分的读写连接器端口与模型提供商端口）。
3. 建立唯一装配边界 `nexa/composition/`，提供最小可实例化容器与 `api` / `worker` / `cli` / `offline_replay` 占位/内存装配，并在运行时确保 `offline_replay` 不含生产写连接器、L3 场景拿不到写连接器引用。
4. 落地 `import-linter` + `ruff` 架构防腐门禁、自动化负例测试、GitHub Actions CI 工作流（`.github/workflows/`）以及 `.devflow/project.yaml` 本地 lint 集成，同时保持存量后端与前端全绿。

## 范围 / 不做什么

### 范围

允许新增或改动的路径如下：
- **后端打包与门禁配置**：
  - `backend/pyproject.toml`（及同步更新的 `backend/uv.lock`）：
    - 在 `[dependency-groups] dev` 中新增 `import-linter`；
    - 在 `[tool.hatch.build.targets.wheel] packages` 中补充 `src/nexa` 与 `src/entrypoints`；
    - 配置 `import-linter` 分层与禁止规则（或在 `backend/.importlinter` 独立配置）；
    - 配置 `ruff` 针对 `nexa/{contracts,l1_interface,l2_application,l3_scenarios,l4_capabilities,l5_model_gateway,x1_governance,x2_observability}` 的外部驱动禁用规则（不误伤存量 `rag_agent` / `api` / `worker` 与 `nexa/l6_adapters`）。
- **薄启动入口骨架**：
  - `backend/src/entrypoints/{__init__.py,api.py,worker.py,cli.py}`：仅加载配置并调用 `nexa.composition` 的薄入口骨架，不接管现网启动入口。
- **6+2 模块化单体骨架与共享内核**：
  - `backend/src/nexa/contracts/`：`security.py`、`run.py`、`tool.py`、`model.py`、`errors.py` 及 `ports/` 下全部 Port 模块（`control.py`、`runstore.py`、`knowledge.py`、`connector_read.py`、`connector_write.py`、`model_provider.py`、`queue.py`、`storage.py`、`model_gateway.py`、`extensions.py`）；
  - `backend/src/nexa/composition/`：`settings.py`、`container.py`、`wiring.py`；
  - `backend/src/nexa/` 6 主层 + 2 横切面骨架目录：
    - `l1_interface/{http,sse,channels}/`
    - `l2_application/{execution,admin}/`
    - `l3_scenarios/{kernel,catalog/{knowledge_qa,general_chat,business_ops},pipelines}/` 与 `langgraph_bridge.py` 骨架
    - `l4_capabilities/{tools,knowledge,biz/{queries,commands}}/`（其中 `knowledge/` 即 `L4_KNOW`，本阶段建空骨架）
    - `l5_model_gateway/`（含 `gateway.py`、`router.py`、`ledger.py`、`hooks.py` 骨架）
    - `l6_adapters/{db,repositories,checkpointer,model_runtime,queue,storage,connectors,telemetry}/`
    - `x1_governance/{identity,policy,audit}/` 与 `api.py` 骨架
    - `x2_observability/{evaluation,feedback}/` 与 `api.py` 骨架
- **CI 工作流与本地 lint 集成（命中 `approval_required_paths: .github/`）**：
  - `.github/workflows/ci.yml`：新建 GitHub Actions CI 工作流，覆盖 backend（`uv sync` + `ruff check` + `ruff format --check` + `lint-imports` + `pytest`）与 frontend（`npm ci` + `lint` + `typecheck` + `build`）；
  - `.devflow/project.yaml`：在 `commands.lint` 中同步加入 `uv run lint-imports`。
- **单元测试与防腐负例测试**：
  - `backend/tests/unit/`：新增目录与契约可导入/不可变性测试、`composition` 最小容器与 `offline_replay` 运行时装配负测，以及 `import-linter` / `ruff` 架构防腐规则负例测试。

### 不做什么

- 不实现任何真实 L6 基础设施适配器（不写 PostgreSQL/Alembic 迁移、不接入 Procrastinate/LiteLLM/MCP/LangGraph 真实运行时——均留待 I-0 / I-2 / I-3 / I-4 / I-5）。
- 不修改现有 `backend/src/rag_agent/`、`backend/src/api/`、`backend/src/worker/` 的业务逻辑与启动方式（继续保持 `uvicorn api.admin.app:app`、`python -m worker.ingestion` 及 `api/admin/workers.py` 不变）。
- 不修改 `backend/Dockerfile`、`frontend/Dockerfile`、`payload/docker/` 或 `frontend/` 下任何业务源码。
- 不实现二期能力（`extensions.py` 中的 `CredentialResolverPort`、`DataLifecyclePort`、`BudgetPort` 仅保留轻量 `Protocol` 占位）。
- 不拆分本 Issue 为多个子 Issue，本 PR 一次性交付全部骨架、契约最小集与门禁。

## 已确认的边界决策与设计假设

以下 5 项决策已在 Intake 阶段由用户明确确认，设计与实现必须严格遵循：

1. **权威设计输入**：目录结构、契约字段、Port 拆分与依赖矩阵严格以《Nexa Agent 顶层分层架构设计规范 v1》与《Nexa Agent v1 详细设计方案》为准。
2. **CI 范围**：本 Issue 新建 `.github/workflows/ci.yml`（backend + frontend 全量检查），并同步将 `uv run lint-imports` 加入 `.devflow/project.yaml` 的 `commands.lint`。
3. **入口关系**：`entrypoints/{api.py,worker.py,cli.py}` 仅作薄入口骨架，保持现网 `uvicorn api.admin.app:app`、`python -m worker.ingestion` 与 `Dockerfile` 不变。
4. **门禁作用域与 `L4_KNOW`**：外部库禁用规则（`psycopg` / `litellm` / `llama_index` / `procrastinate`）仅作用于 `nexa/{contracts,l1_interface,l2_application,l3_scenarios,l4_capabilities,l5_model_gateway,x1_governance,x2_observability}`，绝不误伤存量 `rag_agent` / `api` / `worker` 与 `nexa/l6_adapters`；`import-linter` 仅约束 `nexa` 与 `entrypoints`；`L4_KNOW` 即 `nexa/l4_capabilities/knowledge`，本 Issue 建空骨架。
5. **实现深度**：本 PR 仅交付类型定义、最小可实例化 `AppContainer` 与 `offline_replay` 无生产写连接器的占位/内存装配，不做真实适配器实现，不拆 Issue。

## 功能与行为规格

### 1. 6+2 模块化单体目录树（`backend/src/`）

在 `backend/src/` 下建立如下可导入的 Python 包树（所有包目录均包含 `__init__.py`）：

- `entrypoints/`：`api.py`、`worker.py`、`cli.py`
- `nexa/contracts/`：`security.py`、`run.py`、`tool.py`、`model.py`、`errors.py`、`ports/{control,runstore,knowledge,connector_read,connector_write,model_provider,queue,storage,model_gateway,extensions}.py`
- `nexa/composition/`：`settings.py`、`container.py`、`wiring.py`
- `nexa/l1_interface/`：`http/`、`sse/`、`channels/`
- `nexa/l2_application/`：`execution/`、`admin/`
- `nexa/l3_scenarios/`：`kernel/`、`langgraph_bridge.py`、`catalog/{knowledge_qa,general_chat,business_ops}/`、`pipelines/`
- `nexa/l4_capabilities/`：`tools/`、`knowledge/`（`L4_KNOW` 空骨架）、`biz/{queries,commands}/`
- `nexa/l5_model_gateway/`：`gateway.py`、`router.py`、`ledger.py`、`hooks.py`
- `nexa/l6_adapters/`：`db/`、`repositories/`、`checkpointer/`、`model_runtime/`、`queue/`、`storage/`、`connectors/`、`telemetry/`
- `nexa/x1_governance/`：`api.py`、`identity/`、`policy/`、`audit/`
- `nexa/x2_observability/`：`api.py`、`evaluation/`、`feedback/`

### 2. `nexa/contracts/` 共享内核最小契约集

**铁律**：`nexa/contracts/` 只能依赖 Python 标准库（`dataclasses`、`datetime`、`enum`、`typing`、`collections.abc` 等），**零第三方框架与驱动依赖**，且不得导入 `nexa` 下其他任何层。核心数据载体均采用 `@dataclass(frozen=True, slots=True)` 保持不可变性。

1. **`contracts/security.py`**：
   - `PrincipalKind`（`StrEnum`）：至少包含 `USER`、`SERVICE`、`SYSTEM`；
   - `DataScope`（不可变 dataclass）：租户/知识库/资源范围描述；
   - `SecurityContext`（不可变 dataclass）：字段严格对齐详细设计 v1 §4.1——`tenant_id`、`principal_id`、`actor_id`、`roles: frozenset[str]`、`scopes: frozenset[str]`、`allowed_kb_ids: frozenset[str]`、`request_id`、`issued_at: datetime`、`expires_at: datetime`（可选附带 `principal_kind: PrincipalKind = PrincipalKind.USER`，不携带明文密钥）。
2. **`contracts/run.py`**：
   - `RunStatus`（`StrEnum`）：`queued`、`running`、`waiting_approval`、`reconciling`、`manual_review`、`blocked_version`、`succeeded`、`failed`、`cancelled`；
   - `RunSnapshot`（不可变 dataclass）：`snapshot_id`、`tenant_id`、`run_id`、`scene_id`、`scene_version`、`state_codec_version`、`prompt_versions: Mapping[str, str]`、`tool_versions: Mapping[str, str]`、`policy_version`、`model_route_version`、`index_versions: Mapping[str, str]`、`manifest_digest`、`created_at: datetime`；
   - `RunEvent`（不可变 dataclass）：`tenant_id`、`run_id`、`seq: int`、`state_version: int`、`event_type: str`、`payload: Mapping[str, Any]`、`visibility: Literal["client", "internal"] = "client"`、`causality_id: str | None = None`、`created_at: datetime`；
   - `EventCursor`（不可变 dataclass）：`run_id: str`、`seq: int`，支持解析与格式化 `f"{run_id}:{seq}"`；
   - `ApprovalDraft`、`ResumeSignal`、`ScenarioRunContext`（含 `mode: Literal["live", "resume", "offline_replay"]`、`security: SecurityContext`、`snapshot: RunSnapshot`）、`ScenarioOutcome`（字段对齐详细设计 v1 §4.2：`kind`、`checkpoint_batch`、`checkpoint_id`、`candidate_events`、`approval_draft`、`result_payload`、`error_code`）；
   - `Scenario`（`Protocol`）：声明 `scene_id: str`、`scene_version: str` 与 `async def advance(self, ctx: ScenarioRunContext, checkpoint_id: str | None, signal: ResumeSignal | None) -> ScenarioOutcome: ...`。
3. **`contracts/tool.py`**：
   - `ToolSpec`（不可变 dataclass）：`name`、`version`、`description`、`input_schema`、`output_schema`、`effect: Literal["read", "write"]`、`required_scopes: tuple[str, ...]`、`approval_policy: Literal["never", "policy_driven", "always"]`、`supports_idempotency: bool`、`supports_lookup: bool`；
   - `WritePlan`（不可变 dataclass）：供 L3 规划节点提出外部写计划（含 `operation_id`、`logical_step`、`tool_name`、`tool_version`、`target_resource`、`arguments`）；
   - `ApprovalRecord`（不可变 dataclass）：`tenant_id`、`approval_id`、`run_id`、`principal_id`、`tool_name`、`tool_version`、`target_resource`、`canonical_args_hash`、`operation_id`、`status`（`pending | approved | rejected | expired | consumed | invalidated`）、`expires_at`、`decided_by`、`decided_at`；
   - `OperationRecord`（不可变 dataclass）：`tenant_id`、`operation_id`、`run_id`、`logical_step`、`tool_name`、`tool_version`、`target_resource`、`canonical_args_hash`、`approval_id`、`fencing_token`、`status`（`intent | in_flight | succeeded | failed | unknown | manual_review`）、`provider_ref`、`result_payload`、`updated_at`。
4. **`contracts/model.py`**：
   - `ToolCall`、`Usage`、`ChatRequest`（支持 `tools`、`tool_choice`、`response_format`）、`ChatResponse`（均不可变 dataclass）。
5. **`contracts/errors.py`**：
   - `DomainError(Exception)`（带稳定 `code: str` 与可选 `detail`）；
   - 领域异常子类：`StaleLease`、`VersionConflict`、`ApprovalMismatch`、`ReplayBlocked`（均继承自 `DomainError`）。
6. **`contracts/ports/`（均为 `typing.Protocol`）**：
   - `control.py`：`ControlStorePort`、`PolicyEnginePort`、`AuditLogPort`
   - `runstore.py`：`RunStorePort`、`ApprovalStorePort`、`OperationLedgerPort`、`EventStreamPort`
   - `knowledge.py`：`KnowledgeIndexPort`、`KnowledgeAdminPort`
   - `connector_read.py`：`BizReadPort`（只读查询端口，允许 L3 导入）
   - `connector_write.py`：`BizWritePort`（含 `send` 与 `lookup` 查单方法及四态查询结果类型，严禁 L3 导入）
   - `model_provider.py`：`ModelProviderPort`（由 L6 LiteLLM/本地运行时实现）
   - `queue.py`：`JobQueuePort`
   - `storage.py`：`ObjectStoragePort`
   - `model_gateway.py`：`ModelGatewayPort`、`RunLedgerHook`
   - `extensions.py`：二期预留占位协议 `CredentialResolverPort`、`DataLifecyclePort`、`BudgetPort`

### 3. `nexa/composition/` 与 `entrypoints/` 最小装配

- **`composition/settings.py`**：提供分层只读配置对象 `NexaSettings`（不反向导入任何业务层 `l1..l5` / `x1` / `x2`）。
- **`composition/container.py`**：提供最小可实例化 `AppContainer`，集中持有运行角色（`role: Literal["api", "worker", "cli", "offline_replay"]`）、配置与 Port 占位引用（含 `biz_read`、`biz_write` 及 L3 场景只读依赖视图），不执行真实数据库连接或网络 I/O。
- **`composition/wiring.py`**：提供按角色装配函数（覆盖 `api`、`worker`、`cli`、`offline_replay`）：
  - `offline_replay` 装配模式下，容器内**不包含生产 `BizWritePort` 实例**（`biz_write` 为 `None` 或仅注入调用即抛 `ReplayBlocked` 的回放阻断桩，且显式可判定非生产写连接器）；
  - 向 L3 场景暴露的依赖视图/上下文**不包含任何 `BizWritePort` 引用**。
- **`entrypoints/{api.py,worker.py,cli.py}`**：每个入口仅加载 `NexaSettings` 并调用 `nexa.composition.wiring` 构建对应角色容器或暴露最小入口函数/占位对象，不承载业务逻辑，不替代现有 `api.admin.app:app` 或 `worker.ingestion`。

### 4. CI 依赖方向门禁与防腐规则

#### 4.1 `import-linter` 规则（作用域：`nexa` 与 `entrypoints`）

在 `backend/pyproject.toml`（或 `backend/.importlinter`）中配置 `root_packages = ["nexa", "entrypoints"]`，至少强制以下契约：

1. **入口单向约束**：`entrypoints` 仅允许导入 `nexa.composition`（及标准库），禁止直接跳过 `composition` 导入 `l1..l6` / `x1` / `x2`。
2. **共享内核零外部依赖**：`nexa.contracts` 禁止导入 `nexa` 下其他任何包（`composition`、`l1..l6`、`x1`、`x2`）及被禁第三方库。
3. **严格分层单向流**：
   - `L1`（`nexa.l1_interface`）禁止直接导入 `L3`、`L4`、`L5`、`L6`、`composition`；
   - `L2`（`nexa.l2_application`）禁止直接导入 `L1`、`L6`、`composition`；其中 `L2` 允许调用 `L3` 与 `L4_KNOW`（`nexa.l4_capabilities.knowledge`），禁止 `L2` 导入 `L4` 写命令（`nexa.l4_capabilities.biz.commands`）或 `connector_write`；
   - `L3`（`nexa.l3_scenarios`）禁止导入 `L1`、`L2`、`L6`、`composition`；
   - `L4`（`nexa.l4_capabilities`）禁止导入 `L1`、`L2`、`L3`、`L6`、`composition`；
   - `L5`（`nexa.l5_model_gateway`）禁止导入 `L1`、`L2`、`L3`、`L4`、`L6`、`composition`；
   - `L6`（`nexa.l6_adapters`）仅允许导入 `nexa.contracts`，禁止导入 `entrypoints`、`composition`、`L1..L5`、`X1`、`X2`；
   - `composition.settings` 禁止导入 `L1..L6`、`X1`、`X2`。
4. **L3 写路径硬禁止**：
   - 严禁 `nexa.l3_scenarios`（及其全部子包）导入 `nexa.l4_capabilities.biz.commands` 或 `nexa.contracts.ports.connector_write`；
   - 允许 `nexa.l3_scenarios` 导入 `nexa.contracts.ports.connector_read`、`nexa.l4_capabilities.biz.queries`、`nexa.l4_capabilities.tools`、`nexa.l4_capabilities.knowledge` 与 `nexa.l5_model_gateway`。
5. **评测解耦**：
   - 严禁 `nexa.x2_observability.evaluation` 导入 `nexa.l3_scenarios.catalog`（或其下任何 `prompts` 模块）；
   - 业务层（`L1..L5`）禁止反向导入 `nexa.x2_observability.evaluation`。
6. **业务层与横切面驱动隔离**：
   - 严禁 `nexa.contracts`、`nexa.l1_interface`、`nexa.l2_application`、`nexa.l3_scenarios`、`nexa.l4_capabilities`、`nexa.l5_model_gateway`、`nexa.x1_governance`、`nexa.x2_observability` 直接导入 `psycopg`、`psycopg_pool`、`litellm`、`llama_index`、`procrastinate`。

#### 4.2 `ruff` 外部驱动禁用规则（精准作用域）

- 在 `backend/pyproject.toml` 启用 `TID251`（`flake8-tidy-imports.banned-api`）禁止直接导入 `psycopg`、`psycopg_pool`、`litellm`、`llama_index`、`procrastinate`；
- 通过 `[tool.ruff.lint.per-file-ignores]` 仅对存量目录（`src/rag_agent/**`、`src/api/**`、`src/worker/**`）、基础设施层（`src/nexa/l6_adapters/**`、`src/nexa/composition/**`）与测试目录（`tests/**`）豁免 `TID251`，确保规则精准生效于 `src/nexa/{contracts,l1_interface,l2_application,l3_scenarios,l4_capabilities,l5_model_gateway,x1_governance,x2_observability}/**` 而不误伤存量代码。

#### 4.3 本地 lint 与 GitHub Actions CI

- **`.devflow/project.yaml`**：将 `commands.lint` 更新为在 `backend/` 下依次执行 `uv run ruff check . && uv run ruff format --check . && uv run lint-imports`，再在 `frontend/` 下执行 `npm run lint && npm run typecheck`。
- **`.github/workflows/ci.yml`**：
  - 触发条件：`push`（`branches: [main]`）与 `pull_request`（`branches: [main]`）；
  - `backend` job（Ubuntu + Python 3.12 + `uv`，`working-directory: backend`）：
    1. `uv sync --frozen`（不带 `--extra local`，与 `orca.yaml` 一致）
    2. `uv run ruff check .`
    3. `uv run ruff format --check .`
    4. `uv run lint-imports`
    5. `uv run pytest`
  - `frontend` job（Ubuntu + Node 22，`working-directory: frontend`）：
    1. `npm ci`
    2. `npm run lint`
    3. `npm run typecheck`
    4. `npm run build`

## 验收标准

- **AC-1（6+2 目录树与共享内核可导入性，本地验证）**：在 `backend/` 下执行 `uv run pytest` 中的契约与目录测试，验证：(1) `entrypoints.{api,worker,cli}`、`nexa.composition.{settings,container,wiring}`、`nexa.contracts.{security,run,tool,model,errors}`、`nexa.contracts.ports.{control,runstore,knowledge,connector_read,connector_write,model_provider,queue,storage,model_gateway,extensions}` 以及 `nexa.{l1_interface,l2_application,l3_scenarios,l4_capabilities,l5_model_gateway,l6_adapters,x1_governance,x2_observability}`（含 `l4_capabilities.knowledge` 与 `l4_capabilities.biz.{queries,commands}`）全部存在且可正常 `import`；(2) 核心 DTO（`SecurityContext`、`RunSnapshot`、`RunEvent`、`ScenarioOutcome`、`ToolSpec`、`ApprovalRecord`、`OperationRecord` 等）均为不可变 dataclass（赋值抛出 `FrozenInstanceError`），`RunStatus`、`DomainError` 及子类与各 `Protocol` 签名符合本规格第 2 节要求。
- **AC-2（最小容器与 `offline_replay` 运行时装配负测，本地验证）**：运行单元测试验证：(1) `nexa.composition.wiring` 可无外部依赖地实例化 `api`、`worker`、`cli`、`offline_replay` 四种角色的 `AppContainer`；(2) `offline_replay` 角色容器中不含生产 `BizWritePort` 实现（若暴露回放桩，调用 `send` 必抛出 `ReplayBlocked`）；(3) 传递给 L3 场景的依赖视图/上下文不包含 `BizWritePort` 引用；(4) `entrypoints/{api,worker,cli}` 仅经 `composition` 完成初始化且可无副作用导入。
- **AC-3（`import-linter` 与 `ruff` 门禁及本地 lint 集成，本地验证）**：检查 `.devflow/project.yaml` 中 `commands.lint` 已包含 `uv run lint-imports`；在 `backend/` 下执行 `uv run ruff check . && uv run ruff format --check . && uv run lint-imports` 全部退出码为 `0`，且 `lint-imports` 报告所有已配置架构契约均为 `KEPT`。
- **AC-4（架构防腐自动化负例测试，本地验证）**：在 `backend/` 下运行架构防腐负例单元测试（通过临时隔离目录/副本或受控临时模块注入违规导入并在结束后自动清理，不污染工作区），实测验证：(1) `L3` 导入 `nexa.contracts.ports.connector_read` 时门禁通过，导入 `nexa.contracts.ports.connector_write` 或 `nexa.l4_capabilities.biz.commands` 时 `lint-imports` 返回非零退出码；(2) `nexa.contracts`、`L1–L5`、`X1`、`X2` 中任一层直接导入 `psycopg`、`litellm`、`llama_index` 或 `procrastinate` 时，`ruff check`（`TID251`）返回非零退出码；(3) `L6` 反向导入 `L2`/`L4`/`composition` 或 `X2.evaluation` 导入 `L3.catalog.*.prompts` 时，`lint-imports` 返回非零退出码。
- **AC-5（GitHub Actions CI 工作流配置完备性，本地验证）**：检查仓库存在 `.github/workflows/ci.yml`，YAML 语法合法（可通过 Python `yaml.safe_load` 解析），且明确包含：`push` / `pull_request` 到 `main` 的触发条件；`backend` job 包含 `uv sync`、`uv run ruff check .`、`uv run ruff format --check .`、`uv run lint-imports`、`uv run pytest`；`frontend` job 包含 `npm ci`、`npm run lint`、`npm run typecheck`、`npm run build`。
- **AC-6（存量后端测试绿灯与现网边界零破坏，本地验证）**：核对 `git diff` 确认未修改 `backend/src/rag_agent/`、`backend/src/api/`、`backend/src/worker/`、`backend/Dockerfile`、`frontend/Dockerfile`、`payload/docker/` 与 `frontend/` 源码；在 `backend/` 下执行 `uv run pytest`（含存量全部单元测试，如配置 `DATABASE_URL` 则含集成测试）退出码为 `0`。
- **AC-7（前端 lint / typecheck / build 绿灯，本地验证）**：在 `frontend/` 下执行 `npm run lint && npm run typecheck && npm run build`，全部命令退出码为 `0`。
- **AC-8（GitHub Actions CI 流水线真实运行通过，合并后验证）**：PR 创建并合入 `main` 后，在 GitHub 仓库 Actions 页面确认 `.github/workflows/ci.yml` 自动触发，且 `backend`（含 `ruff`、`lint-imports`、`pytest`）与 `frontend`（含 `lint`、`typecheck`、`build`）两个 job 均在 GitHub-hosted runner 上运行绿灯 `(post-merge)`。

## 待确认问题

无。Intake 阶段提出的 5 项范围与边界问题均已获用户全部确认，无遗留阻塞项。
