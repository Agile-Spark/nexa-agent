risk: high

# 实现方案：需求 75（[Phase 1 · I-1] 搭建 `nexa/` 6+2 模块化单体目录、`contracts` 共享内核与 CI 依赖门禁）

- 对应 Spec：[docs/req/75/spec.md](spec.md)（commit `82dd00a12e5c2f73eaa220cf7264837fa7f44d32`）
- 基准分支：`main`
- 风险等级：`high`
  - **高风险原因**：
    1. 命中 `.devflow/project.yaml` 中的 `approval_required_paths: .github/`（新建 `.github/workflows/ci.yml`）；
    2. 修改 `backend/pyproject.toml`（新增开发依赖 `import-linter`、扩展 wheel 打包范围、新增全局 `ruff` `TID251` 规则），若作用域配置不当可能误伤存量 `rag_agent` / `api` / `worker`；
    3. 修改 `.devflow/project.yaml` 的 `commands.lint` 门禁命令。

---

## 1. 拟新增与修改文件清单

### 1.1 修改文件（3 处 + lock 文件）

| 文件 | 变更内容 |
|---|---|
| `backend/pyproject.toml` | 1) `[dependency-groups] dev` 新增 `import-linter>=2.3`；2) `[tool.hatch.build.targets.wheel] packages` 新增 `"src/nexa"` 与 `"src/entrypoints"`；3) `[tool.ruff.lint]` 启用 `TID251`、配置 `banned-api` 与精准 `per-file-ignores`；4) 新增 `[tool.importlinter]` 及全套架构防腐 `[[tool.importlinter.contracts]]` |
| `backend/uv.lock` | 执行 `uv sync`（或 `uv lock`）同步锁定新增开发依赖 `import-linter` |
| `.devflow/project.yaml` | `commands.lint` 在 `backend/` 下补充 `&& uv run lint-imports` |

### 1.2 新增文件

#### A. CI 工作流（1 个，命中 `approval_required_paths: .github/`）
- `.github/workflows/ci.yml`

#### B. 薄启动入口骨架 `backend/src/entrypoints/`（4 个）
- `backend/src/entrypoints/__init__.py`
- `backend/src/entrypoints/api.py`
- `backend/src/entrypoints/worker.py`
- `backend/src/entrypoints/cli.py`

#### C. 共享内核 `backend/src/nexa/contracts/`（17 个）
- `backend/src/nexa/__init__.py`
- `backend/src/nexa/contracts/__init__.py`
- `backend/src/nexa/contracts/security.py`
- `backend/src/nexa/contracts/run.py`
- `backend/src/nexa/contracts/tool.py`
- `backend/src/nexa/contracts/model.py`
- `backend/src/nexa/contracts/errors.py`
- `backend/src/nexa/contracts/ports/__init__.py`
- `backend/src/nexa/contracts/ports/control.py`
- `backend/src/nexa/contracts/ports/runstore.py`
- `backend/src/nexa/contracts/ports/knowledge.py`
- `backend/src/nexa/contracts/ports/connector_read.py`
- `backend/src/nexa/contracts/ports/connector_write.py`
- `backend/src/nexa/contracts/ports/model_provider.py`
- `backend/src/nexa/contracts/ports/queue.py`
- `backend/src/nexa/contracts/ports/storage.py`
- `backend/src/nexa/contracts/ports/model_gateway.py`
- `backend/src/nexa/contracts/ports/extensions.py`

#### D. 唯一装配边界 `backend/src/nexa/composition/`（4 个）
- `backend/src/nexa/composition/__init__.py`
- `backend/src/nexa/composition/settings.py`
- `backend/src/nexa/composition/container.py`
- `backend/src/nexa/composition/wiring.py`

#### E. 6 主层 + 2 横切面骨架目录 `backend/src/nexa/`（纯 `__init__.py` 与轻量模块骨架，共 44 个）
- **L1 渠道与接入层**：
  - `backend/src/nexa/l1_interface/__init__.py`
  - `backend/src/nexa/l1_interface/{http,sse,channels}/__init__.py`
- **L2 平台应用层**：
  - `backend/src/nexa/l2_application/__init__.py`
  - `backend/src/nexa/l2_application/{execution,admin}/__init__.py`
- **L3 场景编排与轻内核层**：
  - `backend/src/nexa/l3_scenarios/__init__.py`
  - `backend/src/nexa/l3_scenarios/langgraph_bridge.py`（空骨架/文档字符串占位）
  - `backend/src/nexa/l3_scenarios/{kernel,pipelines,catalog}/__init__.py`
  - `backend/src/nexa/l3_scenarios/catalog/{knowledge_qa,general_chat,business_ops}/__init__.py`
- **L4 共享能力与领域服务层**：
  - `backend/src/nexa/l4_capabilities/__init__.py`
  - `backend/src/nexa/l4_capabilities/{tools,knowledge,biz}/__init__.py`（`knowledge/` 即 `L4_KNOW` 空骨架）
  - `backend/src/nexa/l4_capabilities/biz/{queries,commands}/__init__.py`
- **L5 模型与推理网关层**：
  - `backend/src/nexa/l5_model_gateway/__init__.py`
  - `backend/src/nexa/l5_model_gateway/{gateway,router,ledger,hooks}.py`（空骨架/文档字符串占位）
- **L6 基础设施与数据底座层**：
  - `backend/src/nexa/l6_adapters/__init__.py`
  - `backend/src/nexa/l6_adapters/{db,repositories,checkpointer,model_runtime,queue,storage,connectors,telemetry}/__init__.py`
- **X1 安全治理与策略内核**：
  - `backend/src/nexa/x1_governance/__init__.py`
  - `backend/src/nexa/x1_governance/api.py`（空骨架/文档字符串占位）
  - `backend/src/nexa/x1_governance/{identity,policy,audit}/__init__.py`
- **X2 可观测与评测闭环**：
  - `backend/src/nexa/x2_observability/__init__.py`
  - `backend/src/nexa/x2_observability/api.py`（空骨架/文档字符串占位）
  - `backend/src/nexa/x2_observability/{evaluation,feedback}/__init__.py`

#### F. 单元测试与架构防腐负例测试（3 个）
- `backend/tests/unit/test_nexa_contracts.py`
- `backend/tests/unit/test_nexa_composition.py`
- `backend/tests/unit/test_nexa_architecture_gates.py`

### 1.3 明确不修改的边界
- 不修改 `backend/src/rag_agent/`、`backend/src/api/`、`backend/src/worker/` 下任何文件；
- 不修改 `backend/Dockerfile`、`frontend/Dockerfile`、`payload/docker/` 及 `frontend/` 下任何文件；
- 不修改 `docs/req/75/spec.md`。

---

## 2. 依赖变更理由

- **新增开发依赖**：`import-linter>=2.3`（仅置于 `backend/pyproject.toml` 的 `[dependency-groups] dev`）。
  - **理由**：落地《顶层分层架构设计规范 v1》契约四的模块化单体依赖方向静态检查，支持 `root_packages`、`include_external_packages` 与 `forbidden` 规则的直接/间接导入区分；不进入运行时生产依赖，不影响 Docker 生产镜像与 `uv sync` 体积。

---

## 3. 核心设计要点

### 3.1 `nexa/contracts/` 最小契约集与 Port 签名

**硬约束**：仅允许导入 Python 标准库（`__future__`、`collections.abc`、`dataclasses`、`datetime`、`enum`、`typing`）及 `nexa.contracts` 内部模块；所有 DTO 统一使用 `@dataclass(frozen=True, slots=True)`。

1. **`contracts/security.py`**：
   - `PrincipalKind(StrEnum)`：`USER = "user"`、`SERVICE = "service"`、`SYSTEM = "system"`。
   - `DataScope`：`tenant_id: str`、`kb_ids: frozenset[str] = frozenset()`、`resource_ids: frozenset[str] = frozenset()`。
   - `SecurityContext`：`tenant_id: str`、`principal_id: str`、`actor_id: str`、`roles: frozenset[str]`、`scopes: frozenset[str]`、`allowed_kb_ids: frozenset[str]`、`request_id: str`、`issued_at: datetime`、`expires_at: datetime`、`principal_kind: PrincipalKind = PrincipalKind.USER`。不携带明文密钥。
2. **`contracts/run.py`**：
   - `RunStatus(StrEnum)`：`queued`、`running`、`waiting_approval`、`reconciling`、`manual_review`、`blocked_version`、`succeeded`、`failed`、`cancelled`。
   - `RunSnapshot`：`snapshot_id`、`tenant_id`、`run_id`、`scene_id`、`scene_version`、`state_codec_version`、`prompt_versions: Mapping[str, str]`、`tool_versions: Mapping[str, str]`、`policy_version`、`model_route_version`、`index_versions: Mapping[str, str]`、`manifest_digest`、`created_at: datetime`。
   - `RunEvent`：`tenant_id`、`run_id`、`seq: int`、`state_version: int`、`event_type: str`、`payload: Mapping[str, Any]`、`visibility: Literal["client", "internal"] = "client"`、`causality_id: str | None = None`、`created_at: datetime`。
   - `EventCursor`：`run_id: str`、`seq: int`，提供 `format() -> str`（返回 `f"{self.run_id}:{self.seq}"`）与 `@classmethod def parse(cls, raw: str) -> EventCursor`（非法格式抛出 `ValueError`）。
   - `ApprovalDraft`：`operation_id: str`、`logical_step: str`、`tool_name: str`、`tool_version: str`、`target_resource: str`、`canonical_args_hash: str`、`arguments: Mapping[str, Any]`、`reason: str | None = None`、`expires_at: datetime | None = None`。
   - `ResumeSignal`：`signal_id: str`、`kind: Literal["approval", "human_input", "reconcile_result"]`、`interrupt_id: str | None = None`、`payload: Mapping[str, Any] = field(default_factory=dict)`。
   - `ScenarioRunContext`：`mode: Literal["live", "resume", "offline_replay"]`、`security: SecurityContext`、`snapshot: RunSnapshot`、`run_id: str`、`session_id: str | None = None`。
   - `ScenarioOutcome`：`kind: Literal["continue", "wait_approval", "reconcile", "manual_review", "succeeded", "failed", "blocked_version"]`、`checkpoint_batch: Any | None = None`、`checkpoint_id: str | None = None`、`candidate_events: tuple[Mapping[str, Any], ...] = ()`、`approval_draft: ApprovalDraft | None = None`、`result_payload: Mapping[str, Any] | None = None`、`error_code: str | None = None`。
   - `Scenario(Protocol)`：`scene_id: str`、`scene_version: str`、`async def advance(self, ctx: ScenarioRunContext, checkpoint_id: str | None, signal: ResumeSignal | None) -> ScenarioOutcome: ...`。
3. **`contracts/tool.py`**：
   - `ToolSpec`：`name`、`version`、`description`、`input_schema: Mapping[str, Any]`、`output_schema: Mapping[str, Any]`、`effect: Literal["read", "write"]`、`required_scopes: tuple[str, ...]`、`approval_policy: Literal["never", "policy_driven", "always"]`、`supports_idempotency: bool`、`supports_lookup: bool`。
   - `WritePlan`：`operation_id`、`logical_step`、`tool_name`、`tool_version`、`target_resource`、`arguments: Mapping[str, Any]`。
   - `ApprovalRecord`：`tenant_id`、`approval_id`、`run_id`、`principal_id`、`tool_name`、`tool_version`、`target_resource`、`canonical_args_hash`、`operation_id`、`status: Literal["pending", "approved", "rejected", "expired", "consumed", "invalidated"]`、`expires_at: datetime`、`decided_by: str | None = None`、`decided_at: datetime | None = None`。
   - `OperationRecord`：`tenant_id`、`operation_id`、`run_id`、`logical_step`、`tool_name`、`tool_version`、`target_resource`、`canonical_args_hash`、`approval_id: str | None`、`fencing_token: int`、`status: Literal["intent", "in_flight", "succeeded", "failed", "unknown", "manual_review"]`、`updated_at: datetime`、`provider_ref: str | None = None`、`result_payload: Mapping[str, Any] | None = None`（注意无默认值字段放在有默认值字段之前，保持 dataclass 合法性）。
4. **`contracts/model.py`**：
   - `ToolCall`：`call_id: str`、`name: str`、`arguments: Mapping[str, Any]`。
   - `Usage`：`prompt_tokens: int = 0`、`completion_tokens: int = 0`、`total_tokens: int = 0`。
   - `ChatRequest`：`model: str`、`messages: tuple[Mapping[str, Any], ...]`、`tools: tuple[Mapping[str, Any], ...] = ()`、`tool_choice: str | Mapping[str, Any] | None = None`、`response_format: Mapping[str, Any] | None = None`、`temperature: float | None = None`、`max_tokens: int | None = None`。
   - `ChatResponse`：`content: str | None = None`、`tool_calls: tuple[ToolCall, ...] = ()`、`parsed: Any | None = None`、`usage: Usage = Usage()`、`provider: str | None = None`、`model: str | None = None`。
5. **`contracts/errors.py`**：
   - `DomainError(Exception)`：固定 `code: str`、`message: str` 与 `detail: Mapping[str, Any] | None = None`。
   - 子类：`StaleLease(DomainError)`（默认 code `"stale_lease"`）、`VersionConflict(DomainError)`（`"version_conflict"`）、`ApprovalMismatch(DomainError)`（`"approval_mismatch"`）、`ReplayBlocked(DomainError)`（`"replay_blocked"`）。
6. **`contracts/ports/`（10 个模块，均为 `typing.Protocol`）**：
   - `control.py`：`ControlStorePort`（租户/身份/发布查询）、`PolicyEnginePort`（`async def authorize(self, ctx: SecurityContext, action: str, resource: str, attrs: Mapping[str, Any] | None = None) -> bool`）、`AuditLogPort`（`async def append(...) -> None`）。
   - `runstore.py`：`RunStorePort`（`acquire_lease` / `renew_lease` / `commit_transition` / `get_snapshot`）、`ApprovalStorePort`（`get_approval` / `consume_approval`）、`OperationLedgerPort`（`get_operation` / `reserve_once` / `update_status`）、`EventStreamPort`（`list_events_after(tenant_id, cursor)`）。
   - `knowledge.py`：`KnowledgeIndexPort`（`async def search(self, ctx: SecurityContext, kb_ids: tuple[str, ...], query: str, index_versions: Mapping[str, str] | None = None, top_k: int = 10) -> Sequence[Mapping[str, Any]]`）、`KnowledgeAdminPort`（`list_kbs` / `get_active_index_version`）。
   - `connector_read.py`：`BizReadPort`（`async def query(self, ctx: SecurityContext, resource: str, params: Mapping[str, Any]) -> Mapping[str, Any]`，**允许 L3 导入**）。
   - `connector_write.py`：`WriteLookupStatus(StrEnum)`（`SUCCEEDED` / `FAILED` / `DEFINITELY_NOT_ACCEPTED` / `INDETERMINATE`）、`WriteLookupResult`（frozen dataclass：`status: WriteLookupStatus`、`provider_ref: str | None = None`、`result_payload: Mapping[str, Any] | None = None`）、`BizWritePort`（`async def send(self, ctx: SecurityContext, operation_id: str, target_resource: str, payload: Mapping[str, Any]) -> Mapping[str, Any]` 与 `async def lookup(self, ctx: SecurityContext, operation_id: str) -> WriteLookupResult`，**严禁 L3 导入**）。
   - `model_provider.py`：`ModelProviderPort`（`acomplete` / `astream` / `aembed` / `arerank`，由 L6 LiteLLM / 本地运行时实现）。
   - `queue.py`：`JobQueuePort`（`async def enqueue(self, queue: str, task_name: str, payload: Mapping[str, Any], *, connection: Any | None = None) -> str`）。
   - `storage.py`：`ObjectStoragePort`（`put_object` / `get_object` / `delete_object`）。
   - `model_gateway.py`：`RunLedgerHook`（`async def record(self, run_id: str, call_id: str, attempt: int, provider: str, model: str, usage: Usage, outcome: str) -> None`）、`ModelGatewayPort`（`acomplete` / `astream`）。
   - `extensions.py`：二期轻量占位协议 `CredentialResolverPort`、`DataLifecyclePort`、`BudgetPort`。

### 3.2 `nexa/composition/` 四角色容器、`offline_replay` 隔离与 `entrypoints/`

1. **`composition/settings.py`**：
   - `RuntimeRole = Literal["api", "worker", "cli", "offline_replay"]`
   - `@dataclass(frozen=True, slots=True) class NexaSettings`：包含基础只读配置（`environment: str = "dev"`、`database_url: str | None = None`、`model_config_path: str | None = None`、`enable_production_write_connectors: bool = False`），提供 `from_env()` 类方法；**仅依赖标准库，严禁导入 `l1..l6` / `x1` / `x2`**。
2. **`composition/container.py`**：
   - `ReplayBlockedWritePort`：实现 `BizWritePort` 协议，属性 `is_production: bool = False`，调用 `send(...)` 或 `lookup(...)` 均直接抛出 `ReplayBlocked("offline_replay mode forbids production write or lookup")`。
   - `PlaceholderReadPort` / `PlaceholderWritePort`（内存/占位实现，满足本阶段无外部 I/O 实例化需求；`PlaceholderWritePort` 显式标记 `is_production: bool = False`）。
   - `@dataclass(frozen=True, slots=True) class ScenarioDependencies`：暴露给 L3 场景的只读依赖视图，字段仅包含 `mode`、`biz_read: BizReadPort | None`、`knowledge: KnowledgeIndexPort | None`、`model_gateway: ModelGatewayPort | None`——**结构上完全不存在 `biz_write` 字段**，确保 L3 拿不到任何 `BizWritePort` 引用。
   - `@dataclass(frozen=True, slots=True) class AppContainer`：持有 `role: RuntimeRole`、`settings: NexaSettings`、`biz_read: BizReadPort | None`、`biz_write: BizWritePort | None`、`knowledge: KnowledgeIndexPort | None`、`model_gateway: ModelGatewayPort | None`，并提供 `for_scenario() -> ScenarioDependencies` 方法（根据 `role` 映射 `mode`，其中 `offline_replay` 对应 `mode="offline_replay"`）。
3. **`composition/wiring.py`**：
   - `build_container(role: RuntimeRole, settings: NexaSettings | None = None) -> AppContainer`：
     - `api` / `worker` / `cli`：装配占位 `biz_read` 与（非真实网络 I/O 的）占位 `biz_write`；
     - `offline_replay`：强制装配 `ReplayBlockedWritePort()` 作为 `biz_write`（不含任何生产写连接器，且调用 `send`/`lookup` 必抛 `ReplayBlocked`），即使外部误传配置也绝不注入生产写连接器。
   - 便捷函数：`wire_api`、`wire_worker`、`wire_cli`、`wire_offline_replay`。
4. **`entrypoints/{api.py,worker.py,cli.py}`**：
   - 仅导入 `nexa.composition`（`NexaSettings`、`AppContainer`、`wire_api` / `wire_worker` / `wire_cli`）；
   - 各自提供薄工厂函数（如 `create_api_container()` / `create_worker_container()` / `create_cli_container()`），无导入期副作用，不接管现网 `api.admin.app:app` 或 `worker.ingestion`。

### 3.3 `import-linter` 与 `ruff TID251` 精准门禁策略

#### A. `import-linter` 配置（`backend/pyproject.toml`）

```toml
[tool.importlinter]
root_packages = ["nexa", "entrypoints"]
include_external_packages = true
```

采用多条精准 `type = "forbidden"` 契约，并严格区分 **`allow_indirect_imports = false`**（严禁直接与间接依赖）与 **`allow_indirect_imports = true`**（仅禁直接跳层/直调，允许经合法中间层间接到达，避免后续 Phase 1/2 合法路径被误杀）：

| 契约名 | `source_modules` | `forbidden_modules` | `allow_indirect_imports` | 设计意图 |
|---|---|---|---|---|
| `entrypoints-only-via-composition` | `entrypoints` | `nexa.l1_interface`, `nexa.l2_application`, `nexa.l3_scenarios`, `nexa.l4_capabilities`, `nexa.l5_model_gateway`, `nexa.l6_adapters`, `nexa.x1_governance`, `nexa.x2_observability` | `true` | 入口只能经 `nexa.composition` 装配，不可直跳业务/适配层 |
| `contracts-zero-internal-and-driver-deps` | `nexa.contracts` | `entrypoints`, `nexa.composition`, `nexa.l1_interface`, `nexa.l2_application`, `nexa.l3_scenarios`, `nexa.l4_capabilities`, `nexa.l5_model_gateway`, `nexa.l6_adapters`, `nexa.x1_governance`, `nexa.x2_observability`, `psycopg`, `psycopg_pool`, `litellm`, `llama_index`, `procrastinate` | `false` | 共享内核绝对零内部与外部驱动依赖 |
| `settings-no-business-imports` | `nexa.composition.settings` | `nexa.l1_interface`, `nexa.l2_application`, `nexa.l3_scenarios`, `nexa.l4_capabilities`, `nexa.l5_model_gateway`, `nexa.l6_adapters`, `nexa.x1_governance`, `nexa.x2_observability` | `false` | 防止配置模块反向导入业务层引发循环依赖 |
| `l1-no-direct-skip-layers` | `nexa.l1_interface` | `nexa.l3_scenarios`, `nexa.l4_capabilities`, `nexa.l5_model_gateway` | `true` | L1 只能通过 L2，不得直接跳过 L2 调 L3–L5 |
| `l1-no-l6-or-composition` | `nexa.l1_interface` | `nexa.l6_adapters`, `nexa.composition` | `false` | L1 严禁直接或间接依赖 L6 / composition |
| `l2-no-reverse-or-l6-deps` | `nexa.l2_application` | `nexa.l1_interface`, `nexa.l6_adapters`, `nexa.composition` | `false` | L2 不可逆向依赖 L1 或直连 L6 / composition |
| `l2-no-direct-write-commands` | `nexa.l2_application` | `nexa.l4_capabilities.biz.commands`, `nexa.contracts.ports.connector_write` | `true` | L2 仅可调 L3 与 `L4_KNOW`，禁直接调 L4 写命令或写端口 |
| `l3-no-reverse-or-l6-deps` | `nexa.l3_scenarios` | `nexa.l1_interface`, `nexa.l2_application`, `nexa.l6_adapters`, `nexa.composition` | `false` | L3 不可逆向依赖 L1/L2 或直连 L6 / composition |
| `l3-no-direct-write-path` | `nexa.l3_scenarios` | `nexa.l4_capabilities.biz.commands`, `nexa.contracts.ports.connector_write` | `true` | **写路径硬红线**：L3 严禁直调写命令/写端口（允许 L3 调 `connector_read` 与 `L4_TOOL`） |
| `l4-no-reverse-or-l6-deps` | `nexa.l4_capabilities` | `nexa.l1_interface`, `nexa.l2_application`, `nexa.l3_scenarios`, `nexa.l6_adapters`, `nexa.composition` | `false` | L4 不可感知 L3 场景，不可逆向依赖 L1–L3 或直连 L6 |
| `l5-no-reverse-or-l6-deps` | `nexa.l5_model_gateway` | `nexa.l1_interface`, `nexa.l2_application`, `nexa.l3_scenarios`, `nexa.l4_capabilities`, `nexa.l6_adapters`, `nexa.composition` | `false` | L5 仅依赖 `contracts`，严禁依赖 L1–L4 / L6 / composition |
| `l6-only-imports-contracts` | `nexa.l6_adapters` | `entrypoints`, `nexa.composition`, `nexa.l1_interface`, `nexa.l2_application`, `nexa.l3_scenarios`, `nexa.l4_capabilities`, `nexa.l5_model_gateway`, `nexa.x1_governance`, `nexa.x2_observability` | `false` | L6 只允许实现 `nexa.contracts`，严禁反向依赖任何业务层或横切面 |
| `x2-eval-decoupled-from-l3-catalog` | `nexa.x2_observability.evaluation` | `nexa.l3_scenarios.catalog` | `false` | 评测代码严禁导入场景目录（含其下任何 `prompts` 模块） |
| `business-layers-no-x2-evaluation` | `nexa.l1_interface`, `nexa.l2_application`, `nexa.l3_scenarios`, `nexa.l4_capabilities`, `nexa.l5_model_gateway` | `nexa.x2_observability.evaluation` | `false` | 业务层严禁反向导入离线评测代码 |
| `no-external-drivers-outside-l6` | `nexa.contracts`, `nexa.l1_interface`, `nexa.l2_application`, `nexa.l3_scenarios`, `nexa.l4_capabilities`, `nexa.l5_model_gateway`, `nexa.x1_governance`, `nexa.x2_observability` | `psycopg`, `psycopg_pool`, `litellm`, `llama_index`, `procrastinate` | `false` | 业务层与横切面严禁直接/间接导入底层驱动（收口在 `l6_adapters`） |

> **说明**：所有 `source_modules` 与 `forbidden_modules` 均指向明确存在的包路径（例如用 `nexa.l3_scenarios.catalog` 覆盖其下未来全部 `prompts` 子模块），避免空骨架阶段出现通配符无匹配报错；且 `root_packages` 仅含 `nexa` 与 `entrypoints`，绝不扫描或误伤存量 `rag_agent` / `api` / `worker`。

#### B. `ruff` 外部驱动禁用规则（`backend/pyproject.toml`）

```toml
[tool.ruff.lint]
select = ["E", "F", "I", "UP", "B", "TID251"]

[tool.ruff.lint.flake8-tidy-imports.banned-api]
"psycopg".msg = "禁止在 nexa 业务层与横切面直接导入 psycopg，请通过 nexa.contracts.ports 由 nexa.l6_adapters 实现。"
"psycopg_pool".msg = "禁止在 nexa 业务层与横切面直接导入 psycopg_pool，请收口在 nexa.l6_adapters。"
"litellm".msg = "禁止在 nexa 业务层与横切面直接导入 litellm，请通过 ModelProviderPort 收口在 nexa.l6_adapters。"
"llama_index".msg = "禁止在 nexa 业务层与横切面直接导入 llama_index，请收口在 nexa.l6_adapters。"
"procrastinate".msg = "禁止在 nexa 业务层与横切面直接导入 procrastinate，请通过 JobQueuePort 收口在 nexa.l6_adapters。"

[tool.ruff.lint.per-file-ignores]
"src/rag_agent/**/*.py" = ["TID251"]
"src/api/**/*.py" = ["TID251"]
"src/worker/**/*.py" = ["TID251"]
"src/nexa/l6_adapters/**/*.py" = ["TID251"]
"src/nexa/composition/**/*.py" = ["TID251"]
"tests/**/*.py" = ["TID251"]
```

- 仅启用 `TID251`（不启用 `TID252`），避免影响存量相对导入风格；
- `per-file-ignores` 显式豁免存量代码（`rag_agent` / `api` / `worker`）、基础设施层（`l6_adapters`）、装配层（`composition`）与测试目录（`tests`），使规则精准生效于 `src/nexa/{contracts,l1_interface,l2_application,l3_scenarios,l4_capabilities,l5_model_gateway,x1_governance,x2_observability}/**` 及 `src/entrypoints/**`。

### 3.4 自动化负例测试隔离方案（不污染工作区）

在 `backend/tests/unit/test_nexa_architecture_gates.py` 中：
1. **隔离沙箱构建**：使用 pytest `tmp_path` 创建临时工程副本，仅复制 `backend/pyproject.toml`、`backend/src/nexa/`、`backend/src/entrypoints/` 到 `tmp_path/`（总计几十个轻量文件，无需复制存量 `rag_agent` 或 `.venv`，单次复制 < 20ms）；
2. **违规注入**：在临时副本内写入受控探测模块（例如 `tmp_path/src/nexa/l3_scenarios/catalog/business_ops/_neg_probe.py`、`tmp_path/src/nexa/x2_observability/evaluation/_neg_probe.py`、`tmp_path/src/nexa/l3_scenarios/catalog/knowledge_qa/prompts.py` 等）；
3. **工具执行**：通过 `subprocess.run` 以当前虚拟环境中的 `lint-imports` 与 `ruff` 可执行文件运行检查：
   - `lint-imports`：设置 `cwd=tmp_path`，且将 `PYTHONPATH` 设为 `str(tmp_path / "src")`（确保 `import-linter` 解析临时副本里的 `nexa` 与 `entrypoints`，而非真实工作区）；
   - `ruff check --config <tmp_path/pyproject.toml> --select TID251 <target_file>`；
4. **自动清理**：pytest 退出后自动清理 `tmp_path`，真实工作区 `git status` 保持绝对干净。

### 3.5 `.github/workflows/ci.yml` 与 `.devflow/project.yaml` 变更方案

1. **`.github/workflows/ci.yml`**：
   - `on`: `push`（`branches: [main]`）与 `pull_request`（`branches: [main]`）；
   - `concurrency`: `group: ${{ github.workflow }}-${{ github.ref }}`、`cancel-in-progress: true`；
   - `backend` job（`runs-on: ubuntu-latest`）：
     - `actions/checkout@v4`
     - `astral-sh/setup-uv@v5`（`python-version: "3.12"`、`enable-cache: true`）
     - `working-directory: backend`，依次执行：
       1. `uv sync --frozen`
       2. `uv run ruff check .`
       3. `uv run ruff format --check .`
       4. `uv run lint-imports`
       5. `uv run pytest`
   - `frontend` job（`runs-on: ubuntu-latest`）：
     - `actions/checkout@v4`
     - `actions/setup-node@v4`（`node-version: "22"`、`cache: "npm"`、`cache-dependency-path: frontend/package-lock.json`）
     - `working-directory: frontend`，依次执行：
       1. `npm ci`
       2. `npm run lint`
       3. `npm run typecheck`
       4. `npm run build`
2. **`.devflow/project.yaml`**：
   - 将 `commands.lint` 更新为：
     `cd backend && uv run ruff check . && uv run ruff format --check . && uv run lint-imports && cd ../frontend && npm run lint && npm run typecheck`

---

## 4. 实施顺序

1. **配置与依赖准备**：更新 `backend/pyproject.toml`（新增 `import-linter`、wheel `packages`、`ruff TID251`、`import-linter` 契约），在 `backend/` 下运行 `uv sync` 更新 `backend/uv.lock`；
2. **创建 6+2 骨架目录**：创建 `backend/src/entrypoints/` 与 `backend/src/nexa/` 下全部 6+2 包结构与空模块骨架；
3. **实现共享内核 `nexa/contracts/`**：编写 `security.py`、`run.py`、`tool.py`、`model.py`、`errors.py` 与 `ports/` 下全部 10 个 Port 模块，核对字段与零第三方依赖；
4. **实现 `nexa/composition/` 与 `entrypoints/`**：编写 `settings.py`、`container.py`、`wiring.py` 及 `entrypoints/{api,worker,cli}.py`；
5. **配置 CI 与本地 lint**：创建 `.github/workflows/ci.yml`，更新 `.devflow/project.yaml`；
6. **编写单元测试与负例测试**：创建 `test_nexa_contracts.py`、`test_nexa_composition.py`、`test_nexa_architecture_gates.py`；
7. **全量验证**：
   - 后端：`cd backend && uv run ruff check . && uv run ruff format --check . && uv run lint-imports && uv run pytest`
   - 前端：`cd frontend && npm run lint && npm run typecheck && npm run build`
   - 边界核对：`git diff --stat` 确认零改动存量业务源码、Dockerfile 与前端源码。

---

## 5. 验收标准（AC）与测试证明映射

| AC | 验证方式与对应测试 |
|---|---|
| **AC-1**（6+2 目录树与共享内核可导入性） | `backend/tests/unit/test_nexa_contracts.py`：全量包/模块 `importlib.import_module` 断言；所有核心 DTO 赋值抛出 `FrozenInstanceError`；`RunStatus`、`DomainError` 子类、`EventCursor.parse/format`、各 `Protocol` 签名检查；AST 扫描确认 `nexa/contracts/` 零非标准库依赖 |
| **AC-2**（最小容器与 `offline_replay` 负测） | `backend/tests/unit/test_nexa_composition.py`：实例化 `api`/`worker`/`cli`/`offline_replay` 四角色 `AppContainer`；验证 `offline_replay` 容器中无生产写实现且调用 `biz_write.send/lookup` 必抛 `ReplayBlocked`；验证 `for_scenario()` 不含 `biz_write` 引用；验证 `entrypoints/{api,worker,cli}` 无副作用导入与容器构建 |
| **AC-3**（`import-linter` 与 `ruff` 门禁及本地 lint 集成） | 检查 `.devflow/project.yaml` 的 `commands.lint` 包含 `uv run lint-imports`；执行 `cd backend && uv run ruff check . && uv run ruff format --check . && uv run lint-imports` 全部退出码 `0` 且所有契约 `KEPT` |
| **AC-4**（架构防腐自动化负例测试） | `backend/tests/unit/test_nexa_architecture_gates.py`（基于 `tmp_path` 隔离副本，不污染工作区）：(1) `L3` 导入 `connector_read` 通过，导入 `connector_write` 或 `l4_capabilities.biz.commands` 失败；(2) `contracts`/`L1–L5`/`X1`/`X2` 直接导入 `psycopg`/`litellm`/`llama_index`/`procrastinate` 触发 `ruff TID251` 失败，`l6_adapters` 豁免通过；(3) `L6` 反向导入 `L2`/`L4`/`composition` 与 `X2.evaluation` 导入 `L3.catalog.*.prompts` 触发 `lint-imports` 失败 |
| **AC-5**（GitHub Actions CI 配置完备性） | `backend/tests/unit/test_nexa_architecture_gates.py` 中使用 `yaml.safe_load` 解析 `.github/workflows/ci.yml`，断言 `main` 分支 `push`/`pull_request` 触发条件及 `backend`/`frontend` 全部必需步骤存在 |
| **AC-6**（存量后端测试绿灯与现网边界零破坏） | `git status` / `git diff --name-only` 确认未改动 `rag_agent`/`api`/`worker`/Dockerfile/`payload/docker/`/`frontend/`；`cd backend && uv run pytest` 全量通过 |
| **AC-7**（前端构建与检查绿灯） | `cd frontend && npm run lint && npm run typecheck && npm run build` 全部退出码 `0` |
| **AC-8**（GitHub Actions CI 真实运行通过） | PR 合入 `main` 后在 GitHub Actions 页面确认 `ci.yml` 自动触发且 `backend` 与 `frontend` job 均绿灯 `(post-merge)` |

---

## 6. 关键风险与注意点

1. **`import-linter` 间接导入误杀风险**：若对 `entrypoints`、`L1`、`L2`、`L3` 的“禁直接跳层/禁直接写路径”误设 `allow_indirect_imports = false`，在后续接入 `composition -> l1..l6` 或 `L3 -> L4_TOOL -> connector_write` 时会误报失败；本方案已按“禁跳层/直调 (`true`)”与“禁逆向/驱动/隔离 (`false`)”严格拆分。
2. **`import-linter` 与外部包（尤其是未安装的 `procrastinate`）**：需启用 `include_external_packages = true`，并在实现阶段通过负例测试实测确认 `lint-imports` 对未安装模块 `procrastinate` 与已安装模块 `psycopg`/`litellm`/`llama_index` 的行为一致；同时 `ruff TID251` 作为 AST 级静态规则提供无环境依赖的双保险。
3. **测试隔离时 `PYTHONPATH` 优先级**：负例测试调用 `lint-imports` 时，必须把 `tmp_path/src` 置于 `PYTHONPATH` 最前并确保不误读可编辑安装（editable install）的真实 `backend/src/nexa`——若 `.venv` 以 editable 方式安装了 `backend/src`，`lint-imports` 的 `grimp` 可能会优先解析 `.pth` 中的真实路径。实现阶段需验证 `tmp_path` 副本能被 `lint-imports` 准确读取（必要时在子进程中使用 `python -I` 搭配 `sys.path` 注入或 `--config` + `PYTHONPATH` 覆盖验证，确保负例测试真正命中临时副本）。
4. **换行符与格式规范**：编辑 `.devflow/project.yaml`、`backend/pyproject.toml` 等既有文件时保持原有换行符；新增 Python 文件统一使用 `from __future__ import annotations` 并满足 `ruff format`。
