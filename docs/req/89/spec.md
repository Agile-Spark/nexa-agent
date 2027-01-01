ui: false

# 需求 89：落地 L4 写工具执行链、审批载荷强绑定与 OperationLedger 四态对账（P0-1）

- Issue：[Agile-Spark/nexa-agent#89](https://github.com/Agile-Spark/nexa-agent/issues/89)
- 基准分支：`main`
- 需求分级：`high`（涉及 L4 外部写工具执行链、审批载荷强绑定与消费原子性、X1 审批授权与职责分离、`OperationLedger` 四态对账状态机及黄金反例 ①② 验收）
- 界面标记说明：`ui: false`（纯后端共享契约、L6 账本/连接器适配器、L4 写工具执行链与对账、L2 审批失效与 `RECONCILING` 状态机、L3 `business_ops` 双节点场景、X1 审批策略与 L1 审批 HTTP 接口，不改动 `frontend/` 下任何页面、组件、样式或交互源码）。

## 背景与目标

对照《Nexa Agent 顶层分层架构设计规范 v1》与《Nexa Agent v1 详细设计方案》，当前基线已具备 `contracts/tool.py`、`BizWritePort`、`runtime.approvals` 与 `runtime.operation_ledger` 表结构、15 条 `import-linter` 防腐合约以及 L2 原子状态机与 L3 只读场景，但 `l4_capabilities/tools/executor.py` 仍硬编码拒绝所有写工具（`spec.effect != "read"` 直接抛出 `ToolExecutionForbiddenError`），`OperationLedgerPort` 缺乏强类型契约与 PostgreSQL 实现，L2 尚未驱动 `RECONCILING` 与旧审批原子失效，`business_ops` 场景与 L1 审批 HTTP 接口也尚未落地，导致**顶层契约三（HITL 审批载荷强绑定与外部副作用“结果未知”对账）**及**黄金反例 ①（审批后改参）、②（外部写成功后本地宕机）**尚未闭合。

**目标**：
1. **L6 账本与示例写连接器**：在零 DDL 变更约束下复用 `runtime.approvals` 与 `runtime.operation_ledger`，落地 `PostgresOperationLedgerRepository` 单短事务 `reserve_once`（查账本 → 验租约/fencing → 核对审批绑定载荷并 CAS `approved -> consumed` → 按 `UNIQUE(tenant_id, run_id, logical_step)` 插入 `in_flight`，提交释放连接后再执行外部写）及支持四类故障注入的示例 `BizWritePort` 连接器。
2. **L4 唯一写门面与四态对账**：在 `ToolExecutor` 打通 `L3_SCENE → L4_TOOL(ToolExecutor) → L4_BIZ(biz/commands) → L4_PORT(BizWritePort)` 唯一写路径（严守 `l3-no-direct-write-path` 门禁），落地 `approval_policy`（`never` / `always` / `policy_driven`）核对、`ToolExecutor.reconcile()` 四态查单收敛与 `offline_replay` 严格禁写/禁查单。
3. **L2 `RECONCILING` 与审批失效原子提交 + L3 `business_ops` 双节点场景**：L2 为 `RECONCILING` 入队并放行 `acquire_lease`，并在 `commit_transition` 同事务内将失配/过期旧审批原子置为 `invalidated` / `expired` 同时落盘新审批保持 `WAITING_APPROVAL`；L3 `business_ops` 严格拆分「规划节点」与「执行/对账节点」，完整闭合黄金反例 ① 与 ②。
4. **X1 审批授权/职责分离与 L1 审批 HTTP 接口**：X1 新增 `approvals:read` 与 `approvals:decide` action/scope 及防自审批（`actor_id != run.principal_id`）规则，L1 提供审批列表、详情查询与决策提交端点，补齐端到端验证。
5. 按用户已确认的 **3 个串行 PR**（PR1 契约与写路径 / PR2 状态机与双节点场景 / PR3 审批接口与端到端测试）递进交付，全程保持 15/15 `import-linter` 合约绿灯与零 DDL 变更。

## 范围 / 不做什么

### 范围

- **共享契约与端口扩展（`backend/src/nexa/contracts/`，零第三方依赖）**：
  - `contracts/tool.py`：新增 `ReserveDecision`（`new` / `reuse` / `reconcile`）、`ReserveOperationRequest`、`ReserveOperationResult`、`ToolWriteResult`、`ReconcileDecision`（`succeeded` / `failed` / `manual_review`）、`ToolReconcileResult`、`ApprovalView` 等不可变标准库 DTO。
  - `contracts/run.py`：扩展 `ScenarioRunContext` 增加 `lease: LeaseToken | None = None`；扩展 `ApprovalDraft` / `ScenarioOutcome` / `TransitionCommand` 支持显式携带旧审批失效信息（`invalidated_approval_id: str | None = None`、`invalidated_approval_status: Literal["invalidated", "expired"] = "invalidated"`）。
  - `contracts/ports/runstore.py`：为 `OperationLedgerPort` 定义强类型 `get_operation` / `reserve_once` / `update_status` 协议；为 `ApprovalStorePort` / `RunStorePort` 扩展 `get_approval` 与 `list_approvals` 审批查询协议。
- **L6 基础设施适配器（`backend/src/nexa/l6_adapters/`，仅 import `nexa.contracts`）**：
  - 新增 `l6_adapters/repositories/operation_ledger_repo.py`（`PostgresOperationLedgerRepository`）实现 `OperationLedgerPort`。
  - 新增 `l6_adapters/connectors/` 示例可注入故障 `BizWritePort` 适配器（覆盖正常成功、受理后本地宕机/结果未知、明确失败、`indeterminate` 四类行为，带调用计数与故障注入钩子）。
  - 扩展 `l6_adapters/repositories/run_repo.py`：`acquire_lease` 放行 `reconciling` 状态；`commit_transition` 同事务原子失效旧审批并写事件；实现 `get_approval` / `list_approvals` 查询（结合 `runtime.run_events` 回填 `interrupt_id` / `reason` 与 `runtime.runs` 当前 `status` / `state_version`，零 DDL）。
- **L4 共享能力层（`backend/src/nexa/l4_capabilities/`）**：
  - 新增 `l4_capabilities/biz/commands/` 受控业务写命令模块，封装对 `BizWritePort.send` 与 `BizWritePort.lookup` 的唯一调用出口。
  - 扩展 `l4_capabilities/tools/`：`ToolRegistry` 支持注册写工具及绑定写命令；新增最小演示写工具 `biz_create_ticket@1` 注册工厂；升级 `ToolExecutor` 实现写路径 `execute()` 与 `reconcile()`（含 `offline_replay` 禁写/禁查单、JSON Schema strict 校验、X1 二次授权、`approval_policy` 核对、`reserve_once`、外部调用后独立持久化结果、超时/未知异常标 `unknown`）。
- **L2 平台应用层（`backend/src/nexa/l2_application/execution/`）**：
  - 扩展 `RunService`：`_prepare_transition` 向 `ScenarioRunContext` 透传 `LeaseToken`，为 `outcome.kind in ("continue", "reconcile")` 同事务入队下一步 `nexa.advance_run`，并透传旧审批失效参数到 `TransitionCommand`；新增审批查询方法 `get_approval` / `list_approvals`；在 `submit_approval_decision` 强制执行职责分离不变量（禁止自审批）并记录审计。
- **L3 场景编排层（`backend/src/nexa/l3_scenarios/`）**：
  - 扩展 `langgraph_bridge.py` 与 `kernel/hitl.py`：支持桥接 `ScenarioOutcome(kind="reconcile")`、`ScenarioOutcome(kind="manual_review")` 及重审批中断携带的旧审批失效元数据，同时**保持边界 `ResumeSignal` / `interrupt_id` 不匹配判 `failed` 的既有行为**。
  - 在 `l3_scenarios/catalog/business_ops/` 实现严格拆分为「规划节点（`plan_write`）」与「执行/对账节点（`execute_write`）」的双节点业务办理场景。
- **X1 安全治理与 L1 HTTP 接口（`backend/src/nexa/x1_governance/`、`backend/src/nexa/l1_interface/http/`、`backend/src/api/admin/`）**：
  - X1 `roles.py` 与 `policy/engine.py` 新增 `approvals:read` / `approvals:decide` scopes、`not_owner` 条件及对内置 `v1-default` 策略的零 DDL 兼容支持。
  - 新增 `l1_interface/http/approvals.py`，提供审批列表查询、审批详情查询与审批决策提交端点，挂载到根路径与 `/api` 双前缀，并在 `api/admin/routers/__init__.py` 的 `ROUTE_POLICIES` 完整登记。
  - `composition/container.py` 与 `composition/wiring.py` 完成 `OperationLedgerPort`、示例写连接器、写工具、`business_ops` 场景装配，同时保证 `offline_replay` 装配下严禁注入任何生产或可写连接器与写账本。
- **测试（`backend/tests/unit/`、`backend/tests/integration/`）**：
  - 覆盖契约、L6 单短事务 `reserve_once` 并发与 fencing 隔离、L4 写路径与四态对账、黄金反例 ① 与 ② 真 PG 集成测试、X1 审批授权/防自审批与 L1 审批接口全链路端到端测试。

### 不做什么

- **零 DDL 变更**：不新增 Alembic 迁移文件，不创建或修改任何表、列、主键、外键、CHECK 约束或索引（复用现有 `runtime.approvals`、`runtime.operation_ledger`、`runtime.run_events` 与 `runtime.runs` 结构，`alembic_head()` 维持 `"0005"`）。
- 不引入独立异步对账队列或自动 Saga 补偿框架（遵循 v1「取消不等同于撤销」原则）。
- 不接入真实外部 ERP / 工单系统或真实第三方模型供应商 API（所有测试在离线本地 + 临时真 PG 下运行，`pytest -m model` 默认不跑）。
- 不改动 `frontend/` 下的任何前端代码（无页面、组件、样式或交互改动）。
- 不引入真实 MCP Server 传输适配与二期 Secret Broker / DLP 引擎（留待后续需求）。
- 不删除或重建 `ingest_bge_m3_1024` 中的任何既有数据。

## 已确认的 6 项 Intake 决策（硬性约束）

以下 6 项决策已在 Intake 阶段由用户按推荐默认口径全部确认，作为本规格与后续设计、实现、评审、验收的硬性约束：

1. **审批人授权与职责分离**：X1 新增 `approvals:read` 与 `approvals:decide` action/scope；默认仅 `admin` 可 `decide` 且强制职责分离（`actor_id != run.principal_id`，禁止自审批）；审批查询仅限 run owner 或 `admin` 可见。
2. **`RECONCILING` 的驱动与收敛**：L2 为 `RECONCILING` 状态同事务入队并在 `PostgresRunRepository.acquire_lease` 放行租约领取；由 L3 `business_ops` 恢复/执行节点调用 L4 `ToolExecutor.reconcile()`（严守 `l2-no-direct-write-commands`）；四态到 `RunStatus` 映射为 `succeeded` 复用结果继续/成功，`failed` 与 `definitely_not_accepted` 转 `failed`，`indeterminate` 或 `supports_lookup=false` 转终态 `manual_review`。
3. **租约 / `fencing_token` 与 `OperationLedgerPort` 契约**：扩展 `ScenarioRunContext` 与 `ToolExecutor` 传入 `LeaseToken`；定义 `OperationLedgerPort.reserve_once` 强类型结果 DTO（`NEW` / `REUSE` / `RECONCILE` 及冲突/已终态处理）；明确 `approval_policy`（`never` / `always` / `policy_driven`）与单短事务内「验租约 + fencing + 核对审批绑定字段 CAS `approved -> consumed` + 插入 `in_flight`」后释放 DB 连接再外部调用。
4. **黄金反例 ① 的重审批流转**：载荷不符（改参/改目标/换 `operation_id`/过期）抛 `ApprovalMismatch`（不消费原审批），L2 在 `commit_transition` 同事务内将旧审批置 `invalidated`（过期置 `expired`）、落盘新审批并保持 `WAITING_APPROVAL`；明确重规划后新 `WritePlan` 的 `logical_step` / `operation_id` 修订约定（避免撞 `UNIQUE(tenant_id, run_id, logical_step)`）；边界 `ResumeSignal` / `interrupt_id` 不匹配维持现有 `LangGraphScenarioBridge` 判 `failed`。
5. **`business_ops` 与示例写连接器契约**：明确最小演示写工具 `biz_create_ticket@1` 的完整规格、场景输入/输出 payload，以及支持 4 类故障注入行为的示例 `BizWritePort` 适配器供单测与集成测试复用。
6. **3 个串行 PR 拆分与零 DDL**：PR1（契约 + L6 账本/连接器 + L4 写路径与对账）→ PR2（L2 状态机 + L3 `business_ops` 与黄金反例 ①② 集成测试）→ PR3（X1 审批策略 + L1 审批接口与端到端测试），全程零 DDL 变更。

## 功能与行为规格

### 1. 共享契约与端口规格（`backend/src/nexa/contracts/`）

> 架构红线：`nexa/contracts/` 零框架与驱动依赖；L3 严禁导入 `nexa.contracts.ports.connector_write`，因此 L3 与 L4 之间传递的结果 DTO 必须全部定义在 `contracts/tool.py` 与 `contracts/run.py` 中，**不得暴露 `WriteLookupStatus`**。

#### 1.1 `contracts/tool.py` 新增 DTO
- `ReserveDecision(StrEnum)`：`NEW = "new"`、`REUSE = "reuse"`、`RECONCILE = "reconcile"`。
- `ReserveOperationRequest`（frozen dataclass）：
  - 字段：`tenant_id: str`、`run_id: str`、`operation_id: str`、`logical_step: str`、`tool_name: str`、`tool_version: str`、`target_resource: str`、`canonical_args_hash: str`、`principal_id: str`、`lease_owner: str`、`fencing_token: int`、`require_approval: bool`、`approval_id: str | None = None`。
- `ReserveOperationResult`（frozen dataclass）：
  - 字段：`decision: ReserveDecision`、`operation: OperationRecord`、`consumed_approval_id: str | None = None`。
- `ToolWriteStatus(StrEnum)`：`EXECUTED = "executed"`、`REUSED = "reused"`、`RECONCILE_REQUIRED = "reconcile_required"`、`MANUAL_REVIEW = "manual_review"`。
- `ToolWriteResult`（frozen dataclass）：
  - 字段：`status: ToolWriteStatus`、`operation_id: str`、`logical_step: str`、`tool_name: str`、`tool_version: str`、`target_resource: str`、`result_payload: Mapping[str, Any] | None = None`、`provider_ref: str | None = None`、`reason: str | None = None`。
- `ReconcileDecision(StrEnum)`：`SUCCEEDED = "succeeded"`、`FAILED = "failed"`、`MANUAL_REVIEW = "manual_review"`。
- `ToolReconcileResult`（frozen dataclass）：
  - 字段：`decision: ReconcileDecision`、`operation_id: str`、`provider_ref: str | None = None`、`result_payload: Mapping[str, Any] | None = None`、`reason: str | None = None`。
- `ApprovalView`（frozen dataclass，用于审批查询，兼容 `runtime.approvals` 零 DDL）：
  - 字段：`approval: ApprovalRecord`、`interrupt_id: str | None`、`reason: str | None`、`run_status: RunStatus`、`run_state_version: int`、`created_at: datetime | None = None`、`updated_at: datetime | None = None`。

#### 1.2 `contracts/run.py` 扩展
- `ScenarioRunContext` 新增默认可选字段：`lease: LeaseToken | None = None`（`live`/`resume` 模式由 `RunService` 传入当前活跃租约；`offline_replay` 与存量无租约单测默认 `None`）。
- `ApprovalDraft` 新增默认可选字段：
  - `supersedes_approval_id: str | None = None`（触发重审批时显式指明被取代的旧审批 ID）；
  - `supersedes_status: Literal["invalidated", "expired"] = "invalidated"`（旧审批目标状态：过期置 `"expired"`，载荷不符置 `"invalidated"`）。
- `ScenarioOutcome` 与 `TransitionCommand` 新增默认可选字段：
  - `invalidated_approval_id: str | None = None`；
  - `invalidated_approval_status: Literal["invalidated", "expired"] = "invalidated"`。

#### 1.3 `contracts/ports/runstore.py` 端口签名
- `OperationLedgerPort`：
  - `async def get_operation(self, tenant_id: str, operation_id: str) -> OperationRecord | None: ...`
  - `async def reserve_once(self, req: ReserveOperationRequest) -> ReserveOperationResult: ...`
  - `async def update_status(self, *, tenant_id: str, operation_id: str, lease_owner: str, fencing_token: int, expected_statuses: tuple[str, ...], next_status: Literal["in_flight", "succeeded", "failed", "unknown", "manual_review"], provider_ref: str | None = None, result_payload: Mapping[str, Any] | None = None) -> OperationRecord: ...`
- `ApprovalStorePort` 与 `RunStorePort` 新增审批只读查询方法：
  - `async def get_approval(self, tenant_id: str, approval_id: str) -> ApprovalView | None: ...`
  - `async def list_approvals(self, tenant_id: str, *, run_id: str | None = None, principal_id: str | None = None, status: str | None = None, limit: int = 50, offset: int = 0) -> tuple[tuple[ApprovalView, ...], int]: ...`

---

### 2. L6 账本仓储与可注入故障写连接器（`backend/src/nexa/l6_adapters/`）

#### 2.1 `PostgresOperationLedgerRepository`（`l6_adapters/repositories/operation_ledger_repo.py`）
实现 `OperationLedgerPort`，复用现有 `runtime.operation_ledger`、`runtime.approvals`、`runtime.runs` 表（零 DDL），支持 `read_only: bool = False`（供 `offline_replay` 装配只读查账本，在 `read_only=True` 下调用 `reserve_once` 或 `update_status` 必抛 `ReplayBlocked`）。

1. **`get_operation(tenant_id, operation_id)`**：按主键 `(tenant_id, operation_id)` 查询并返回 `OperationRecord | None`。
2. **`reserve_once(req: ReserveOperationRequest)`**（**单短 psycopg 事务内完成，COMMIT 释放连接后再由 L4 调用外部写**）：
   - **Step 1 · 先查账本（`FOR UPDATE`）**：按 `(tenant_id, operation_id)` 查询 `runtime.operation_ledger`。
     - 若已存在记录 `existing`：
       - 核对归属与载荷一致性：`existing.run_id == req.run_id`、`existing.logical_step == req.logical_step`、`existing.tool_name == req.tool_name`、`existing.tool_version == req.tool_version`、`existing.target_resource == req.target_resource`、`existing.canonical_args_hash == req.canonical_args_hash`。**任一不符**则立即回滚并抛 `ApprovalMismatch`（`detail={"reason": "operation_id_payload_conflict", "operation_id": req.operation_id}`），阻断跨 run 或改参复用旧 `operation_id`。
       - 按 `existing.status` 判定：
         - `"succeeded"` → 返回 `ReserveOperationResult(ReserveDecision.REUSE, existing)`；
         - `"intent"` / `"in_flight"` / `"unknown"` / `"manual_review"` → 返回 `ReserveOperationResult(ReserveDecision.RECONCILE, existing)`（严禁再次发送外部写）；
         - `"failed"` → 抛 `VersionConflict("operation already failed", detail={"operation_id": req.operation_id, "status": "failed"})`（已终态失败的 `operation_id` 禁止静默重跑）。
   - **Step 2 · 账本无记录时：校验租约与 Fencing Token**：
     - 查询 `runtime.runs`（`WHERE tenant_id=%s AND run_id=%s FOR SHARE`）并计算 `lease_valid = (lease_until > clock_timestamp())`；
     - 若记录不存在、`status != 'running'`、`not lease_valid`、`lease_owner != req.lease_owner` 或 `fencing_token != req.fencing_token` → 回滚并抛 `StaleLease("stale lease or fencing token")`。
   - **Step 3 · 审批载荷逐项核对与原子 CAS `approved -> consumed`**：
     - 当 `req.require_approval` 为 `True` 时：
       - 审批查询键：若 `req.approval_id` 非空，按 `(tenant_id, approval_id)` 锁行查询 `runtime.approvals ... FOR UPDATE`；若 `req.approval_id` 为空，按 `(tenant_id, run_id, operation_id)` 查询最新 `status='approved'` 行（`ORDER BY created_at DESC LIMIT 1 FOR UPDATE`）。
       - **逐项核对全部 8 项强绑定与有效性条件**：
         1. 记录存在且 `approval.tenant_id == req.tenant_id`；
         2. `approval.run_id == req.run_id`；
         3. `approval.principal_id == req.principal_id` 且与 `run.principal_id` 一致；
         4. `approval.tool_name == req.tool_name` 且 `approval.tool_version == req.tool_version`；
         5. `approval.target_resource == req.target_resource`；
         6. `approval.canonical_args_hash == req.canonical_args_hash`；
         7. `approval.operation_id == req.operation_id`（防同一批准换 `operation_id` 重放）；
         8. `approval.status == "approved"` 且 `approval.expires_at > clock_timestamp()`。
       - **任一项不符**：**不修改、不消费原审批**，回滚事务并抛出 `ApprovalMismatch`，`detail` 必须包含结构化 `reason`（`"approval_not_found"` / `"approval_expired"` / `"approval_not_approved"` / `"principal_mismatch"` / `"tool_mismatch"` / `"target_resource_mismatch"` / `"args_hash_mismatch"` / `"operation_id_mismatch"`）及 `approval_id`。
       - **全部相符**：在同一事务内执行原子 CAS：
         ```sql
         UPDATE runtime.approvals
            SET status = 'consumed', updated_at = clock_timestamp()
          WHERE tenant_id = %s AND approval_id = %s AND run_id = %s
            AND status = 'approved' AND expires_at > clock_timestamp()
         ```
         若 `rowcount != 1`，回滚并抛 `ApprovalMismatch`（`detail={"reason": "approval_cas_failed", "approval_id": ...}`）。
   - **Step 4 · 唯一插入 `in_flight` 账本记录**：
     - 在同一事务内插入 `runtime.operation_ledger(..., status='in_flight', approval_id=consumed_approval_id, fencing_token=req.fencing_token)`；
     - 若触发 `UniqueViolation`：
       - 若为 `(tenant_id, operation_id)` 并发竞态，在事务外/新只读事务重查该 `operation_id`（核对绑定一致后按 `REUSE`/`RECONCILE` 返回，不一致则抛 `ApprovalMismatch`）；
       - 若为 `UNIQUE(tenant_id, run_id, logical_step)` 冲突（同一逻辑步骤已有不同 `operation_id`），事务回滚（自动还原审批 CAS）并抛 `VersionConflict("logical_step already reserved")`；
     - 事务 `COMMIT` 释放连接后，返回 `ReserveOperationResult(ReserveDecision.NEW, inserted, consumed_approval_id=consumed_approval_id)`。
3. **`update_status(...)`**（独立短事务持久化外部调用结果或对账收敛状态）：
   - 锁定 `runtime.runs` 校验当前活跃租约（`status='running' AND lease_owner=%s AND fencing_token=%s AND lease_until > clock_timestamp()`），失租或旧 `fencing_token` 一律抛 `StaleLease`（阻止旧 Worker 覆盖新 Worker 的对账结果）；
   - 条件更新 `runtime.operation_ledger`：`WHERE tenant_id=%s AND operation_id=%s AND status = ANY(%s) AND fencing_token <= %s`，将 `status`、`fencing_token`、`provider_ref`、`result_payload`、`updated_at` 原子落盘（`rowcount != 1` 抛 `VersionConflict`）。

#### 2.2 可注入故障示例 `BizWritePort` 适配器（`l6_adapters/connectors/`）
新增 `FaultInjectableTicketConnector`（或 `DemoTicketWriteConnector`，位于 `l6_adapters/connectors/demo_ticket_write.py`），实现 `BizWritePort`（`is_production = False`），专用于演示与单测/集成测试复用：
- 内部按 `operation_id` 维护去重记录与调用计数（`send_calls: list[...]`、`lookup_calls: list[...]`，暴露 `send_count` / `lookup_count` 方便断言）。
- 支持通过构造参数或测试注入方法 `configure_operation(operation_id, mode, ...)` / 默认 `default_mode` 配置 **4 类行为模式**：
  1. **`succeed`**（正常成功）：按 `operation_id` 幂等生成工单（`ticket_id = f"TKT-{...}"`），返回符合 `biz_create_ticket` `output_schema` 的结果；`lookup` 返回 `WriteLookupResult(WriteLookupStatus.SUCCEEDED, provider_ref=ticket_id, result_payload=...)`。
  2. **`accepted_then_unknown`**（受理后本地宕机/结果未知）：外部系统已真实受理并落盘成功结果（`send_count += 1`），随后触发配置的故障（抛出 `TimeoutError` / `ConnectionError`，或执行注入的 `on_after_accept` 回调模拟 Worker 崩溃）；后续 `lookup(ctx, operation_id)` 默认返回 `WriteLookupResult(WriteLookupStatus.SUCCEEDED, ...)`（亦可由 `lookup_override` 指定为 `FAILED` / `DEFINITELY_NOT_ACCEPTED` / `INDETERMINATE` 以测试全部四态）。
  3. **`failed`**（明确失败）：`send` 抛出明确失败异常（可区分 `lookup` 返回 `WriteLookupStatus.FAILED` 或 `WriteLookupStatus.DEFINITELY_NOT_ACCEPTED`）。
  4. **`indeterminate`**（结果不可判定）：`send` 模拟网络超时/未知错误，后续 `lookup(ctx, operation_id)` 返回 `WriteLookupResult(WriteLookupStatus.INDETERMINATE)`。
- `composition/wiring.py` 在 `role="offline_replay"` 下仍强制装配 `ReplayBlockedWritePort`，且 `_binds_live_writes` 检查必须将 `FaultInjectableTicketConnector` 及可写 `PostgresOperationLedgerRepository` 识别为禁绑定写依赖（注入 `offline_replay` 时抛 `ReplayBlocked`）。

---

### 3. L4 写工具执行链、审批策略与四态对账（`backend/src/nexa/l4_capabilities/`）

#### 3.1 唯一写路径与受控命令封装（`l4_capabilities/biz/commands/`）
- 在 `l4_capabilities/biz/commands/tickets.py` 定义 `TicketWriteCommand`（或通用 `BizWriteCommand` 协议 + `CreateTicketCommand`），仅由 `l4_capabilities/biz/commands/` 导入 `BizWritePort`、`WriteLookupResult`、`WriteLookupStatus`：
  - `send(ctx, operation_id, target_resource, payload) -> Mapping[str, Any]`
  - `lookup(ctx, operation_id) -> WriteLookupResult`
- `l4_capabilities/tools/builtin.py`（或 `write_tools.py`）提供 `register_business_write_tools(registry: ToolRegistry, biz_write: BizWritePort | None)`，将最小演示写工具注册为经 `TicketWriteCommand` 路由的受控写工具：
  - **名称**：`biz_create_ticket`
  - **版本**：`"1"`
  - **`effect`**：`"write"`
  - **`required_scopes`**：`("biz:ticket:write",)`
  - **`approval_policy`**：`"always"`
  - **`supports_idempotency`**：`True`
  - **`supports_lookup`**：`True`
  - **`target_resource` 规范格式**：`^ticket:[a-z0-9][a-z0-9_-]{0,63}$`（即 `f"ticket:{project_key}"`，且 `target_resource` 后缀必须与参数 `project_key` 一致，否则拒绝执行）
  - **`input_schema`**（JSON Schema strict，`additionalProperties: False`）：
    - `project_key`: `{"type": "string", "pattern": "^[a-z0-9][a-z0-9_-]{0,63}$"}`（必填）
    - `title`: `{"type": "string", "minLength": 1, "maxLength": 200}`（必填）
    - `description`: `{"type": "string", "maxLength": 2000}`（可选）
    - `priority`: `{"type": "string", "enum": ["low", "medium", "high", "urgent"]}`（必填）
  - **`output_schema`**（JSON Schema strict，`additionalProperties: False`）：
    - `ticket_id`: `{"type": "string", "minLength": 1}`（必填）
    - `operation_id`: `{"type": "string", "minLength": 1}`（必填）
    - `project_key`: `{"type": "string", "minLength": 1}`（必填）
    - `status`: `{"type": "string", "enum": ["created"]}`（必填）

#### 3.2 `ToolExecutor.execute()` 固定执行链（兼容现有只读路径 + 落地写路径）
- 构造函数：`ToolExecutor(registry: ToolRegistry, policy: PolicyEnginePort, audit: AuditService, *, operation_ledger: OperationLedgerPort | None = None)`（`operation_ledger` 默认 `None` 保持现有单测向后兼容）。
- **只读工具（`spec.effect == "read"`）**：完全保留现有 4 道门禁、handler 执行与防取消审计逻辑，零破坏。
- **写工具（`spec.effect == "write"`）**（新增关键字参数 `mode="live"`, `write_plan: WritePlan | None = None`, `approval_id: str | None = None`, `lease: LeaseToken | None = None`）：
  1. **离线回放禁写门禁（最高优先级）**：若 `mode == "offline_replay"`：
     - 校验 `write_plan` 非空，计算 `args_hash = canonical_digest(args)`；
     - 若 `operation_ledger` 可用，**仅调用只读 `get_operation(ctx.tenant_id, write_plan.operation_id)`**，且校验 `record.run_id == write_plan_run_id`（若有）、`record.canonical_args_hash == args_hash`、`record.tool_name == spec.name`、`record.tool_version == spec.version`、`record.target_resource == write_plan.target_resource`；
     - 仅当历史账本存在且 `status == "succeeded"` 且 `result_payload is not None` 时，返回 `ToolWriteResult(status=ToolWriteStatus.REUSED, ..., result_payload=record.result_payload)`；
     - 缺失记录或未成功，一律抛出 `ReplayBlocked("offline replay forbids external write execution")`；**严禁调用 `reserve_once`、`BizWritePort.send` 或 `BizWritePort.lookup`**。
  2. **参数 Schema 与计划完整性校验**：
     - 校验 `operation_ledger` 与写命令通道已装配（未装配写通道时抛 `ToolExecutionForbiddenError`）；
     - 校验 `write_plan` 与 `lease` 非空（缺失抛 `ToolExecutionForbiddenError`），且 `write_plan.tool_name == spec.name`、`write_plan.tool_version == spec.version`、`write_plan.target_resource` 非空（且与 `target_resource` 参数一致）；
     - 执行 `input_schema`（JSON Schema strict）与可选 Pydantic `args_model` 校验（失败抛 `ToolArgumentsValidationError` 并记 `denied` 审计）；对 `biz_create_ticket` 额外校验 `target_resource == f"ticket:{args['project_key']}"`（不符抛 `ToolArgumentsValidationError`）。
  3. **X1 实时二次授权**：
     - 调用 `policy.authorize(ctx, action=f"tool:execute:{spec.name}", resource=write_plan.target_resource, attrs={"tool_name": spec.name, "tool_version": spec.version, "effect": "write", "required_scopes": list(spec.required_scopes), "target_tenant_id": ctx.tenant_id, "target_resource": write_plan.target_resource, "operation_id": write_plan.operation_id})`；
     - 未通过 → 记 `denied` 审计并抛 `AuthorizationError`。
  4. **`approval_policy` 判定规则**：
     - `"never"` → `require_approval = False`；
     - `"always"` → `require_approval = True`；
     - `"policy_driven"` → 调用 `policy.authorize(ctx, action=f"tool:skip_approval:{spec.name}", resource=write_plan.target_resource, attrs={...})`；**默认 fail-closed（返回 `False` 时 `require_approval = True`）**，仅当租户策略显式放行 `tool:skip_approval:<tool>` 时才免审批（`require_approval = False`）。
  5. **单短事务 `reserve_once`（释放 DB 连接前绝不发起外部写）**：
     - 构造 `ReserveOperationRequest` 调用 `await operation_ledger.reserve_once(req)`：
       - 若抛 `ApprovalMismatch` / `StaleLease` / `VersionConflict` → 写入 `denied` 审计（含 `reason`、`operation_id`、`approval_id`）并原样上抛（不调用外部写）；
       - 若返回 `ReserveDecision.REUSE` → 写入 `ok` 审计（`reused=True`），返回 `ToolWriteResult(status=ToolWriteStatus.REUSED, ..., result_payload=res.operation.result_payload, provider_ref=res.operation.provider_ref)`，**零外部写调用**；
       - 若返回 `ReserveDecision.RECONCILE` →
         - 若 `res.operation.status == "manual_review"` → 返回 `ToolWriteResult(status=ToolWriteStatus.MANUAL_REVIEW, ..., reason="already_manual_review")`；
         - 否则（`intent` / `in_flight` / `unknown`）→ 返回 `ToolWriteResult(status=ToolWriteStatus.RECONCILE_REQUIRED, ..., reason=f"existing_{res.operation.status}")`，**严禁再次调用 `BizWritePort.send()`**。
  6. **唯一胜者（`ReserveDecision.NEW`）执行外部写并独立持久化结果**：
     - 此时 `reserve_once` 短事务已 `COMMIT` 释放数据库连接；
     - 经 `L4_BIZ(commands) → BizWritePort.send(ctx, write_plan.operation_id, write_plan.target_resource, args)` 发起外部写；
     - 若外部写成功返回 `result_payload`：调用 `operation_ledger.update_status(..., expected_statuses=("in_flight",), next_status="succeeded", provider_ref=..., result_payload=result_payload)`，记 `ok` 审计，返回 `ToolWriteResult(status=ToolWriteStatus.EXECUTED, ..., result_payload=result_payload)`；
     - 若外部写抛出网络超时/断连或未知异常（结果未知）：**严禁标为 `failed`**，尽力调用 `operation_ledger.update_status(..., expected_statuses=("in_flight",), next_status="unknown")`（若因崩溃未执行，账本仍保留 `in_flight`），记 `error` 审计，返回 `ToolWriteResult(status=ToolWriteStatus.RECONCILE_REQUIRED, ..., reason="write_outcome_unknown")` 引导上层进入 `RECONCILING` 查单对账。

#### 3.3 `ToolExecutor.reconcile()` 四态查单收敛
- 签名：`async def reconcile(self, ctx: SecurityContext, tool_name: str, operation_id: str, *, lease: LeaseToken | None, mode: Literal["live", "resume", "offline_replay"] = "resume") -> ToolReconcileResult`
- 执行步骤：
  1. 若 `mode == "offline_replay"` → 立即抛出 `ReplayBlocked("offline replay forbids production lookup")`；
  2. 校验 `lease` 非空与 `operation_ledger` 可用，查 `tool = self._registry.get(tool_name)`（必须是 `effect == "write"`）及 `op = await operation_ledger.get_operation(ctx.tenant_id, operation_id)`（不存在抛 `ResourceNotFoundError`；`op.run_id != lease.run_id` 或 `op.tool_name != tool_name` 抛 `VersionConflict`）；
  3. **已终态幂等短路（不重复调 `lookup`）**：
     - `op.status == "succeeded"` → 返回 `ToolReconcileResult(ReconcileDecision.SUCCEEDED, operation_id, provider_ref=op.provider_ref, result_payload=op.result_payload, reason="already_succeeded")`；
     - `op.status == "failed"` → 返回 `ToolReconcileResult(ReconcileDecision.FAILED, operation_id, provider_ref=op.provider_ref, result_payload=op.result_payload, reason="already_failed")`；
     - `op.status == "manual_review"` → 返回 `ToolReconcileResult(ReconcileDecision.MANUAL_REVIEW, operation_id, reason="already_manual_review")`；
  4. **不支持查单（`spec.supports_lookup is False`）**：
     - 不调用 `BizWritePort.lookup`，直接调 `operation_ledger.update_status(..., expected_statuses=("intent", "in_flight", "unknown"), next_status="manual_review")` 并记审计，返回 `ToolReconcileResult(ReconcileDecision.MANUAL_REVIEW, operation_id, reason="lookup_unsupported")`；
  5. **支持查单（`spec.supports_lookup is True`）**：
     - 调用 `L4_BIZ(commands) → BizWritePort.lookup(ctx, operation_id)`，在 L4 内部将 `WriteLookupStatus` 四态精确收敛到账本状态与 `ReconcileDecision`：

| `BizWritePort.lookup()` 返回状态 | `operation_ledger` 更新目标状态 | `ToolReconcileResult.decision` | L3 产出 `ScenarioOutcome.kind` | L2 目标 `RunStatus` |
|---|---|---|---|---|
| `succeeded` | `succeeded`（落盘 `provider_ref` + `result_payload`） | `ReconcileDecision.SUCCEEDED` | `"succeeded"`（复用结果） | `RunStatus.SUCCEEDED` |
| `failed` | `failed`（落盘 `provider_ref` + `result_payload`） | `ReconcileDecision.FAILED` | `"failed"`（`error_code="write_operation_failed"`） | `RunStatus.FAILED` |
| `definitely_not_accepted` | `failed`（严禁盲重试或换 `operation_id` 重试） | `ReconcileDecision.FAILED` | `"failed"`（`error_code="write_not_accepted"`） | `RunStatus.FAILED` |
| `indeterminate`（或 `lookup` 调用抛未知异常） | `manual_review` | `ReconcileDecision.MANUAL_REVIEW` | `"manual_review"`（`error_code="manual_review_required"`） | `RunStatus.MANUAL_REVIEW`（终态） |
| `supports_lookup == False`（不调 `lookup`） | `manual_review` | `ReconcileDecision.MANUAL_REVIEW` | `"manual_review"`（`error_code="lookup_unsupported"`） | `RunStatus.MANUAL_REVIEW`（终态） |

---

### 4. L2 状态机扩展与 L3 `business_ops` 双节点场景（黄金反例 ①②）

#### 4.1 L2 `RunService` 与 `PostgresRunRepository` 扩展
1. **`RECONCILING` 自动驱动与租约放行**：
   - `RunService._prepare_transition`：
     - 构造 `lease = LeaseToken(run.tenant_id, run.run_id, owner_id, run.fencing_token, run.state_version, run.lease_until)` 传入 `ScenarioRunContext(..., lease=lease)`；
     - 当 `outcome.kind in ("continue", "reconcile")` 时，均设置 `next_job = _advance_job(tenant_id, run_id, run.state_version + 1)`；
     - 严守 `l2-no-direct-write-commands` 门禁：L2 不导入也不调用 L4 `ToolExecutor`，仅通过状态推进 + 同事务入队把控制权交还给下一轮 Worker 调度 L3 场景恢复对账。
   - `PostgresRunRepository.acquire_lease`：
     - `WHERE` 条件由 `status='queued'` 扩展为 `status IN ('queued', 'reconciling')`（同时保留 `lease_until IS NULL OR lease_until <= clock_timestamp()` 与 `expected_state_version` 校验，以及过期 `status='running'` 接管逻辑）。
2. **黄金反例 ① 旧审批原子失效（`commit_transition` 同事务）**：
   - `RunService._prepare_transition` 将 `outcome.invalidated_approval_id` 与 `outcome.invalidated_approval_status` 透传到 `TransitionCommand`；
   - `PostgresRunRepository.commit_transition` 在同一个 psycopg 事务内：
     - 若 `cmd.invalidated_approval_id` 非空：
       - 仅当 `cmd.next_status == RunStatus.WAITING_APPROVAL` 且新 `cmd.approval_draft is not None` 时允许执行（或显式重审批流转）；
       - 执行条件更新：
         ```sql
         UPDATE runtime.approvals
            SET status = %s, updated_at = clock_timestamp()
          WHERE tenant_id = %s AND approval_id = %s AND run_id = %s
            AND status IN ('pending', 'approved')
         ```
         其中状态值只能是 `'invalidated'`（载荷不符：改参/改目标/换 `operation_id`/版本不符）或 `'expired'`（已过 `expires_at`），并校验 `rowcount == 1`（防止误改已 `consumed`/`rejected` 记录，若 `rowcount != 1` 抛 `VersionConflict` 回滚整事务）；
       - 在同一事务内插入事件 `approval.invalidated`（若目标状态为 `expired` 则为 `approval.expired`），payload 包含 `{"approval_id": old_id, "status": target_status, "superseded_by": new_approval_id}`；
       - 插入新审批单 `runtime.approvals(approval_id=new_approval_id, status='pending', ...)` 并写入 `approval.requested` 事件，同时标记原审批的 `run_signals` 为已消费（`consumed_at`），保持 `runtime.runs.status = 'waiting_approval'`、`state_version + 1`、`checkpoint_id = new_checkpoint_id`。
3. **L2 审批查询与防自审批不变量**：
   - `RunService.get_approval(tenant_id, approval_id)` 与 `RunService.list_approvals(tenant_id, *, run_id=None, principal_id=None, status=None, limit=50, offset=0)` 委托 `run_store`；
   - `RunService.submit_approval_decision(...)` 在调用 `record_approval_decision` 前读取 `run`（或在仓储单事务锁 `runs` 行内同步校验），强制验证 **`ctx.actor_id != run.principal_id` 且 `ctx.principal_id != run.principal_id`**；若相等则抛出 `AuthorizationError("approver cannot decide own run")`，作为独立于策略规则的 L2 领域硬不变量。

#### 4.2 L3 `LangGraphScenarioBridge` 与 `business_ops` 双节点场景
1. **`LangGraphScenarioBridge` 与 `ApprovalHook` 扩展**：
   - **维持边界错误语义**：`signal is not None` 但 `checkpoint_id is None`、或 `signal.interrupt_id` 与挂起 Checkpoint 中 `pending_interrupt_ids` 不匹配、或 `signal.kind != "approval"`，**维持现有行为直接产出 `ScenarioOutcome(kind="failed", error_code="approval_mismatch")`**，绝不触发重审批。
   - **支持新中断附带旧审批失效元数据**：`ApprovalHook.approval_draft()` 兼容解析 `supersedes_approval_id` 与 `supersedes_status`（仅允许 `"invalidated"` / `"expired"`），`LangGraphScenarioBridge` 在捕获 `interrupt` 时将其回填至 `ScenarioOutcome(kind="wait_approval", approval_draft=draft, invalidated_approval_id=draft.supersedes_approval_id, invalidated_approval_status=draft.supersedes_status)`。
   - **支持非 `succeeded` 场景终态/中间态映射**：允许场景图状态输出声明 `outcome_kind`（`"reconcile"` / `"manual_review"` / `"failed"` / `"succeeded"`）及 `error_code` / `candidate_events`，由 `LangGraphScenarioBridge` 映射为对应 `ScenarioOutcome`（保留 `checkpoint_batch` 供 `RECONCILING` 恢复读取精确 Checkpoint）。
2. **`business_ops` 双节点场景（`l3_scenarios/catalog/business_ops/`）**：
   - `scene_id = "business_ops"`、`scene_version = "1"`；
   - `manifest = ScenarioManifest(state_codec_version="business-ops/1", policy_version="v1", model_route_version="no-model/1", tool_versions={"biz_create_ticket": "1"})`；
   - 场景输入 `input_payload`：
     - `tool_name: str = "biz_create_ticket"`
     - `project_key: str`（必填，匹配 `^[a-z0-9][a-z0-9_-]{0,63}$`）
     - `title: str`（必填，1–200 字符）
     - `description: str = ""`（可选，<= 2000 字符）
     - `priority: Literal["low", "medium", "high", "urgent"]`（必填）
     - `reason: str | None = None`（审批说明）
     - `expires_in_seconds: int | None = None`（可选，审批单过期秒数，默认由 L2 使用 1 小时；支持测试注入极短过期时间验证过期重审批）
   - **`logical_step` 与 `operation_id` 修订约定（防撞 `UNIQUE(tenant_id, run_id, logical_step)`）**：
     - 基准步骤名：`step_base = tool_name`（如 `"biz_create_ticket"`）；
     - 修订号 `revision` 从 `1` 开始，每次因 `ApprovalMismatch` 触发重审批时严格递增 `+1`；
     - `logical_step = f"{step_base}:rev{revision}"`（如 `biz_create_ticket:rev1`、`biz_create_ticket:rev2`）；
     - `operation_id = f"op:{run_id}:{step_base}:rev{revision}"`（稳定、可追踪、租户+Run 内唯一，重规划后必换新 `operation_id` 与新 `logical_step`，绝不复用失效的 `operation_id`，也绝不撞 `UNIQUE(tenant_id, run_id, logical_step)`）。
   - **严格拆分为 2 个 LangGraph 节点（节点名确认不与 L2 任何标识符冲突）**：
     - **节点 1：`plan_write`**：
       - 仅负责构建 `WritePlan`（计算 `canonical_args_hash`）与审批草案并调用 `interrupt(...)`；**严禁在规划节点内调用 `ToolExecutor` 或任何写端口**；
       - 审批恢复后检查恢复载荷：`decision == "rejected"` → 标记 `outcome_kind = "failed"`, `error_code = "approval_rejected"` 直接结束；`decision == "approved"` → 保存 `approval_id` 并路由到 `execute_write`（支持可选的重规划回调/测试钩子在审批后变更 `WritePlan` 参数/目标/`operation_id` 以复现黄金反例 ①）。
     - **节点 2：`execute_write`**：
       - **仅调用注入的 L4 `ToolExecutor`**（严禁导入 `biz.commands` 或 `connector_write`）：
         - 若状态中 `pending_reconcile_operation_id` 非空（处于 `RECONCILING` 恢复路径）：调用 `ToolExecutor.reconcile(ctx.security, tool_name, operation_id, lease=ctx.lease, mode=ctx.mode)`，按 `ReconcileDecision` 分别标记 `outcome_kind = "succeeded"`（复用结果）、`"failed"` 或 `"manual_review"`；
         - 否则调用 `ToolExecutor.execute(ctx.security, plan.tool_name, plan.arguments, target_resource=plan.target_resource, mode=ctx.mode, write_plan=plan, approval_id=approval_id, lease=ctx.lease)`：
           - `EXECUTED` / `REUSED` → 产出最终 `result_payload`（含 `operation_id`、`logical_step`、`tool_name`、`tool_version`、`target_resource`、`reused`、`reconciled`、`result`）并结束；
           - `RECONCILE_REQUIRED` → 将 `pending_reconcile_operation_id = plan.operation_id` 写入图状态，标记 `outcome_kind = "reconcile"` 与 `run.reconciling` 候选事件，交由 L2 原子提交 `RECONCILING` 并入队下一步恢复；
           - `MANUAL_REVIEW` → 标记 `outcome_kind = "manual_review"` 结束；
           - 捕获 `ApprovalMismatch` → 读取 `reason = (exc.detail or {}).get("reason")`，计算 `supersedes_status = "expired" if reason == "approval_expired" else "invalidated"`，记录 `supersedes_approval_id = approval_id`，递增 `revision += 1` 生成新 `logical_step` / `operation_id` 的新 `WritePlan`（基于最新待执行参数/目标），路由回 `plan_write`（或直接产出新 `interrupt`）发起重审批，由 L2 在 `commit_transition` 同事务内失效旧审批并落盘新审批、保持 `WAITING_APPROVAL`。

---

### 5. X1 审批授权、职责分离与 L1 审批 HTTP 接口

#### 5.1 X1 角色、条件与默认策略（零 DDL 兼容）
- `nexa/x1_governance/identity/roles.py`：
  - `EMPLOYEE_SCOPES` 新增 `"approvals:read"`；
  - `DEFAULT_ROLE_SCOPES["admin"]` 继承 `EMPLOYEE_SCOPES` 并新增 `"approvals:decide"`。
- `nexa/x1_governance/policy/engine.py`：
  - 策略 `conditions` 白名单新增 `"not_owner": bool`：为 `True` 时要求 `attrs.get("owner_id")` 为非空字符串且 `attrs["owner_id"] != ctx.actor_id` 且 `attrs["owner_id"] != ctx.principal_id`（拒绝自审批）。
  - 对内置默认策略 `policy.policy_version == "v1-default"`（零 DDL、不新增迁移文件）：当库中 `rules_jsonb` 尚未显式声明任何 `approvals:read` / `approvals:decide` 规则时，在内存中自动补齐内置默认 `approvals:read` / `approvals:decide` 规则与对应默认角色 scopes：
    - `employee`：`approvals:read` 允许且强制 `conditions={"owner_only": True}`（仅可见自己的 Run 审批单）；无 `approvals:decide`；
    - `admin`：`approvals:read` 允许同租户全部审批；`approvals:decide` 允许且强制 `conditions={"not_owner": True}`（禁止自审批）；
    - 显式 `deny` 规则始终最高优先级；自定义策略（`policy_version != "v1-default"` 或已显式声明 `approvals:*` 规则）完全按库中规则执行，绝不覆盖租户自定义策略。

#### 5.2 L1 审批 HTTP 路由（`backend/src/nexa/l1_interface/http/approvals.py`）
路由同时挂载在根路径与 `/api` 双前缀（经 `api/admin/routers/__init__.py` 挂载至 `run_router`，并在 `ROUTE_POLICIES` 中全部显式登记，满足 `assert_routes_classified` 与 `test_route_policies.py`）：

| 方法与路径（双前缀） | 鉴权与边界要求 | 说明 |
|---|---|---|
| `GET /approvals`<br>`GET /api/approvals` | 登录 Cookie；X1 `approvals:read` | 分页查询审批列表。Query：`run_id`（可选）、`status`（可选：`pending\|approved\|rejected\|expired\|consumed\|invalidated`）、`limit`（默认 50，1–200）、`offset`（默认 0，>= 0）。`admin` 可见同租户全部；非 `admin` 仅可见本人作为 `principal_id` 的审批（若显式过滤非本人的 `run_id`，该 run 不存在返回 `404`，存在但不属于本人返回 `403`）。 |
| `GET /approvals/{approval_id}`<br>`GET /api/approvals/{approval_id}` | 登录 Cookie；X1 `approvals:read`（`resource=f"approval:{approval_id}"`, `attrs={"target_tenant_id": ..., "owner_id": approval.principal_id, "run_id": approval.run_id}`） | 查询单条审批详情；不存在或跨租户返回 `404`；非 owner 且非 `admin` 返回 `403`。 |
| `POST /approvals/{approval_id}/decision`<br>`POST /api/approvals/{approval_id}/decision` | 登录 Cookie + CSRF + 受信任 Origin；X1 `approvals:decide`（`not_owner=True`）+ L2 防自审批不变量 | 提交审批决策（`approved` / `rejected`），推动 Run 恢复执行并写入审计日志。 |

- **审批查询响应 DTO（`ApprovalResponse`）字段**：
  `approval_id`、`run_id`、`principal_id`、`tool_name`、`tool_version`、`target_resource`、`canonical_args_hash`、`operation_id`、`status`、`interrupt_id`、`reason`、`run_status`、`run_state_version`、`expires_at`、`decided_by`、`decided_at`、`created_at`、`updated_at`。
  列表响应为 `{"items": [ApprovalResponse, ...], "total": int, "limit": int, "offset": int}`。
- **决策提交请求体（`ApprovalDecisionRequest`，`extra="forbid"`）**：
  - `decision: Literal["approved", "rejected"]`（必填）
  - `expected_state_version: int`（必填，`>= 0`）
  - `interrupt_id: str`（必填，非空可持久化字符串）
  - `comment: str | None = Field(default=None, max_length=500)`（可选）
- **决策提交响应（`ApprovalDecisionResponse`，`200 OK`）**：
  `approval_id`、`run_id`、`decision`、`run_status`（`"queued"`）、`state_version`、`last_seq`、`enqueued_job_id`。
- **HTTP 错误码契约**：
  - `401`：未登录 / Cookie 会话失效或过期；
  - `403`：缺少合法 CSRF/Origin、无 `approvals:read` / `approvals:decide` 权限、非 owner 越权查他人审批、**自审批被拒（职责分离）**；
  - `404`：审批单不存在或跨租户不可见；
  - `409`：`VersionConflict`（Run 不在 `waiting_approval`、`expected_state_version` 不一致、审批已非 `pending` / 已过期 / 已消费 / 已失效、`interrupt_id` 不匹配）；
  - `422`：请求体或 Query 参数校验失败（含未知额外字段）；
  - `503`：运行服务未初始化或 `ControlStoreUnavailableError`。

---

### 6. 3 个串行 PR 拆分与 AC 映射规划

| PR | 主题 | 核心交付范围 | 对应验收标准 |
|---|---|---|---|
| **PR1** | `contracts` + L6 `OperationLedgerRepo`/示例连接器 + L4 `ToolExecutor` 写路径与 `reconcile` | `contracts/{tool,run,ports/runstore}.py` 扩展；`l6_adapters/repositories/operation_ledger_repo.py`；`l6_adapters/connectors/demo_ticket_write.py`；`l4_capabilities/biz/commands/`；`l4_capabilities/tools/{registry,builtin,executor}.py` 写路径、`approval_policy`、`reconcile` 与 `offline_replay` 禁写；单测与临时真 PG 账本集成测试 | **AC-1**、**AC-2**、**AC-8** |
| **PR2** | L2 审批失效/`RECONCILING` 状态机 + L3 `business_ops` 双节点场景与黄金反例 ①② 集成测试 | `run_repo.py`（`acquire_lease` 放行 `reconciling`、`commit_transition` 同事务失效旧审批）；`run_service.py`（透传 `LeaseToken`、`reconcile` 自动入队、旧审批失效参数透传）；`langgraph_bridge.py` / `kernel/hitl.py` 扩展；`l3_scenarios/catalog/business_ops/` 双节点场景；`composition/{container,wiring}.py` 装配与 `offline_replay` 负测；黄金反例 ①② 临时真 PG 集成测试 | **AC-3**、**AC-4**、**AC-5**、**AC-8** |
| **PR3** | X1 审批授权/职责分离 + L1 `approvals` HTTP 路由与端到端测试 | `x1_governance/{identity/roles,policy/engine}.py`（`approvals:read` / `approvals:decide`、`not_owner`、`v1-default` 兼容）；`run_repo.py` / `run_service.py` 审批查询与 L2 防自审批硬不变量；`l1_interface/http/approvals.py`；`api/admin/routers/__init__.py` `ROUTE_POLICIES` 登记与依赖接线；X1 权限单测 + 审批 HTTP 与 `business_ops` 端到端集成测试 | **AC-6**、**AC-7**、**AC-8** |

## 验收标准

全部验收标准均可在本地离线环境 + 本机临时隔离 PostgreSQL 库（预装 `vector` 扩展，零外部供应商 API 与零本地 BGE-M3 权重依赖，`pytest -m model` 默认不跑）通过自动化命令客观判定，无 `post-merge` 项：

- **AC-1（PR1 · 契约与 `PostgresOperationLedgerRepository` 单短事务 `reserve_once` 原子性）**：在 `backend/` 下执行 `uv run pytest tests/unit/ tests/integration/` 中 `OperationLedger` 专项测试，确认：(1) 在单短事务内并发调用 `reserve_once` 竞争同一 `(tenant_id, operation_id)` 或同一 `(tenant_id, run_id, logical_step)` 时，至多 1 个调用返回 `ReserveDecision.NEW` 且原审批原子 CAS 为 `consumed`，另一竞争方按规则返回 `RECONCILE`/`REUSE` 或 `VersionConflict`，不产生双插；(2) 旧 `fencing_token` 或过期/非本 owner 租约调用 `reserve_once` 或 `update_status` 必抛 `StaleLease` 且零库变更；(3) 审批任一绑定字段（`tenant_id`、`run_id`、`principal_id`、`tool_name`、`tool_version`、`target_resource`、`canonical_args_hash`、`operation_id`）不符或审批已过期/非 `approved` 时抛 `ApprovalMismatch`（携带结构化 `detail["reason"]`），原审批不被消费且 `operation_ledger` 无新行；(4) 已存在 `succeeded` 账本返回 `REUSE`，已存在 `intent`/`in_flight`/`unknown`/`manual_review` 返回 `RECONCILE`，已存在 `failed` 抛 `VersionConflict`，同 `operation_id` 但 `run_id`/参数不符抛 `ApprovalMismatch`。
- **AC-2（PR1 · L4 `ToolExecutor` 唯一写路径、`approval_policy`、四态 `reconcile` 与 `offline_replay` 禁写）**：在 `backend/` 下执行 `uv run pytest tests/unit/test_nexa_tools.py tests/unit/ tests/integration/` 中写工具专项测试，确认：(1) 写工具 `biz_create_ticket@1` 严格按 `ToolExecutor → biz/commands → BizWritePort` 执行，未过 JSON Schema strict 校验、无 X1 实时授权或 `target_resource` 与 `project_key` 不一致时均被拒绝并写 `denied` 审计（`send_count == 0`）；(2) `approval_policy` 为 `never` 时免审批但仍写账本，`always` 时强制审批，`policy_driven` 默认 fail-closed 需审批、仅策略显式允许 `tool:skip_approval:<tool>` 时免审批；(3) 外部写超时/断连后账本标为 `unknown`（绝不标 `failed`）并返回 `RECONCILE_REQUIRED`；`ToolExecutor.reconcile()` 将 `BizWritePort.lookup()` 四态分别映射为 `SUCCEEDED`（复用结果）、`FAILED`（含 `definitely_not_accepted`，零重试）、`MANUAL_REVIEW`（`indeterminate` 或 `supports_lookup=False`），并对已终态账本幂等短路（`lookup_count == 0`）；(4) `mode="offline_replay"` 下仅允许查历史 `succeeded` 账本复用结果，缺失记录或调用 `reconcile()` 一律抛 `ReplayBlocked` 且 `send_count == 0`、`lookup_count == 0`。
- **AC-3（PR2 · L2 `RECONCILING` 状态机自动入队/租约放行与审批失效同事务提交）**：在 `backend/` 下执行 `uv run pytest tests/unit/test_run_service.py tests/integration/test_run_execution_engine.py`（及新增状态机集成测试），确认：(1) 当 L3 返回 `ScenarioOutcome(kind="reconcile")` 时，`RunService` 在 `commit_transition` 同事务内将 Run 更新为 `RunStatus.RECONCILING`、`state_version + 1` 并入队下一步 `nexa.advance_run`；(2) `PostgresRunRepository.acquire_lease` 成功领取 `reconciling` 状态的 Run（递增 `fencing_token` 并转为 `running`），同时向 `ScenarioRunContext` 传入匹配当前活跃租约的 `LeaseToken`；(3) `commit_transition` 携带 `invalidated_approval_id` 时，在同一 psycopg 事务内将旧审批由 `pending`/`approved` 置为 `invalidated`（或过期置 `expired`）、落盘新审批单、消费原 `run_signals`、写入失效与新审批事件并保持 `WAITING_APPROVAL`，若事务在 `before_commit_hook` 中断则整事务回滚、零部分落盘。
- **AC-4（PR2 · L3 `business_ops` 双节点场景与黄金反例 ① 集成测试）**：在 `backend/` 下执行 `uv run pytest tests/integration/` 中黄金反例 ① 专项测试（临时真 PG），确认：(1) `business_ops` 规划节点 `plan_write` 产出 `WritePlan`（`logical_step = biz_create_ticket:rev1`）并触发 `interrupt`，期间外部写调用 `send_count == 0`；(2) 审批单 A 批准后，分别注入「篡改参数」、「篡改 `target_resource`」、「换 `operation_id` 重放旧审批」与「审批已过期」四种异常场景，恢复至 `execute_write` 均被 L4 抛出 `ApprovalMismatch` 阻断，外部写 `send_count == 0`，旧审批 A 未被消费且由 L2 同事务置为 `invalidated`（过期场景置为 `expired`），生成修订号为 `rev2`（新 `logical_step` 与新 `operation_id`）的新审批单 B，Run 保持 `WAITING_APPROVAL`；(3) 批准新审批单 B 后恢复执行成功并转 `RunStatus.SUCCEEDED`（`send_count == 1`）；(4) 额外验证边界 `ResumeSignal` / `interrupt_id` 不匹配仍维持 `LangGraphScenarioBridge` 原行为转 `RunStatus.FAILED`（`error_code="approval_mismatch"`），以及审批 `rejected` 时转 `RunStatus.FAILED`（`error_code="approval_rejected"`, `send_count == 0`）。
- **AC-5（PR2 · 黄金反例 ② 外部写后本地宕机 → `RECONCILING` → 四态收敛集成测试）**：在 `backend/` 下执行 `uv run pytest tests/integration/` 中黄金反例 ② 专项测试（临时真 PG + `FaultInjectableTicketConnector`），确认：(1) 审批通过后 Worker 1 经 `reserve_once` 落盘 `in_flight` 并在释放 DB 连接后调用外部写成功（`send_count == 1`），随即在本地写结果/Checkpoint 前模拟进程崩溃（租约过期）；(2) Worker 2 接管租约（`fencing_token` 递增）后恢复 `execute_write`，命中已有 `in_flight`/`unknown` 记录不重发外部写（`send_count` 仍为 `1`），L2 原子提交 `RunStatus.RECONCILING` 并自动入队，下一轮由 `execute_write` 调用 `ToolExecutor.reconcile()` 执行查单（`lookup_count == 1`）；(3) 分别覆盖 `lookup` 返回四态与 `supports_lookup=False`：`succeeded` 复用历史结果完成 Run（`RunStatus.SUCCEEDED`）、`failed` 与 `definitely_not_accepted` 转 `RunStatus.FAILED`（严禁二次发送或换新 `operation_id` 重试）、`indeterminate` 与 `supports_lookup=False` 转终态 `RunStatus.MANUAL_REVIEW`；(4) 旧 Worker 1 持旧 `fencing_token` 延迟调用 `update_status` 或 `commit_transition` 必抛 `StaleLease`；(5) `offline_replay` 装配拒绝任何绑定 `FaultInjectableTicketConnector` 或可写账本的场景，回放时零生产写、零生产查单、`operation_ledger` 零变化。
- **AC-6（PR3 · X1 `approvals:read` / `approvals:decide` 授权、职责分离与 `ROUTE_POLICIES` 覆盖）**：在 `backend/` 下执行 `uv run pytest tests/unit/test_x1_policy_engine.py tests/integration/test_route_policies.py`（及新增审批鉴权测试），确认：(1) `roles.py` 与 `PolicyEngine` 支持 `approvals:read`、`approvals:decide` 与 `not_owner` 条件，在内置 `v1-default` 策略下无需迁移即可生效且不破坏自定义租户策略与显式 `deny` 优先；(2) `employee` 仅可查询本人作为 `principal_id` 的审批单，查询他人审批或提交决策均返回 `403`；(3) `admin` 可查询同租户审批并可决策他人 Run 的审批，但对自己发起的 Run 提交审批决策（自审批）同时被 X1 `not_owner` 与 L2 防自审批不变量拒绝，返回 `403` 并写入 `denied` 审计；(4) `/approvals`、`/approvals/{approval_id}`、`/approvals/{approval_id}/decision` 及其 `/api/*` 前缀全部登记在 `ROUTE_POLICIES`，未登录访问返回 `401`，缺少 CSRF 或非信任 Origin 的写请求返回 `403`。
- **AC-7（PR3 · L1 审批 HTTP 接口与 `business_ops` 端到端全链路测试）**：在 `backend/` 下执行 `uv run pytest tests/integration/` 中审批 HTTP 端到端测试（FastAPI `TestClient` + 临时真 PG + Worker），确认：(1) 员工调用 `POST /runs` 启动 `business_ops` 场景，Worker 推进至 `WAITING_APPROVAL` 后，员工调用 `GET /approvals` 与 `GET /approvals/{approval_id}` 返回完整契约字段（含 `interrupt_id`、`run_state_version`、`canonical_args_hash`、`operation_id`、`status="pending"`）；(2) 管理员（非 owner）调用 `POST /approvals/{approval_id}/decision`（`decision="approved"` + 精确 `expected_state_version` + `interrupt_id`）返回 `200`（`run_status="queued"`），重复提交或版本/中断 ID 不匹配返回 `409`，非法字段返回 `422`，跨租户或不存在审批返回 `404`；(3) Worker 消费入队任务完成外部写并推进至 `RunStatus.SUCCEEDED`，客户端经 `GET /runs/{run_id}/events`（SSE）可收到按 `seq` 递增的 `approval.requested`、`approval.decided`、`run.succeeded` 事件且数据库账本与审计日志一致。
- **AC-8（PR1 / PR2 / PR3 · 架构防腐门禁 15/15 KEPT、零 DDL 核验与全仓质量检查）**：每个 PR 合入前及最终验收时，确认：(1) `git diff --name-only origin/main -- backend/migrations/` 为空（零 DDL、零新增迁移，`alembic_head() == "0005"`），`git diff --name-only origin/main -- frontend/` 为空；(2) 在 `backend/` 下执行 `uv run ruff check . && uv run ruff format --check . && uv run lint-imports && uv run pytest` 全部退出码为 `0`，其中 `uv run lint-imports` 输出 `Contracts: 15 kept, 0 broken`（确保 `l3-no-direct-write-path`、`l2-no-direct-write-commands`、`l6-only-imports-contracts`、`no-external-drivers-outside-l6` 等全部合约保持通过，`test_l2_has_no_scenario_graph_node_names` 覆盖 `business_ops` 图节点并通过）；(3) 在 `frontend/` 下执行 `npm run lint && npm run typecheck && npm run build` 全部退出码为 `0`。

## 待确认问题

无。用户在 Intake 阶段已确认全部 5 项设计细节与 3 PR 串行拆分方案，无阻塞待确认项。
