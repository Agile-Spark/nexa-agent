risk: high

# #89 实施计划：L4 写工具执行链、审批载荷强绑定与 OperationLedger 四态对账（P0-1）

依据 [Agile-Spark/nexa-agent#89](https://github.com/Agile-Spark/nexa-agent/issues/89)、已确认规格说明书 `docs/req/89/spec.md`（commit `ee83599`，`ui: false`）以及《Nexa Agent 顶层分层架构设计规范 v1》与《Nexa Agent v1 详细设计方案》制定。全需求**零新增第三方依赖**（不改 `backend/pyproject.toml`、`backend/uv.lock` 与 `frontend/package.json`）、**零 DDL 与零迁移变更**（不改 `backend/migrations/`，`alembic_head()` 维持 `"0005"`）、**不改动 `frontend/` 下任何源码**、**不修改 `docs/req/89/spec.md`**。

---

## 一、高风险判定、风险点与缓解/回滚措施

本计划标记为 `risk: high`，原因如下：
1. **打通真实 L4 写工具执行链与操作账本**：解除 `ToolExecutor` 当前对 `spec.effect != "read"` 的硬拦截，引入单短事务 `reserve_once`（验租约/fencing + 审批载荷 8 项强绑定核对 + CAS `approved -> consumed` + 唯一插入 `in_flight`）与外部写后独立持久化，若事务边界、并发冲突或异常分类存在瑕疵，将导致双花、越权或假失败重试。
2. **扩展 L2 Run 状态机与同事务审批失效**：放行 `acquire_lease` 领取 `reconciling`、为 `reconcile` 自动入队，并在 `commit_transition` 同事务内失效旧审批并落盘新审批，直接影响运行时状态机与 Checkpoint 原子提交一致性。
3. **新增 X1 审批权限策略与 L1 对外 HTTP 接口**：新增 `approvals:read` / `approvals:decide` action/scope、`not_owner` 防自审批条件、L2 防自审批领域硬不变量及 6 个双前缀 HTTP 路由（`/approvals*` 与 `/api/approvals*`），触及授权边界与对外接口契约。

| 风险点 | 影响面 | 缓解措施 | 回滚措施 |
|---|---|---|---|
| `reserve_once` 长事务持有 DB 连接发起外部写，或并发竞争导致双发外部写/审批重复消费 | 拖垮连接池、产生外部重复写入（双花） | `reserve_once` 严格限定为单短 psycopg 事务，在 `COMMIT` 释放连接后才允许唯一 `NEW` 胜者调 `BizWritePort.send`；利用 `PK(tenant_id, operation_id)` 与 `UNIQUE(tenant_id, run_id, logical_step)` + `FOR UPDATE` + `UniqueViolation` 事务回滚重查，确保至多 1 个调用方胜出 | 回退 PR 1 即可恢复 `ToolExecutor` 仅放行只读工具的既有门禁，零库表结构残留 |
| 外部写超时/断连或崩溃被误标 `failed` 后触发重试 | 下游已受理但本地盲重试导致重复副作用 | 外部 `send()` 抛出的任何 `Exception` 一律视为结果未知：尽力标 `unknown`（绝不标 `failed`）并返回 `RECONCILE_REQUIRED`；`CancelledError`/`BaseException` 不捕获直接上抛，账本保留 `in_flight`，恢复时必走 `RECONCILING` → `reconcile()` 四态查单 | 由 AC-2 与 AC-5（黄金反例 ②）真 PG 故障注入测试把关；回退 PR 1/PR 2 无残留 |
| LangGraph 场景 `execute_write` 结束于 `END` 后，`RECONCILING` 恢复调用 `astream(None, cp_2)` 产生空转 | `RECONCILING` 轮次不重新进入 `execute_write` 调用 `reconcile()`，导致卡死或误判成功 | `LangGraphScenarioBridge.advance()` 增加可选 `resume_input` 回调：当 `signal is None and checkpoint_id is not None and not state.next` 时，用 `resume_input(state.values)` 从精确 `cp_2` 启动新图轮次；`business_ops` 通过 `START` 条件路由直达 `execute_write` 执行 `ToolExecutor.reconcile()` | 独立单测（`test_nexa_scenario_kernel.py`）与黄金反例 ② 真 PG 集成测试覆盖全四态收敛；回退 PR 2 即可 |
| X1 `v1-default` 内存兼容补齐误覆盖租户自定义策略或显式 `deny` | 租户自定义审批策略失效或权限越界 | 仅在 `policy.policy_version == "v1-default"` 且库中未显式声明审批 `allow` 规则时，在内存浅拷贝上补齐默认 `approvals:read`/`approvals:decide` 规则与角色 scopes，绝不修改库中 `rules_jsonb`、绝不弱化显式 `deny` 最高优先级；且 L2 `RunService.submit_approval_decision` 独立强制防自审批不变量 | 回退 PR 3 即可移除 L1 审批路由与 X1 审批扩展，零迁移回滚成本 |
| `offline_replay` 意外绑定演示写连接器或可写账本 | 离线回放触发外部写、查单或篡改运行库 | 纵深三层防御：① `ToolExecutor.execute/reconcile` 首步检查 `mode == "offline_replay"` 禁写禁查单；② `PostgresOperationLedgerRepository(read_only=True)` + `default_transaction_read_only=on` 连接池双重禁写；③ `wiring._binds_live_writes` 拒接 `FaultInjectableTicketConnector` 与可写 `PostgresOperationLedgerRepository` | `test_nexa_composition.py` 与 AC-5 负测把关；回退 PR 2 即可 |
| 扩展既有共享 DTO / 端口 / 容器默认值破坏存量单测 | 存量测试回归失败（如 `test_nexa_contracts.py`、`test_nexa_tools.py`、`test_nexa_composition.py`） | 所有新增字段均提供向后兼容默认值；`ToolRegistry.register` 保持兼容并新增 `register_write`；`FaultInjectableTicketConnector.lookup` 对未知 `operation_id` 返回 `DEFINITELY_NOT_ACCEPTED`（兼容现有 `test_api_placeholder_write_lookup_uses_shared_status_enum`）；每 PR 同步更新反射契约测试并跑全量 `pytest` | 每 PR 独立跑全量门禁，未绿不合入 |

---

## 二、3-PR 串行交付总览

3 个 PR 严格串行基于上一 PR 合入后的 `main` 开发、评审与合入；每个 PR 独立保持 15/15 `import-linter` 合约绿灯、零 DDL、零前端改动与全量测试通过：

| PR | 基于 | 核心交付范围 | 覆盖 AC | Issue 关联 |
|---|---|---|---|---|
| **PR 1** | `main` | `contracts/{tool,run,ports/runstore}.py` 强类型契约与端口扩展；L6 `PostgresOperationLedgerRepository` 单短事务 `reserve_once`/`update_status` 与 `FaultInjectableTicketConnector`；L4 `biz/commands/tickets.py` 唯一写出口、`ToolRegistry.register_write`、`biz_create_ticket@1`、`ToolExecutor` 写路径/`approval_policy`/四态 `reconcile`/`offline_replay` 禁写；单测与临时真 PG 账本集成测试 | **AC-1**, **AC-2**, **AC-8** | `Refs #89` |
| **PR 2** | PR 1 合入后的 `main` | L6 `run_repo.py`（`acquire_lease` 放行 `reconciling`、`commit_transition` 同事务原子失效旧审批并写事件）；L2 `run_service.py`（透传 `LeaseToken`、`reconcile` 自动入队、旧审批失效参数透传）；L3 `hitl.py`/`langgraph_bridge.py` 扩展与 `business_ops` 双节点场景；`composition/{container,wiring}.py` 装配与 `offline_replay` 负测；架构门禁更新及黄金反例 ①② 真 PG 集成测试 | **AC-3**, **AC-4**, **AC-5**, **AC-8** | `Refs #89` |
| **PR 3** | PR 2 合入后的 `main` | X1 `roles.py` / `policy/engine.py`（`approvals:read`、`approvals:decide`、`not_owner`、`v1-default` 零 DDL 兼容）；L6 `run_repo.py` 零 DDL 审批查询（`get_approval` / `list_approvals`）；L2 `run_service.py` 审批查询与防自审批硬不变量/审计；L1 `l1_interface/http/approvals.py` 3 组双前缀端点与 `ROUTE_POLICIES` 登记；X1 单测 + 路由策略与审批 HTTP 端到端集成测试 | **AC-6**, **AC-7**, **AC-8** | `Closes #89` |

---

## 三、PR 1 · 共享契约、L6 账本/示例写连接器与 L4 写路径及四态对账

### 3.1 拟新增 / 修改文件清单与实施顺序

严格按依赖自底向上顺序实施：

1. **共享契约与端口（`backend/src/nexa/contracts/`，零第三方依赖）**：
   - 修改：`backend/src/nexa/contracts/run.py`（扩展 `ScenarioRunContext`、`ApprovalDraft`、`ScenarioOutcome`、`TransitionCommand` 默认可选字段）
   - 修改：`backend/src/nexa/contracts/tool.py`（新增 `ReserveDecision`、`ReserveOperationRequest`、`ReserveOperationResult`、`ToolWriteStatus`、`ToolWriteResult`、`ReconcileDecision`、`ToolReconcileResult`、`ApprovalView`；仅从同层 `.run` 导入 `RunStatus`，无循环依赖）
   - 修改：`backend/src/nexa/contracts/ports/runstore.py`（强类型化 `OperationLedgerPort` 的 `get_operation`/`reserve_once`/`update_status`；为 `ApprovalStorePort` 与 `RunStorePort` 扩展 `get_approval`、`list_approvals`）
   - 修改：`backend/tests/unit/test_nexa_contracts.py`（同步更新上述 DTO 字段/类型/不可变性断言及 `OperationLedgerPort` / `ApprovalStorePort` / `RunStorePort` 反射签名与注解断言）
2. **L6 账本仓储与可注入故障示例连接器（`backend/src/nexa/l6_adapters/`，仅 import `nexa.contracts`）**：
   - 新增：`backend/src/nexa/l6_adapters/repositories/operation_ledger_repo.py`（`PostgresOperationLedgerRepository` 实现 `OperationLedgerPort`）
   - 新增：`backend/src/nexa/l6_adapters/connectors/demo_ticket_write.py`（`FaultInjectableTicketConnector` 实现 `BizWritePort`，支持 4 类故障模式与调用计数）
   - 修改：`backend/src/nexa/l6_adapters/connectors/__init__.py`（导出 `FaultInjectableTicketConnector`）
3. **L4 唯一写出口与工具执行链（`backend/src/nexa/l4_capabilities/`）**：
   - 新增：`backend/src/nexa/l4_capabilities/biz/commands/tickets.py`（定义 `WriteSendOutcome`、`WriteCommandLookupOutcome`、`BizWriteCommand` 协议与 `CreateTicketCommand`；**L4 内唯一导入 `BizWritePort` / `WriteLookupResult` / `WriteLookupStatus` 的模块**）
   - 修改：`backend/src/nexa/l4_capabilities/biz/commands/__init__.py`（导出 `BizWriteCommand`、`CreateTicketCommand`、`WriteCommandLookupOutcome`、`WriteSendOutcome`）
   - 修改：`backend/src/nexa/l4_capabilities/tools/registry.py`（扩展 `RegisteredTool` 增加可选 `write_command` 与 `target_validator`；保持 `register(...)` 向后兼容并新增 `register_write(...)`）
   - 修改：`backend/src/nexa/l4_capabilities/tools/builtin.py`（新增 `register_business_write_tools(registry, biz_write)`，注册 `biz_create_ticket@1` 写工具规格、strict JSON Schema 与 `target_resource == f"ticket:{project_key}"` 校验器）
   - 修改：`backend/src/nexa/l4_capabilities/tools/executor.py`（升级 `ToolExecutor` 支持可选 `operation_ledger: OperationLedgerPort | None = None`，实现写路径 `execute()` 与四态 `reconcile()`，保持只读路径与防取消审计零回归）
   - 修改：`backend/src/nexa/l4_capabilities/tools/__init__.py`（导出 `register_business_write_tools`）
4. **PR 1 专项测试**：
   - 修改：`backend/tests/unit/test_nexa_tools.py`（保持既有只读与 4 道门禁回归测试，补充 `register_write`、`biz_create_ticket@1` 规格校验）
   - 新增：`backend/tests/unit/test_nexa_write_tools_and_reconcile.py`（全面覆盖 L4 写路径、JSON Schema、`target_resource` 校验、X1 二次授权、`approval_policy` 三模式、外部写未知异常标 `unknown`、四态 `reconcile()` + `supports_lookup=False` + 终态短路、`offline_replay` 禁写禁查单）
   - 新增：`backend/tests/integration/test_operation_ledger_repo.py`（临时真 PG 验证单短事务 `reserve_once` 并发竞争、8 项审批绑定与过期校验、`StaleLease` fencing 隔离、已存在状态分支、`update_status` fencing 保护与 `read_only=True` 阻断）

### 3.2 核心接口签名

```python
# backend/src/nexa/contracts/tool.py（零第三方依赖，frozen=True, slots=True）
class ReserveDecision(StrEnum):
    NEW = "new"
    REUSE = "reuse"
    RECONCILE = "reconcile"

@dataclass(frozen=True, slots=True)
class ReserveOperationRequest:
    tenant_id: str
    run_id: str
    operation_id: str
    logical_step: str
    tool_name: str
    tool_version: str
    target_resource: str
    canonical_args_hash: str
    principal_id: str
    lease_owner: str
    fencing_token: int
    require_approval: bool
    approval_id: str | None = None

@dataclass(frozen=True, slots=True)
class ReserveOperationResult:
    decision: ReserveDecision
    operation: OperationRecord
    consumed_approval_id: str | None = None

class ToolWriteStatus(StrEnum):
    EXECUTED = "executed"
    REUSED = "reused"
    RECONCILE_REQUIRED = "reconcile_required"
    MANUAL_REVIEW = "manual_review"

@dataclass(frozen=True, slots=True)
class ToolWriteResult:
    status: ToolWriteStatus
    operation_id: str
    logical_step: str
    tool_name: str
    tool_version: str
    target_resource: str
    result_payload: Mapping[str, Any] | None = None
    provider_ref: str | None = None
    reason: str | None = None

class ReconcileDecision(StrEnum):
    SUCCEEDED = "succeeded"
    FAILED = "failed"
    MANUAL_REVIEW = "manual_review"

@dataclass(frozen=True, slots=True)
class ToolReconcileResult:
    decision: ReconcileDecision
    operation_id: str
    provider_ref: str | None = None
    result_payload: Mapping[str, Any] | None = None
    reason: str | None = None

@dataclass(frozen=True, slots=True)
class ApprovalView:
    approval: ApprovalRecord
    interrupt_id: str | None
    reason: str | None
    run_status: RunStatus
    run_state_version: int
    created_at: datetime | None = None
    updated_at: datetime | None = None
```

```python
# backend/src/nexa/contracts/ports/runstore.py
class OperationLedgerPort(Protocol):
    async def get_operation(self, tenant_id: str, operation_id: str) -> OperationRecord | None: ...
    async def reserve_once(self, req: ReserveOperationRequest) -> ReserveOperationResult: ...
    async def update_status(
        self,
        *,
        tenant_id: str,
        operation_id: str,
        lease_owner: str,
        fencing_token: int,
        expected_statuses: tuple[str, ...],
        next_status: Literal["in_flight", "succeeded", "failed", "unknown", "manual_review"],
        provider_ref: str | None = None,
        result_payload: Mapping[str, Any] | None = None,
    ) -> OperationRecord: ...

class ApprovalStorePort(Protocol):
    async def record_approval_decision(self, cmd: ApprovalDecisionCommand) -> TransitionResult: ...
    async def get_approval(self, tenant_id: str, approval_id: str) -> ApprovalView | None: ...
    async def list_approvals(
        self,
        tenant_id: str,
        *,
        run_id: str | None = None,
        principal_id: str | None = None,
        status: str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> tuple[tuple[ApprovalView, ...], int]: ...
# RunStorePort 同步声明相同的 get_approval / list_approvals 方法
```

```python
# backend/src/nexa/l4_capabilities/tools/executor.py
class ToolExecutor:
    def __init__(
        self,
        registry: ToolRegistry,
        policy: PolicyEnginePort,
        audit: AuditService,
        *,
        operation_ledger: OperationLedgerPort | None = None,
    ) -> None: ...

    async def execute(
        self,
        ctx: SecurityContext,
        tool_name: str,
        arguments: Mapping[str, Any],
        *,
        target_resource: str | None = None,
        mode: Literal["live", "resume", "offline_replay"] = "live",
        write_plan: WritePlan | None = None,
        approval_id: str | None = None,
        lease: LeaseToken | None = None,
    ) -> Mapping[str, Any] | ToolWriteResult: ...

    async def reconcile(
        self,
        ctx: SecurityContext,
        tool_name: str,
        operation_id: str,
        *,
        lease: LeaseToken | None,
        mode: Literal["live", "resume", "offline_replay"] = "resume",
    ) -> ToolReconcileResult: ...
```

### 3.3 关键事务边界、错误码映射与回归防护点

1. **`PostgresOperationLedgerRepository.reserve_once(req)` 单短事务边界**：
   - `self._read_only is True` 时直接抛 `ReplayBlocked("operation ledger is read-only")`，不开启写事务。
   - 单 psycopg 事务内部严格按 4 步执行（**COMMIT 并释放连接后，才由 L4 发起外部写**）：
     - **Step 1（查账本 `FOR UPDATE`）**：按 `(tenant_id, operation_id)` 锁行查询 `runtime.operation_ledger`。若已存在 `existing`：
       - 核对 `run_id`、`logical_step`、`tool_name`、`tool_version`、`target_resource`、`canonical_args_hash` 全部 6 项归属与载荷字段；任一不符立即回滚并抛 `ApprovalMismatch(..., detail={"reason": "operation_id_payload_conflict", "operation_id": req.operation_id})`。
       - 按 `existing.status` 映射：`"succeeded"` → `ReserveDecision.REUSE`；`"intent" | "in_flight" | "unknown" | "manual_review"` → `ReserveDecision.RECONCILE`；`"failed"` → 抛 `VersionConflict("operation already failed", detail={"operation_id": req.operation_id, "status": "failed"})`。
     - **Step 2（验租约与 fencing）**：查 `runtime.runs WHERE tenant_id=%s AND run_id=%s FOR SHARE` 并计算 `lease_valid = (lease_until > clock_timestamp())`；若行不存在、`status != 'running'`、`not lease_valid`、`lease_owner != req.lease_owner` 或 `fencing_token != req.fencing_token`，回滚并抛 `StaleLease("stale lease or fencing token")`。
     - **Step 3（审批 8 项强绑定核对 + CAS `approved -> consumed`）**：当 `req.require_approval` 为 `True` 时：
       - 若 `req.approval_id` 非空，按 `(tenant_id, approval_id)` `FOR UPDATE` 锁行（**不在 SQL WHERE 过滤 `run_id`**，以便跨 run 复用时返回准确 `run_id_mismatch` 而非笼统 `approval_not_found`）；若为空，按 `(tenant_id, run_id, operation_id)` 查最新 `status='approved'` 行（`ORDER BY created_at DESC LIMIT 1 FOR UPDATE`）。
       - 逐项核对，任一不符**不修改原审批**、回滚并抛 `ApprovalMismatch`（`detail={"reason": ..., "approval_id": ...}`）：
         1. 记录不存在或跨租户 → `"approval_not_found"`；
         2. `status != "approved"` → `"approval_not_approved"`；
         3. `not (expires_at > clock_timestamp())` → `"approval_expired"`；
         4. `run_id != req.run_id` → `"run_id_mismatch"`；
         5. `principal_id != req.principal_id` 或 `principal_id != run_row["principal_id"]` → `"principal_mismatch"`；
         6. `tool_name != req.tool_name` 或 `tool_version != req.tool_version` → `"tool_mismatch"`；
         7. `target_resource != req.target_resource` → `"target_resource_mismatch"`；
         8. `canonical_args_hash != req.canonical_args_hash` → `"args_hash_mismatch"`；
         9. `operation_id != req.operation_id` → `"operation_id_mismatch"`。
       - 全部通过后执行原子 CAS：
         ```sql
         UPDATE runtime.approvals
            SET status = 'consumed', updated_at = clock_timestamp()
          WHERE tenant_id = %s AND approval_id = %s AND run_id = %s
            AND status = 'approved' AND expires_at > clock_timestamp()
         ```
         `rowcount != 1` 时回滚并抛 `ApprovalMismatch(..., detail={"reason": "approval_cas_failed", "approval_id": ...})`。
     - **Step 4（唯一插入 `in_flight` + 并发竞态收口）**：
       - 插入 `runtime.operation_ledger(..., status='in_flight', approval_id=consumed_approval_id, fencing_token=req.fencing_token)`；
       - 捕获 `psycopg.errors.UniqueViolation`（事务已自动回滚，审批 CAS 同步回滚）：在事务外以独立读连接调用 `get_operation(req.tenant_id, req.operation_id)`：
         - 若读到记录（同 `operation_id` 并发竞态）：复用 Step 1 一致性检查与状态映射返回 `REUSE`/`RECONCILE` 或抛 `ApprovalMismatch`/`VersionConflict`；
         - 若未读到记录（命中 `UNIQUE(tenant_id, run_id, logical_step)` 冲突）：抛 `VersionConflict("logical_step already reserved", detail={"run_id": req.run_id, "logical_step": req.logical_step})`。
2. **`PostgresOperationLedgerRepository.update_status(...)` 事务与 fencing 边界**：
   - `self._read_only is True` 直接抛 `ReplayBlocked`。
   - 独立短事务锁 `runtime.runs` 校验 `status='running' AND lease_owner=%s AND fencing_token=%s AND lease_until > clock_timestamp()`（不满足抛 `StaleLease`）。
   - 条件更新 `runtime.operation_ledger`：`WHERE tenant_id=%s AND operation_id=%s AND status = ANY(%s) AND fencing_token <= %s`，更新 `status`、`fencing_token`、`provider_ref`（`COALESCE(%s, provider_ref)`）、`result_payload`（`COALESCE(%s, result_payload)`）、`updated_at = clock_timestamp()`；`rowcount != 1` 抛 `VersionConflict`。
   - 所有 `psycopg.Error` / `PoolTimeout` / `PoolClosed` 翻译为 `ControlStoreUnavailableError`，绝不泄漏驱动异常。
3. **`ToolExecutor` 写路径、`reconcile()` 与异常边界**：
   - **只读与既有负测回归防护**：`spec.effect == "read"` 路径零改动；当 `spec.effect == "write"` 但未装配 `operation_ledger`、`tool.write_command is None`、`write_plan is None` 或 `lease is None` 时，在进入 X1 `policy.authorize` 之前直接抛出 `ToolExecutionForbiddenError` 并写 `denied` 审计（保持 `test_nexa_tools.py::test_four_gates` 既有行为 100% 不变）。
   - **`offline_replay` 最高优先级禁写/禁查单**：
     - `execute(..., mode="offline_replay")` 校验 `write_plan` 非空后，仅调用 `operation_ledger.get_operation(ctx.tenant_id, write_plan.operation_id)` 并核对 `run_id`（若提供）/ `tool_name` / `tool_version` / `target_resource` / `canonical_args_hash`；仅当历史记录存在且 `status == "succeeded"` 且 `result_payload is not None` 时返回 `ToolWriteResult(ToolWriteStatus.REUSED, ...)`；否则一律抛 `ReplayBlocked`（零 `reserve_once`、零 `send`、零 `lookup`）。
     - `reconcile(..., mode="offline_replay")` 无条件立即抛 `ReplayBlocked`。
   - **`approval_policy` 判定**：`"never"` → `False`；`"always"` → `True`；`"policy_driven"` → 调用 `policy.authorize(ctx, action=f"tool:skip_approval:{spec.name}", resource=write_plan.target_resource, attrs=...)`，**默认 fail-closed（返回 `False` 时强制 `require_approval=True`）**。
   - **外部写异常分类（铁律：结果未知严禁标 `failed`）**：
     - `asyncio.CancelledError` / 非 `Exception` 的 `BaseException`（如模拟 Worker 硬崩溃）：**不标 `unknown`，直接上抛**，保留账本 `in_flight`；
     - 外部 `send()` 抛出任何 `Exception`（超时、断连、未知错误）：尽力调用 `operation_ledger.update_status(..., expected_statuses=("in_flight",), next_status="unknown")`（若 `update_status` 抛 `StaleLease` 则原样上抛；若 DB 暂不可用记录 warning 保留 `in_flight`），写入 `error` 审计，返回 `ToolWriteResult(ToolWriteStatus.RECONCILE_REQUIRED, ..., reason="write_outcome_unknown")`。
   - **四态 `reconcile()` 映射**：
     - 账本已终态（`succeeded` / `failed` / `manual_review`）幂等短路返回，**不调 `lookup`（`lookup_count == 0`）**；
     - `spec.supports_lookup is False`：不调 `lookup`，将账本由 `("intent", "in_flight", "unknown")` 更新为 `manual_review`，返回 `ToolReconcileResult(ReconcileDecision.MANUAL_REVIEW, ..., reason="lookup_unsupported")`；
     - `spec.supports_lookup is True`：经 `BizWriteCommand.lookup()` 查单并映射：`SUCCEEDED` → 账本 `succeeded`（落盘 `provider_ref` + `result_payload`）；`FAILED` → 账本 `failed`（`reason="write_operation_failed"`）；`DEFINITELY_NOT_ACCEPTED` → 账本 `failed`（`reason="write_not_accepted"`，零重试）；`INDETERMINATE` 或 `lookup` 抛未知异常 → 账本 `manual_review`（`reason="manual_review_required"` / `"lookup_error"`）。
4. **`FaultInjectableTicketConnector` 兼容边界**：
   - `is_production = False`，按 `operation_id` 幂等存储已受理结果，暴露 `send_calls`、`lookup_calls`、`send_count`、`lookup_count` 与 `configure_operation(operation_id, mode, *, lookup_override=None, on_after_accept=None, error=None)`。
   - 对未受理过的未知 `operation_id` 调用 `lookup()` 返回 `WriteLookupResult(WriteLookupStatus.DEFINITELY_NOT_ACCEPTED)`，天然兼容现有 `test_api_placeholder_write_lookup_uses_shared_status_enum`。

### 3.4 PR 1 专项测试与验收命令

- **单元测试**：
  - `tests/unit/test_nexa_contracts.py`：新增 DTO 不可变性与类型断言、`OperationLedgerPort` / `ApprovalStorePort` / `RunStorePort` 方法签名与注解断言。
  - `tests/unit/test_nexa_tools.py` & `tests/unit/test_nexa_write_tools_and_reconcile.py`：覆盖 `biz_create_ticket@1` strict Schema 与 `target_resource != f"ticket:{project_key}"` 拒绝、X1 二次授权拒绝与审计、`approval_policy` 三模式、`reserve_once` 三决策分支、外部写超时标 `unknown`、`reconcile()` 四态 + `supports_lookup=False` + 终态幂等短路、`offline_replay` 复用与阻断。
- **临时真 PG 集成测试**：
  - `tests/integration/test_operation_ledger_repo.py`：`asyncio.gather` 并发竞争同 `(tenant_id, operation_id)` 与同 `(tenant_id, run_id, logical_step)`（验证至多 1 个 `NEW` 且审批 CAS 为 `consumed`）、旧 `fencing_token`/过期租约/错 `lease_owner` 均抛 `StaleLease`、全部 8 项审批绑定不符与审批过期/非 `approved` 均抛 `ApprovalMismatch`（含精确 `detail["reason"]` 且原审批不被消费）、既有账本状态分支、`update_status` fencing 拦截、`read_only=True` 抛 `ReplayBlocked`。
- **PR 1 验收命令**（在 `backend/` 下执行）：
  ```sh
  uv run pytest -rs \
    tests/unit/test_nexa_contracts.py \
    tests/unit/test_nexa_tools.py \
    tests/unit/test_nexa_write_tools_and_reconcile.py \
    tests/unit/test_nexa_architecture_gates.py \
    tests/integration/test_operation_ledger_repo.py \
    tests/integration/test_nexa_tools.py
  ```
  随后执行「第七节 · 共同质量门禁」。验证 **AC-1**、**AC-2**、**AC-8**。

---

## 四、PR 2 · L2 状态机扩展、L3 `business_ops` 双节点场景与黄金反例 ①② 集成测试

### 4.1 拟新增 / 修改文件清单与实施顺序

1. **L6 Run 仓储状态机扩展**：
   - 修改：`backend/src/nexa/l6_adapters/repositories/run_repo.py`（`acquire_lease` 放行 `reconciling`；`commit_transition` 支持同事务原子失效旧审批并写事件）
2. **L2 Run 执行服务扩展（严守 `l2-no-direct-write-commands` 与不含场景节点名）**：
   - 修改：`backend/src/nexa/l2_application/execution/run_service.py`（`_prepare_transition` 构造并透传 `LeaseToken`、将 `outcome.kind in ("continue", "reconcile")` 同事务入队下一步 `nexa.advance_run`、透传 `invalidated_approval_id` 与 `invalidated_approval_status` 到 `TransitionCommand`）
3. **L3 HITL 钩子、LangGraph 桥接与 `business_ops` 双节点场景**：
   - 修改：`backend/src/nexa/l3_scenarios/kernel/hitl.py`（`ApprovalHook.approval_draft` 解析并校验可选 `supersedes_approval_id` 与 `supersedes_status`）
   - 修改：`backend/src/nexa/l3_scenarios/langgraph_bridge.py`（桥接重审批 `invalidated_approval_id`/`status`、`reconcile`/`manual_review`/`failed` 状态映射，以及精确完成态 Checkpoint 的 `resume_input` 续跑；**严格保持边界 `ResumeSignal`/`interrupt_id` 不匹配判 `failed` 原行为**）
   - 新增：`backend/src/nexa/l3_scenarios/catalog/business_ops/scenario.py`（`BusinessOpsScenario`，严格 2 个 LangGraph 节点 `plan_write` 与 `execute_write`）
   - 修改：`backend/src/nexa/l3_scenarios/catalog/business_ops/__init__.py`（导出 `BusinessOpsScenario` 与 `build_business_ops_graph`）
4. **组合根装配与 `offline_replay` 防护**：
   - 修改：`backend/src/nexa/composition/container.py`（`AppContainer` 新增 `operation_ledger: OperationLedgerPort | None = None`）
   - 修改：`backend/src/nexa/composition/wiring.py`（提前并完善 `operation_ledger`、`biz_write`、`tool_registry`、`tool_executor` 装配；挂载 `BusinessOpsScenario`；支持可选 `biz_write` 注入并在 `offline_replay` 拒绝任何非 `ReplayBlockedWritePort`；扩展 `_binds_live_writes` 识别 `FaultInjectableTicketConnector` 及可写 `PostgresOperationLedgerRepository`）
5. **架构门禁与 PR 2 专项测试**：
   - 修改：`backend/tests/unit/test_nexa_architecture_gates.py`（`test_l2_has_no_scenario_graph_node_names` 纳入 `business_ops` 图节点 `plan_write`、`execute_write`）
   - 修改：`backend/tests/unit/test_run_service.py`（补充 `LeaseToken` 透传、`outcome.kind == "reconcile"` 入队、旧审批失效字段透传单测）
   - 修改：`backend/tests/unit/test_nexa_scenario_kernel.py`（补充 `ApprovalHook` 重审批字段校验、`LangGraphScenarioBridge` `reconcile`/`manual_review`/`resume_input` 及边界 `interrupt_id` 不匹配回归单测）
   - 修改：`backend/tests/unit/test_nexa_composition.py`（验证 `operation_ledger`、`biz_create_ticket@1`、`business_ops` 装配及 `offline_replay` 拒绝绑定 `FaultInjectableTicketConnector`/可写账本）
   - 新增：`backend/tests/integration/test_run_reconcile_and_invalidation.py`（临时真 PG 验证 `RECONCILING` 入队与 `acquire_lease` 领取、`commit_transition` 同事务旧审批失效 + `before_commit_hook` 整事务回滚）
   - 新增：`backend/tests/integration/test_golden_counterexample_1_reapproval.py`（临时真 PG 验证黄金反例 ① 全场景：改参 / 改 `target_resource` / 换 `operation_id` / 审批过期 → 旧审批 `invalidated`/`expired` + `rev2` 重审批 → 批准后成功 + `interrupt_id` 不匹配与 `rejected` 判 `FAILED`）
   - 新增：`backend/tests/integration/test_golden_counterexample_2_crash_reconcile.py`（临时真 PG 验证黄金反例 ② 全场景：外部写后 Worker 1 崩溃 → Worker 2 接管 → `RECONCILING` → 四态 + `supports_lookup=False` 收敛 + 旧 Worker fencing 拒绝 + `offline_replay` 零写零查单）

### 4.2 核心接口签名与状态流转设计

```python
# backend/src/nexa/l3_scenarios/langgraph_bridge.py（扩展签名，向后兼容）
class LangGraphScenarioBridge:
    async def advance(
        self,
        graph: CompiledStateGraph,
        ctx: ScenarioRunContext,
        checkpoint_id: str | None,
        signal: ResumeSignal | None,
        *,
        initial_input: Callable[[], Mapping[str, Any]],
        result_payload: Callable[[Any], Mapping[str, Any]],
        graph_context: Any = None,
        client_payload: Callable[[Mapping[str, Any]], Mapping[str, Any]] | None = None,
        finalize_success: Callable[[Any, Mapping[str, Any]], FinalizeSuccess | None] | None = None,
        resume_input: Callable[[Mapping[str, Any]], Mapping[str, Any] | None] | None = None,
        outcome_from_state: Callable[[Any, CheckpointBatchPort], ScenarioOutcome | None]
        | None = None,
    ) -> ScenarioOutcome: ...
```

```python
# backend/src/nexa/l3_scenarios/catalog/business_ops/scenario.py
ReplanHook = Callable[[WritePlan, int], WritePlan]

class BusinessOpsScenario:
    scene_id = "business_ops"
    scene_version = "1"
    manifest = ScenarioManifest(
        state_codec_version="business-ops/1",
        policy_version="v1",
        model_route_version="no-model/1",
        tool_versions={"biz_create_ticket": "1"},
    )

    def __init__(
        self,
        tool_executor: ToolExecutor | None,
        checkpoints: ScenarioCheckpointPort,
        *,
        replan_hook: ReplanHook | None = None,
    ) -> None: ...
```

**`business_ops` 双节点拓扑与精确流转**：
- 图内仅包含 2 个节点：`plan_write` 与 `execute_write`（绝不出现第三节点，且 L2 代码中严禁出现这两个标识符或字符串）。
- **`START` 条件入口**：若 `state.get("pending_reconcile_operation_id")` 非空 → 直达 `execute_write`（`RECONCILING` 恢复路径）；否则 → 进入 `plan_write`。
- **节点 1 · `plan_write`**（纯规划，零 `ToolExecutor` / 写端口调用）：
  - 首次运行按 `revision = 1` 构造 `logical_step = f"{tool_name}:rev1"`、`operation_id = f"op:{run_id}:{tool_name}:rev1"`、`target_resource = f"ticket:{project_key}"`、`arguments = {...}`；
  - 发起 `resumed = interrupt(approval_payload)`（若由重审批回环触发，附带 `supersedes_approval_id` 与 `supersedes_status`）；
  - 恢复后若 `resumed["decision"] == "rejected"` → 置 `outcome_kind = "failed"`, `error_code = "approval_rejected"` 并路由至 `END`；
  - 若 `resumed["decision"] == "approved"` → 记录 `approval_id = resumed["approval_id"]`，清空 `needs_reapproval` / `supersedes_approval_id`，若配置了 `replan_hook` 则允许测试注入审批后变更 `WritePlan`（参数 / `target_resource` / `operation_id`），随后路由至 `execute_write`。
- **节点 2 · `execute_write`**（唯一依赖注入的 L4 `ToolExecutor`，严禁导入 `biz.commands` 或 `connector_write`）：
  - **分支 A（对账恢复：`pending_reconcile_operation_id` 非空）**：
    - 调用 `await tool_executor.reconcile(ctx.security, tool_name, op_id, lease=ctx.lease, mode=ctx.mode)`；
    - `ReconcileDecision.SUCCEEDED` → 清空 `pending_reconcile_operation_id`，标记 `outcome_kind = "succeeded"`，产出最终结果（`reconciled=True`）路由至 `END`；
    - `ReconcileDecision.FAILED` → 标记 `outcome_kind = "failed"`、`error_code = result.reason or "write_operation_failed"` 路由至 `END`；
    - `ReconcileDecision.MANUAL_REVIEW` → 标记 `outcome_kind = "manual_review"`、`error_code = result.reason or "manual_review_required"` 路由至 `END`。
  - **分支 B（正常执行）**：
    - 调用 `await tool_executor.execute(ctx.security, plan.tool_name, plan.arguments, target_resource=plan.target_resource, mode=ctx.mode, write_plan=plan, approval_id=approval_id, lease=ctx.lease)`；
    - `ToolWriteStatus.EXECUTED` / `REUSED` → 标记 `outcome_kind = "succeeded"`，产出完整结果（含 `operation_id`、`logical_step`、`tool_name`、`tool_version`、`target_resource`、`reused`、`reconciled=False`、`result`）路由至 `END`；
    - `ToolWriteStatus.RECONCILE_REQUIRED` → 写入 `pending_reconcile_operation_id = plan.operation_id`、`outcome_kind = "reconcile"`、候选事件 `run.reconciling`，路由至 `END`（由 L2 原子提交 `RECONCILING` 并同事务入队）；
    - `ToolWriteStatus.MANUAL_REVIEW` → 标记 `outcome_kind = "manual_review"`、`error_code = result.reason or "manual_review_required"` 路由至 `END`；
    - 捕获 `ApprovalMismatch as exc` → 解析 `reason = (exc.detail or {}).get("reason")`，计算 `supersedes_status = "expired" if reason == "approval_expired" else "invalidated"`，递增 `revision += 1` 生成新 `logical_step = f"{tool_name}:rev{revision}"` 与新 `operation_id = f"op:{run_id}:{tool_name}:rev{revision}"`（保留最新待执行参数与目标），设置 `needs_reapproval = True`、`supersedes_approval_id = approval_id`、`supersedes_status = supersedes_status`，通过条件边回环至 `plan_write` 发起新 `interrupt`。

### 4.3 关键事务边界、并发与回归防护点

1. **`PostgresRunRepository.acquire_lease` 放行 `reconciling`**：
   - SQL 条件由 `status='queued'` 扩展为 `status IN ('queued', 'reconciling')`（仍受 `(lease_until IS NULL OR lease_until <= clock_timestamp())` 与 `expected_state_version` 乐观锁保护，以及过期 `running` 接管分支保护）。
2. **`PostgresRunRepository.commit_transition` 同事务旧审批原子失效**：
   - 当 `cmd.invalidated_approval_id is not None` 时：
     - 强校验：`waiting and draft is not None` 且 `cmd.invalidated_approval_status in ("invalidated", "expired")`（否则抛 `ValueError` 回滚）；
     - 同一 psycopg 事务内执行条件更新：
       ```sql
       UPDATE runtime.approvals
          SET status = %s, updated_at = clock_timestamp()
        WHERE tenant_id = %s AND approval_id = %s AND run_id = %s
          AND status IN ('pending', 'approved')
       ```
       若 `rowcount != 1`，立即抛 `VersionConflict("approval cannot be invalidated")` 回滚整事务（防止误改已 `consumed`/`rejected`/`invalidated` 审批）；
     - 在 `approval.requested` 之前追加候选事件 `approval.invalidated`（若目标状态为 `expired` 则为 `approval.expired`），payload 为 `{"approval_id": cmd.invalidated_approval_id, "status": cmd.invalidated_approval_status, "superseded_by": approval_id}`；
     - 同事务内完成：flush 新 Checkpoint（含新 `interrupt_id`）→ 插入 `run_checkpoint_refs` → 失效旧审批 → 插入新 `pending` 审批 → 消费原 `run_signals` → 更新 `runtime.runs` 保持 `waiting_approval`、`state_version + 1`、`checkpoint_id` → 批量写 `run_events` → 触发 `before_commit_hook`（测试注入崩溃时整事务回滚，零孤儿状态）。
3. **精确 Checkpoint `RECONCILING` 恢复机制**：
   - 当 `execute_write` 返回 `RECONCILE_REQUIRED` 并落盘 `cp_2` 后，LangGraph 处于完成态（`state.next == ()`）。下一轮 Worker 以 `checkpoint_id=cp_2, signal=None` 恢复时，`LangGraphScenarioBridge` 检查 `not state.next` 并调用 `resume_input(state.values)`，返回非空状态触发字典使 LangGraph 以 `cp_2` 为父节点启动新图轮次并从 `START` 条件路由直达 `execute_write` 执行 `reconcile()`；对既有场景（未传 `resume_input`），`LangGraphScenarioBridge` 行为 100% 保持不变。
4. **边界 `ResumeSignal` / `interrupt_id` 不匹配防回归**：
   - `signal is not None` 但 `checkpoint_id is None`、或 `pending_ids != (signal.interrupt_id,)`、或 `signal.kind != "approval"` 仍在 `LangGraphScenarioBridge` 入口直接抛 `ApprovalMismatch` 并映射为 `ScenarioOutcome("failed", checkpoint_batch=None, error_code="approval_mismatch")`，绝不误触发重审批。
5. **组合根 `offline_replay` 安全扫描扩展**：
   - `build_container("offline_replay", ..., biz_write=...)` 若显式传入非 `ReplayBlockedWritePort` 实例立即抛 `ReplayBlocked`；
   - `_binds_live_writes` 新增检查 `isinstance(obj, FaultInjectableTicketConnector)`、`getattr(obj, "is_production", False) is True` 与 `isinstance(obj, PostgresOperationLedgerRepository) and not obj._read_only`，确保持有写连接器或可写账本的任意场景/包装类在 `offline_replay` 装配阶段即被阻断。

### 4.4 PR 2 专项测试与验收命令

- **单元测试**：`test_nexa_architecture_gates.py`、`test_run_service.py`、`test_nexa_scenario_kernel.py`、`test_nexa_composition.py`。
- **临时真 PG 集成测试**：
  - `tests/integration/test_run_reconcile_and_invalidation.py`（AC-3：`RECONCILING` 入队与租约领取、`LeaseToken` 透传、旧审批同事务失效与 `before_commit_hook` 回滚原子性）。
  - `tests/integration/test_golden_counterexample_1_reapproval.py`（AC-4：4 类失效注入——篡改参数、篡改 `target_resource`、换 `operation_id` 重放、审批过期；验证 `send_count == 0`、旧审批置 `invalidated`/`expired`、生成 `rev2` 新审批单 B、批准 B 后 `SUCCEEDED` 且 `send_count == 1`；额外验证 `interrupt_id` 不匹配与 `rejected` 判 `FAILED`）。
  - `tests/integration/test_golden_counterexample_2_crash_reconcile.py`（AC-5：Worker 1 写后崩溃 → Worker 2 接管 `fencing_token + 1` → 命中 `in_flight` 零重发（`send_count == 1`）→ `RECONCILING` 自动入队 → `reconcile()` 覆盖 `succeeded` / `failed` / `definitely_not_accepted` / `indeterminate` / `supports_lookup=False` 五分支 + 旧 Worker 迟到 `update_status`/`commit_transition` 抛 `StaleLease` + `offline_replay` 零写零查单零库变更）。
- **PR 2 验收命令**（在 `backend/` 下执行）：
  ```sh
  uv run pytest -rs \
    tests/unit/test_run_service.py \
    tests/unit/test_nexa_scenario_kernel.py \
    tests/unit/test_nexa_composition.py \
    tests/unit/test_nexa_architecture_gates.py \
    tests/integration/test_run_execution_engine.py \
    tests/integration/test_run_reconcile_and_invalidation.py \
    tests/integration/test_golden_counterexample_1_reapproval.py \
    tests/integration/test_golden_counterexample_2_crash_reconcile.py
  ```
  随后执行「第七节 · 共同质量门禁」。验证 **AC-3**、**AC-4**、**AC-5**、**AC-8**。

---

## 五、PR 3 · X1 审批授权/职责分离、L1 审批 HTTP 接口与端到端测试

### 5.1 拟新增 / 修改文件清单与实施顺序

1. **X1 角色与策略引擎（零 DDL 兼容）**：
   - 修改：`backend/src/nexa/x1_governance/identity/roles.py`（`EMPLOYEE_SCOPES` 新增 `"approvals:read"`；`DEFAULT_ROLE_SCOPES["admin"]` 新增 `"approvals:decide"`）
   - 修改：`backend/src/nexa/x1_governance/policy/engine.py`（条件白名单新增 `"not_owner": bool`；为内置 `policy_version == "v1-default"` 在内存浅拷贝补齐默认 `approvals:read` / `approvals:decide` 规则与角色 scopes，不破坏自定义策略与显式 `deny` 优先）
2. **L6 审批零 DDL 查询与 L2 审批服务/防自审批硬不变量**：
   - 修改：`backend/src/nexa/l6_adapters/repositories/run_repo.py`（实现 `get_approval` 与 `list_approvals`，联合 `runtime.runs` 与 `runtime.run_events` 回填 `interrupt_id` / `reason` / `run_status` / `run_state_version`，零 DDL）
   - 修改：`backend/src/nexa/l2_application/execution/run_service.py`（支持可选 `audit_log: AuditLogPort | None = None`；新增 `get_approval` / `list_approvals`；在 `submit_approval_decision` 强制校验 `ctx.actor_id != run.principal_id and ctx.principal_id != run.principal_id`，违背时写 `denied` 审计并抛 `AuthorizationError`，成功提交时写 `ok` 审计）
   - 修改：`backend/src/nexa/composition/wiring.py`（为 live `api`/`worker` 的 `RunService` 注入 `audit_log=store`）
3. **L1 审批 HTTP 接口与路由分类登记**：
   - 新增：`backend/src/nexa/l1_interface/http/approvals.py`（提供 `GET /approvals`、`GET /approvals/{approval_id}`、`POST /approvals/{approval_id}/decision` 与严格 Pydantic DTO）
   - 修改：`backend/src/api/admin/routers/__init__.py`（将 `approvals_router` 挂载到 `run_router` 暴露根路径与 `/api` 双前缀，并在 `ROUTE_POLICIES` 登记全部 6 条路由为 `"login"`）
4. **PR 3 专项测试**：
   - 修改：`backend/tests/unit/test_x1_policy_engine.py`（覆盖 `not_owner` 条件、`v1-default` 内存补齐、自定义策略不覆盖、显式 `deny` 优先）
   - 修改：`backend/tests/unit/test_run_service.py`（覆盖 `get_approval`/`list_approvals` 委托、L2 防自审批硬不变量阻断与 `denied`/`ok` 审计）
   - 修改：`backend/tests/integration/test_route_policies.py`（覆盖新增 6 条审批路由的 `401` 未登录保护与写请求缺失 CSRF/Origin 返回 `403`）
   - 新增：`backend/tests/integration/test_approvals_api_e2e.py`（临时真 PG + FastAPI `TestClient` + Worker 完整端到端测试，覆盖 AC-6 与 AC-7 全部场景及错误码 `401`/`403`/`404`/`409`/`422`/`503`）

### 5.2 核心接口签名与 HTTP 契约

```python
# backend/src/nexa/x1_governance/policy/engine.py
# _conditions_match 新增：
# not conditions.get("not_owner") or (
#     isinstance(attrs.get("owner_id"), str)
#     and bool(attrs["owner_id"])
#     and attrs["owner_id"] != ctx.actor_id
#     and attrs["owner_id"] != ctx.principal_id
# )

# backend/src/nexa/l2_application/execution/run_service.py
async def get_approval(self, tenant_id: str, approval_id: str) -> ApprovalView | None: ...
async def list_approvals(
    self,
    tenant_id: str,
    *,
    run_id: str | None = None,
    principal_id: str | None = None,
    status: str | None = None,
    limit: int = 50,
    offset: int = 0,
) -> tuple[tuple[ApprovalView, ...], int]: ...
```

**L1 HTTP 路由、鉴权与错误码映射（`l1_interface/http/approvals.py`）**：

| 路由（双前缀） | 鉴权与策略判定 | 查询/请求体校验 | 响应与错误码 |
|---|---|---|---|
| `GET /approvals`<br>`GET /api/approvals` | Cookie 登录（无 CSRF）；若传 `run_id`：先查 Run（无则 `404`），再 X1 校验 `approvals:read`（`owner_id=run.principal_id`）；若未传 `run_id`：先试探租户级 `approvals:read`，不通过再试探本人级 `approvals:read`（`owner_id=ctx.principal_id`）并自动限定 `principal_id=ctx.principal_id`，均不通过返 `403` | `run_id: str \| None`、`status: Literal["pending","approved","rejected","expired","consumed","invalidated"] \| None`、`limit: int (1..200, default 50)`、`offset: int (>=0, default 0)` | `200` `ApprovalListResponse{items, total, limit, offset}`；`401` / `403` / `404` / `422` / `503` |
| `GET /approvals/{approval_id}`<br>`GET /api/approvals/{approval_id}` | Cookie 登录（无 CSRF）；按 `(ctx.tenant_id, approval_id)` 查 `ApprovalView`（不存在/跨租户返 `404`）；X1 校验 `approvals:read`（`resource=f"approval:{approval_id}"`, `attrs={"target_tenant_id": ..., "owner_id": view.approval.principal_id, "run_id": view.approval.run_id}`），拒绝返 `403` | `approval_id` 校验可持久化字符串 | `200` `ApprovalResponse`（完整 18 字段）；`401` / `403` / `404` / `503` |
| `POST /approvals/{approval_id}/decision`<br>`POST /api/approvals/{approval_id}/decision` | Cookie 登录 + CSRF + 受信任 Origin（`Depends(require_login)`）；先查 `ApprovalView`（不存在/跨租户返 `404`）；X1 校验 `approvals:decide`（含 `owner_id=view.approval.principal_id` 触发 `not_owner=True`，拒绝时写 `denied` 审计并返 `403`）；再调 `RunService.submit_approval_decision` 触发 L2 防自审批硬不变量 | `ApprovalDecisionRequest(extra="forbid")`：`decision: Literal["approved","rejected"]`、`expected_state_version: int (>=0)`、`interrupt_id: str (min_length=1)`、`comment: str \| None (max_length=500)` | `200` `ApprovalDecisionResponse{approval_id, run_id, decision, run_status, state_version, last_seq, enqueued_job_id}`；`401` / `403` / `404` / `409` / `422` / `503` |

### 5.3 关键 SQL、策略边界与回归防护点

1. **零 DDL 审批查询 SQL（`PostgresRunRepository.get_approval` / `list_approvals`）**：
   - 使用 `JOIN runtime.runs r` 获取实时 `run_status` / `run_state_version`，结合 `LEFT JOIN LATERAL` 查询 `runtime.run_events` 中最新匹配的 `approval.requested` 事件回填 `interrupt_id` 与 `reason`：
     ```sql
     SELECT a.*, r.status AS run_status, r.state_version AS run_state_version,
            ev.interrupt_id, ev.reason
       FROM runtime.approvals a
       JOIN runtime.runs r
         ON r.tenant_id = a.tenant_id AND r.run_id = a.run_id
       LEFT JOIN LATERAL (
         SELECT payload_jsonb->>'interrupt_id' AS interrupt_id,
                payload_jsonb->>'reason' AS reason
           FROM runtime.run_events e
          WHERE e.tenant_id = a.tenant_id
            AND e.run_id = a.run_id
            AND e.event_type = 'approval.requested'
            AND e.payload_jsonb->>'approval_id' = a.approval_id
          ORDER BY e.seq DESC
          LIMIT 1
       ) ev ON TRUE
      WHERE a.tenant_id = %s ...
      ORDER BY a.created_at DESC, a.approval_id DESC
      LIMIT %s OFFSET %s
     ```
   - `list_approvals` 额外执行独立 `SELECT count(*) AS total FROM runtime.approvals a WHERE ...` 计算精确总数（避免窗口函数在 `offset >= total` 时返回 `0` 的分页缺陷）。
2. **X1 `v1-default` 内存兼容补齐精确边界**：
   - 仅当 `policy.policy_version == "v1-default"` 时激活；构造 `role_scopes` 与 `entries` 的浅拷贝（绝不就地修改 `policy.rules`）。
   - 分别检测是否已存在针对 `approvals:read`（或 `approvals:*`）的显式 `allow` 规则、以及针对 `approvals:decide`（或 `approvals:*`）的显式 `allow` 规则；仅在缺失时在内存中补充内置默认规则与对应 `employee`/`admin` 默认 scopes。
   - **安全保证**：(a) 自定义策略（`policy_version != "v1-default"`）零注入；(b) 租户在 `v1-default` 中显式声明 `allow` 审批规则时不覆盖；(c) 显式 `deny` 规则在遍历中始终最高优先级立即返回 `False`。
3. **双层防自审批职责分离**：
   - **第一层（X1 策略层）**：`approvals:decide` 规则强制 `conditions={"not_owner": True}`，校验 `owner_id != ctx.actor_id and owner_id != ctx.principal_id`；拒绝时 L1 写 `denied` 审计并返 `403`。
   - **第二层（L2 领域硬不变量）**：`RunService.submit_approval_decision` 独立读取 `run`，若 `ctx.actor_id == run.principal_id or ctx.principal_id == run.principal_id`，无论外部策略如何配置，均写入 `denied` 审计并抛出 `AuthorizationError("approver cannot decide own run")`。
4. **端到端测试工具策略配置说明**：
   - 遵循 `test_nexa_tools.py` 零信任默认拒绝惯例，`v1-default` 不全局放开写工具；PR 3 端到端测试 `test_approvals_api_e2e.py` 在临时测试库中显式为 `tool:execute:biz_create_ticket` 添加租户策略规则后验证完整员工发起 → 审批查询 → 他人管理员批准 → Worker 执行 → SSE 推流链路。

### 5.4 PR 3 专项测试与验收命令

- **单元测试**：`test_x1_policy_engine.py`、`test_run_service.py`、`test_nexa_architecture_gates.py`。
- **临时真 PG 集成测试**：
  - `tests/integration/test_route_policies.py`：验证新增 6 条审批路由全部登记在 `ROUTE_POLICIES`、未登录均返回 `401`、缺 CSRF/Origin 写请求返回 `403`。
  - `tests/integration/test_approvals_api_e2e.py`：覆盖员工 `POST /runs` (`business_ops`) → Worker 推至 `WAITING_APPROVAL` → 员工 `GET /approvals` / `GET /approvals/{id}` 校验 18 个字段 → 他人审批查询与员工审批决策返回 `403` → 管理员自发起 Run 自审批返回 `403` 且写 `denied` 审计 → 第二位管理员提交 `approved` 返回 `200`（`run_status="queued"`）→ 重复提交/错 `expected_state_version`/错 `interrupt_id` 返回 `409` → 未知额外字段返回 `422` → 跨租户/不存在返回 `404` → Worker 执行外部写并推进至 `SUCCEEDED` → `GET /runs/{run_id}/events` SSE 按 `seq` 递增收到 `approval.requested`、`approval.decided`、`run.succeeded` 且账本与审计一致。
- **PR 3 验收命令**（在 `backend/` 下执行）：
  ```sh
  uv run pytest -rs \
    tests/unit/test_x1_policy_engine.py \
    tests/unit/test_run_service.py \
    tests/unit/test_nexa_architecture_gates.py \
    tests/integration/test_route_policies.py \
    tests/integration/test_approvals_api_e2e.py
  ```
  随后重跑 PR 1、PR 2 专项测试及「第七节 · 共同质量门禁」。验证 **AC-6**、**AC-7**、**AC-8** 全部通过后关闭 Issue #89。

---

## 六、15 条 `import-linter` 合约与静态架构门禁约束

| # | `import-linter` 合约名 | 本需求实施中的硬约束 |
|---|---|---|
| 1 | `contracts-zero-internal-and-driver-deps` | `contracts/{tool,run,ports/runstore}.py` 仅导入 Python 标准库与 `nexa.contracts.*`；`tool.py` 单向导入 `run.RunStatus`，零环路 |
| 2 | `settings-no-business-imports` | 本期不改动 `nexa/composition/settings.py` |
| 3 | `l3-no-direct-write-path` | `business_ops` 与所有 `nexa/l3_scenarios/**` **严禁**导入 `nexa.l4_capabilities.biz.commands` 或 `nexa.contracts.ports.connector_write`（仅调用注入的 `ToolExecutor` 并使用 `contracts/tool.py` 的 `ToolWriteResult`/`ToolReconcileResult`） |
| 4 | `l6-only-imports-contracts` | `operation_ledger_repo.py`、`demo_ticket_write.py`、`run_repo.py` 仅导入 `nexa.contracts.*`、L6 内部与驱动，严禁导入 `l2`/`l4`/`x1`/`composition` |
| 5 | `x2-eval-decoupled-from-l3-catalog` | 不改动 `x2_observability.evaluation` |
| 6 | `entrypoints-only-via-composition` | 本期不改动 `entrypoints/` |
| 7 | `l1-no-direct-skip-layers` | `l1_interface/http/approvals.py` 仅调 L2 `RunService` 与 `api.admin.{deps,security}`，严禁导入 `l3`/`l4`/`l5` |
| 8 | `l1-no-l6-or-composition` | `l1_interface/http/approvals.py` 严禁导入 `l6_adapters` 或 `composition` |
| 9 | `l2-no-reverse-or-l6-deps` | `run_service.py` 严禁导入 `l1_interface`、`l6_adapters`、`composition` |
| 10 | `l2-no-direct-write-commands` | `run_service.py` 严禁导入 `l4_capabilities.tools`/`biz.commands` 或 `connector_write`；`RECONCILING` 仅通过状态推进与入队交由 L3 调用 L4 |
| 11 | `l3-no-reverse-or-l6-deps` | `business_ops`、`langgraph_bridge.py`、`hitl.py` 严禁导入 `l1`/`l2`/`l6`/`composition` |
| 12 | `l4-no-reverse-or-l6-deps` | `l4_capabilities/tools/*` 与 `biz/commands/*` 仅依赖 `contracts` 与 `x1_governance.audit` |
| 13 | `l5-no-reverse-or-l6-deps` | 本期不改动 `l5_model_gateway` |
| 14 | `business-layers-no-x2-evaluation` | 各业务层不导入 `x2_observability.evaluation` |
| 15 | `no-external-drivers-outside-l6` | `psycopg` / `psycopg_pool` / `procrastinate` 等驱动仅限 `l6_adapters` 与 `composition`（同步受 Ruff `TID251` 检查） |

**互补静态门禁红线**：
- **`test_l2_has_no_scenario_graph_node_names`**：PR 2 同步将 `business_ops` 图节点（`plan_write`、`execute_write`）纳入检查清单，确保 `l2_application/**/*.py` 中零引用。
- **`assert_routes_classified` & `test_route_policies.py`**：PR 3 新增的 6 条审批路由全部登记在 `ROUTE_POLICIES`，未分类路由会在应用启动阶段直接报错拒绝注册。
- **`test_nexa_contracts.py`**：PR 1 同步更新全部新增 DTO 与端口方法的精确类型注解及反射签名断言。

---

## 七、AC-1 ~ AC-8 验收对照与每 PR 共同质量门禁

### 7.1 AC-1 ~ AC-8 验收追踪矩阵

| AC | 交付 PR | 验收测试文件 | 核心客观通过判定 |
|---|---|---|---|
| **AC-1** | PR 1 | `tests/unit/test_nexa_contracts.py`<br>`tests/integration/test_operation_ledger_repo.py` | 并发 `reserve_once` 至多 1 个 `NEW` + 审批原子 CAS `consumed`；旧 fencing/过期租约必抛 `StaleLease`；8 项审批绑定/过期/非 `approved` 必抛 `ApprovalMismatch`（含结构化 `reason`）且不消费原审批；既有 `succeeded` → `REUSE`、`in_flight`/`unknown` → `RECONCILE`、`failed` → `VersionConflict`、载荷冲突 → `ApprovalMismatch` |
| **AC-2** | PR 1 | `tests/unit/test_nexa_tools.py`<br>`tests/unit/test_nexa_write_tools_and_reconcile.py`<br>`tests/integration/test_nexa_tools.py` | `biz_create_ticket@1` 严格走 `ToolExecutor → biz/commands → BizWritePort`；Schema/`target_resource`/X1 拒绝写 `denied` 审计且 `send_count == 0`；`approval_policy` 三模式生效（`policy_driven` fail-closed）；外部写超时/断连标 `unknown` 返回 `RECONCILE_REQUIRED`；`reconcile()` 四态 + `supports_lookup=False` + 终态短路（`lookup_count == 0`）；`offline_replay` 仅复用历史 `succeeded` 否则 `ReplayBlocked` 且零写零查单 |
| **AC-3** | PR 2 | `tests/unit/test_run_service.py`<br>`tests/integration/test_run_execution_engine.py`<br>`tests/integration/test_run_reconcile_and_invalidation.py` | `ScenarioOutcome("reconcile")` 同事务提交 `RECONCILING` 并入队 `nexa.advance_run`；`acquire_lease` 放行 `reconciling` 并透传 `LeaseToken`；`commit_transition` 同事务失效旧审批、落盘新审批、消费原信号、写失效/新审批事件并保持 `WAITING_APPROVAL`，`before_commit_hook` 故障整事务回滚 |
| **AC-4** | PR 2 | `tests/unit/test_nexa_scenario_kernel.py`<br>`tests/integration/test_golden_counterexample_1_reapproval.py` | 黄金反例 ①：`plan_write` 中断期间 `send_count == 0`；改参/改目标/换 `operation_id`/过期四场景均被 L4 抛 `ApprovalMismatch` 阻断、旧审批置 `invalidated`/`expired`、生成 `rev2` 新审批 B、批准 B 后 `SUCCEEDED`（`send_count == 1`）；边界 `interrupt_id` 不匹配与 `rejected` 均转 `FAILED` |
| **AC-5** | PR 2 | `tests/unit/test_nexa_composition.py`<br>`tests/integration/test_golden_counterexample_2_crash_reconcile.py` | 黄金反例 ②：Worker 1 写后崩溃（`send_count == 1`）→ Worker 2 接管命中 `in_flight` 零重发 → `RECONCILING` 自动入队 → `reconcile()` 四态 + `supports_lookup=False` 精准收敛至 `SUCCEEDED`/`FAILED`/`MANUAL_REVIEW`；旧 Worker 持旧 fence 必抛 `StaleLease`；`offline_replay` 拒接写连接器/可写账本且零写零查单 |
| **AC-6** | PR 3 | `tests/unit/test_x1_policy_engine.py`<br>`tests/unit/test_run_service.py`<br>`tests/integration/test_route_policies.py`<br>`tests/integration/test_approvals_api_e2e.py` | `roles.py` / `PolicyEngine` 支持 `approvals:read` / `approvals:decide` / `not_owner` 与 `v1-default` 零 DDL 兼容；`employee` 仅见本人审批且决策返 `403`；`admin` 自审批被 X1 + L2 双重拒绝返 `403` 并写 `denied` 审计；6 条审批路由全部登记 `ROUTE_POLICIES`，未登录 `401`、缺 CSRF/Origin `403` |
| **AC-7** | PR 3 | `tests/integration/test_approvals_api_e2e.py` | 员工 `POST /runs` 启动 `business_ops` → `GET /approvals` & `GET /approvals/{id}` 完整字段 → 非 owner 管理员 `POST /approvals/{id}/decision` 返 `200`（冲突 `409`、非法字段 `422`、不存在/跨租户 `404`）→ Worker 完成写入转 `SUCCEEDED` → SSE 收到顺序递增 `approval.requested`、`approval.decided`、`run.succeeded` 且账本/审计一致 |
| **AC-8** | PR 1, PR 2, PR 3 | 见 7.2 共同质量门禁 | 零 DDL（`backend/migrations/` 无改动，`alembic_head() == "0005"`）；零前端改动；`ruff check`/`format`、`lint-imports`（`Contracts: 15 kept, 0 broken`）、全量 `pytest`（含 `test_l2_has_no_scenario_graph_node_names`）与前端 `lint`/`typecheck`/`build` 全部退出码 `0` |

### 7.2 每个 PR 的共同质量门禁与测试环境要求

每个 PR 改动前与改动后均须执行以下完整校验（全部退出码为 `0` 方可合入）：

```sh
# 1. 后端静态检查、15 条架构防腐合约与全量测试（必须在 backend/ 下执行）
cd backend
uv run ruff check .
uv run ruff format --check .
uv run lint-imports          # 必须输出 Contracts: 15 kept, 0 broken
uv run pytest -rs            # 默认排除 -m model；隔离临时真 PG 上集成测试不得因缺权限/扩展被 skip

# 2. 前端未改动回归校验（必须在 frontend/ 下执行）
cd ../frontend
npm run lint && npm run typecheck && npm run build

# 3. 范围、零 DDL 与空白检查（仓库根执行）
cd ..
git diff --check
git diff --name-only origin/main...HEAD -- backend/migrations/ frontend/ docs/req/89/spec.md  # 必须为空
```

**测试环境硬性约束**：
- 保持 `LANGSMITH_TRACING=false`，全流程离线运行，不依赖真实外部模型/业务系统 API 或本地 BGE-M3 权重。
- `DATABASE_URL` 指向本机隔离测试 PostgreSQL（测试账号具备 `CREATEDB` 与安装 `vector` 扩展权限），集成测试统一使用临时隔离库，**严禁删除或修改 `ingest_bge_m3_1024` 中的任何既有数据**。
- 任一 AC 对应的集成测试若因缺失 `DATABASE_URL`、`CREATEDB` 权限或 `vector` 扩展被 `SKIPPED`，视为该 AC 未通过，须修复测试环境后重跑取绿。
