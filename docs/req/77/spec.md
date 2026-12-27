ui: false

# 需求 77：[Phase 1 · I-3] 实现 L2 RunService 原子提交、L6 DeferredPostgresSaver、心跳续租、Lease Sweeper 与 SSE 续传

- Issue：[Agile-Spark/nexa-agent#77](https://github.com/Agile-Spark/nexa-agent/issues/77)
- 基准分支：`main`（基于 #76 / PR #82 合入后的最新 `origin/main`）
- 需求分级：`high`（涉及运行态核心状态机、事务一致性、租约围栏、Alembic 迁移/启动门禁与 L1 认证/SSE 接入）
- 界面标记说明：`ui: false`（纯后端运行态底座、L2 执行面、L6 持久化/队列适配与 L1 HTTP/SSE 端点实现，不改动任何前端页面、组件、样式或交互）。

## 背景与目标

本需求是 **Nexa Agent v1 架构重构（6 主层 + 2 实体横切面）** 的 **Phase 1 · I-3**，严格依据《Nexa Agent 顶层分层架构设计规范 v1》、《Nexa Agent v1 详细设计方案》、#74 Runtime Spike 结论报告（[v1-runtime-spike-report.md](../../architecture/v1-runtime-spike-report.md)）、#75 `nexa/` 6+2 骨架与防腐门禁，以及 #76 已落地的三面 Schema 与 X1 安全治理门面推进。

本需求落地 **顶层契约二（Run + Checkpoint + 事件原子提交与断线续传）** 与 **黄金反例 ③（暂停提交时宕机）** 的完整运行态底座，为后续 I-5 场景迁移与 Phase 2 审批/写操作对账提供强一致的执行引擎。

**目标**：
1. 在 `nexa/l6_adapters/` 实现生产级 `DeferredPostgresSaver`、`Procrastinate` 队列适配器与 `RunStorePort` / `EventStreamPort` 仓储，在单个 `psycopg` 事务内原子提交 Checkpoint、`run_checkpoint_refs`、`runs` 条件状态迁移、`approvals`、`run_signals` 消费标记、`run_events`（Outbox）与下一步任务入队，并在 COMMIT 成功后才触发 `NOTIFY`。
2. 在 `nexa/l2_application/execution/` 实现 `RunService`、`SessionService`、`LeaseSweeper` 与最小路径 `EventRelay`，完成 `RunSnapshot` 冻结、单写者租约领取、后台按 `ttl / 3` 条件续租（失租立即取消本地执行）、审批决策单短事务持久化链，以及覆盖 `running` 失租与 `queued + job doing` 卡死两类场景的自动接管。
3. 将 `entrypoints/worker.py` 升级为可运行的 Procrastinate Worker 启动入口并挂载周期 `lease_sweeper`。
4. 在 `nexa/l1_interface/` 实现并向 `api/admin/app.py` 挂载 `POST /runs` 与 `GET /runs/{run_id}/events` 两个薄端点（登记 `ROUTE_POLICIES`、接入 X1 `SecurityContext`、Origin/CSRF 防护与 `Last-Event-ID: run_id:seq` 断线续传去重，L1 不持租约）。

## 范围 / 不做什么

### 范围

本需求保持单个 Issue，后续在 `plan` 阶段建议分两阶段提交（例如 I-3a: L6 + L2 + Worker、I-3b: L1 + SSE + 端到端集成验收）。允许新增或改动的范围如下：

- **共享契约扩展（零第三方依赖）**：
  - `backend/src/nexa/contracts/run.py`、`backend/src/nexa/contracts/errors.py`、`backend/src/nexa/contracts/ports/runstore.py`、`backend/src/nexa/contracts/ports/queue.py`：补充运行态 DTO（`RunRecord`、`ChatSessionRecord`、`LeaseToken`、`TransitionCommand`、`TransitionResult`、`EnqueueSpec`、`EnqueueResult`、`ApprovalDecisionCommand`、`StaleRunCandidate` 等）、领域异常（`ExactCheckpointRequiredError`、`ExactCheckpointNotFoundError`、`IdempotencyConflictError`、`InvalidCursorError` 等）与 `RunStorePort` / `EventStreamPort` / `JobQueuePort` 端口签名（严禁引入任何第三方框架或驱动）。
- **数据库迁移与启动门禁修复（按需）**：
  - 表结构以《详细设计方案 v1》及 `origin/main` 已落地的 #76 三面 Schema（`backend/migrations/sql/three_planes.sql`、`0001`–`0003`）为准；
  - 若 I-3 需要补充索引或最小字段迁移（新增 Alembic revision `0004`），必须同步修复 #76 遗留项：`backend/src/nexa/l6_adapters/db/alembic_runner.py` 取消硬编码 `_REQUIRED_CONTROL_REVISION = "0003"`，改为动态读取当前 Alembic head（并保证部署镜像/单测行为一致），同步更新 `baseline.py` 校验口径，且严禁出现 `CREATE EXTENSION`。
- **L6 运行态与队列适配器（`backend/src/nexa/l6_adapters/`）**：
  - `checkpointer/`：`DeferredPostgresSaver` 与 `CheckpointBatch`（严格沿用 #74 Spike 冻结签名与行为，恢复必须按精确 `checkpoint_id`，禁止按 `latest`）；
  - `queue/`：`Procrastinate 3.12.0` 适配器（封装外部连接同事务 `defer_in_tx` 内部签名、SAVEPOINT 处理 `AlreadyEnqueued` 冲突、以及 `procrastinate_retry_job_v2` 等价卡死任务重排）；
  - `repositories/`：`run_repo.py`（实现 `RunStorePort`、`EventStreamPort` 及 `runtime.chat_sessions` 读写，承担单事务 `commit_transition`、租约领取/续租、审批决策 CAS 事务、失租/卡死扫描、Outbox 投递状态更新与 `LISTEN/NOTIFY`）。
- **L2 平台应用层执行面（`backend/src/nexa/l2_application/execution/`）**：
  - `RunService`、`SessionService`、`LeaseSweeper`、`EventRelay`（零 `psycopg`/`procrastinate`/`langgraph` 导入，全部通过 `nexa.contracts` 端口交互）。
- **装配与 Worker 启动入口**：
  - `backend/src/nexa/composition/{settings.py,container.py,wiring.py}`：补充运行态配置项（租约 TTL、心跳周期、Sweeper 间隔、EventRelay 重试上限、SSE 心跳/轮询间隔）与 L6/L2 装配；
  - `backend/src/entrypoints/worker.py`：升级为可运行的 Procrastinate Worker 启动入口（仅经 `nexa.composition` 装配）并挂载 `advance_run` 与周期 `lease_sweeper`。
- **L1 薄接口与 SSE 投影**：
  - `backend/src/nexa/l1_interface/http/` 与 `backend/src/nexa/l1_interface/sse/`：实现 `POST /runs` 与 `GET /runs/{run_id}/events`（含游标解析、历史补齐、NOTIFY + 轮询增量推流、心跳保活与终态自动关闭）；
  - `backend/src/api/admin/{app.py,deps.py,routers/__init__.py}`：挂载上述两个端点至根路径与 `/api` 前缀并登记 `ROUTE_POLICIES`。
- **单元与真 PG 集成测试**：
  - 复用 `backend/tests/integration/conftest.py` 的 `temp_database_url` 独立临时库隔离 fixture；
  - 覆盖并发双 Worker 抢占与 Fencing 拒写、心跳续租失联立即取消、Lease Sweeper 两类接管路径、黄金反例 ③（窗口 A / 窗口 B 故障注入）、精确 Checkpoint 恢复负测、审批决策持久化链、EventRelay NOTIFY + 轮询/死信标记，以及 L1 `POST /runs` 与 `GET /runs/{run_id}/events` 完整契约与断线续传测试。

### 不做什么

- 不提供审批决策、Run 取消、Run 详情/列表查询等 L1 HTTP API（本 Issue L1 仅交付 `POST /runs` 与 `GET /runs/{run_id}/events`，审批决策仅交付 L2 可被测试直接调用的持久化链，其余控制 API 另立后续 Issue）。
- 不删除 `backend/src/api/admin/workers.py`（保留至 Phase 2 入库 Pipeline 切到 Procrastinate 后统一删除）。
- 不删除 `backend/src/rag_agent/runtime_spike/`（保留作为 Spike 参考与既有回归测试，正式实现新建在 `nexa/l6_adapters/`）。
- 不实现真实业务场景迁移（`general_chat` / `knowledge_qa` 留待 I-5；本 Issue 可在测试或容器中使用最小受控桩/测试 `Scenario` 验证 L2→L6 闭环）。
- 不升级 L5 `ModelGateway`（留待 I-4），不实现 L4 写工具审批核对与 `OperationLedger` 查单对账（留待 Phase 2）。
- 不修改 `frontend/` 下任何源码。

## 已确认的边界决策与设计假设

以下 5 项决策已在 Intake 阶段由用户明确确认，设计与实现必须严格遵循：

1. **推进与拆分方式**：#76 已合入 `main`，本需求保持单个 Issue，后续在 `plan` 中分两阶段提交（如 I-3a: L6 + L2、I-3b: L1 + SSE）。
2. **数据表 DDL 与 `contracts` 扩展**：
   - 表结构以《详细设计方案 v1》及 `origin/main` 已落地的 #76 三面 Schema 为准；若 I-3 需要补充或调整迁移，必须同步将 `backend/src/nexa/l6_adapters/db/alembic_runner.py` 中硬编码的 revision `0003` 改为动态读取 Alembic head（避免 `/health` 与启动门禁误判 503）；
   - 允许扩展零第三方依赖的 `nexa/contracts/ports/{runstore,queue}.py`（如 `TransitionCommand`、审批 CAS 与事件读取端口等）；
   - L6 内部适配器沿用 #74 Spike 的 `defer_in_tx` 签名（不进入 `contracts`）；
   - 保留 `rag_agent/runtime_spike` 与 `api/admin/workers.py` 不删除。
3. **L1 端点（`POST /runs`、`GET /runs/{run_id}/events`）接口契约**：挂载至现有 `api/admin/app.py` 并登记 `ROUTE_POLICIES`、Cookie 经 X1 签发 `SecurityContext`、Origin/CSRF 防护、`text/event-stream` 仅输出 `visibility=client` 事件、`Last-Event-ID: run_id:seq` 严格按 `seq > cursor` 补齐去重、终态事件发完后关闭流、非法游标返回 400、明确请求/响应 schema、幂等键冲突码、错误码、心跳与 NOTIFY 频道。
4. **审批决策与运行控制接口范围**：本 Issue 仅在 L2 交付可被测试直接调用的审批决策持久化链；L1 仅交付 `POST /runs` 与 `GET /runs/{run_id}/events` 两个端点，审批/取消/查询 API 另立后续 Issue。
5. **Lease Sweeper、EventRelay 与 `entrypoints/worker.py` 边界**：Lease Sweeper 同时覆盖 `running` 失租（`lease_until < clock_timestamp()`）与 `queued + job doing` 卡死两类（参考 #74 Spike 报告用 `procrastinate_retry_job_v2` 等价重排）；EventRelay 做最小路径（COMMIT 后 NOTIFY + 轮询兜底、更新 `published_at` 及超重试上限标记 `dead_lettered_at`）；`entrypoints/worker.py` 升级为可运行的 Procrastinate Worker 入口并挂载周期 sweeper。

## 功能与行为规格

### 1. 数据表基线、可选迁移与 Alembic Head 动态校验

1. **复用 #76 三面运行态表**：直接使用 `runtime` Schema 中已建立的 `chat_sessions`、`runs`、`run_snapshots`、`snapshot_refs`、`run_checkpoint_refs`、`run_signals`、`run_events`、`approvals`、`operation_ledger`，以及 `langgraph-checkpoint-postgres` 3.3.0 原生表（`checkpoint_migrations`、`checkpoints`、`checkpoint_blobs`、`checkpoint_writes`）和 `procrastinate` 3.12.0 原生表（`procrastinate_jobs`、`procrastinate_events`、`procrastinate_periodic_defers`、`procrastinate_workers`）。生产运行时禁止调用第三方库的 `setup()` 或 `apply_schema_async()`。
2. **可选增量迁移（`0004`）**：若实现需要为 `runtime.run_events` 增加未发布事件扫描部分索引（如 `WHERE published_at IS NULL AND dead_lettered_at IS NULL`）或为 `runtime.runs` 补充请求输入/幂等指纹列（如 `input_payload JSONB`、`request_digest TEXT`；亦可将输入与指纹放入 `run_snapshots.manifest_jsonb` 中避免改表，由 `plan` 择定），任何新增表/列/约束仍须遵守以 `tenant_id` 为前缀的复合约束规范且禁止 `CREATE EXTENSION`。
3. **`alembic_runner.py` 动态 head 校验**：`backend/src/nexa/l6_adapters/db/alembic_runner.py` 中的 `require_alembic_head(conn)` 不再硬编码 `_REQUIRED_CONTROL_REVISION = "0003"`；当迁移目录存在时动态调用 `alembic_head()` 比对 `control.alembic_version`，确保新增 revision 后 `/health`、应用启动门禁与 `verify_db_baseline` 均正常通过。

### 2. `nexa/contracts` 运行态契约与端口扩展（零第三方依赖）

在 `nexa/contracts/` 下保持仅依赖 Python 标准库，扩展以下契约：

1. **领域异常（`nexa/contracts/errors.py`）**：
   - 保留既有 `StaleLease`、`VersionConflict`、`ResourceNotFoundError`、`AuthenticationError`、`AuthorizationError`、`ControlStoreUnavailableError`；
   - 新增 `ExactCheckpointRequiredError(DomainError)`、`ExactCheckpointNotFoundError(ExactCheckpointRequiredError)`、`IdempotencyConflictError(DomainError)`、`InvalidCursorError(DomainError)`。
2. **领域模型（`nexa/contracts/run.py`）**：
   - 保留既有 `RunStatus`、`RunSnapshot`、`RunEvent`、`EventCursor`、`ApprovalDraft`、`ResumeSignal`、`ScenarioRunContext`、`ScenarioOutcome`、`Scenario`；
   - 补充不可变数据对象：`RunRecord`（映射 `runtime.runs` 核心字段）、`ChatSessionRecord`（映射 `runtime.chat_sessions`）、`LeaseToken`（`tenant_id`、`run_id`、`owner_id`、`fencing_token`、`state_version`、`lease_until`）、`EnqueueSpec`（`queue`、`task_name`、`payload`、`queueing_lock`）、`EnqueueResult`（`job_id: int | None`、`deduplicated: bool = False`）、`TransitionCommand`（`tenant_id`、`run_id`、`expected_state_version`、`lease_owner`、`fencing_token`、`next_status`、`checkpoint_batch`、`checkpoint_id`、`approval_draft`、`consumed_signal_ids`、`candidate_events`、`result_payload`、`next_job`）、`TransitionResult`（`new_state_version`、`status`、`checkpoint_id`、`last_seq`、`events`、`approval_id`、`enqueued_job_id`）、`ApprovalDecisionCommand`（`tenant_id`、`run_id`、`approval_id`、`actor_id`、`decision: Literal["approved", "rejected"]`、`expected_state_version`、`interrupt_id`、`payload`、`next_job`）、`StaleRunCandidate`（含 `tenant_id`、`run_id`、`status`、`state_version`、`fencing_token`、`stalled_job_id`）。
3. **端口协议（`nexa/contracts/ports/{runstore,queue}.py`）**：
   - `RunStorePort`：提供 `create_run_with_snapshot(...)`（含幂等键判定、快照与 `snapshot_refs` 落盘、初始事件与同事务入队）、`get_run(...)`、`get_snapshot(...)`、`ensure_session(...)` / `get_session(...)`、`acquire_lease(...)`、`renew_lease(...)`、`commit_transition(cmd: TransitionCommand) -> TransitionResult`、`record_approval_decision(cmd: ApprovalDecisionCommand) -> TransitionResult`、`list_unconsumed_signals(...)`、`list_expired_running_runs(...)`、`recover_stalled_queued_jobs(...)`；
   - `EventStreamPort`：提供 `list_events_after(tenant_id, run_id, after_seq, *, visibility="client", limit=...)`、`list_unpublished_events(limit=...)`、`mark_events_published(...)`、`record_publish_failure(..., max_attempts=...)`；
   - `JobQueuePort`：对外仅暴露领域级入队/重试/周期任务契约（**不包含 `psycopg.AsyncConnection`**）；L6 内部适配保留 #74 Spike 冻结的 `defer_in_tx(conn, *, task_name, payload, queueing_lock=None) -> EnqueueResult` 签名，供 L6 `run_repo` 在同事务内调用。

### 3. L6 基础设施适配器规格（`nexa/l6_adapters/`）

#### 3.1 `DeferredPostgresSaver`（`nexa/l6_adapters/checkpointer/`）
- 严格沿用 #74 Spike 报告冻结的签名与行为：
  - `aput` / `aput_writes` 仅在内存按序缓冲操作（保留父快照 ID 以维持父子链），不直接写库；
  - `get_next_version` 委托底层 `AsyncPostgresSaver`；
  - `take_batch(thread_id=..., checkpoint_ns=...)` 移交并清空当前缓冲批次为 `CheckpointBatch`；
  - `flush(conn, batch)` 在调用方事务连接 `conn` 内按序重放缓冲写入，返回 `batch.latest_checkpoint_id`；
  - `aget_tuple(config)` 在 `require_exact_checkpoint_id=True`（默认）时：
    - 缺失 `configurable.checkpoint_id` 时抛出 `ExactCheckpointRequiredError`（仅对锁定版本 LangGraph 1.3.5 的 `acheckpoint_superseded` 内部探测调用放行，其他无 ID 读取一律拒绝，禁止按 `latest` 恢复）；
    - 精确 `checkpoint_id` 查询未命中时抛出 `ExactCheckpointNotFoundError`。
- 连接 `search_path` 明确指向 `runtime` Schema（确保读写 `runtime.checkpoints*` 表）。

#### 3.2 `Procrastinate` 队列适配器（`nexa/l6_adapters/queue/`）
- 使用 `Procrastinate 3.12.0` 的 `PsycopgConnector`，通过连接池 `kwargs={"options": "-c search_path=runtime,public"}`（或等价会话设置）定位 `runtime.procrastinate_*` 表；
- L6 内部 `defer_in_tx(conn, *, task_name, payload, queueing_lock=None) -> EnqueueResult` 使用 `async with conn.transaction():` 建立 SAVEPOINT 调用 `task.configure(connection=conn, queueing_lock=queueing_lock).defer_async(**payload)`；捕获 `procrastinate.exceptions.AlreadyEnqueued` 时回滚 SAVEPOINT 并返回 `EnqueueResult(job_id=None, deduplicated=True)`，不破坏外层事务；
- 提供卡死 job 重排能力：在外部事务连接 `conn` 内对失联 worker 留下的 `doing` job 调用 `procrastinate_retry_job_v2`（或等价官方 SQL 函数）将其重排为 `todo`，供新 Worker 重新领取。

#### 3.3 单事务原子提交与仓储（`nexa/l6_adapters/repositories/run_repo.py`）
- **`acquire_lease`**：短事务条件更新 `runtime.runs`：
  - 允许领取 `status = 'queued' AND (lease_until IS NULL OR lease_until < clock_timestamp())`（若指定 `expected_state_version` 则同时校验 `state_version = expected_state_version`）或 `status = 'running' AND lease_until < clock_timestamp()`；
  - 原子更新 `status = 'running'`、`lease_owner = owner_id`、`fencing_token = fencing_token + 1`、`lease_until = clock_timestamp() + make_interval(secs => ttl_seconds)`、`updated_at = clock_timestamp()` 并 `RETURNING` 租约信息；
  - 未命中任何行则抛出 `StaleLease`；提交释放连接后才返回给 L2 执行慢调用。
- **`renew_lease`**：单语句条件更新 `runtime.runs`：
  - `WHERE tenant_id = $1 AND run_id = $2 AND status = 'running' AND lease_owner = $3 AND fencing_token = $4 AND lease_until > clock_timestamp()`；
  - 更新 `lease_until = clock_timestamp() + make_interval(secs => ttl_seconds)`；返回 `rowcount == 1`。
- **`commit_transition`（单个 `psycopg` 异步事务）**：
  1. 若 `checkpoint_batch` 非空，校验 `checkpoint_batch.thread_id == f"{tenant_id}:{run_id}"`，且若同时传入 `checkpoint_id` 则必须等于 `checkpoint_batch.latest_checkpoint_id`；
  2. `SELECT state_version, lease_owner, fencing_token, last_seq, (lease_until > clock_timestamp()) AS lease_valid FROM runtime.runs WHERE tenant_id = $1 AND run_id = $2 FOR UPDATE`；若记录不存在、`lease_valid` 为假、或 `state_version` / `lease_owner` / `fencing_token` 任一不匹配，立即抛出 `StaleLease` 回滚整事务；
  3. 若 `checkpoint_batch` 非空，调用 `DeferredPostgresSaver.flush(conn, checkpoint_batch)`，校验返回的 `checkpoint_id` 一致性，并插入 `runtime.run_checkpoint_refs(tenant_id, run_id, checkpoint_id, state_version = expected + 1, thread_id = f"{tenant_id}:{run_id}")`；
  4. 条件更新 `runtime.runs`：`WHERE tenant_id = $1 AND run_id = $2 AND state_version = $3 AND lease_owner = $4 AND fencing_token = $5 AND lease_until > clock_timestamp()`，原子推进 `state_version = state_version + 1`、`status = next_status`、`checkpoint_id = COALESCE($effective_cp, checkpoint_id)`、`last_seq = last_seq + len(events)`、`result_payload = COALESCE($result_payload, result_payload)`、`lease_owner = NULL`、`lease_until = NULL`、`updated_at = clock_timestamp()`；`rowcount != 1` 抛出 `StaleLease` 回滚；
  5. 若 `approval_draft` 非空，同事务插入 `runtime.approvals`（`status = 'pending'`，携带全部强绑定字段）；若 `consumed_signal_ids` 非空，同事务更新 `runtime.run_signals SET consumed_at = clock_timestamp() WHERE tenant_id = $1 AND run_id = $2 AND signal_id = ANY($3) AND consumed_at IS NULL`；
  6. 若 `candidate_events` 非空，按 `seq = old_last_seq + 1 .. old_last_seq + N` 严格连续递增批量插入 `runtime.run_events`（`state_version = expected + 1`）；
  7. 若 `next_job` 非空，在**同一连接 `conn`** 内调用 `defer_in_tx(conn, ...)` 入队下一步任务。
  - 事务内任一步骤异常（包括故障注入崩溃）均整事务回滚，不留任何部分状态；**仅在事务 COMMIT 成功后**才触发 `NOTIFY`。

### 4. L2 平台应用层执行面规格（`nexa/l2_application/execution/`）

> **边界约束**：L2 全模块严禁导入 `psycopg`、`psycopg_pool`、`procrastinate`、`langgraph` 或 `nexa.l6_adapters`。

1. **`SessionService`**：
   - 在 `runtime.chat_sessions` 中按 `(tenant_id, session_id)` 创建、查询会话，严格校验 `principal_id` 归属（普通用户不可跨人访问，跨租户一律不可见），并在新 Run 创建时更新 `active_run_id`。
2. **`RunService`**：
   - **创建 Run 与冻结 `RunSnapshot`**：
     - 校验 `SecurityContext` 与输入合法性；若传入 `session_id` 则校验归属，未传入则自动创建会话；
     - **幂等键语义**：若提供 `idempotency_key`，计算规范化请求指纹（覆盖 `principal_id`、`scene_id`、`scene_version`、`session_id`、`input`）：
       - 同一 `tenant_id` 下首次出现 → 冻结不可变 `RunSnapshot`（记录 `scene_id`、`scene_version`、`state_codec_version`、`prompt_versions`、`tool_versions`、`policy_version`、`model_route_version`、`index_versions`、`manifest_digest`）及 `snapshot_refs`，在单事务内写入 `runs(status='queued', state_version=0)` + `run_snapshots` + `snapshot_refs` + 初始 `run.queued` 事件 + 同事务入队首步 `advance_run` 任务；
       - 同一 `tenant_id` 下已存在且请求指纹与 `principal_id` 一致 → 幂等返回既有 `RunRecord`（标记 `created=False`，不重复入队）；
       - 同一 `tenant_id` 下已存在但请求指纹或 `principal_id` 不一致 → 抛出 `IdempotencyConflictError`（L1 映射 `409 Conflict`）；
       - 不同 `tenant_id` 允许使用相同 `idempotency_key`。
   - **执行推进、单写者租约与心跳续租**：
     - Worker 调用 `advance_run(tenant_id, run_id, expected_version=...)` → 调用 `RunStorePort.acquire_lease`（短事务提交释放连接）→ 获取未消费 `ResumeSignal` 与冻结 `RunSnapshot` → 构造 `ScenarioRunContext` 启动场景推进任务；
     - 同时启动后台异步心跳协程，按 `ttl / 3` 周期调用 `RunStorePort.renew_lease`；
     - **续租失败立即取消**：一旦 `renew_lease` 返回 `False`（影响行数 = 0），立即取消本地正在执行的场景协程（`cancel()`），等待其清理退出，**绝不发起 `commit_transition`**；
     - 场景返回 `ScenarioOutcome` 后，由 `RunService` 组装 `TransitionCommand` 调用 `RunStorePort.commit_transition` 完成原子提交，随后由 `EventRelay` 在 COMMIT 后发出 `NOTIFY` 唤醒 SSE 订阅端。
   - **审批决策持久化链（L2 可直接测试调用）**：
     - 方法：`submit_approval_decision(ctx: SecurityContext, *, run_id: str, approval_id: str, decision: Literal["approved", "rejected"], expected_state_version: int, interrupt_id: str, payload: Mapping[str, Any] | None = None) -> TransitionResult`；
     - 在单个短事务内：
       1. CAS 校验 `runtime.approvals` 处于 `pending` 且归属 `(ctx.tenant_id, run_id)` 且未过期；
       2. CAS 校验 `runtime.runs` 处于 `waiting_approval` 且 `state_version == expected_state_version`；
       3. 更新 `approvals` 为 `approved` / `rejected`（记录 `decided_by = ctx.actor_id`、`decided_at = clock_timestamp()`）；
       4. 写入 `runtime.run_signals`（`kind = 'approval'`，绑定精确 `interrupt_id`、`approval_id` 与决策载荷）；
       5. 推进 `runtime.runs` 至 `queued`（`state_version = expected_state_version + 1`）并追加对应 `approval.decided` 事件（`visibility = 'client'`）；
       6. 同事务入队恢复任务 `advance_run`（带幂等 `queueing_lock = f"advance:{tenant_id}:{run_id}:v{new_version}"`）；
     - 任一 CAS 校验失败（重复审批、状态非 `waiting_approval`、版本失配、审批已过期）均抛出 `VersionConflict` 且整事务回滚，绝不产生双 job 或重复信号。
3. **`LeaseSweeper`（两类失租/卡死接管）**：
   - **路径 A（`running` 失租）**：扫描 `runtime.runs` 中 `status = 'running' AND lease_until < clock_timestamp()` 的记录，使用幂等 `queueing_lock`（如 `f"recover:{tenant_id}:{run_id}:v{state_version}:f{fencing_token}"`）重新入队 `advance_run` 任务；新 Worker 领单时由 `acquire_lease` 原子递增 `fencing_token` 并接管执行；
   - **路径 B（`queued + job doing` 卡死）**：先清理已失联 Worker 记录（或识别 `worker_id IS NULL` / 心跳超时的 `doing` job），扫描关联 `runtime.runs` 处于 `status = 'queued'` 且无有效租约、但其 `procrastinate_jobs` 停留在 `doing` 的卡死任务，在事务内通过 `procrastinate_retry_job_v2` 等价重排为 `todo`，使新 Worker 可重新领取并完成执行。
4. **`EventRelay`（最小路径：COMMIT 后 NOTIFY + 轮询兜底 + 死信标记）**：
   - **NOTIFY 频道**：统一使用固定频道名 `nexa_run_events`（避免 PG 63 字节标识符限制与频道数量膨胀），载荷为轻量 JSON `{"tenant_id": "<tid>", "run_id": "<rid>", "seq": <int>}`；
   - **即时唤醒**：`commit_transition` / `create_run` / `submit_approval_decision` 事务 COMMIT 成功后，调用 `EventRelay.notify_committed(...)` 发送 `NOTIFY` 并更新对应事件的 `published_at`；
   - **轮询兜底与死信**：提供 `flush_pending_events(max_attempts=5)` 轮询任务，扫描 `published_at IS NULL AND dead_lettered_at IS NULL` 的未发布事件重试投递：成功则写入 `published_at = clock_timestamp()`；失败则递增 `attempt`，当 `attempt >= max_attempts` 时写入 `dead_lettered_at = clock_timestamp()`，后续不再重试。
5. **`entrypoints/worker.py`**：
   - 通过 `nexa.composition.wiring.wire_worker(...)` 装配 `AppContainer` 与 Procrastinate Worker（严禁直接 import `nexa.l6_adapters` 或 `procrastinate`）；
   - 注册核心交互队列任务 `advance_run` 及周期任务 `lease_sweeper`（默认间隔可配置，如 15s）与 `event_relay` 兜底轮询；支持以 `python -m entrypoints.worker` 启动。

### 5. L1 薄接口与 SSE 断线续传契约（`nexa/l1_interface/` + `api/admin/`）

> **边界约束**：L1 仅调用 L2 服务与 X1 门面，**严禁**持有 Run 租约、直接访问数据库/驱动或跳过 L2 调用 L3–L6。

#### 5.1 路由挂载、策略登记与鉴权
- 同时挂载在根路径与 `/api` 前缀，并登记至 `backend/src/api/admin/routers/__init__.py` 的 `ROUTE_POLICIES`：
  - `("POST", "/runs"): "login"`、`("POST", "/api/runs"): "login"`
  - `("GET", "/runs/{run_id}/events"): "login"`、`("GET", "/api/runs/{run_id}/events"): "login"`
- 认证与防护：
  - 复用现网 Cookie 会话，经 X1 门面签发不可变 `SecurityContext` 挂载到 `request.state.security_context`；
  - `POST /runs` 强制校验受信任 `Origin` 与 `X-CSRF-Token`，并经 X1 策略鉴权：`action = "runs:write"`、`resource = "api:runs"`、`attrs = {"owner_id": ctx.principal_id, "target_tenant_id": ctx.tenant_id}`；
  - `GET /runs/{run_id}/events` 校验会话有效后读取目标 Run 元信息，经 X1 策略鉴权：`action = "runs:read"`、`resource = f"run:{run_id}"`、`attrs = {"owner_id": run.principal_id, "target_tenant_id": run.tenant_id}`（符合 `0003` 默认策略中 `employee` 对 `runs:*` 的 `owner_only: true` 规则；普通用户访问他人 Run 返回 `403`，Run 不存在或属其他租户返回 `404`）；
  - 所有响应携带 `Cache-Control: no-store`。

#### 5.2 `POST /runs` 请求与响应契约
- **请求头**：
  - 必填（写请求）：Cookie 会话、`Origin`、`X-CSRF-Token`；
  - 可选：`Idempotency-Key`（长度 1–128 字符，允许与请求体 `idempotency_key` 二选一；若两者同时提供且值不一致，返回 `400 Bad Request`）。
- **请求体（JSON，`extra="forbid"`）**：
  ```json
  {
    "scene_id": "general_chat",
    "scene_version": "1.0.0",
    "session_id": "optional_session_id",
    "input": {"message": "..."},
    "idempotency_key": "optional-idem-key"
  }
  ```
  - `scene_id`：必填非空字符串（1–128 字符）；
  - `scene_version`：可选非空字符串；
  - `session_id`：可选字符串，格式满足 `^[A-Za-z0-9_-]{8,64}$`（传 `null` 视为未传，传空串返回 `422`）；
  - `input`：必填 JSON 对象（`dict[str, Any]`）；
  - `idempotency_key`：可选字符串（1–128 字符）。
- **成功响应**：
  - 新建成功：`202 Accepted`；同幂等键命中既有 Run：`200 OK`；
  ```json
  {
    "run_id": "run_...",
    "session_id": "sess_...",
    "status": "queued",
    "state_version": 0,
    "snapshot_id": "snap_...",
    "created_at": "2026-12-27T06:00:00Z"
  }
  ```
- **错误状态码**：
  - `400 Bad Request`：请求头与请求体 `idempotency_key` 不一致等业务参数冲突；
  - `401 Unauthorized`：未登录或会话失效；
  - `403 Forbidden`：Origin/CSRF 校验失败或 X1 策略拒绝；
  - `404 Not Found`：指定的 `session_id` 不存在或不属于当前租户/主体；
  - `409 Conflict`：同租户下 `idempotency_key` 已被不同主体或不同请求载荷占用；
  - `422 Unprocessable Entity`：请求体 Schema 校验失败；
  - `503 Service Unavailable`：运行态存储或认证存储不可用。

#### 5.3 `GET /runs/{run_id}/events` SSE 续传契约
- **响应头**：`Content-Type: text/event-stream; charset=utf-8`、`Cache-Control: no-store`、`X-Accel-Buffering: no`。
- **游标校验（建流前执行）**：
  - 读取 `Last-Event-ID` 请求头（若缺失且提供查询参数 `last_event_id` 则使用查询参数；若两者同时提供且不一致返回 `400`）；
  - 合法格式为 `<run_id>:<seq>`，其中 `<run_id>` 必须严格等于路径参数 `run_id`，`<seq>` 为非负整数（`>= 0`）；
  - 任意非法游标（缺少冒号、非整数、负数、游标 `run_id` 与路径参数不匹配）均在建流前直接返回 **`400 Bad Request`**（JSON 错误体 `{"detail": "..."}`）。
- **事件过滤、补齐与去重**：
  - 严格仅推送 `visibility = 'client'` 的事件（`visibility = 'internal'` 事件严禁输出到 SSE）；
  - 严格按 `seq > cursor_seq` 升序查询 `runtime.run_events` 补齐历史事件；
  - 订阅 PostgreSQL `LISTEN nexa_run_events`（过滤匹配当前 `(tenant_id, run_id)` 的通知）并辅以轮询兜底（默认间隔 1s），每次唤醒均按 `seq > last_sent_seq` 增量拉取并更新内存 `last_sent_seq`，确保零漏序、不重复；
  - 每条 SSE 帧格式：
    ```text
    id: <run_id>:<seq>
    event: <event_type>
    data: <json>

    ```
- **心跳保活**：空闲超过心跳间隔（默认 15s，可配置）发送 SSE 注释帧 `: heartbeat\n\n`（不递增 `seq`）。
- **终态自动关闭与断连清理**：
  - 终态集合为 `{succeeded, failed, cancelled, manual_review, blocked_version}`；当 Run 处于终态且 `seq <= last_seq` 的全部 `visibility='client'` 事件已发送完毕后，立即关闭 SSE 流；
  - 客户端随时断连立即释放监听连接与协程资源，不影响后台 Worker 执行，客户端随后凭最新收到的 `id` 作为 `Last-Event-ID` 重连续传。

## 验收标准

- **AC-1（并发抢占、Fencing 拒写与心跳续租失联取消，本地验证）**：在独立临时 PostgreSQL 库上运行真 PG 集成测试，验证：(1) 双 Worker 并发对同一 `queued` Run 调用 `acquire_lease` 时仅一方成功获租约且 `fencing_token` 递增，另一方抛出 `StaleLease`；(2) 旧 Worker 持过期租约或旧 `fencing_token` 调用 `commit_transition` 时抛出 `StaleLease` 且整事务回滚（`runs` 状态/版本、`checkpoints`、`run_checkpoint_refs`、`approvals`、`run_events` 及后续 Procrastinate job 均零残留）；(3) 慢执行期间后台按 `ttl / 3` 周期条件续租，当租约被他方接管或续租返回 `False`（影响行数 = 0）时，本地执行任务被立即取消且不发起状态提交。
- **AC-2（失租与卡死自动接管——Lease Sweeper 两类路径，本地验证）**：在独立临时 PostgreSQL 库上运行真 PG 集成测试，验证：(1) **路径 A（`running` 失租）**：Worker 领单后模拟进程崩溃且无客户端重试，待 `lease_until < clock_timestamp()` 后运行 `lease_sweeper`，失租 Run 被幂等重新入队并由新 Worker 接管完成（`fencing_token` 递增）；(2) **路径 B（`queued + job doing` 卡死）**：模拟 Worker 在 Procrastinate `fetch_job` 后、获取业务租约前崩溃（`runs.status = 'queued'` 且关联 `procrastinate_jobs.status = 'doing'`、worker 已失联），`lease_sweeper` 经 `procrastinate_retry_job_v2` 等价机制将卡死 job 重排为 `todo` 并由新 Worker 成功领取完成。
- **AC-3（黄金反例 ③：暂停提交时宕机、精确 Checkpoint 恢复与审批决策持久化链，本地验证）**：在独立临时 PostgreSQL 库上运行真 PG 故障注入集成测试，验证：(1) **窗口 A（写 Checkpoint 后、COMMIT 前崩溃）**：在 `DeferredPostgresSaver.flush` 后、事务 `COMMIT` 前注入故障，整事务回滚，库中无 `approvals`、无 `run_events`、无新 `run_checkpoint_refs`，Run 保持原 `state_version`，重推从上一精确 `checkpoint_id` 恢复；(2) **窗口 B（COMMIT 后、SSE 推送前崩溃）**：事务已落盘 `WAITING_APPROVAL`、可读精确 Checkpoint、`run_checkpoint_refs`、唯一 `approvals(pending)` 与 `run_events`，客户端重连凭 `Last-Event-ID` 补发审批事件，仅出现 1 张审批卡且恢复恰好执行 1 次，零孤儿 Run；(3) **精确恢复约束**：`DeferredPostgresSaver` 在严格模式下缺少 `checkpoint_id` 抛出 `ExactCheckpointRequiredError`，未命中抛出 `ExactCheckpointNotFoundError`，禁止按 `latest` 恢复；(4) **审批决策持久化链**：直接调用 L2 `submit_approval_decision` 在单短事务内 CAS 校验 `approvals(pending)` 与 `runs(WAITING_APPROVAL, expected_version)` → 写 `run_signals`（绑定精确 `interrupt_id`）→ 推进 `QUEUED` → 同事务入队恢复任务；重复提交或版本/状态失配抛出 `VersionConflict` 且不建双 job。
- **AC-4（L1 `POST /runs` 与 `GET /runs/{run_id}/events` 契约、SSE 断线续传与 EventRelay，本地验证）**：在独立临时 PostgreSQL 库上运行集成测试，验证：(1) `POST /runs` 与 `GET /runs/{run_id}/events` 同时挂载于根路径和 `/api` 前缀并登记在 `ROUTE_POLICIES`，经 Cookie + X1 签发 `SecurityContext`，`POST /runs` 强制校验 Origin/CSRF 与 `runs:write`，`GET /runs/{run_id}/events` 校验 `runs:read`（含 `owner_only` 拒绝他人 403、不存在或跨租户返回 404）；(2) `POST /runs` 幂等键同主体同载荷复用既有 Run（200）、异载荷或异主体返回 `409 Conflict`、头体冲突返回 `400`；(3) `GET /runs/{run_id}/events` 仅输出 `visibility = 'client'` 事件（过滤 `internal`），非法 `Last-Event-ID`（格式错误、负序号、跨 `run_id`）返回 `400 Bad Request`；断连后携 `Last-Event-ID: <run_id>:<seq>` 重连严格按 `seq > cursor` 补齐去重，零漏序、不重复，终态事件发完后自动关闭流，且 SSE 全程不持租约；(4) `EventRelay` 在 COMMIT 后发送 `NOTIFY` 至 `nexa_run_events`，轮询兜底更新 `published_at`，连续投递失败达重试上限后标记 `dead_lettered_at`。
- **AC-5（`entrypoints/worker.py` 启动装配与 Alembic 动态 Head 校验，本地验证）**：运行单元与真 PG 集成测试验证：(1) `entrypoints/worker.py` 经 `nexa.composition` 装配 Procrastinate Worker 并成功注册 `advance_run` 与周期 `lease_sweeper` 任务；(2) `backend/src/nexa/l6_adapters/db/alembic_runner.py` 不再硬编码 revision `"0003"`，改为动态读取当前 Alembic head，在最新迁移的临时库上 `/health` 返回 `200 ok`、启动门禁与 `verify_db_baseline` 通过，且静态检查确认迁移脚本与生产代码零 `CREATE EXTENSION`。
- **AC-6（I-1 架构防腐门禁、过渡边界保留与全仓回归，本地验证）**：在 `backend/` 下执行 `uv run ruff check . && uv run ruff format --check . && uv run lint-imports && uv run pytest` 全部退出码为 `0`（验证 `nexa.contracts` 零第三方依赖、`L1`/`L2` 零 `psycopg`/`procrastinate`/`langgraph` 导入、`L6` 仅导入 `nexa.contracts`、`entrypoints` 仅经 `composition`）；确认 `backend/src/api/admin/workers.py` 与 `backend/src/rag_agent/runtime_spike/` 保持完整未删除；在 `frontend/` 下执行 `npm run lint && npm run typecheck && npm run build` 全部退出码为 `0`；核对 `git diff` 确认未修改 `frontend/` 源码。

## 待确认问题

无。Intake 阶段确认的 5 项边界与拆分决策均已严格落入本规格，无遗留阻塞项。
