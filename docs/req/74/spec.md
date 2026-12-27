ui: false

# 需求 74：[Spike · 阻塞 I-2/I-3] 验证 Procrastinate 同事务入队与 LangGraph 延迟提交 Checkpointer

- Issue：[Agile-Spark/nexa-agent#74](https://github.com/Agile-Spark/nexa-agent/issues/74)
- 基准分支：`main`
- 需求定位：Nexa Agent v1 架构重构（6 主层 + 2 实体横切面）的 **Phase 0 前置 Spike（I-0）**，阻塞 Phase 1 的 I-2（Alembic 三面 Schema 与 X1 最小身份/策略）与 I-3（L2 RunService 原子提交、L6 DeferredPostgresSaver、心跳续租/Lease Sweeper 与 SSE 续传）。
- 界面标记说明：`ui: false`（纯后端技术验证与架构契约冻结，不涉及任何前端页面、组件、样式或交互变更）。

## 背景与目标

在进入 Nexa Agent v1 Phase 1 正式开发前，需要在真实 PostgreSQL 环境下提前验证两个高风险开源集成点，避免在 I-2 / I-3 阶段返工：

1. **Procrastinate 3.8.0+ 外部连接同事务入队**：验证在外部 `psycopg3` 异步连接与事务内使用 Procrastinate 真实 API `task.configure(connection=conn).defer_async(...)` 实现业务状态更新与任务入队同事务提交/回滚，以及异常重投与重复入队幂等行为。
2. **LangGraph 1.3.x 延迟提交 Checkpointer 与单写者恢复闭环**：验证薄 `DeferredPostgresSaver` 在图执行期间缓冲写入，并在 L2 `commit_transition` 同一个 `psycopg` 事务内与 `run_checkpoint_refs` 桥接表、运行态业务表及 Procrastinate 入队一起原子提交或回滚；恢复时按精确 `checkpoint_id` 载入（禁止按 `latest` 恢复），并验证单写者租约、`fencing_token` 旧写隔离及最小 `interrupt()` / `Command(resume=...)` 暂停恢复闭环。

**目标**：
- 在真实 PostgreSQL 上通过可重复运行的 pytest 集成测试验证上述两个高风险集成点及故障/并发边界；
- 产出 Spike 结论报告文档，明确冻结 L6 `DeferredPostgresSaver`、`CheckpointBatch` 交接与同事务入队 `JobQueuePort` 的类型化签名与行为约束，并附实测版本、踩坑记录、Procrastinate stalled job 行为调研及供 I-2 采用的 DDL 草案；
- 全程与现网运行路径完全隔离，不破坏仓库现有测试、lint 与 build。

## 范围 / 不做什么

### 范围

- **后端依赖新增**：
  - `backend/pyproject.toml` 与 `backend/uv.lock`：新增 `procrastinate>=3.8.0` 依赖（允许 3.8.0+ 最新稳定版，在报告与 `uv.lock` 中记录实测版本）。
- **最小 Spike 隔离实现**：
  - 在 `backend/src/rag_agent/` 下新增独立隔离的 Spike 子模块（与现有 `backend/src/rag_agent/agent/checkpoints.py` 完全隔离，具体目录名由 plan 确定），包含最小 `CheckpointBatch`、`DeferredPostgresSaver`、Procrastinate 同事务入队适配器（`JobQueuePort` 最小实现）及单事务提交辅助函数。
- **可复现真 PG 集成测试（长期保留）**：
  - 在 `backend/tests/integration/` 下新增标记 `@pytest.mark.integration` 的验证用例，沿用现有 `database_url` fixture（无 `DATABASE_URL` 或不可连时自动 `pytest.skip`）与 `ingest_test_*` 临时 schema 隔离及自动清理约定；
  - 测试夹具在临时 schema 内创建 `runs`、`run_checkpoint_refs`、`approvals`、`run_signals`（及必要时的 `run_events`）最小表，初始化 `AsyncPostgresSaver.setup()` 与 Procrastinate schema，测试结束后随临时 schema 一并 `drop_schema`。
- **Spike 结论报告文档**：
  - 在 `docs/architecture/` 下新增 Spike 结论报告（如 `docs/architecture/v1-runtime-spike-report.md`），冻结接口签名与行为契约并记录实测结论与 DDL 草案。

### 不做什么

- **不改动现网运行路径与 `approval_required_paths`**：不修改 `backend/src/api/admin/workers.py`、`backend/src/rag_agent/agent/checkpoints.py`、`backend/src/rag_agent/agent/runtime.py`、`backend/src/rag_agent/infrastructure/db/migrate.py`、`backend/src/rag_agent/identity/` 或 `backend/src/api/admin/routers/auth.py`。
- **不引入 Alembic 或三面正式迁移**：不创建 `control` / `knowledge` / `runtime` 正式 Schema 迁移（归 I-2）。
- **不搭建 `nexa/` 6+2 目录骨架与 CI 依赖门禁**：不引入 `import-linter` 或重构现有目录结构（归 I-1）。
- **不实现完整 L2 `RunService`、心跳续租、完整 Lease Sweeper 与 SSE 续传**：仅在测试内使用最小 sweeper 逻辑验证租约过期重入队与接管闭环，并记录 Procrastinate 自身 stalled job 实测行为供 I-3 参考（完整实现归 I-3）。
- **不改动 `frontend/` 任何文件**。

## 默认假设（待主人在 spec 确认门禁一并拍板）

以下 5 项默认假设基于 Intake 核查报告整理，已作为本 spec 的设计基线：

1. **代码与依赖落点**：在 `backend/pyproject.toml` 新增 `procrastinate>=3.8.0` 依赖（允许 3.8+ 最新稳定版并在报告与 `uv.lock` 记录实测版本）；Spike 最小适配代码放在 `backend/src/rag_agent/` 下独立隔离包，与现有 `agent/checkpoints.py` 完全隔离；验证用例放入 `backend/tests/integration/` 并长期保留（沿用 `ingest_test_*` 临时 schema 与无 `DATABASE_URL` 时 `pytest.skip` 约定），不改动现网运行路径。
2. **真实 API 与幂等语义**：同事务入队以 Procrastinate 真实 API `task.configure(connection=conn).defer_async(...)` 为准（而非 Issue 原文简写的 `defer_async(connection=conn)`）；分别断言事务回滚任务不可见、事务提交可被领取、任务异常按 retry 策略重试，以及重复入队幂等（防双 pending job）。
3. **杀进程接管边界**：验证租约过期 + 测试内最小 sweeper 重入队 + 新 Worker 以 `fencing_token + 1` 接管，且旧 Worker 持旧 fence 提交时整事务回滚；同时在报告中记录 Procrastinate 自身 stalled job 实测行为与配置供 I-3 参考（完整 Lease Sweeper 归 I-3）。
4. **测试表归属**：`runs`、`run_checkpoint_refs`、`approvals`、`run_signals`（及必要时的 `run_events`）等最小表仅由测试夹具在临时 schema 中建表，不引入 Alembic 迁移也不改 `infrastructure/db/migrate.py`（三面 Schema 迁移归 I-2），报告给出 DDL 草案供 I-2 采用。
5. **冻结签名交付形式**：Spike 结论报告（位于 `docs/architecture/` 下）以类型化 Python 代码块冻结 `CheckpointBatch`、`DeferredPostgresSaver` 与同事务入队 `JobQueuePort` 签名与行为约束，并配最小可运行 Spike 实现与 pytest 集成测试。

## 验证规格与交付要求

### 1. Procrastinate 3.8.0+ 外部 `psycopg` 连接同事务入队

- **Connector 与 Schema 隔离**：使用 Procrastinate `PsycopgConnector`（通过 `options='-c search_path="<temp_schema>"'` 或等价连接选项限定在 `ingest_test_*` 临时 schema），在测试夹具内应用 Procrastinate schema，不污染 `public` 或 `ingest_bge_m3_1024`。
- **同事务 API**：在调用方显式开启的外部 `psycopg.AsyncConnection` 事务（`async with conn.transaction():`）内，同时执行业务表写入与 `await task.configure(connection=conn).defer_async(...)`，由调用方控制 `commit` / `rollback`。
- **必测场景**：
  1. **事务回滚不可见**：在同一事务内写入业务行并调用 `defer_async`，随后主动抛错回滚事务，断言业务行与 `procrastinate_jobs` 中对应任务均不可见，Worker 无法领取。
  2. **事务提交可领取**：事务正常提交后，启动异步 Worker（或单次消费）能够领取并执行任务，任务进入完成状态。
  3. **异常重试（重投）**：配置带重试策略（`retry=...`）的任务，首次执行抛异常后任务重新排队并被再次领取执行，最终成功完成且重试计数符合预期。
  4. **重复入队幂等（防双 pending job）**：对同一业务任务（通过 `queueing_lock` 等机制）在存在 pending job 时重复调用 `defer_async`，验证不会产生重复 pending job（`procrastinate_jobs` 中对应任务待执行记录数严格为 `1`），且明确记录重复入队时的异常类型/返回行为供 L2/L6 适配处理。

### 2. LangGraph 1.3.x 延迟提交 Checkpointer 与 `run_checkpoint_refs` 桥接表

- **薄 `DeferredPostgresSaver` 机制**：
  - 在 LangGraph 图执行期间（`StateGraph` 运行期），`aput` 与 `aput_writes` 将待落盘记录缓冲至不透明的 `CheckpointBatch`，不直接提交到 PostgreSQL，确保图执行中途崩溃或上层业务事务失败时不留半截 checkpoint；
  - 提供同连接事务内的 `flush(conn, batch)`（或等价签名），在同一个 `psycopg.AsyncConnection` 事务内将缓冲的 checkpoint 写入 `langgraph-checkpoint-postgres` 原生表（`thread_id = f"{tenant_id}:{run_id}"`），并同步写入 `run_checkpoint_refs(tenant_id, run_id, checkpoint_id, state_version, created_at)` 与业务状态表（如 `runs`）；
  - 当该事务回滚时，`checkpoints`、`checkpoint_writes`、`run_checkpoint_refs` 与 `runs` 状态变更全部原子回滚，无残留行；当事务提交时，四者全部原子可见。
- **精确 `checkpoint_id` 恢复（禁止 `latest`）**：
  - 针对同一 `thread_id` 写入至少两个不同 `state_version` 对应的 checkpoint（例如 `cp_1`、`cp_2`），并分别登记到 `run_checkpoint_refs`；
  - 验证按精确 `checkpoint_id = cp_1` 载入可准确还原 `cp_1` 对应状态（而非自动取最新的 `cp_2`），确保恢复路径显式传入精确 `checkpoint_id`，禁止依赖 `latest`。

### 3. 单写者租约、`fencing_token` 旧写隔离与最小 `interrupt()` 闭环

- **并发旧写隔离（Fencing Token）**：
  - 模拟 Worker A 持有 `(lease_owner='worker-a', fencing_token=1, state_version=1)` 执行图并产生 `CheckpointBatch` 与后续待入队任务；
  - 在 Worker A 提交前，租约被新 Worker B 接管（`lease_owner='worker-b', fencing_token=2`）；
  - Worker A 持旧 `fencing_token=1` 进入单事务提交：先 flush `CheckpointBatch` 与同连接 `defer_async`，再对 `runs` 执行条件更新（`WHERE tenant_id=$1 AND run_id=$2 AND state_version=$3 AND lease_owner=$4 AND fencing_token=$5 AND lease_until > clock_timestamp()`），影响行数为 `0` 时抛出旧租约错误并触发**整事务回滚**；
  - 断言回滚后：旧 Worker 的 checkpoint、`run_checkpoint_refs`、`runs` 状态与 Procrastinate 新任务全部未落盘，Worker B 的租约与状态不受影响。
- **最小 `StateGraph` + `interrupt()` / `Command(resume=...)` 闭环**：
  - 构造最小两阶段图：节点 1 产出审批草案并调用 `interrupt(...)` 暂停 → L2 同事务提交 `WAITING_APPROVAL`、`CheckpointBatch`、`run_checkpoint_refs` 与 `approvals(pending)`；
  - **重复审批决定幂等**：连续两次提交相同的审批决定（相同 `approval_id` / 决策请求），仅首次 CAS 成功（`approvals: pending → approved`、`runs: WAITING_APPROVAL → QUEUED`、`state_version + 1`、写 `run_signals` 并同事务 `defer_async` 恢复任务），第二次被幂等拦截，断言 `run_signals` 仅 1 条、待执行恢复 job 仅 1 条、图恢复（`Command(resume=...)`）仅执行 1 次并最终推进到 `SUCCEEDED`。
  - **领单后杀进程接管（无客户端重试）**：
    - Worker 1 领取恢复任务、获取租约（`fencing_token = k`）后模拟进程被杀（不提交结果、也不触发客户端重试）；
    - 将租约推进至过期（`lease_until < clock_timestamp()`）后，由测试内最小 sweeper 扫描失租 Run 并幂等重新入队；
    - Worker 2 领单后以 `fencing_token = k + 1` 接管，按 `runs.checkpoint_id` 精确载入 checkpoint 并读取 `run_signals` 经 `Command(resume=...)` 完成图执行与原子提交（`SUCCEEDED`）；
    - 若模拟 Worker 1 复活并持旧 `fencing_token = k` 尝试提交，整事务回滚被拒，最终状态与结果唯一且正确。

### 4. Spike 结论报告文档（`docs/architecture/`）

报告须包含以下必备章节，直接作为 I-2 与 I-3 的落地依据：
1. **实测环境与依赖版本矩阵**：Python、PostgreSQL、`psycopg`、`langgraph`、`langgraph-checkpoint-postgres`、`procrastinate` 实测版本及兼容性结论（与 `backend/uv.lock` 一致）。
2. **冻结的 L6 接口签名与行为约束（类型化 Python 代码块）**：
   - `CheckpointBatch` 数据结构/协议签名（L3 产出、L2 透传、仅 L6 消费）；
   - `DeferredPostgresSaver` 签名与事务约束（`aput` / `aput_writes` 缓冲、`take_batch` / `flush(conn, batch)`、按精确 `checkpoint_id` 读取、禁止 `latest`）；
   - 同事务入队 `JobQueuePort` 签名与约束（同连接 `defer_async`、幂等键/`queueing_lock` 约定、异常与重试语义）。
3. **Procrastinate 实测行为与踩坑记录**：包括真实外部连接 API `task.configure(connection=conn).defer_async(...)`、`search_path` schema 隔离、连接 `autocommit` / 事务嵌套注意事项、重复入队冲突行为，以及 **Procrastinate 自身 stalled job 机制的实测行为/配置参数说明**（供 I-3 设计完整 Lease Sweeper 参考）。
4. **供 I-2 采用的最小运行态表 DDL 草案**：包含 `runs`、`run_checkpoint_refs`、`approvals`、`run_signals`（及 `run_events`）的建表 SQL 草案，明确 `tenant_id` 复合主外键与关键唯一约束。

## 验收标准

- **AC-1（Procrastinate 3.8.0+ 外部连接同事务入队、重试与幂等）**：在配置 `DATABASE_URL` 的真实 PostgreSQL 环境中，运行 `cd backend && uv run pytest -m integration` 中对应的 Procrastinate Spike 用例（使用 `ingest_test_*` 临时 schema 与真实 API `task.configure(connection=conn).defer_async(...)`），全部通过并分别验证：(1) 外部 `psycopg` 事务回滚时任务在 `procrastinate_jobs` 中不可见且不可被领取；(2) 事务提交后任务可被 Worker 正常领取执行完成；(3) 任务执行抛异常后按 retry 策略重投并成功；(4) 同一业务任务存在 pending job 时重复入队不产生双 pending job。
- **AC-2（LangGraph 1.3.x 延迟提交 Checkpointer 与精确 `checkpoint_id` 恢复）**：在真实 PostgreSQL 环境中运行对应的 Checkpointer Spike 集成测试，全部通过并分别验证：(1) 薄 `DeferredPostgresSaver` 在图执行期间缓冲 `aput` / `aput_writes` 写入至 `CheckpointBatch`，未 flush 前数据库中无新 checkpoint 行；(2) 在同一 `psycopg` 事务内 flush `CheckpointBatch`、写入 `run_checkpoint_refs`（`thread_id = f"{tenant_id}:{run_id}"`）并更新业务状态，事务提交时全部原子可见，事务回滚时全部原子回滚无残留；(3) 同一 `thread_id` 存在多个 checkpoint 版本时，按精确 `checkpoint_id` 载入能准确还原指定历史版本状态，而非按 `latest` 载入最新版本。
- **AC-3（旧 `fencing_token` 整事务回滚与最小 `interrupt()` 暂停/恢复闭环）**：在真实 PostgreSQL 环境中运行对应的并发与恢复闭环集成测试，全部通过并分别验证：(1) 旧 Worker 持旧 `fencing_token` 提交时，条件更新 `runs` 影响行数为 `0` 并触发整事务回滚，缓冲的 checkpoint、`run_checkpoint_refs`、`runs` 与同连接 Procrastinate 入队全部不落盘；(2) 最小 `StateGraph` + `interrupt()` / `Command(resume=...)` 闭环中，重复提交相同审批决定保持幂等（不产生双 `run_signals`、双 job 或双恢复）；(3) Worker 领单后模拟进程被杀（无客户端重试），租约过期后经测试内最小 sweeper 重入队，新 Worker 以 `fencing_token + 1` 接管并按精确 `checkpoint_id` 恢复完成至 `SUCCEEDED`，旧 Worker 迟到提交被拒并整事务回滚。
- **AC-4（Spike 结论报告与冻结签名交付）**：在 `docs/architecture/` 下交付 Spike 结论报告文档，审阅确认包含：(1) 与 `backend/uv.lock` 一致的实测依赖版本及兼容结论；(2) 类型化 Python 代码块冻结 `CheckpointBatch`、`DeferredPostgresSaver` 与同事务入队 `JobQueuePort` 签名与行为约束；(3) 外部连接同事务 API、幂等行为、踩坑清单及 Procrastinate 自身 stalled job 实测行为与配置说明；(4) 含 `tenant_id` 复合主外键的运行态最小表 DDL 草案供 I-2 采用。
- **AC-5（现网路径隔离、跳过约定与仓库全量检查全绿）**：核对 `git diff` 确认未改动 `frontend/`，且未改动 `backend/src/api/admin/workers.py`、`backend/src/rag_agent/agent/checkpoints.py`、`backend/src/rag_agent/agent/runtime.py`、`backend/src/rag_agent/infrastructure/db/migrate.py` 及其他 `approval_required_paths` 文件；验证未设置 `DATABASE_URL` 时新增集成测试自动 `pytest.skip`；并依次执行以下全量命令全部退出码为 `0`：
  - `cd backend && uv run ruff check . && uv run ruff format --check .`
  - `cd backend && uv run pytest`（在配置 `DATABASE_URL` 的本机 PG 环境下实际执行新增及既有集成测试并全部通过）
  - `cd frontend && npm run lint && npm run typecheck && npm run build`

## 待确认问题

本 spec 已将 Intake 阶段的 5 项默认假设作为基线写入，请主人在 spec 确认门禁一并确认（如无异议可直接按默认推进至 plan 阶段）：

1. **代码与依赖落点**：在 `backend/pyproject.toml` 新增 `procrastinate>=3.8.0`（允许 3.8+ 最新稳定版并记录实测版本于 `uv.lock` 与报告）；Spike 最小适配代码放 `backend/src/rag_agent/` 下独立隔离包，集成测试放 `backend/tests/integration/` 长期保留（沿用 `ingest_test_*` 临时 schema 与无 `DATABASE_URL` skip 约定），不改现网路径。是否确认？
2. **AC-1 真实 API 与幂等语义**：同事务入队以真实 API `task.configure(connection=conn).defer_async(...)` 为准，分别断言回滚不可见、提交可领取、异常重试与重复入队防双 pending job 幂等。是否确认？
3. **AC-3 杀进程接管边界**：测试验证「租约过期 + 测试内最小 sweeper 重入队 + 新 Worker 以 `fencing_token + 1` 接管 + 旧 fence 提交整事务回滚」，并在报告中记录 Procrastinate 自身 stalled job 实测行为/配置供 I-3 参考（完整 Lease Sweeper 归 I-3）。是否确认？
4. **测试表归属**：`runs`、`run_checkpoint_refs`、`approvals`、`run_signals` 等最小表仅由测试夹具在临时 schema 建表，不引入 Alembic 迁移也不改 `infrastructure/db/migrate.py`（三面 Schema 迁移归 I-2），报告给出 DDL 草案供 I-2 采用。是否确认？
5. **冻结签名交付形式**：在 `docs/architecture/` 下的 Spike 结论报告中以类型化 Python 代码块冻结 `CheckpointBatch`、`DeferredPostgresSaver` 与 `JobQueuePort` 签名与行为约束，并配套最小可运行 Spike 实现与 pytest 集成测试。是否确认？
