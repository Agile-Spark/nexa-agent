risk: low

# 需求 74 实现计划：[Spike · 阻塞 I-2/I-3] 验证 Procrastinate 同事务入队与 LangGraph 延迟提交 Checkpointer

- **Issue**：[Agile-Spark/nexa-agent#74](https://github.com/Agile-Spark/nexa-agent/issues/74)
- **基准分支**：`main`
- **对应 Spec**：[docs/req/74/spec.md](spec.md)（已确认，`ui: false`）
- **新增依赖**：`backend/pyproject.toml` 新增 `procrastinate>=3.8.0` 并更新 `backend/uv.lock`
  - **新增理由**：Nexa Agent v1 Phase 1（I-3）需要基于现有 PostgreSQL 的异步任务队列，利用外部 `psycopg3` 异步连接在业务状态提交的同一个事务内完成任务入队（`task.configure(connection=conn).defer_async(...)`），消除状态变更与队列投递之间的双写不一致；Procrastinate 3.8.0+ 原生支持 `psycopg3` 外部连接入队、重试策略与 `queueing_lock` 幂等锁，为本 Spike 指定的验证依赖。

## 风险评估说明

对照 `.devflow/project.yaml` 与 `devflow-plan` 规则逐项核对：
- **`approval_required_paths`**：不涉及（不改动 `migrations/`、`auth/`、`.github/`、`backend/src/rag_agent/infrastructure/db/`、`backend/src/rag_agent/identity/`、`backend/src/api/admin/routers/auth.py`）。
- **现网运行路径隔离**：不改动 `backend/src/api/admin/workers.py`、`backend/src/rag_agent/agent/checkpoints.py`、`backend/src/rag_agent/agent/runtime.py` 及任何既有路由或入库/评测 worker；新增 Spike 代码完全隔离于独立包 `backend/src/rag_agent/runtime_spike/`。
- **数据迁移**：不涉及（不引入 Alembic，不修改 `infrastructure/db/migrate.py`，不触碰 `ingest_bge_m3_1024`；仅在测试夹具中于 `ingest_test_*` 临时 schema 内建表并在测试结束后 `drop_schema` 清理）。
- **权限与对外接口变更**：不涉及（`ui: false`，不改动 `frontend/` 及任何对外 HTTP/SSE 协议）。

综合判定：**`risk: low`**。

---

## 1. 改动文件与实施顺序

按「依赖锁定 → Spike 隔离核心模块 → 真 PG 集成测试 → 实测结论报告 → 全量验证」顺序推进：

| 顺序 | 文件路径 | 操作 | 变更内容 |
|---|---|---|---|
| 1 | `backend/pyproject.toml`、`backend/uv.lock` | 修改 | 在 `[project].dependencies` 新增 `procrastinate>=3.8.0`，在 `backend/` 下执行 `uv lock`（本机同步时按 AGENTS.md 约定执行 `uv sync --extra local` 避免卸掉 local torch 依赖）。 |
| 2 | `backend/src/rag_agent/runtime_spike/__init__.py` | 新增 | 独立 Spike 包入口，统一导出冻结契约、实现类与领域异常，与现有 `agent/checkpoints.py` 完全隔离。 |
| 3 | `backend/src/rag_agent/runtime_spike/contracts.py` | 新增 | 冻结的抽象与类型定义：`CheckpointBatch`、`EnqueueResult`、`JobQueuePort`（`Protocol`）、`StaleLeaseError`、`ExactCheckpointRequiredError`。 |
| 4 | `backend/src/rag_agent/runtime_spike/checkpointer.py` | 新增 | 薄 `DeferredPostgresSaver(BaseCheckpointSaver)`：执行期缓冲 `aput` / `aput_writes` 至 `CheckpointBatch`；提供外部连接同事务 `flush(conn, batch)`；强制精确 `checkpoint_id` 恢复并禁止隐式 `latest`。 |
| 5 | `backend/src/rag_agent/runtime_spike/queue.py` | 新增 | `ProcrastinateJobQueue(JobQueuePort)` 最小实现：封装 `PsycopgConnector`（支持 `search_path` 绑定临时 schema）与真实 API `task.configure(connection=conn, queueing_lock=...).defer_async(...)`，以 SAVEPOINT 保护重复入队唯一键冲突，避免污染外层业务事务。 |
| 6 | `backend/src/rag_agent/runtime_spike/tx_runner.py` | 新增 | Spike 专用单事务提交与最小恢复闭环辅助：`commit_run_transition`（`flush` + `run_checkpoint_refs` + 业务表 + 同事务 `defer_in_tx` + `runs` fencing/lease/version CAS 更新，影响 0 行抛 `StaleLeaseError` 整事务回滚）、`submit_approval_decision`（审批幂等 CAS + `run_signals` + 同事务入队）、`acquire_run_lease`（`fencing_token + 1`）、`sweep_expired_leases`（测试内最小失租扫描重入队）。 |
| 7 | `backend/tests/integration/spike_helpers.py` | 新增 | Spike 集成测试共用夹具与最小表 DDL（`runs`、`run_checkpoint_refs`、`approvals`、`run_signals`、`run_events`），复用 `conftest.py` 的 `database_url` fixture（无 `DATABASE_URL` 自动 `pytest.skip`），创建 `ingest_test_spike_*` 临时 schema 并初始化 `AsyncPostgresSaver.setup()` 与 Procrastinate schema，结束后 `drop_schema`。不改动 `conftest.py`。 |
| 8 | `backend/tests/integration/test_spike_procrastinate.py` | 新增 | AC-1 真 PG 集成测试（回滚不可见、提交可领取、异常重投、重复入队防双 pending job、stalled job 行为实测观察）。 |
| 9 | `backend/tests/integration/test_spike_deferred_checkpointer.py` | 新增 | AC-2 真 PG 集成测试（缓冲未 flush 前无落盘、同事务提交/回滚原子性、多版本按精确 `checkpoint_id` 恢复且禁止 `latest`）。 |
| 10 | `backend/tests/integration/test_spike_fencing_and_interrupt.py` | 新增 | AC-3 真 PG 集成测试（旧 `fencing_token` 整事务回滚、最小 `StateGraph` + `interrupt()`/`Command(resume=...)` 重复审批幂等、领单杀进程 → 租约过期 → 最小 sweeper 重入队 → 新 Worker `fencing_token + 1` 接管 → 复活旧 Worker 迟到提交被拒）。 |
| 11 | `docs/architecture/v1-runtime-spike-report.md` | 新增 | AC-4 Spike 结论报告：实测版本矩阵、冻结的 L6 类型化 Python 接口签名与行为约束、Procrastinate 实测行为/踩坑清单/stalled job 调研，以及供 I-2 采用的最小运行态表 DDL 草案。 |

### 明确禁止改动的文件（AC-5 核对边界）

- `frontend/` 下所有文件
- `backend/src/api/admin/workers.py`、`backend/src/api/admin/routers/auth.py`
- `backend/src/rag_agent/agent/checkpoints.py`、`backend/src/rag_agent/agent/runtime.py`
- `backend/src/rag_agent/infrastructure/db/`（含 `migrate.py`）
- `backend/src/rag_agent/identity/`
- `.github/`、`migrations/`、`auth/`

---

## 2. 核心设计要点

### 2.1 `backend/src/rag_agent/runtime_spike/` 核心抽象

1. **`CheckpointBatch`（`contracts.py`）**：
   - 不透明数据对象，由 L3 图执行结束时通过 `DeferredPostgresSaver.take_batch()` 产出，经 L2 原样透传，仅由 L6 `DeferredPostgresSaver.flush(conn, batch)` 消费；
   - 内部按调用顺序记录缓冲的 `aput` 与 `aput_writes` 条目（对可变映射做浅/深隔离拷贝，避免图后续修改污染缓冲），对外仅暴露只读属性（`thread_id`、`checkpoint_ns`、`latest_checkpoint_id`、`operation_count`、`is_empty`）。

2. **`DeferredPostgresSaver`（`checkpointer.py`）**：
   - 继承 `langgraph.checkpoint.base.BaseCheckpointSaver`，当前锁定的基线为 `langgraph==1.3.5`、`langgraph-checkpoint==4.4.1`、`langgraph-checkpoint-postgres==3.3.0`、`psycopg==3.3.10`；
   - 构造时注入底层只读 `AsyncPostgresSaver`（或连接池）以复用 `serde`、`get_next_version` 与历史快照读取；
   - `aput` / `aput_writes`：仅向内存缓冲区追加待写记录并返回符合 LangGraph 要求的 `RunnableConfig`，**绝不**直接访问数据库；
   - `aget_tuple` / `load_exact`：支持严格模式（`require_exact_checkpoint_id=True`），当恢复路径未提供 `config["configurable"]["checkpoint_id"]` 时抛出 `ExactCheckpointRequiredError`（禁止隐式按 `latest` 恢复）；在单次图执行期内如 LangGraph 内部需读取本轮刚缓冲的检查点，仅在同执行器上下文按需命中缓冲，且未 flush 前数据库零写入；
   - `flush(conn: AsyncConnection[Any], batch: CheckpointBatch) -> str | None`：使用调用方已开启事务的外部 `conn`（保证 `dict_row` 兼容），构造临时 `AsyncPostgresSaver(conn, serde=self.serde)` 顺序重放 `batch` 中的 `aput` / `aput_writes`，**不在内部调用 `commit` / `rollback`**，完全服从外层事务边界。

3. **`JobQueuePort` 与 `ProcrastinateJobQueue`（`contracts.py`、`queue.py`）**：
   - 端口方法 `defer_in_tx(conn, *, task_name, payload, queueing_lock=None) -> EnqueueResult` 要求调用方在已开启的 `async with conn.transaction():` 中传入外部 `psycopg.AsyncConnection`；
   - 底层调用 Procrastinate 真实 API：`await task.configure(connection=conn, queueing_lock=queueing_lock).defer_async(**payload)`；
   - **事务内幂等冲突保护**：PostgreSQL 中唯一约束冲突（如 `queueing_lock` 触发 `UniqueViolation` / Procrastinate `AlreadyEnqueued`）会使当前事务进入 aborted 状态；因此在 `defer_in_tx` 内用 `async with conn.transaction():`（SAVEPOINT）包裹 `defer_async`，命中重复入队异常时仅回滚该 SAVEPOINT 并返回 `EnqueueResult(job_id=None, deduplicated=True)`，确保外层业务事务可安全继续提交，且 `procrastinate_jobs` 中对应 pending job 严格保持为 `1`。

4. **单事务提交与租约隔离（`tx_runner.py`）**：
   - `commit_run_transition` 在单个 `async with conn.transaction():` 中执行：
     1. 若 `batch` 非空，调用 `await saver.flush(conn, batch)` 落盘 `checkpoints` / `checkpoint_writes`；
     2. 写入 `run_checkpoint_refs(tenant_id, run_id, state_version, checkpoint_id, thread_id, created_at)`（其中 `thread_id = f"{tenant_id}:{run_id}"`）；
     3. 按需写入 `approvals` / `run_signals` / `run_events`；
     4. 按需调用 `job_queue.defer_in_tx(conn, ...)` 同事务入队；
     5. 对 `runs` 执行带 fencing 与租约有效期的条件更新：
        ```sql
        UPDATE runs
        SET status = %s,
            checkpoint_id = %s,
            state_version = state_version + 1,
            result_payload = %s,
            updated_at = clock_timestamp()
        WHERE tenant_id = %s
          AND run_id = %s
          AND state_version = %s
          AND lease_owner = %s
          AND fencing_token = %s
          AND lease_until > clock_timestamp()
        ```
        当 `rowcount == 0` 时抛出 `StaleLeaseError`，触发外层 `async with conn.transaction():` 整事务回滚，保证第 1~4 步全部不落盘。

### 2.2 临时 Schema 夹具与无 `DATABASE_URL` Skip 约定

- 所有 Spike 集成测试文件顶层声明 `pytestmark = pytest.mark.integration`，直接依赖 `backend/tests/integration/conftest.py` 提供的 `database_url` fixture；未设置 `DATABASE_URL` 或无法连接本机 PostgreSQL 时自动 `pytest.skip`。
- `spike_helpers.py` 提供 `spike_schema(database_url)` 异步/同步夹具：
  - 命名格式 `ingest_test_spike_{uuid4().hex[:12]}`，经 `validate_schema_name` 校验；
  - 使用 `CREATE SCHEMA` 建立隔离空间，不调用 `migrate()`；
  - 分别通过 `options='-c search_path="<spike_schema>"'` 初始化：
    1. 最小运行态表（`runs`、`run_checkpoint_refs`、`approvals`、`run_signals`、`run_events`）；
    2. `AsyncPostgresSaver(conn).setup()`（`checkpoints` / `checkpoint_blobs` / `checkpoint_writes` / `checkpoint_migrations`）；
    3. Procrastinate `PsycopgConnector` 的 `apply_schema_async()`（`procrastinate_jobs`、`procrastinate_events` 等）；
  - `finally` 中调用 `rag_agent.infrastructure.db.schema.drop_schema(conn, schema)` 级联清理，零残留且不触碰 `public` / `ingest_bge_m3_1024`。

### 2.3 `docs/architecture/v1-runtime-spike-report.md` 报告结构

报告包含以下 5 个必备章节，作为 I-2 / I-3 的冻结输入：
1. **验证结论总览**：AC-1 ~ AC-3 实测通过情况与对 I-2 / I-3 的解锁说明。
2. **实测环境与依赖版本矩阵**：Python、PostgreSQL、`psycopg`、`psycopg-pool`、`langgraph`、`langgraph-checkpoint`、`langgraph-checkpoint-postgres`、`procrastinate` 实测版本（与 `backend/uv.lock` 一致）与兼容性结论。
3. **冻结的 L6 接口签名与行为约束（类型化 Python 代码块）**：完整给出 `CheckpointBatch`、`DeferredPostgresSaver`、`EnqueueResult` 与 `JobQueuePort` 的类型化签名及事务/幂等/精确 `checkpoint_id` 约束。
4. **Procrastinate 实测行为、踩坑清单与 Stalled Job 调研**：记录外部连接 `task.configure(connection=conn).defer_async(...)`、`search_path` 隔离、`autocommit` 与事务嵌套、`queueing_lock` 冲突的 SAVEPOINT 处理、`AsyncPostgresSaver` 共享外部连接（`dict_row` / 事务）注意点，以及 Procrastinate 3.8+ 自身 stalled job 机制与配置参数的实测结果（说明 I-3 完整 Lease Sweeper 的边界划分）。
5. **供 I-2 采用的最小运行态表 DDL 草案**：提供含 `tenant_id` 复合主外键与关键唯一/索引约束的 `runs`、`run_checkpoint_refs`、`approvals`、`run_signals`、`run_events` 建表 SQL 草案。

---

## 3. AC 与验证测试映射

| AC | 证明方式 / 测试用例 | 关键断言 |
|---|---|---|
| **AC-1**（Procrastinate 外部连接同事务入队、重试与幂等） | `backend/tests/integration/test_spike_procrastinate.py`：<br>1. `test_defer_in_tx_rollback_hides_job`<br>2. `test_defer_in_tx_commit_and_worker_consumes`<br>3. `test_task_exception_retries_and_succeeds`<br>4. `test_duplicate_defer_with_queueing_lock_is_idempotent`<br>5. `test_stalled_job_behavior_observation` | 1. 外部 `psycopg` 事务回滚后业务行与 `procrastinate_jobs` 均为 0 且 Worker 不可领取；<br>2. 事务提交后 Worker 成功领取并进入 `succeeded`；<br>3. 首次抛异常按 `retry` 策略重投并最终成功，重试次数符合预期；<br>4. 同 `queueing_lock` 重复 `defer_async` 不破坏外层事务且 pending job 严格为 `1`；<br>5. 记录 stalled job 实测行为供报告引用。 |
| **AC-2**（LangGraph 延迟提交 Checkpointer 与精确 `checkpoint_id` 恢复） | `backend/tests/integration/test_spike_deferred_checkpointer.py`：<br>1. `test_deferred_saver_buffers_writes_until_flush`<br>2. `test_deferred_flush_atomic_commit_and_rollback`<br>3. `test_exact_checkpoint_id_restore_forbids_latest` | 1. 图执行期间缓冲至 `CheckpointBatch`，`flush` 前 `checkpoints` / `checkpoint_writes` 为 0；<br>2. 同事务 `flush` + `run_checkpoint_refs`（`thread_id=f"{tenant_id}:{run_id}"`）+ `runs` 回滚时全部无残留，提交时全部原子可见；<br>3. 同 `thread_id` 写入 `cp_1`、`cp_2` 后，按精确 `checkpoint_id=cp_1` 准确还原 `cp_1` 状态；缺省 `checkpoint_id` 触发 `ExactCheckpointRequiredError`。 |
| **AC-3**（旧 `fencing_token` 整事务回滚与最小 `interrupt()` 闭环） | `backend/tests/integration/test_spike_fencing_and_interrupt.py`：<br>1. `test_stale_fencing_token_rolls_back_entire_transaction`<br>2. `test_interrupt_and_idempotent_approval_resume`<br>3. `test_worker_crash_lease_expiry_sweeper_takeover_and_zombie_reject` | 1. Worker A 持旧 `fencing_token` 提交时 `runs` 更新 0 行抛 `StaleLeaseError`，缓冲 checkpoint、`run_checkpoint_refs`、`runs` 与同事务入队 job 全部回滚；<br>2. 最小 `StateGraph` + `interrupt()` 暂停后连续两次提交相同审批决定保持幂等（`run_signals` 仅 1 条、恢复 job 仅 1 条、`Command(resume=...)` 仅执行 1 次至 `SUCCEEDED`）；<br>3. Worker 1 领单后模拟被杀，租约过期后最小 sweeper 重入队，Worker 2 以 `fencing_token + 1` 接管并按精确 `checkpoint_id` 恢复至 `SUCCEEDED`，复活的 Worker 1 持旧 fence 提交整事务回滚。 |
| **AC-4**（Spike 结论报告与冻结签名） | 审阅 `docs/architecture/v1-runtime-spike-report.md` 并核对 `backend/uv.lock` 与 `runtime_spike/contracts.py` | 确认包含：(1) 与 `uv.lock` 一致的实测依赖版本矩阵；(2) 类型化 Python 代码块冻结 `CheckpointBatch`、`DeferredPostgresSaver`、`JobQueuePort`；(3) 真实外部连接 API、幂等行为、踩坑清单与 Procrastinate stalled job 实测说明；(4) 含 `tenant_id` 复合主外键的运行态最小表 DDL 草案。 |
| **AC-5**（现网隔离、跳过约定与全量检查） | 核对 `git diff` + 无 `DATABASE_URL` skip 验证 + 下述全量检查命令 | 无禁改路径变更；未配 `DATABASE_URL` 时新增 Spike 用例全部自动 `pytest.skip`；所有全量命令退出码均为 `0`。 |

---

## 4. AC-5 全量验证命令清单

实施完成并提交前，依次执行以下命令，确认全部退出码为 `0`：

```bash
# 1. 现网路径与 approval_required_paths 隔离核对
git diff --name-only main...HEAD

# 2. 后端 lint 与格式检查
cd backend && uv run ruff check . && uv run ruff format --check .

# 3. 无 DATABASE_URL 自动 skip 约定验证（应全部 skipped，退出码 0）
cd backend && env -u DATABASE_URL uv run pytest \
  tests/integration/test_spike_procrastinate.py \
  tests/integration/test_spike_deferred_checkpointer.py \
  tests/integration/test_spike_fencing_and_interrupt.py

# 4. 真 PG 环境下后端全量测试（确保已配置 DATABASE_URL 且新增 Spike 用例全部 passed）
cd backend && uv run pytest

# 5. 前端全量检查（确认未引入回归）
cd frontend && npm run lint && npm run typecheck && npm run build
```
