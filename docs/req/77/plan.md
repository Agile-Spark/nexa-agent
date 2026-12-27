risk: high

# 实现方案：需求 77（Phase 1 · I-3）L2 RunService 原子提交、L6 DeferredPostgresSaver、心跳续租、Lease Sweeper 与 SSE 续传

- 关联 Issue：[Agile-Spark/nexa-agent#77](https://github.com/Agile-Spark/nexa-agent/issues/77)
- 依据规格：[docs/req/77/spec.md](spec.md)（commit `223c67ae8dc5cd7701685c524a0809c9abae2990`，只读不改）
- 风险判定：**`risk: high`**
  - 涉及 `approval_required_paths` 中的 `backend/migrations/`（新增可选 `0004` 索引迁移）与启动门禁 `alembic_runner.py`；
  - 涉及核心运行态状态机、单写者租约/Fencing Token 并发安全、单事务原子提交（Checkpoint + Run + Approval + Outbox + Procrastinate 入队）；
  - 涉及对外 HTTP/SSE 接口新增（`POST /runs`、`GET /runs/{run_id}/events`）与 X1 认证/授权接入。
- 新增依赖：**无**（`psycopg`、`psycopg-pool`、`procrastinate>=3.8.0`（锁定 3.12.0）、`langgraph>=1.3.5`、`langgraph-checkpoint-postgres>=3.3.0`、`alembic`、`fastapi`、`import-linter` 均已在 `backend/pyproject.toml` 中）。

---

## 一、总体架构与两阶段交付策略

严格遵循 I-1 架构防腐门禁（`nexa.contracts` 零第三方依赖，`L1`/`L2` 零 `psycopg`/`psycopg_pool`/`procrastinate`/`langgraph` 导入，`L6` 仅导入 `nexa.contracts`，`entrypoints` 仅导入 stdlib 与 `nexa.composition`），并完整保留 `backend/src/api/admin/workers.py`、`backend/src/rag_agent/runtime_spike/` 及 `frontend/`（零改动）。

实现划分为 **两阶段独立提交**（同一分支、两个原子 commit，便于 review 与回滚）：

1. **Phase A（I-3a：契约 + 迁移/动态 Head + L6 持久化/队列 + L2 执行面 + Worker 入口）**
   - 交付完整的后端运行态核心引擎与后台 Worker，覆盖 **AC-1、AC-2、AC-3、AC-5**。
2. **Phase B（I-3b：L1 `POST /runs` & `GET /runs/{run_id}/events` SSE 续传 + 路由挂载 + 端到端与全仓回归验收）**
   - 在 Phase A 底座之上交付薄 L1 HTTP/SSE 接口、向 `api/admin/app.py` 挂载并登记 `ROUTE_POLICIES`，补齐端到端故障注入与 SSE 续传测试，完成 **AC-4、AC-6**。

---

## 二、关键技术决策与设计细节

### 2.1 数据库 Schema、幂等指纹存储与 Alembic 动态 Head 修复

1. **零改表方案存储输入与幂等指纹**：
   - `runtime.runs` 已有 `UNIQUE (tenant_id, idempotency_key)` 与 `snapshot_id`，`runtime.run_snapshots` 已有 `manifest_jsonb` 与 `manifest_digest`。
   - 将规范化请求输入（`input`）与规范化请求指纹（`request_digest = sha256(canonical_json({principal_id, scene_id, scene_version, session_id, input}))`）存入 `runtime.run_snapshots.manifest_jsonb`（同时保证 `RunSnapshot` 冻结字段完整），**不修改 `runtime.runs` 既有表结构与约束**，保持与 `baseline.py` 中 `_KEYS` 100% 兼容。
2. **新增最小迁移 `0004_runtime_run_events_unpublished_idx.py`**（位于 `backend/migrations/versions/`，`down_revision = "0003"`）：
   - 仅创建部分索引以支撑 `EventRelay.flush_pending_events()` 高效扫描未发布事件：
     ```sql
     CREATE INDEX IF NOT EXISTS run_events_unpublished_idx
         ON runtime.run_events (created_at, tenant_id, run_id, seq)
         WHERE published_at IS NULL AND dead_lettered_at IS NULL;
     ```
   - 严禁出现任何 `CREATE EXTENSION` 语句。
3. **修复 `backend/src/nexa/l6_adapters/db/alembic_runner.py` 硬编码 revision**：
   - 移除硬编码 `_REQUIRED_CONTROL_REVISION = "0003"`，新增 `required_control_revision() -> str`：
     - 当 `_CONFIG.is_file()`（开发、测试、CI、迁移环境）时，动态调用 `alembic_head()` 返回当前最新 revision；
     - 仅当 `_CONFIG` 不存在（`backend/Dockerfile` 仅拷贝 `src/` 的精简运行镜像）时，回退到 `_EMBEDDED_CONTROL_REVISION = "0004"`，并在单元测试中强制断言 `_EMBEDDED_CONTROL_REVISION == alembic_head()`，确保永不漂移。
   - `require_alembic_head(conn)` 改为比对 `required_control_revision()`，同时校验 `runtime.runs` 与 `runtime.run_events` 存在；`baseline.py` 保持与 `alembic_head()` 一致。

### 2.2 `nexa/contracts/` 契约扩展（零第三方依赖）

仅使用 Python 标准库（`dataclasses`、`datetime`、`typing`、`collections.abc`、`enum`）：

1. **`backend/src/nexa/contracts/errors.py`**（新增 4 个 `DomainError` 子类）：
   - `ExactCheckpointRequiredError(DomainError)`（`code = "exact_checkpoint_required"`）
   - `ExactCheckpointNotFoundError(ExactCheckpointRequiredError)`（`code = "exact_checkpoint_not_found"`）
   - `IdempotencyConflictError(DomainError)`（`code = "idempotency_conflict"`）
   - `InvalidCursorError(DomainError)`（`code = "invalid_cursor"`）
2. **`backend/src/nexa/contracts/run.py`**（保持既有 DTO 与枚举不变，新增不可变 `frozen=True, slots=True` DTO）：
   - `TERMINAL_RUN_STATUSES: frozenset[RunStatus] = frozenset({RunStatus.SUCCEEDED, RunStatus.FAILED, RunStatus.CANCELLED, RunStatus.MANUAL_REVIEW, RunStatus.BLOCKED_VERSION})`
   - `ChatSessionRecord(tenant_id, session_id, principal_id, active_run_id, title, created_at, updated_at)`
   - `RunRecord(tenant_id, run_id, session_id, principal_id, mode, status, state_version, snapshot_id, checkpoint_id, last_seq, lease_owner, lease_until, fencing_token, cancel_requested, idempotency_key, result_payload, created_at, updated_at)`
   - `CreateRunResult(run: RunRecord, snapshot: RunSnapshot, created: bool, events: tuple[RunEvent, ...] = ())`
   - `LeaseToken(tenant_id, run_id, owner_id, fencing_token, state_version, lease_until)`
   - `EnqueueSpec(queue: str, task_name: str, payload: Mapping[str, Any], queueing_lock: str | None = None)`
   - `EnqueueResult(job_id: int | None, deduplicated: bool = False)`
   - `CandidateEvent(event_type: str, payload: Mapping[str, Any], visibility: Literal["client", "internal"] = "client", causality_id: str | None = None)`
   - `TransitionCommand(tenant_id, run_id, expected_state_version, lease_owner, fencing_token, next_status: RunStatus, checkpoint_batch: Any | None = None, checkpoint_id: str | None = None, approval_draft: ApprovalDraft | None = None, consumed_signal_ids: tuple[str, ...] = (), candidate_events: tuple[CandidateEvent, ...] = (), result_payload: Mapping[str, Any] | None = None, next_job: EnqueueSpec | None = None)`
   - `TransitionResult(new_state_version: int, status: RunStatus, checkpoint_id: str | None, last_seq: int, events: tuple[RunEvent, ...] = (), approval_id: str | None = None, enqueued_job_id: int | None = None)`
   - `ApprovalDecisionCommand(tenant_id, run_id, approval_id, actor_id, decision: Literal["approved", "rejected"], expected_state_version: int, interrupt_id: str, payload: Mapping[str, Any] = ..., next_job: EnqueueSpec | None = None)`
   - `StaleRunCandidate(tenant_id, run_id, status: RunStatus, state_version: int, fencing_token: int, stalled_job_id: int | None = None)`
   - `EventNotification(tenant_id: str, run_id: str, seq: int)`
   - 强化 `EventCursor.parse(raw: str)`：拒绝负序号（`seq < 0`）与空白 `run_id`，保留现有 `ValueError` 兼容单测，并在 L1 解析时包装/抛出 `InvalidCursorError`。
3. **`backend/src/nexa/contracts/ports/runstore.py` & `queue.py`**：
   - `RunStorePort`：
     - `ensure_session(tenant_id, principal_id, session_id=None, title="") -> ChatSessionRecord`
     - `get_session(tenant_id, session_id) -> ChatSessionRecord | None`
     - `create_run_with_snapshot(run, snapshot, snapshot_refs, request_digest, initial_events, initial_job) -> CreateRunResult`
     - `get_run(tenant_id, run_id) -> RunRecord | None`
     - `get_snapshot(tenant_id, run_id) -> RunSnapshot | None`
     - `acquire_lease(tenant_id, run_id, owner_id, ttl_seconds, *, expected_state_version=None) -> LeaseToken`
     - `renew_lease(tenant_id, run_id, owner_id, fencing_token, ttl_seconds) -> bool`
     - `commit_transition(cmd: TransitionCommand) -> TransitionResult`
     - `record_approval_decision(cmd: ApprovalDecisionCommand) -> TransitionResult`
     - `list_unconsumed_signals(tenant_id, run_id) -> tuple[ResumeSignal, ...]`
     - `list_expired_running_runs(limit=100) -> tuple[StaleRunCandidate, ...]`
     - `recover_stalled_queued_jobs(stalled_seconds: float, *, limit=100) -> tuple[StaleRunCandidate, ...]`
   - `EventStreamPort`：
     - `list_events_after(tenant_id, run_id, after_seq, *, visibility="client", limit=200) -> tuple[RunEvent, ...]`
     - `list_unpublished_events(limit=100) -> tuple[RunEvent, ...]`
     - `mark_events_published(keys: Sequence[tuple[str, str, int]]) -> int`
     - `record_publish_failure(tenant_id, run_id, seq, *, max_attempts: int) -> bool`（返回是否已进入死信）
     - `notify_events(notifications: Sequence[EventNotification]) -> None`
     - `listen_run_events(tenant_id, run_id) -> AsyncIterator[EventNotification]`
   - `JobQueuePort`（零驱动依赖，不暴露 `psycopg.AsyncConnection`）：
     - `enqueue(spec: EnqueueSpec) -> EnqueueResult`

### 2.3 L6 基础设施适配器（`backend/src/nexa/l6_adapters/`）

1. **`checkpointer/deferred_postgres.py`**（`DeferredPostgresSaver` & `CheckpointBatch`）：
   - 严格沿用 #74 Spike（`rag_agent/runtime_spike/checkpointer.py`）冻结签名与行为；
   - 异常类型改用 `nexa.contracts.errors.{ExactCheckpointRequiredError, ExactCheckpointNotFoundError}`；
   - `aget_tuple(config)` 默认 `require_exact_checkpoint_id=True`：缺 `checkpoint_id` 且调用帧非 LangGraph 1.3.5 `acheckpoint_superseded` 时抛 `ExactCheckpointRequiredError`；精确查询返回 `None` 时抛 `ExactCheckpointNotFoundError`；
   - 底层连接池/连接统一设置 `options="-c search_path=runtime,public"` 确保操作 `runtime.checkpoints*`。
2. **`queue/procrastinate_queue.py`**（`ProcrastinateJobQueue`）：
   - 封装 `Procrastinate 3.12.0` `PsycopgConnector`（`kwargs={"options": "-c search_path=runtime,public"}`）与 `App`；
   - 实现 `JobQueuePort.enqueue(spec)`（独立连接入队）；
   - 实现 L6 内部方法 `defer_in_tx(conn, *, task_name, payload, queueing_lock=None) -> EnqueueResult`：使用 `async with conn.transaction():` 建立 SAVEPOINT 调用 `task.configure(connection=conn, queueing_lock=queueing_lock).defer_async(**payload)`，捕获 `procrastinate.exceptions.AlreadyEnqueued` 时回滚 SAVEPOINT 返回 `EnqueueResult(job_id=None, deduplicated=True)`；
   - 实现 L6 内部方法 `prune_and_retry_stalled_jobs(conn, *, stalled_seconds, limit) -> tuple[StaleRunCandidate, ...]`：
     1. 清理失联 worker（`DELETE FROM runtime.procrastinate_workers WHERE last_heartbeat < clock_timestamp() - make_interval(secs => %s)`，触发外键 `ON DELETE SET NULL` 将其 job 的 `worker_id` 置空）；
     2. 扫描 `runtime.procrastinate_jobs j JOIN runtime.runs r` 满足 `j.status = 'doing' AND j.worker_id IS NULL AND j.task_name = 'nexa.advance_run' AND r.tenant_id = j.args->>'tenant_id' AND r.run_id = j.args->>'run_id' AND r.status = 'queued' AND (r.lease_until IS NULL OR r.lease_until < clock_timestamp())`（`FOR UPDATE OF j SKIP LOCKED`）；
     3. 对每条卡死 job 在同事务内调用 `SELECT runtime.procrastinate_retry_job_v2(j.id, clock_timestamp(), NULL, NULL, NULL)` 将其重排为 `todo`（若已有同 `queueing_lock` 的 `todo` job，函数自动安全处理 `unique_violation`）。
3. **`repositories/run_repo.py`**（`PostgresRunRepository`，实现 `RunStorePort` + `EventStreamPort`）：
   - 统一使用 `psycopg_pool.AsyncConnectionPool`（`row_factory=dict_row`，`kwargs={"options": "-c search_path=runtime,public"}`），支持可选注入 `before_commit_hook: Callable[[AsyncConnection, str], Awaitable[None]] | None` 仅用于集成测试窗口 A 故障注入（默认 `None`）；
   - **`create_run_with_snapshot`（单事务）**：
     - 若有 `idempotency_key`，先尝试 `INSERT INTO runtime.runs ... ON CONFLICT (tenant_id, idempotency_key) DO NOTHING RETURNING *`；
     - 未插入时读取既有 `runs` 与 `run_snapshots`：若 `principal_id` 与 `manifest_jsonb->>'request_digest'` 完全匹配，返回 `CreateRunResult(existing_run, existing_snapshot, created=False)`；否则抛出 `IdempotencyConflictError`；
     - 首次插入时同事务写入 `runtime.run_snapshots`、`runtime.snapshot_refs`、更新 `runtime.runs.snapshot_id` 与 `runtime.chat_sessions.active_run_id`、按 `seq = 1..N` 插入 `initial_events`（更新 `last_seq`）、并通过 `queue.defer_in_tx(conn, ...)` 同事务入队首步 `advance_run`；
   - **`acquire_lease`（短事务立即提交）**：
     - `UPDATE runtime.runs SET status='running', lease_owner=%s, fencing_token=fencing_token+1, lease_until=clock_timestamp()+make_interval(secs => %s), updated_at=clock_timestamp() WHERE tenant_id=%s AND run_id=%s AND ((status='queued' AND (lease_until IS NULL OR lease_until < clock_timestamp()) AND (%s::int IS NULL OR state_version = %s)) OR (status='running' AND lease_until < clock_timestamp())) RETURNING ...`；未命中抛出 `StaleLease`；
   - **`renew_lease`（单语句条件更新）**：
     - `WHERE tenant_id=%s AND run_id=%s AND status='running' AND lease_owner=%s AND fencing_token=%s AND lease_until > clock_timestamp()`，返回 `cur.rowcount == 1`；
   - **`commit_transition`（严格 7 步单事务）**：
     1. 校验 `checkpoint_batch.thread_id == f"{tenant_id}:{run_id}"` 及 `checkpoint_id` 一致性；
     2. `SELECT state_version, lease_owner, fencing_token, last_seq, principal_id, (lease_until > clock_timestamp()) AS lease_valid FROM runtime.runs WHERE tenant_id=%s AND run_id=%s FOR UPDATE`；任一不匹配抛 `StaleLease`；
     3. 若 `checkpoint_batch` 非空，调 `saver.flush(conn, checkpoint_batch)`，并 `INSERT INTO runtime.run_checkpoint_refs(tenant_id, run_id, checkpoint_id, state_version, thread_id)`；
     4. 条件更新 `runtime.runs`（`state_version = state_version + 1`、`status = next_status`、`checkpoint_id = COALESCE(...)`、`last_seq = last_seq + N`、`result_payload = COALESCE(...)`、`lease_owner = NULL`、`lease_until = NULL`、`updated_at = clock_timestamp()`，`WHERE ... AND lease_until > clock_timestamp()`）；`rowcount != 1` 抛 `StaleLease`；
     5. 若 `approval_draft` 非空，`INSERT INTO runtime.approvals(..., status='pending', ...)`；若 `consumed_signal_ids` 非空，`UPDATE runtime.run_signals SET consumed_at = clock_timestamp() WHERE tenant_id=%s AND run_id=%s AND signal_id = ANY(%s) AND consumed_at IS NULL`；
     6. 批量插入 `runtime.run_events`（`seq = old_last_seq + 1 .. old_last_seq + N`，`state_version = expected + 1`）；
     7. 若 `next_job` 非空，同连接调 `queue.defer_in_tx(conn, ...)`；
     - 若配置测试 `before_commit_hook`，在事务结束前触发（模拟窗口 A 崩溃回滚）；事务 COMMIT 成功后返回 `TransitionResult`（不在此事务内发 `NOTIFY`）；
   - **`record_approval_decision`（单短 CAS 事务）**：
     1. `SELECT ... FROM runtime.approvals WHERE tenant_id=%s AND approval_id=%s AND run_id=%s FOR UPDATE`：校验存在、`status == 'pending'`、`expires_at > clock_timestamp()`，否则抛 `VersionConflict`；
     2. `SELECT status, state_version, last_seq FROM runtime.runs WHERE tenant_id=%s AND run_id=%s FOR UPDATE`：校验 `status == 'waiting_approval'` 且 `state_version == expected_state_version`，否则抛 `VersionConflict`；
     3. `UPDATE runtime.approvals SET status=%s, decided_by=%s, decided_at=clock_timestamp(), updated_at=clock_timestamp()`；
     4. `INSERT INTO runtime.run_signals (tenant_id, run_id, signal_id, interrupt_id, kind, payload_jsonb)`（`kind='approval'`）；
     5. `UPDATE runtime.runs SET status='queued', state_version=state_version+1, last_seq=last_seq+1, updated_at=clock_timestamp()` 并插入 `approval.decided` 客户端事件；
     6. 同连接调用 `queue.defer_in_tx(conn, task_name="nexa.advance_run", payload=..., queueing_lock=f"advance:{tenant_id}:{run_id}:v{new_version}")`；
   - **`EventStreamPort` 实现**：
     - `notify_events`：使用独立自动提交连接执行 `SELECT pg_notify('nexa_run_events', %s)`（载荷 `{"tenant_id": ..., "run_id": ..., "seq": ...}`）；
     - `listen_run_events`：建立独立 `autocommit=True` 异步连接执行 `LISTEN nexa_run_events`，异步迭代 `conn.notifies()` 过滤 `(tenant_id, run_id)`，客户端断开/取消时立即 `UNLISTEN` 并关闭连接。

### 2.4 L2 平台应用层执行面（`backend/src/nexa/l2_application/execution/`）

零第三方驱动/框架导入，全部通过 `nexa.contracts` 端口协作：

1. **`session_service.py`（`SessionService`）**：
   - `ensure_session(ctx, session_id=None)`：未传 `session_id` 时生成 `sess_<uuid4().hex[:24]>`；传入时校验归属 `(ctx.tenant_id, ctx.principal_id)`，不存在或属他人/他租户抛 `ResourceNotFoundError`。
2. **`event_relay.py`（`EventRelay`）**：
   - 固定频道 `RUN_EVENTS_CHANNEL = "nexa_run_events"`；
   - `notify_committed(events: Sequence[RunEvent]) -> None`：在事务 COMMIT 后调用，逐条/批量发 `NOTIFY` 成功后调用 `mark_events_published`；若发送失败仅记录告警并递增失败计数（由轮询兜底，不破坏已提交事务）；
   - `flush_pending_events(*, max_attempts: int = 5, limit: int = 100) -> tuple[int, int]`：扫描 `list_unpublished_events(limit)` 重试发送 `NOTIFY`；成功更新 `published_at`，失败调用 `record_publish_failure(..., max_attempts=max_attempts)` 达上限则写入 `dead_lettered_at`。
3. **`run_service.py`（`RunService`）**：
   - `create_run(ctx, *, scene_id, scene_version=None, session_id=None, input_payload, idempotency_key=None) -> CreateRunResult`：
     - 校验并冻结 `RunSnapshot`（含 `request_digest` 与 `input_payload`）及 `snapshot_refs`；
     - 调 `run_store.create_run_with_snapshot(...)`（带初始 `run.queued` 客户端事件与首步 `advance_run` 任务）；
     - 若 `result.created` 为真，COMMIT 后触发 `event_relay.notify_committed(result.events)`；
   - `advance_run(tenant_id, run_id, *, owner_id, expected_state_version=None) -> TransitionResult | None`：
     - 调 `run_store.acquire_lease(...)`（短事务提交释放连接）；
     - 读取冻结 `RunSnapshot` 与未消费 `ResumeSignal`（取最早一条作为本次恢复信号）；
     - 启动后台心跳协程 `_heartbeat_loop`（周期 `lease_ttl_seconds / 3`），持续调用 `run_store.renew_lease(...)`；
     - 并发运行场景推进 `scenario.advance(scenario_ctx, run.checkpoint_id, signal)`：
       - 若心跳返回 `False`（失租），设置 `lease_lost` 标志并**立即 `cancel()` 场景任务**，等待清理退出后直接抛出 `StaleLease`（**绝不调用 `commit_transition`**）；
     - 正常返回 `ScenarioOutcome` 后停止心跳，映射 `kind -> RunStatus`（`continue -> queued`、`wait_approval -> waiting_approval`、`reconcile -> reconciling`、`manual_review -> manual_review`、`succeeded -> succeeded`、`failed -> failed`、`blocked_version -> blocked_version`），组装 `TransitionCommand`（若 `continue` 则附带下一步 `advance_run` 的 `EnqueueSpec` 与幂等 `queueing_lock`）调用 `run_store.commit_transition(cmd)`；
     - 事务 COMMIT 成功后调用 `event_relay.notify_committed(transition_result.events)`；
   - `submit_approval_decision(ctx, *, run_id, approval_id, decision, expected_state_version, interrupt_id, payload=None) -> TransitionResult`：
     - 构造 `ApprovalDecisionCommand`（附带 `queueing_lock = f"advance:{ctx.tenant_id}:{run_id}:v{expected_state_version + 1}"`），调用 `run_store.record_approval_decision(cmd)`；
     - COMMIT 成功后调用 `event_relay.notify_committed(result.events)`。
4. **`lease_sweeper.py`（`LeaseSweeper`）**：
   - `sweep_once() -> SweepSummary`：
     - **路径 A**：调用 `run_store.list_expired_running_runs()`，对每条失租 Run 通过 `job_queue.enqueue(EnqueueSpec(queue="interactive", task_name="nexa.advance_run", payload={"tenant_id": ..., "run_id": ...}, queueing_lock=f"recover:{tenant_id}:{run_id}:v{state_version}:f{fencing_token}"))` 幂等重新入队；
     - **路径 B**：调用 `run_store.recover_stalled_queued_jobs(stalled_seconds=self._stalled_worker_timeout)` 重排 `queued + job doing` 卡死任务为 `todo`。

### 2.5 装配与 Worker 启动入口（`composition/` + `entrypoints/worker.py`）

- `backend/src/nexa/composition/settings.py`：新增运行态配置项（含 env 解析与合理默认值）：
  - `run_lease_ttl_seconds: float = 30.0`
  - `lease_sweeper_interval_seconds: float = 15.0`
  - `stalled_worker_timeout_seconds: float = 30.0`
  - `event_relay_interval_seconds: float = 5.0`
  - `event_relay_max_attempts: int = 5`
  - `sse_heartbeat_interval_seconds: float = 15.0`
  - `sse_poll_interval_seconds: float = 1.0`
- `backend/src/nexa/composition/container.py` & `wiring.py`：
  - `AppContainer` 补充 `run_store`、`event_stream`、`job_queue`、`session_service`、`run_service`、`event_relay`、`lease_sweeper`、`worker_runtime`（可选）；
  - 提供 `wire_worker(settings, *, scenario_registry=None)` 与 `run_worker(settings)`（内部由 `composition` 组装 `ProcrastinateJobQueue`、注册 `nexa.advance_run` 任务与周期 `lease_sweeper` / `event_relay` 任务并运行 `procrastinate.Worker`）；
- `backend/src/entrypoints/worker.py`：
  - 仅导入 stdlib（`asyncio`、`logging`）与 `nexa.composition`（`AppContainer`、`NexaSettings`、`wire_worker`、`run_worker`），支持 `python -m entrypoints.worker` 启动，严格满足 `test_entrypoints_only_import_stdlib_or_composition`。

### 2.6 L1 薄接口与 SSE 断线续传（`nexa/l1_interface/` + `api/admin/`）

1. **`backend/src/nexa/l1_interface/http/runs.py`**：
   - `CreateRunRequest(BaseModel)`：`ConfigDict(extra="forbid")`，字段 `scene_id`（1–128 非空）、`scene_version`（可选非空）、`session_id`（可选，匹配 `^[A-Za-z0-9_-]{8,64}$`，传 `null` 视为未传，传空串报 `422`）、`input: dict[str, Any]`、`idempotency_key`（可选 1–128）；
   - `CreateRunResponse(BaseModel)`：`run_id`、`session_id`、`status`、`state_version`、`snapshot_id`、`created_at`；
   - **`POST /runs`**：
     - 通过注入的认证依赖完成 Cookie 会话 + Origin + CSRF 校验并获取 `SecurityContext`；
     - 经 X1 鉴权：`authorize(ctx, "runs:write", "api:runs", {"owner_id": ctx.principal_id, "target_tenant_id": ctx.tenant_id})`，拒绝返回 `403`；
     - 校验 `Idempotency-Key` 头与请求体 `idempotency_key`：两者均提供且不一致返回 `400`；
     - 调用 `RunService.create_run(...)`：新建返回 `202 Accepted`，幂等命中返回 `200 OK`；异常映射：`ResourceNotFoundError -> 404`、`IdempotencyConflictError -> 409`、`ControlStoreUnavailableError -> 503`。
2. **`backend/src/nexa/l1_interface/sse/run_events.py`**：
   - **`GET /runs/{run_id}/events`**：
     - 校验 Cookie 会话有效并获取 `SecurityContext`（读操作 SSE 不强求 `X-CSRF-Token`，保留 Cookie 会话鉴权与 `Cache-Control: no-store`）；
     - 建流前读取 `RunRecord`：不存在或租户不匹配返回 `404`；
     - 经 X1 鉴权：`authorize(ctx, "runs:read", f"run:{run_id}", {"owner_id": run.principal_id, "target_tenant_id": run.tenant_id})`，拒绝返回 `403`；
     - 建流前解析游标：读取 `Last-Event-ID` 头与 `last_event_id` 查询参数（两者均提供且不一致返回 `400`）；解析 `<run_id>:<seq>`，任何格式错误、非整数、负数或游标 `run_id != path_run_id` 返回 `400 Bad Request`；
     - 返回 `StreamingResponse`（`media_type="text/event-stream; charset=utf-8"`，头含 `Cache-Control: no-store`、`X-Accel-Buffering: no`）：
       1. 立即订阅 `event_stream.listen_run_events(ctx.tenant_id, run_id)`（先订阅再查库，防漏窗）；
       2. 查库 `list_events_after(ctx.tenant_id, run_id, last_sent_seq, visibility="client")` 顺序输出 `id: <run_id>:<seq>\nevent: <event_type>\ndata: <json>\n\n` 并推进 `last_sent_seq`；
       3. 检查当前 `RunRecord`：若 `status in TERMINAL_RUN_STATUSES` 且已无 `seq > last_sent_seq` 的客户端事件（即覆盖到 `run.last_seq`），立即关闭流；
       4. 进入事件循环：等待 `NOTIFY` 或轮询超时（`sse_poll_interval_seconds`）唤醒拉取增量，空闲达 `sse_heartbeat_interval_seconds` 发送 `: heartbeat\n\n`（不递增 `seq`）；
       5. 监听 `await request.is_disconnected()` 与 `asyncio.CancelledError`，退出时 `finally` 立即关闭 `LISTEN` 连接，全程**绝不持有 Run 租约**。
3. **`backend/src/api/admin/` 挂载与策略登记**：
   - `api/admin/app.py`：在 `lifespan` 中经 `nexa.composition.wiring.wire_api(...)` 初始化并管理 `app.state.nexa_container`（含异步连接池生命周期关闭）；
   - `api/admin/deps.py`：提供 `require_runs_write`（Cookie + Origin + CSRF）、`require_runs_read`（Cookie 会话，免写请求 CSRF）以及获取 `RunService` / `EventStreamPort` 的依赖函数；
   - `api/admin/routers/__init__.py`：挂载 `nexa.l1_interface.http.runs` 路由至根路径和 `/api` 前缀，在 `ROUTE_POLICIES` 中新增：
     - `("POST", "/runs"): "login"`、`("POST", "/api/runs"): "login"`
     - `("GET", "/runs/{run_id}/events"): "login"`、`("GET", "/api/runs/{run_id}/events"): "login"`

---

## 三、文件级改动清单与实现顺序

### Phase A（Commit 1：I-3a 契约 + 迁移/动态 Head + L6 + L2 + Worker）

| 顺序 | 文件路径 | 操作 | 职责说明 |
|---|---|---|---|
| A-1 | `backend/src/nexa/contracts/errors.py` | 修改 | 新增 `ExactCheckpointRequiredError`、`ExactCheckpointNotFoundError`、`IdempotencyConflictError`、`InvalidCursorError` |
| A-2 | `backend/src/nexa/contracts/run.py` | 修改 | 新增 `TERMINAL_RUN_STATUSES`、`ChatSessionRecord`、`RunRecord`、`CreateRunResult`、`LeaseToken`、`EnqueueSpec`、`EnqueueResult`、`CandidateEvent`、`TransitionCommand`、`TransitionResult`、`ApprovalDecisionCommand`、`StaleRunCandidate`、`EventNotification`；加强 `EventCursor.parse` 负序号校验 |
| A-3 | `backend/src/nexa/contracts/ports/runstore.py` | 修改 | 扩展 `RunStorePort`、`EventStreamPort` 协议签名（零第三方依赖） |
| A-4 | `backend/src/nexa/contracts/ports/queue.py` | 修改 | 扩展 `JobQueuePort`（使用 `EnqueueSpec` / `EnqueueResult`，移除驱动类型耦合） |
| A-5 | `backend/migrations/versions/0004_runtime_run_events_unpublished_idx.py` | 新增 | 为 `runtime.run_events` 新增未发布事件扫描部分索引（零 `CREATE EXTENSION`） |
| A-6 | `backend/src/nexa/l6_adapters/db/alembic_runner.py` | 修改 | 移除硬编码 `"0003"`，新增 `required_control_revision()` 动态调用 `alembic_head()`（缺配置文件时回退 `_EMBEDDED_CONTROL_REVISION`） |
| A-7 | `backend/src/nexa/l6_adapters/checkpointer/deferred_postgres.py` + `__init__.py` | 新增/修改 | 生产级 `DeferredPostgresSaver` 与 `CheckpointBatch`（精确 `checkpoint_id` 恢复、延迟缓冲与事务内 `flush`） |
| A-8 | `backend/src/nexa/l6_adapters/queue/procrastinate_queue.py` + `__init__.py` | 新增/修改 | `ProcrastinateJobQueue`（`defer_in_tx` + SAVEPOINT 去重 + `procrastinate_retry_job_v2` 卡死重排 + Worker App 工厂） |
| A-9 | `backend/src/nexa/l6_adapters/repositories/run_repo.py` + `__init__.py` | 新增/修改 | `PostgresRunRepository`（`RunStorePort` + `EventStreamPort`，单事务 `commit_transition`、租约/续租、审批 CAS、`LISTEN/NOTIFY`） |
| A-10 | `backend/src/nexa/l2_application/execution/session_service.py` | 新增 | `SessionService`（会话创建、归属与租户校验） |
| A-11 | `backend/src/nexa/l2_application/execution/event_relay.py` | 新增 | `EventRelay`（COMMIT 后 `NOTIFY nexa_run_events` + 轮询兜底 + `published_at` / `dead_lettered_at`） |
| A-12 | `backend/src/nexa/l2_application/execution/run_service.py` | 新增 | `RunService`（`RunSnapshot` 冻结、幂等创建、单写者租约、`ttl/3` 心跳续租与失租立即取消、原子提交、L2 审批决策持久化链） |
| A-13 | `backend/src/nexa/l2_application/execution/lease_sweeper.py` + `__init__.py` | 新增/修改 | `LeaseSweeper`（路径 A `running` 失租重入队 + 路径 B `queued + job doing` 卡死重排） |
| A-14 | `backend/src/nexa/composition/{settings.py,container.py,wiring.py}` | 修改 | 新增运行态配置项、L6/L2 容器装配、`wire_worker` 与 `run_worker` |
| A-15 | `backend/src/entrypoints/worker.py` | 修改 | 升级为可运行 Procrastinate Worker 入口（仅导入 stdlib 与 `nexa.composition`），注册 `advance_run` 与周期 `lease_sweeper` / `event_relay` |
| A-16 | `backend/tests/unit/test_nexa_contracts.py`、`test_nexa_composition.py`、`test_alembic_runner.py`（新增） | 修改/新增 | 同步契约单测、校验 `_EMBEDDED_CONTROL_REVISION == alembic_head()`、校验 `worker` 装配与 `L2` 零 `langgraph` 导入 |
| A-17 | `backend/tests/integration/test_run_execution_engine.py`（新增） | 新增 | 真 PG 集成测试：覆盖 AC-1（并发抢占/Fencing/心跳失租取消）、AC-2（Lease Sweeper 两类路径）、AC-3（黄金反例 ③ 窗口 A/B + 精确 Checkpoint 负测 + 审批 CAS 链）、AC-5（Worker 装配 + 动态 Alembic Head） |

### Phase B（Commit 2：I-3b L1 HTTP/SSE 续传 + 路由挂载 + 端到端与全仓回归）

| 顺序 | 文件路径 | 操作 | 职责说明 |
|---|---|---|---|
| B-1 | `backend/src/nexa/l1_interface/sse/run_events.py` + `__init__.py` | 新增/修改 | SSE 游标解析校验、帧格式化、历史补齐 + `LISTEN` + 轮询兜底 + 心跳 + 终态自动关闭 + 断连释放 |
| B-2 | `backend/src/nexa/l1_interface/http/runs.py` + `__init__.py` | 新增/修改 | `POST /runs` 与 `GET /runs/{run_id}/events` 薄路由与请求/响应 Schema、错误码映射、X1 策略鉴权调用 |
| B-3 | `backend/src/api/admin/{app.py,deps.py,routers/__init__.py}` | 修改 | `lifespan` 装配与关闭 `nexa_container`；挂载 runs 路由至根路径与 `/api`；登记 `ROUTE_POLICIES` |
| B-4 | `backend/tests/integration/test_runs_api_and_sse.py`（新增） | 新增 | 真 PG 端到端测试：覆盖 AC-4（双前缀、`ROUTE_POLICIES`、Cookie/Origin/CSRF、X1 `runs:write`/`runs:read` + `owner_only` 403/404、幂等键 202/200/409/400、`visibility='client'` 过滤、非法游标 400、`Last-Event-ID` 断线续传去重、终态关闭、无租约、`EventRelay` 死信与 `NOTIFY`）及窗口 B 端到端 SSE 重连验收 |
| B-5 | 全仓验证 | 验证 | 运行 `ruff check`、`ruff format --check`、`lint-imports`、`pytest`（含真 PG 集成测试）与 `frontend` 的 `lint`/`typecheck`/`build`，核对 `workers.py`、`runtime_spike/` 与 `git diff` |

### 明确不改动的文件/目录
- `docs/req/77/spec.md`（严禁修改）
- `backend/src/api/admin/workers.py`（完整保留）
- `backend/src/rag_agent/runtime_spike/`（完整保留）
- `frontend/`（零修改）

---

## 四、验收标准（AC）与测试证明矩阵

| AC | 验证要点 | 对应测试文件与用例 |
|---|---|---|
| **AC-1** | 双 Worker 并发 `acquire_lease` 互斥且 `fencing_token` 递增；旧 Worker 过期/旧 fencing 调 `commit_transition` 抛 `StaleLease` 且全表零残留；慢执行 `ttl/3` 续租，失租返回 `False` 立即取消本地执行不提交 | `backend/tests/integration/test_run_execution_engine.py`：`test_concurrent_acquire_lease_single_winner`、`test_stale_fencing_commit_rolls_back_completely`、`test_heartbeat_renewal_and_immediate_cancel_on_lease_loss` |
| **AC-2** | 路径 A：`running` 超时失租经 `LeaseSweeper` 幂等重入队并由新 Worker 接管完成（`fencing_token` 递增）；路径 B：`queued + job doing`（失联 worker）经 `procrastinate_retry_job_v2` 重排为 `todo` 并由新 Worker 完成 | `backend/tests/integration/test_run_execution_engine.py`：`test_lease_sweeper_recovers_expired_running_run`、`test_lease_sweeper_recovers_stalled_queued_doing_job` |
| **AC-3** | 黄金反例 ③ 窗口 A（`flush` 后 `COMMIT` 前故障注入整事务回滚、从上一精确 `checkpoint_id` 恢复）；窗口 B（`COMMIT` 后 SSE 前崩溃，落盘唯一 pending 审批卡与事件，重连补发恰好 1 次）；精确 Checkpoint 缺 ID 抛 `ExactCheckpointRequiredError`、未命中抛 `ExactCheckpointNotFoundError`；L2 `submit_approval_decision` 单短 CAS 事务写信号+入队，重复/失配抛 `VersionConflict` 无双 job | `backend/tests/integration/test_run_execution_engine.py`：`test_window_a_crash_before_commit_rolls_back_and_resumes_exact_checkpoint`、`test_deferred_saver_requires_exact_checkpoint_id`、`test_approval_decision_cas_and_duplicate_conflict`；`backend/tests/integration/test_runs_api_and_sse.py`：`test_window_b_commit_before_sse_crash_resumes_single_approval_card` |
| **AC-4** | `POST /runs` & `GET /runs/{run_id}/events` 双前缀挂载与 `ROUTE_POLICIES`；Cookie/Origin/CSRF 与 X1 `runs:write`/`runs:read`（`owner_only` 403、不存在/跨租户 404）；幂等键 202/200/409/400；SSE 仅输出 `visibility='client'`、非法游标 400、`Last-Event-ID` 严格 `seq > cursor` 去重续传、终态关闭、全程不持租约；`EventRelay` COMMIT 后 `NOTIFY nexa_run_events` + 轮询更新 `published_at` + 超重试标记 `dead_lettered_at` | `backend/tests/integration/test_runs_api_and_sse.py`：`test_runs_routes_auth_csrf_and_owner_only_policy`、`test_post_runs_idempotency_and_validation`、`test_sse_cursor_validation_filtering_resume_and_terminal_close`、`test_event_relay_notify_poll_and_dead_letter`；既有 `test_route_policies.py` 同步回归 |
| **AC-5** | `entrypoints/worker.py` 经 `nexa.composition` 装配 Procrastinate Worker 并注册 `advance_run` 与周期 `lease_sweeper`；`alembic_runner.py` 动态读取 head，最新迁移临时库上 `/health` 返回 `200 ok`、启动门禁与 `verify_db_baseline` 通过；静态检查零 `CREATE EXTENSION` | `backend/tests/unit/test_alembic_runner.py`、`backend/tests/unit/test_nexa_composition.py`、`backend/tests/unit/test_no_create_extension.py`、`backend/tests/integration/test_alembic_three_planes.py`、`backend/tests/integration/test_run_execution_engine.py::test_worker_entrypoint_registers_tasks_and_health_passes_dynamic_head` |
| **AC-6** | `backend/`：`uv run ruff check . && uv run ruff format --check . && uv run lint-imports && uv run pytest` 全通过（含 `L1`/`L2` 零 `langgraph` 与驱动导入校验）；保留 `workers.py` 与 `runtime_spike/`；`frontend/`：`npm run lint && npm run typecheck && npm run build` 全通过且 `git diff` 零前端改动 | 全仓 CI 命令 + `backend/tests/unit/test_nexa_architecture_gates.py` + `git status / git diff` 检查 |

---

## 五、高风险与敏感路径核对

- **命中的 `approval_required_paths`**：
  - `backend/migrations/versions/0004_runtime_run_events_unpublished_idx.py`（新增纯索引迁移，无破坏性 DDL，无 `CREATE EXTENSION`）。
- **其他核心敏感路径**：
  - `backend/src/nexa/l6_adapters/db/alembic_runner.py`（影响 `/health` 与 API 启动门禁，已考虑 Docker 无 `migrations/` 回退与单测同步防漂移）；
  - `backend/src/api/admin/{app.py,deps.py,routers/__init__.py}`（影响现有管理后台启动生命周期与路由策略门禁）；
  - `backend/src/nexa/l6_adapters/repositories/run_repo.py` 与 `backend/src/nexa/l2_application/execution/run_service.py`（核心运行态事务与并发租约状态机）。
- **回滚与兼容保障**：
  - 所有既有表与接口（`/auth/*`、`/chat*`、`/documents*`、`/users*`、`/search`、`api/admin/workers.py`、`rag_agent/runtime_spike/`）保持向后兼容；
  - 若需回退，Phase B 与 Phase A 可按提交逆序安全回滚，迁移 `0004` 的 `downgrade()` 仅 `DROP INDEX IF EXISTS runtime.run_events_unpublished_idx`。
