# v1 Runtime Spike 结论报告

## 验证结论总览

Spike 模块已隔离在 `rag_agent.runtime_spike`，冻结了延迟 Checkpoint 批次、外部连接入队和租约条件提交接口。AC-1、AC-2、AC-3 的集成入口已长期保留，运行时由 `DATABASE_URL` fixture 控制并在无法连接或缺少 `vector` 扩展时自动跳过。当前工作区的 PostgreSQL 18.6 可连接，但未安装 `vector` 扩展，因此本机集成测试无法取得真实通过结果，不能把 skip 记作通过。

## 实测环境与依赖版本矩阵

| 组件 | 版本或结果 |
|---|---|
| Python | 3.12（uv 项目环境） |
| PostgreSQL | 18.6 Homebrew，`/tmp:5432` |
| psycopg | 3.3.10（锁文件） |
| psycopg-pool | 3.3.0（锁文件） |
| langgraph | 1.3.5（锁文件） |
| langgraph-checkpoint | 4.4.1（锁文件） |
| langgraph-checkpoint-postgres | 3.3.0（锁文件） |
| procrastinate | 3.12.0（本次 `uv lock`） |

上述版本在同一 uv lock 中解析。Procrastinate 通过 `task.configure(connection=conn).defer_async(...)` 接受调用方连接，连接事务边界仍由调用方负责。

## 冻结的 L6 接口签名与行为约束

```python
class CheckpointBatch:
    thread_id: str
    checkpoint_ns: str
    latest_checkpoint_id: str | None
    operation_count: int

class DeferredPostgresSaver(BaseCheckpointSaver):
    async def aput(...) -> RunnableConfig: ...       # 只缓冲
    async def aput_writes(...) -> None: ...           # 只缓冲
    def take_batch(...) -> CheckpointBatch: ...
    async def flush(self, conn: AsyncConnection[Any], batch: CheckpointBatch) -> str | None: ...

class JobQueuePort(Protocol):
    async def defer_in_tx(
        self, conn: AsyncConnection[Any], *, task_name: str,
        payload: dict[str, Any], queueing_lock: str | None = None,
    ) -> EnqueueResult: ...
```

`flush` 不提交也不回滚外部事务。恢复必须提供精确 `configurable.checkpoint_id`，缺失时抛出 `ExactCheckpointRequiredError`。队列适配器使用 SAVEPOINT 保护 `queueing_lock` 重复入队冲突。

## Procrastinate 实测行为、踩坑清单与 stalled job 调研

- 外部连接入队必须使用 `task.configure(connection=conn).defer_async(...)`。
- Procrastinate 表必须与业务表使用同一 `search_path`，临时 schema 不能只设置在另一个连接池上。
- `defer_async` 放在外部事务内时，提交和回滚都服从外层事务。重复唯一键冲突会使事务失败，因此适配器用嵌套事务建立 SAVEPOINT。
- Worker 的 `stalled_worker_timeout` 默认值为 30 秒，`update_heartbeat_interval` 默认值为 10 秒。该机制用于判断失联 worker，不能替代带 fencing token 的业务 Lease Sweeper。
- 本 Spike 不把 Procrastinate stalled worker 机制扩展成完整租约扫描，I-3 仍需实现业务层扫描、重入队和旧写拒绝。

## 供 I-2 采用的最小运行态表 DDL 草案

```sql
CREATE TABLE runs (
  tenant_id text NOT NULL, run_id text NOT NULL, status text NOT NULL,
  checkpoint_id text, state_version integer NOT NULL DEFAULT 0,
  lease_owner text, fencing_token bigint NOT NULL DEFAULT 0,
  lease_until timestamptz, result_payload jsonb, updated_at timestamptz DEFAULT clock_timestamp(),
  PRIMARY KEY (tenant_id, run_id)
);
CREATE TABLE run_checkpoint_refs (
  tenant_id text NOT NULL, run_id text NOT NULL, state_version integer NOT NULL,
  checkpoint_id text NOT NULL, thread_id text NOT NULL, created_at timestamptz DEFAULT clock_timestamp(),
  PRIMARY KEY (tenant_id, run_id, state_version),
  FOREIGN KEY (tenant_id, run_id) REFERENCES runs (tenant_id, run_id)
);
CREATE TABLE approvals (
  tenant_id text NOT NULL, approval_id text NOT NULL, run_id text NOT NULL,
  status text NOT NULL, decision text, PRIMARY KEY (tenant_id, approval_id),
  FOREIGN KEY (tenant_id, run_id) REFERENCES runs (tenant_id, run_id)
);
CREATE TABLE run_signals (
  tenant_id text NOT NULL, run_id text NOT NULL, signal_key text NOT NULL,
  payload jsonb, created_at timestamptz DEFAULT clock_timestamp(),
  PRIMARY KEY (tenant_id, run_id, signal_key),
  FOREIGN KEY (tenant_id, run_id) REFERENCES runs (tenant_id, run_id)
);
CREATE TABLE run_events (
  tenant_id text NOT NULL, run_id text NOT NULL, event_id bigint GENERATED ALWAYS AS IDENTITY,
  event_type text NOT NULL, payload jsonb, created_at timestamptz DEFAULT clock_timestamp(),
  PRIMARY KEY (tenant_id, run_id, event_id),
  FOREIGN KEY (tenant_id, run_id) REFERENCES runs (tenant_id, run_id)
);
```
