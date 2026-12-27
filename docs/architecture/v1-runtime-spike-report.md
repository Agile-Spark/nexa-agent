# v1 Runtime Spike 结论报告

## 验证结论总览

Spike 模块隔离在 `rag_agent.runtime_spike`，冻结了延迟 Checkpoint 批次、外部连接入队和租约条件提交接口。集成测试复用 `tests/integration/conftest.py` 的 `database_url` fixture 检查数据库连通性和 `vector` 扩展，在 `ingest_test_spike_*` schema 中建表并清理。

2026-12-27 第 3 轮边界修复实测使用 `DATABASE_URL=postgresql:///enterprise-rag`，本机 PostgreSQL 18.6 的 `vector` 扩展为 1.0.0。AC-1 至 AC-3 的 Spike 集成测试 14 passed，移除 `DATABASE_URL` 后 14 skipped。后端全量 pytest 793 passed、4 skipped、6 deselected。后端 Ruff 检查与格式检查、前端 lint、typecheck 和 build 均退出 0。

## 实测环境与依赖版本矩阵

| 组件 | 版本或结果 |
|---|---|
| Python | 3.12（uv 项目环境） |
| PostgreSQL | 18.6 Homebrew，`/tmp:5432` |
| 实测数据库 | `postgresql:///enterprise-rag`，`vector` 1.0.0 |
| psycopg | 3.3.10（锁文件） |
| psycopg-pool | 3.3.4（锁文件） |
| langgraph | 1.3.5（锁文件） |
| langgraph-checkpoint | 4.4.1（锁文件） |
| langgraph-checkpoint-postgres | 3.3.0（锁文件） |
| procrastinate | 3.12.0（本次 `uv lock`） |

上述版本在同一 uv lock 中解析。此次测试实测 Procrastinate 3.12.0 的外部连接入队、SAVEPOINT 重复锁冲突处理、Worker 重试、LangGraph PostgreSQL Checkpointer flush 与精确 checkpoint 恢复。Procrastinate schema 与 Checkpointer schema 初始化都需要临时 schema 的 `search_path`。`AsyncPostgresSaver.setup()` 会执行 `CREATE INDEX CONCURRENTLY`，初始化连接必须启用 autocommit，正式 `flush` 则使用调用方事务中的连接并保持事务控制权。

## 冻结的 L6 接口签名与行为约束

```python
from collections.abc import Sequence
from dataclasses import dataclass
from typing import Any, Protocol

from langchain_core.runnables import RunnableConfig
from langgraph.checkpoint.base import (
    BaseCheckpointSaver,
    ChannelVersions,
    Checkpoint,
    CheckpointMetadata,
    CheckpointTuple,
)
from langgraph.checkpoint.postgres.aio import AsyncPostgresSaver
from psycopg import AsyncConnection


@dataclass(frozen=True)
class EnqueueResult:
    job_id: int | None
    deduplicated: bool = False


class CheckpointBatch:
    def __init__(self, *, thread_id: str, checkpoint_ns: str, operations: Sequence[Any]) -> None:
        pass

    @property
    def thread_id(self) -> str:
        pass

    @property
    def checkpoint_ns(self) -> str:
        pass

    @property
    def latest_checkpoint_id(self) -> str | None:
        pass

    @property
    def operation_count(self) -> int:
        pass

    @property
    def is_empty(self) -> bool:
        pass


class DeferredPostgresSaver(BaseCheckpointSaver):
    def __init__(
        self, backing: AsyncPostgresSaver, *, require_exact_checkpoint_id: bool = True
    ) -> None:
        pass

    def get_next_version(self, current: str | None, channel: None) -> str:
        pass

    async def aput(
        self,
        config: RunnableConfig,
        checkpoint: Checkpoint,
        metadata: CheckpointMetadata,
        new_versions: ChannelVersions,
    ) -> RunnableConfig:
        pass

    async def aput_writes(
        self,
        config: RunnableConfig,
        writes: Sequence[tuple[str, Any]],
        task_id: str,
        task_path: str = "",
    ) -> None:
        pass

    def take_batch(
        self, *, thread_id: str | None = None, checkpoint_ns: str = ""
    ) -> CheckpointBatch:
        pass

    async def aget_tuple(self, config: RunnableConfig) -> CheckpointTuple | None:
        pass

    async def flush(
        self, conn: AsyncConnection[Any], batch: CheckpointBatch
    ) -> str | None:
        pass


class JobQueuePort(Protocol):
    async def defer_in_tx(
        self,
        conn: AsyncConnection[Any],
        *,
        task_name: str,
        payload: dict[str, Any],
        queueing_lock: str | None = None,
    ) -> EnqueueResult:
        pass
```

`aput` 与 `aput_writes` 只把有序操作缓冲到批次。`aput` 保留输入配置中的父快照 ID 供落盘时写入父子关系，返回配置、`CheckpointBatch.latest_checkpoint_id` 和 `flush` 返回值使用新快照的 `checkpoint["id"]`。`get_next_version` 委托给底层 saver，`take_batch` 移交并清空当前批次。严格模式下恢复入口缺少精确 `configurable.checkpoint_id` 时抛出 `ExactCheckpointRequiredError`，精确查询未命中时抛出其子类 `ExactCheckpointNotFoundError`，两者都发生在图执行和产生新批次之前。`flush` 按顺序在调用方事务内重放操作。队列适配器通过同一外部连接入队，并使用 SAVEPOINT 处理 `queueing_lock` 冲突。

`ExactCheckpointNotFoundError(ExactCheckpointRequiredError)` 是新增领域异常，冻结签名沿用基类构造形式并提供明确的未命中 ID 信息。

运行转换在事务内先用 `SELECT ... FOR UPDATE` 锁定 `runs`，再以数据库 `clock_timestamp()` 验证租约仍有效，并验证 `state_version`、`lease_owner` 和 `fencing_token`。任何一项失配都抛出 `StaleLeaseError`，使批次、桥接行、队列和运行状态全部回滚。非空批次的 `thread_id` 必须匹配 `tenant_id:run_id`。同事务使用 `flush` 返回的新 checkpoint ID 更新 `runs` 与 `run_checkpoint_refs`，调用方传入不同 ID 时拒绝并回滚。

## Procrastinate 实测行为、踩坑清单与 stalled job 调研

- 外部连接入队必须使用 `task.configure(connection=conn).defer_async(...)`。
- Procrastinate 表必须与业务表使用同一 `search_path`。Procrastinate 3.12.0 的 `PsycopgConnector` 把连接池参数转给 `AsyncConnectionPool`。将 libpq `options` 放在连接池的 `kwargs` 中，`with_connection(schema=...)` 即可让 Connector 与测试外部连接进入同一临时 schema。
- `defer_async` 放在外部事务内时，提交和回滚服从外层事务。`queueing_lock` 唯一冲突被 Procrastinate 转换为 `procrastinate.exceptions.AlreadyEnqueued`，而不是原生 psycopg 异常。异常会中止当前事务，因此端口实现用嵌套事务建立 SAVEPOINT，捕获 `AlreadyEnqueued` 后外层事务仍可提交，且 pending job 保持一条。
- 带 `RetryStrategy(max_attempts=2, wait=0)` 的任务第一次异常后由 Worker 立即再次领取，第二次成功，数据库记录 `attempts=2`、`status='succeeded'`。
- Worker 构造参数默认 `stalled_worker_timeout=30` 秒、`update_heartbeat_interval=10` 秒。实测将正在执行的 job 对应 worker 心跳改为过期后，`get_stalled_jobs(seconds_since_heartbeat=...)` 返回该 job；`prune_stalled_workers` 移除失联 worker 并清空 job 的 `worker_id`，job 状态仍为 `doing`。这条机制识别和清理失联 worker 记录，没有将该业务任务重排为 `todo`。I-3 仍需负责业务租约扫描、幂等重入队与 fencing token 旧写拒绝。
- 本轮真库测试覆盖 Worker 在 `fetch_job` 后、租约获取前崩溃的窗口。对 `queued` 且无租约、关联 job 为 `doing` 且 worker 已被 stalled-worker 清理的 Run，测试 sweeper 在同一事务调用 Procrastinate 的 `procrastinate_retry_job_v2`，原 job 再次进入 `todo` 并由 Worker 2 成功领取，fencing token 与执行次数均验证通过。生产 I-3 需要用等价的租约恢复事务与幂等条件承接该路径。
- PostgreSQL 18.6、psycopg 3.3.10 与 LangGraph checkpoint-postgres 3.3.0 的组合通过了同连接 checkpoint 与 writes 持久化、外层事务回滚以及多个精确 checkpoint_id 的历史恢复测试。
- LangGraph 1.3.5 在 `Command(resume=...)` 中先按显式 ID 读取恢复快照，随后由内部 `acheckpoint_superseded` 清空 ID 再查询一次，比较目标快照与最新快照。该比较影响回放及 pending writes 的处理，图初始化仍使用第一次读取的精确快照。Spike 仅对锁定版本中该函数直接发起的探测放行，其他无 ID 的严格读取照常报错。两个 Worker 用例都预置内容不同的更新快照，断言缺 ID 恢复失败，再按 `runs.checkpoint_id` 恢复并回读完成状态和审批结果。I-3 升级 LangGraph 时需复验该内部调用与 pending writes 行为。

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
