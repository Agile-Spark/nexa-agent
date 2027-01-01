risk: high

# #88 实施计划：L2 管理面（ReleaseService / KBService）、跨版本退役保护与离线回放（P0-2）

依据 [Agile-Spark/nexa-agent#88](https://github.com/Agile-Spark/nexa-agent/issues/88)、已确认规格 `docs/req/88/spec.md`（commit `c0e75bb61baf8a808e43a82bf2f1a9aaf9aa3fea`，`ui: false`，已跳过 `design` 阶段）及基准分支 `main`（`f6a0297`）。全需求**零新增第三方依赖**（不改 `backend/pyproject.toml`、`backend/uv.lock` 与 `frontend/package.json`），**零表结构 DDL 变更**，**不改动 `frontend/` 下任何源码**。

---

## 一、高风险判定、风险点与缓解/回滚措施

本计划标记为 `risk: high`，原因如下：
1. 触及 `.devflow/project.yaml` 中 `approval_required_paths` 的受保护迁移目录 `migrations/`（新增 `backend/migrations/versions/0005_grant_control_admin_writes.py`）。
2. 扩大业务角色 `NEXA_DB_APP_ROLE` 对控制面表（`control.scene_releases`、`control.kbs`、`control.kb_index_versions`）的 `INSERT, UPDATE` 写权限，且必须保证 `control.audit_logs` 的 append-only 约束与防篡改触发器零削弱。
3. 修改执行面 `RunService` 的新建与恢复期版本门禁（含 `BLOCKED_VERSION` 终态转换与恢复期实时 X1 复核），直接影响在途 Run 与存量兼容行为。
4. 落地 `offline_replay` 零写装配与 CLI 入口，若遗漏任一写路径（模型记账、知识/工具审计、检查点刷盘或信号消费）将破坏零副作用契约。

| 风险点 | 影响面 | 缓解措施 | 回滚措施 |
|---|---|---|---|
| `0005` 迁移误授 `DELETE` 或破坏 `control.audit_logs` 权限 | 控制面数据可被误删或审计日志可被篡改 | `0005` 仅含 `GRANT INSERT, UPDATE`（零 DDL、无 `DELETE`）；复用 `0001` 角色校验（拒绝 superuser 及 `audit_logs` owner/owner 成员）；迁移内显式用 `has_table_privilege` 断言 3 张控制表 `DELETE=False` 且 `control.audit_logs` 维持 `SELECT/INSERT=True, UPDATE/DELETE/TRUNCATE=False`；集成测试覆盖 `InsufficientPrivilege` | `0005` 提供对称 `downgrade()`：当 `NEXA_DB_APP_ROLE` 存在时执行 `REVOKE INSERT, UPDATE ON control.scene_releases, control.kbs, control.kb_index_versions FROM {role}`（保留 `SELECT` 与 `audit_logs` 原权限）；代码侧回退 PR 1 并恢复 `_EMBEDDED_CONTROL_REVISION = "0004"` |
| 控制面发布/索引门禁误伤存量无记录 Run 或存量测试 | 存量测试或未登记控制面记录的场景被意外阻断 | 严格执行 Intake #4：`control.scene_releases` / `control.kb_index_versions` 缺记录时按存量兼容放行；仅对显式存在且状态为非 `active`（新建 Run）或显式 `retired`（恢复 Run）的记录阻断；区分瞬态存储故障（抛出 `ControlStoreUnavailableError` 走重试）与确定性 `retired` | 回退 PR 2 提交即可恢复原有 `RunService` 行为，无数据库 schema 残留 |
| `retiring` 语义偏差导致在途 Run 被提前阻断 | 优雅退场期间在途审批/长流程失败 | 严格执行 Intake #1：`create_run` 拒绝 `retiring`/`retired`/`draft`/`building`；`advance_run` 放行 `retiring`，仅显式 `retired` 或制品缺失/不兼容转 `BLOCKED_VERSION` | 独立单测与黄金反例 ④ 集成测试把关，回退 PR 2 即可恢复 |
| `offline_replay` 存在隐蔽写路径（如 `PostgresModelRunLedger`、知识/工具审计或写事务） | 离线回放污染生产/运行库或触发外部写 | 纵深防御四层禁写：① 强制 `ReplayBlockedWritePort`；② `build_model_gateway(..., disable_ledger=True)` 禁用 `PostgresModelRunLedger`；③ `NoOpAuditLogPort` / `audit=None` 禁用 DB 审计写；④ `run_pool` 与 `PostgresControlRepository(read_only=True)` 均以 PostgreSQL 会话级 `-c default_transaction_read_only=on` 兜底 | 回退 PR 3 提交即可移除 CLI `offline-replay` 与 `replay_offline`，零数据副作用 |
| `create_run` 与 `retire_*` 并发 TOCTOU 竞态 | 退役校验通过瞬间有新 Run 入库 | `create_run` 与 `advance_run` 双重门禁：即使极端并发下新 Run 在退役瞬间入库，Worker 在 `advance_run` 推进前会重新核对控制面状态，若版本已 `retired` 则安全转 `BLOCKED_VERSION`，绝不越界执行；生产标准流程为先 `force=True -> retiring` 截断新流，待在途归零后再转 `retired` | 无需人工干预，系统 fail-closed 收口 |

---

## 二、3-PR 串行交付总览

3 个 PR 严格串行基于上一 PR 合入后的 `main` 开发与评审，每个 PR 独立保持全套后端/前端门禁绿灯、具备独立验收点、无 post-merge 补跑项：

| PR | 基于 | 核心范围 | 覆盖 AC | Issue 关联 |
|---|---|---|---|---|
| **PR 1** | `main` | `0005` 零 DDL 权限迁移 + `alembic_runner` 同步；`contracts` 管理 DTO / `ActiveReferencesError` / `ControlStorePort` & `RunStorePort` 扩展；`control_repo` / `run_repo` 实现；`l2_application/admin/{release_service,kb_service}.py`；`composition` 挂载；单测与临时真 PG 集成测试 | AC-1, AC-2, AC-3, AC-7 | `Refs #88` |
| **PR 2** | PR 1 合入后的 `main` | `RunService.create_run` 发布与索引版本门禁；`RunService._prepare_transition` 冻结快照版本/制品门禁（`retiring` 放行，显式 `retired` / 制品缺失 / 编解码或摘要不匹配原子转 `BLOCKED_VERSION`）；恢复期实时 X1 复核；`wiring.py` 透传 `default_kb_id`；单测与临时真 PG 集成测试 | AC-4, AC-7（含 AC-5 恢复期核心能力） | `Refs #88` |
| **PR 3** | PR 2 合入后的 `main` | `OfflineReplayResult` DTO；`RunService.replay_offline()` 零写执行；`composition/wiring.py` 完善 `role="offline_replay"` 零写装配与 `run_offline_replay()`；`entrypoints/cli.py` 新增 `offline-replay` 子命令；黄金反例 ④ 全链路与 CLI 端到端临时真 PG 集成测试 | AC-5, AC-6, AC-7 | `Closes #88` |

---

## 三、PR 1 · 管理面服务（`ReleaseService` / `KBService`）、仓储与 `0005` 零 DDL 权限迁移

### 3.1 拟新增 / 修改文件清单与实施顺序

按依赖自底向上依次实施：

1. **受保护路径迁移与修订常量（高风险审批边界）**：
   - 新增：`backend/migrations/versions/0005_grant_control_admin_writes.py`
   - 修改：`backend/src/nexa/l6_adapters/db/alembic_runner.py`（`_EMBEDDED_CONTROL_REVISION = "0005"`）
   - 修改：`backend/tests/unit/test_runtime_alembic_revision.py`（`"0004"` -> `"0005"`）
2. **共享契约与端口（零第三方依赖）**：
   - 修改：`backend/src/nexa/contracts/errors.py`（新增 `ActiveReferencesError`）
   - 新增：`backend/src/nexa/contracts/control.py`（`SceneReleaseStatus`、`KBIndexStatus`、`SceneReleaseRecord`、`KBRecord`、`KBIndexVersionRecord`）
   - 修改：`backend/src/nexa/contracts/ports/control.py`（扩展 `ControlStorePort` 11 个管理面读写方法）
   - 修改：`backend/src/nexa/contracts/ports/runstore.py`（扩展 `RunStorePort.count_active_snapshot_refs`）
   - 修改：`backend/tests/unit/test_nexa_contracts.py`（同步新增 DTO 字段/类型断言、`ActiveReferencesError` 断言、以及 `ControlStorePort` / `RunStorePort` 严格方法签名与注解断言）
3. **L6 仓储适配**：
   - 修改：`backend/src/nexa/l6_adapters/repositories/control_repo.py`（实现 11 个控制面读写方法）
   - 修改：`backend/src/nexa/l6_adapters/repositories/run_repo.py`（实现 `count_active_snapshot_refs`）
4. **L2 管理面服务**：
   - 新增：`backend/src/nexa/l2_application/admin/_auth.py`（共享 X1 实时主体刷新、策略鉴权与 `AuditLogPort` 事件落库辅助函数，仅依赖 stdlib 与 `nexa.contracts.*`）
   - 新增：`backend/src/nexa/l2_application/admin/release_service.py`（`ReleaseService`）
   - 新增：`backend/src/nexa/l2_application/admin/kb_service.py`（`KBService`）
   - 修改：`backend/src/nexa/l2_application/admin/__init__.py`（导出 `ReleaseService`、`KBService`）
5. **组合根装配**：
   - 修改：`backend/src/nexa/composition/container.py`（`AppContainer` 新增 `release_service: ReleaseService | None = None`、`kb_service: KBService | None = None`）
   - 修改：`backend/src/nexa/composition/wiring.py`（在 `role in {"api", "worker"}` 且 `settings.database_url` 非空时挂载 `ReleaseService` 与 `KBService(..., default_kb_id=settings.knowledge_kb_id)`；`cli` / `offline_replay` 保持为 `None`）
6. **单元测试与临时真 PG 集成测试**：
   - 新增：`backend/tests/unit/test_nexa_admin_services.py`
   - 修改：`backend/tests/integration/test_alembic_three_planes.py`（新增 `0005` 零 DDL 静态检查、`NEXA_DB_APP_ROLE` 写控制表/拒 `DELETE`/保 `audit_logs` 只追加集成测试）
   - 新增：`backend/tests/integration/test_nexa_admin_services.py`

### 3.2 核心接口签名

```python
# backend/src/nexa/contracts/errors.py
class ActiveReferencesError(VersionConflict):
    code = "active_references_exist"

# backend/src/nexa/contracts/control.py  (纯标准库，frozen=True, slots=True)
SceneReleaseStatus = Literal["draft", "active", "retiring", "retired"]
KBIndexStatus = Literal["building", "active", "retiring", "retired"]

@dataclass(frozen=True, slots=True)
class SceneReleaseRecord:
    tenant_id: str
    scene_id: str
    scene_version: str
    manifest: Mapping[str, Any]
    status: SceneReleaseStatus
    created_at: datetime
    updated_at: datetime

@dataclass(frozen=True, slots=True)
class KBRecord:
    tenant_id: str
    kb_id: str
    name: str
    active_index_version: str | None
    created_at: datetime
    updated_at: datetime

@dataclass(frozen=True, slots=True)
class KBIndexVersionRecord:
    tenant_id: str
    kb_id: str
    index_version: str
    embedding_model: str
    dim: int
    status: KBIndexStatus
    created_at: datetime
    updated_at: datetime
```

```python
# backend/src/nexa/contracts/ports/control.py  (ControlStorePort 新增方法)
async def get_scene_release(
    self, tenant_id: str, scene_id: str, scene_version: str
) -> SceneReleaseRecord | None: ...
async def list_scene_releases(
    self,
    tenant_id: str,
    scene_id: str | None = None,
    *,
    status: SceneReleaseStatus | None = None,
) -> tuple[SceneReleaseRecord, ...]: ...
async def upsert_scene_release(self, record: SceneReleaseRecord) -> SceneReleaseRecord: ...
async def update_scene_release_status(
    self,
    tenant_id: str,
    scene_id: str,
    scene_version: str,
    status: SceneReleaseStatus,
    *,
    updated_at: datetime,
) -> SceneReleaseRecord | None: ...
async def get_kb(self, tenant_id: str, kb_id: str) -> KBRecord | None: ...
async def upsert_kb(self, record: KBRecord) -> KBRecord: ...
async def set_kb_active_index_version(
    self,
    tenant_id: str,
    kb_id: str,
    active_index_version: str | None,
    *,
    updated_at: datetime,
) -> KBRecord | None: ...
async def get_kb_index_version(
    self, tenant_id: str, kb_id: str, index_version: str
) -> KBIndexVersionRecord | None: ...
async def list_kb_index_versions(
    self,
    tenant_id: str,
    kb_id: str,
    *,
    status: KBIndexStatus | None = None,
) -> tuple[KBIndexVersionRecord, ...]: ...
async def upsert_kb_index_version(self, record: KBIndexVersionRecord) -> KBIndexVersionRecord: ...
async def update_kb_index_version_status(
    self,
    tenant_id: str,
    kb_id: str,
    index_version: str,
    status: KBIndexStatus,
    *,
    updated_at: datetime,
) -> KBIndexVersionRecord | None: ...

# backend/src/nexa/contracts/ports/runstore.py  (RunStorePort 新增方法)
async def count_active_snapshot_refs(
    self,
    tenant_id: str,
    ref_kind: str,
    ref_key: str,
    ref_version: str,
    *,
    alias_ref_keys: Sequence[str] = (),
) -> int: ...
```

```python
# backend/src/nexa/l2_application/admin/release_service.py
class ReleaseService:
    def __init__(
        self,
        control_store: ControlStorePort,
        run_store: RunStorePort,
        policy_engine: PolicyEnginePort,
        audit_log: AuditLogPort,
    ) -> None: ...

    async def publish_release(
        self,
        ctx: SecurityContext,
        *,
        scene_id: str,
        scene_version: str,
        manifest: Mapping[str, Any],
        status: Literal["draft", "active"] = "active",
    ) -> SceneReleaseRecord: ...

    async def activate_release(
        self, ctx: SecurityContext, *, scene_id: str, scene_version: str
    ) -> SceneReleaseRecord: ...

    async def retire_release(
        self, ctx: SecurityContext, *, scene_id: str, scene_version: str, force: bool = False
    ) -> SceneReleaseRecord: ...

    async def get_release(
        self, ctx: SecurityContext, *, scene_id: str, scene_version: str
    ) -> SceneReleaseRecord | None: ...

    async def list_releases(
        self,
        ctx: SecurityContext,
        *,
        scene_id: str | None = None,
        status: SceneReleaseStatus | None = None,
    ) -> tuple[SceneReleaseRecord, ...]: ...

# backend/src/nexa/l2_application/admin/kb_service.py
class KBService:
    def __init__(
        self,
        control_store: ControlStorePort,
        run_store: RunStorePort,
        policy_engine: PolicyEnginePort,
        audit_log: AuditLogPort,
        *,
        default_kb_id: str | None = None,
    ) -> None: ...

    async def register_kb(
        self,
        ctx: SecurityContext,
        *,
        kb_id: str,
        name: str,
        active_index_version: str | None = None,
    ) -> KBRecord: ...

    async def register_index_version(
        self,
        ctx: SecurityContext,
        *,
        kb_id: str,
        index_version: str,
        embedding_model: str,
        dim: int,
        status: Literal["building", "active"] = "building",
    ) -> KBIndexVersionRecord: ...

    async def activate_index_version(
        self, ctx: SecurityContext, *, kb_id: str, index_version: str
    ) -> KBIndexVersionRecord: ...

    async def switch_active_index(
        self, ctx: SecurityContext, *, kb_id: str, index_version: str
    ) -> KBRecord: ...

    async def retire_index_version(
        self, ctx: SecurityContext, *, kb_id: str, index_version: str, force: bool = False
    ) -> KBIndexVersionRecord: ...

    async def get_kb(self, ctx: SecurityContext, *, kb_id: str) -> KBRecord | None: ...

    async def list_index_versions(
        self, ctx: SecurityContext, *, kb_id: str, status: KBIndexStatus | None = None
    ) -> tuple[KBIndexVersionRecord, ...]: ...
```

### 3.3 事务、SQL 与并发边界

1. **`0005_grant_control_admin_writes.py` 权限迁移边界**：
   - `revision = "0005"`、`down_revision = "0004"`，**严禁任何 DDL**（无 `CREATE`/`ALTER`/`DROP`）。
   - 未设置 `NEXA_DB_APP_ROLE` 或该角色在 `pg_roles` 中不存在时直接 `return`（与 `0001` 一致）。
   - 若角色为 superuser 或 `control.audit_logs` owner / owner 成员，立即抛出 `RuntimeError` 终止迁移。
   - 执行 `GRANT INSERT, UPDATE ON control.scene_releases, control.kbs, control.kb_index_versions TO {role_ident}`（叠加 `0001` 的 `SELECT`，不授 `DELETE`）。
   - 执行后校验：① 3 张控制面表均满足 `SELECT=True, INSERT=True, UPDATE=True, DELETE=False`；② `control.audit_logs` 保持 `SELECT=True, INSERT=True, UPDATE=False, DELETE=False, TRUNCATE=False`。
   - `downgrade()` 对称执行 `REVOKE INSERT, UPDATE ON control.scene_releases, control.kbs, control.kb_index_versions FROM {role_ident}`（角色存在时）。
2. **`PostgresControlRepository` 读写与异常边界**：
   - `upsert_scene_release` / `upsert_kb` / `upsert_kb_index_version` 均使用 `INSERT ... ON CONFLICT (pk...) DO UPDATE SET ... RETURNING *`，避免 `UniqueViolation` 误触发 `AccountConflictError("登录名已存在。")`。
   - `list_scene_releases` 按 `ORDER BY updated_at DESC, created_at DESC, scene_version DESC` 稳定排序（为 PR 2 未指定版本时确定性选取最新 `active` 版本提供支撑）；`list_kb_index_versions` 按 `ORDER BY created_at DESC, index_version DESC` 排序。
   - `update_scene_release_status` / `set_kb_active_index_version` / `update_kb_index_version_status` 为单条原子 `UPDATE ... WHERE tenant_id = %s AND ... RETURNING *`，不存在返回 `None`。
3. **`PostgresRunRepository.count_active_snapshot_refs` SQL 与索引利用**：
   - 复用现有 `snapshot_refs_resource_idx (tenant_id, ref_kind, ref_key, ref_version)`，零新索引：
     ```sql
     SELECT count(DISTINCT r.run_id) AS active_count
     FROM runtime.snapshot_refs sr
     JOIN runtime.run_snapshots rs
       ON rs.tenant_id = sr.tenant_id AND rs.snapshot_id = sr.snapshot_id
     JOIN runtime.runs r
       ON r.tenant_id = rs.tenant_id
      AND r.run_id = rs.run_id
      AND r.snapshot_id = rs.snapshot_id
     WHERE sr.tenant_id = %s
       AND sr.ref_kind = %s
       AND sr.ref_key = ANY(%s)
       AND sr.ref_version = %s
       AND r.status <> ALL(%s)
     ```
   - 传入 `keys = list(dict.fromkeys((ref_key, *(k for k in alias_ref_keys if k))))` 与 `terminal = [s.value for s in TERMINAL_RUN_STATUSES]`。仅统计 `queued` / `running` / `waiting_approval` / `reconciling` 四种非终态 Run，按 `r.run_id` 去重，确保同一 Run 同时命中 `kb_id` 与 `"default"` 别名时仅计 1 次。
4. **管理面 X1 鉴权、审计与不可变性边界**：
   - 每次写操作前必须先经 `control_store.get_principal(ctx.tenant_id, ctx.principal_id)` 实时校验 `principal is not None and principal.status == "active"`，用最新 `principal_kind`/`roles`/`scopes`/`allowed_kb_ids` 构造 `effective_ctx`，再调用 `policy_engine.authorize(effective_ctx, action, resource, attrs)`。
   - `ReleaseService` 鉴权 `action="admin:access", resource="api:admin"`；`KBService` 鉴权 `action="kb:write", resource=f"kb:{kb_id}"`（读操作 `get_kb`/`list_index_versions` 校验 `kb:read`）。
   - 鉴权拒绝 → 先写 `AuditLogPort`（`result="denied"`）再抛 `AuthorizationError`，绝不落库业务变更。
   - `publish_release` 已存在 `retired` 版本抛 `VersionConflict`；已存在 `active`/`retiring` 版本时校验 `canonical_digest(existing.manifest) == canonical_digest(manifest)` 且禁止将 `retiring` 降级回 `draft`，保障已发布版本不可变；保留原 `created_at`。
   - `register_kb` 再次注册已存在 KB 时，若未显式传 `active_index_version` 则保留原 `existing.active_index_version`，避免误清空活跃索引指针；若显式传入非空 `active_index_version`，验证后更新。
   - `KBService._alias_ref_keys(kb_id)`：当 `default_kb_id is not None and kb_id == default_kb_id and kb_id != "default"` 时返回 `("default",)`，否则返回 `()`。
   - `retire_index_version` 必须先阻断退役当前 `kb.active_index_version` 指向的版本（审计 `denied` + 抛 `VersionConflict`），再查 `count_active_snapshot_refs`。

### 3.4 PR 1 专项测试与验收命令

- **单元测试（`tests/unit/test_nexa_admin_services.py`、`test_nexa_contracts.py`、`test_runtime_alembic_revision.py`）**：
  - `ReleaseService`：未授权/停用主体拒绝并写 `denied` 审计；发布/激活成功与审计；已 `active`/`retiring` 不可篡改 `manifest`、已 `retired` 不可覆盖；活跃引用 `>0` 时 `force=False` 抛 `ActiveReferencesError` + 审计 `denied`，`force=True` 转 `retiring` + 审计 `ok`；活跃引用 `==0` 转 `retired` + 幂等重复退役。
  - `KBService`：无 `kb:write` 拒绝并写 `denied` 审计；注册 KB / 索引版本 / 激活 / `switch_active_index`（拒绝切换至 `building`/`retiring`/`retired`，不修改旧版本状态）；禁止退役当前 `active_index_version`；`ref_key="default"` 兼容别名在 `kb_id == default_kb_id` 时正确传给 `count_active_snapshot_refs`，其他 `kb_id` 不附加 `"default"`；`force=False/True` 与归零退役路径。
  - `test_nexa_contracts.py`：新增 DTO 不可变性与类型校验、`ActiveReferencesError.code == "active_references_exist"`、`ControlStorePort` 与 `RunStorePort` 全量方法签名校验。
- **临时真 PG 集成测试（`tests/integration/test_alembic_three_planes.py`、`tests/integration/test_nexa_admin_services.py`）**：
  - `0005` 迁移脚本 AST/源码断言无 DDL 关键字；重复 `alembic upgrade head` 幂等且 `current == head == "0005"`、`verify_db_baseline` 通过；切换至非 owner 的 `NEXA_DB_APP_ROLE` 对 `control.scene_releases`、`control.kbs`、`control.kb_index_versions` 验证 `SELECT`/`INSERT`/`UPDATE` 成功、`DELETE` 报 `InsufficientPrivilege`，`control.audit_logs` 保持 `UPDATE`/`DELETE` 被拒。
  - 真 PG 下 `ReleaseService` 与 `KBService` 全流程：结合真实 `PostgresControlRepository`、`PostgresRunRepository`、`PolicyEngine`（`0003` 默认策略）创建带 `("scene", ...)` 与 `("index", "default", "v1")` / `("index", kb_id, "v1")` 的真实 Run 与快照引用，验证非终态 Run 阻断退役、`force=True` 转 `retiring`、Run 转入终态（`succeeded`/`failed`/`cancelled`/`manual_review`/`blocked_version`）后 `count_active_snapshot_refs == 0` 并成功转 `retired`，同时校验 `control.audit_logs` 持久化字段与租户隔离。
- **PR 1 验收命令**（在 `backend/` 下运行，需配置具备 `CREATEDB` 与 `vector` 权限的隔离测试 `DATABASE_URL`）：
  ```sh
  uv run pytest -rs \
    tests/unit/test_runtime_alembic_revision.py \
    tests/unit/test_nexa_contracts.py \
    tests/unit/test_nexa_admin_services.py \
    tests/unit/test_nexa_architecture_gates.py \
    tests/integration/test_alembic_three_planes.py \
    tests/integration/test_nexa_admin_services.py
  ```
  随后跑下文「第七节 · 共同质量门禁」。独立验证 **AC-1**、**AC-2**、**AC-3**、**AC-7**。

---

## 四、PR 2 · `RunService` 跨版本门禁、`BLOCKED_VERSION` 与恢复期实时 X1 复核

### 4.1 拟新增 / 修改文件清单与实施顺序

1. **L2 执行面跨版本门禁**：
   - 修改：`backend/src/nexa/l2_application/execution/run_service.py`
2. **组合根透传 `default_kb_id`**：
   - 修改：`backend/src/nexa/composition/wiring.py`（构造 `RunService` 时透传 `default_kb_id=settings.knowledge_kb_id`）
3. **单元测试与临时真 PG 集成测试**：
   - 修改：`backend/tests/unit/test_run_service.py`（扩充 `create_run` 门禁、`_check_snapshot_compatibility` 全部阻断/放行分支、存量无记录兼容与 `ref_key="default"` 映射测试）
   - 新增：`backend/tests/integration/test_nexa_cross_version_gate.py`（临时真 PG 验证新建门禁、发布 v2 后在途 v1 恢复、`retiring` 放行、`retired`/制品缺失/摘要不匹配转 `BLOCKED_VERSION`、恢复期实时 X1 撤权阻断）

### 4.2 核心接口签名

```python
# backend/src/nexa/l2_application/execution/run_service.py
class RunService:
    def __init__(
        self,
        run_store: RunStorePort,
        session_service: SessionService,
        event_relay: EventRelay,
        *,
        scenario_registry: Mapping[str, Mapping[str, Scenario]],
        lease_ttl_seconds: float = 30.0,
        control_store: ControlStorePort | None = None,
        default_kb_id: str | None = None,
    ) -> None: ...

    async def _lookup_kb_index_version(
        self, tenant_id: str, ref_key: str, index_version: str
    ) -> KBIndexVersionRecord | None: ...

    async def _resolve_scenario_for_create(
        self, tenant_id: str, scene_id: str, scene_version: str | None
    ) -> Scenario: ...

    async def _check_snapshot_compatibility(
        self, snapshot: RunSnapshot
    ) -> tuple[Scenario | None, str | None]: ...
```

### 4.3 事务、状态转换与并发边界

1. **`create_run(...)` 执行顺序与门禁**：
   - **幂等重放优先**：`request_digest` 校验与 `if idempotency_key is not None: replay = await self.run_store.replay_run(...)` 保持在版本门禁之前执行，确保已提交 Run 的幂等重试不受后续版本进入 `retiring` 影响。
   - **场景发布门禁（`control_store is not None`）**：
     - 显式传 `scene_version`：先查 `scenario_registry`（不存在抛 `ResourceNotFoundError`），再查 `control_store.get_scene_release(ctx.tenant_id, scene_id, scene_version)`；记录不存在按存量兼容放行（Intake #4）；记录存在且 `status != "active"`（`draft`/`retiring`/`retired`）抛 `VersionConflict`。
     - 未传 `scene_version`：若 `versions = scenario_registry.get(scene_id, {})` 为空抛 `ResourceNotFoundError`；查 `releases = await control_store.list_scene_releases(ctx.tenant_id, scene_id)`；若 `releases` 非空，按仓储返回的确定性序选择首个 `r.status == "active" and r.scene_version in versions` 的版本，若无匹配（例如全部为 `retiring`/`retired`/`draft`）抛 `VersionConflict`（绝不静默回退到非 `active` 版本）；若 `releases` 为空（存量无发布记录），沿用 `next(iter(versions))`。
   - **知识库索引版本门禁（`control_store is not None`）**：
     - 遍历 `scenario.manifest.index_versions.items()`，调用 `_lookup_kb_index_version(ctx.tenant_id, ref_key, index_version)`：
       - `ref_key == "default"` 且 `self.default_kb_id is not None` 时，先查 `(tenant_id, self.default_kb_id, index_version)`，未命中且 `self.default_kb_id != "default"` 时回退查 `(tenant_id, "default", index_version)`；其他 `ref_key` 直接查 `(tenant_id, ref_key, index_version)`。
       - 记录存在且 `status != "active"`（`building`/`retiring`/`retired`）抛 `VersionConflict`；记录不存在按存量兼容放行。
2. **`_check_snapshot_compatibility(snapshot)` 精确判定序（同时复用于 PR 3 的 `replay_offline`）**：
   1. `scenario = self.scenario_registry.get(snapshot.scene_id, {}).get(snapshot.scene_version)`；为 `None` → `(None, "scene_artifact_missing")`。
   2. `scenario.manifest.state_codec_version != snapshot.state_codec_version` → `(None, "state_codec_incompatible")`。
   3. `canonical_digest(scenario.manifest.document(snapshot.scene_id, snapshot.scene_version)) != snapshot.manifest_digest` → `(None, "manifest_digest_mismatch")`。
   4. 若 `self.control_store is not None`：
      - 查 `release = await self.control_store.get_scene_release(snapshot.tenant_id, snapshot.scene_id, snapshot.scene_version)`：仅当 `release is not None and release.status == "retired"` → `(None, "scene_release_retired")`（`None` / `"active"` / `"retiring"` 均放行）。
      - 遍历 `sorted(snapshot.index_versions.items())` 查 `kb_ver = await self._lookup_kb_index_version(snapshot.tenant_id, ref_key, index_version)`：仅当 `kb_ver is not None and kb_ver.status == "retired"` → `(None, "kb_index_version_retired")`（`None` / `"active"` / `"retiring"` 均放行）。
      - **单测兼容细节**：使用 `release.status == "retired"`（而非 `status not in {"active", "retiring"}`）既精确符合 Intake #1，又兼容既有 `test_run_service.py` 中未约束 spec 的 `AsyncMock()`。
   5. 通过全部检查 → 返回 `(scenario, None)`。
3. **原子 `BLOCKED_VERSION` 事务边界**：
   - 在 `_prepare_transition` 持有有效 lease + fencing token 期间执行 `_check_snapshot_compatibility(snapshot)`；若 `control_store` 抛出 `ControlStoreUnavailableError`，直接向上传播触发租约超时/重试，绝不误判为 `BLOCKED_VERSION`。
   - 若返回非空 `blocked_reason`：
     - 不调用 `scenario.advance(...)`；
     - `consumed_signal_ids = ()`（保留未消费 `ResumeSignal`）；
     - `next_job = None`、`finalize_success = None`；
     - 构造 `ScenarioOutcome("blocked_version", candidate_events=(CandidateEvent("run.blocked_version", {"reason": blocked_reason, "scene_id": snapshot.scene_id, "scene_version": snapshot.scene_version, "state_codec_version": snapshot.state_codec_version}),), error_code="blocked_version")`；
     - 经 `run_store.commit_transition(command)` 在单 PG 事务内校验 fencing token + `state_version`，原子推进 `runtime.runs.status = 'blocked_version'`、`state_version + 1` 并写入 `runtime.run_events(event_type='run.blocked_version')`，提交后再由 `event_relay.notify_committed` 广播。
4. **恢复期实时 X1 复核边界**：
   - 通过版本门禁后，`_scenario_security(run)` 实时从 `control.principals` 读取当前 `PrincipalRecord`（主体缺失或非 `active` 直接转 `RunStatus.FAILED`、`error_code="authorization_error"`）。
   - 进入 `scenario.advance(...)` 后，场景与 L4（`KnowledgeService` / `ToolExecutor`）基于最新 `SecurityContext` 逐操作调用 `PolicyEnginePort.authorize(...)`；并在 `_terminal_finalize` 终态提交事务内再次校验主体有效性与交付权限，历史快照绝不覆盖当前权限。

### 4.4 PR 2 专项测试与验收命令

- **单元测试（`tests/unit/test_run_service.py`）**：
  - `create_run`：无记录兼容放行；显式指定 `draft`/`retiring`/`retired` 场景版本抛 `VersionConflict`；未指定版本时在 `v1(retiring) + v2(active)` 中确定性选中 `v2`，全部非 `active` 时抛 `VersionConflict`；`index_versions` 命中 `building`/`retiring`/`retired`（含 `ref_key="default"` 映射到 `default_kb_id` 与回退 `"default"`）抛 `VersionConflict`；幂等重试仍返回原 Run。
  - `_prepare_transition`：`retiring` 场景与 `retiring` 索引放行在途 Run；显式 `retired` 场景、显式 `retired` 索引（含 `ref_key="default"`）、制品缺失、`state_codec_version` 不匹配、`manifest_digest` 不匹配 5 种情形均不调用 `scenario.advance`、不消费 `signal`、生成含准确 `reason` 的 `run.blocked_version` 事件并转 `RunStatus.BLOCKED_VERSION`；`ControlStoreUnavailableError` 向上传播不误转 `BLOCKED_VERSION`。
- **临时真 PG 集成测试（`tests/integration/test_nexa_cross_version_gate.py`）**：
  - 存量无控制面记录时 `create_run` + `advance_run` 正常通过；
  - 新建 Run 拒绝 `retiring`/`retired` 场景与索引版本；
  - 挂起在途 v1 Run，发布 v2 并置 v1 为 `retiring`，验证 v1 按冻结快照与 v1 制品跑通至 `SUCCEEDED`；
  - 挂起在途 v1 Run，分别测试将版本置为 `retired` 与移除 v1 制品，验证原子转 `BLOCKED_VERSION`、DB 写入 `run.blocked_version` 事件且原 `run_signals` 保持 `consumed_at IS NULL`；
  - 挂起在途 Run，恢复前撤销主体策略权限或停用主体，验证实时 X1 复核阻断执行。
- **PR 2 验收命令**（在 `backend/` 下运行）：
  ```sh
  uv run pytest -rs \
    tests/unit/test_run_service.py \
    tests/unit/test_nexa_admin_services.py \
    tests/unit/test_nexa_architecture_gates.py \
    tests/integration/test_nexa_cross_version_gate.py \
    tests/integration/test_run_execution_engine.py \
    tests/integration/test_nexa_knowledge_qa.py
  ```
  随后跑下文「第七节 · 共同质量门禁」。独立验证 **AC-4**、**AC-7**。

---

## 五、PR 3 · `offline-replay` CLI 闭环与黄金反例 ④ 全链路验收

### 5.1 拟新增 / 修改文件清单与实施顺序

1. **共享契约扩展（零第三方依赖）**：
   - 修改：`backend/src/nexa/contracts/run.py`（新增 `OfflineReplayResult` 不可变 DTO）
   - 修改：`backend/tests/unit/test_nexa_contracts.py`（补充 `OfflineReplayResult` 字段/类型/不可变断言）
2. **L6 控制面仓储只读模式支持**：
   - 修改：`backend/src/nexa/l6_adapters/repositories/control_repo.py`（`PostgresControlRepository.__init__` 新增可选 `read_only: bool = False`，为 `True` 时连接参数附带 `options="-c default_transaction_read_only=on"`，提供数据库引擎级只读兜底）
3. **L2 执行面离线回放方法**：
   - 修改：`backend/src/nexa/l2_application/execution/run_service.py`（新增 `RunService.replay_offline(...)`）
4. **组合根 `offline_replay` 零写装配**：
   - 修改：`backend/src/nexa/composition/container.py`（新增 `NoOpAuditLogPort`，实现 `AuditLogPort.append` 为空操作）
   - 修改：`backend/src/nexa/composition/wiring.py`：
     - `build_model_gateway` 新增 `disable_ledger: bool = False`（`True` 时强制 `ledger_hook = None`，显式禁用 `PostgresModelRunLedger`）；
     - `build_container("offline_replay", ...)` 完整装配只读运行态与检查点、零写审计与模型网关、`ReplayBlockedWritePort`；
     - `wire_offline_replay(settings=None, *, scenario_registry=None)` 支持显式 `scenario_registry`；
     - 新增 `run_offline_replay(settings=None, *, tenant_id, run_id, checkpoint_id=None, scenario_registry=None) -> dict[str, Any]` 异步组合入口；
   - 修改：`backend/src/nexa/composition/__init__.py`（导出 `run_offline_replay`）
5. **CLI 入口（仅导入 stdlib 与 `nexa.composition`）**：
   - 修改：`backend/src/entrypoints/cli.py`（升级为 `argparse` subparsers，保留 `verify-db-baseline` 并新增 `offline-replay --tenant-id ... --run-id ... [--checkpoint-id ...]`）
6. **单元测试与黄金反例 ④ / CLI 临时真 PG 集成测试**：
   - 修改：`backend/tests/unit/test_nexa_composition.py`（验证 `offline_replay` 容器禁写账本、禁写审计、只读连接池配置与 `ReplayBlockedWritePort`）
   - 新增：`backend/tests/unit/test_offline_replay_cli.py`（验证 `RunService.replay_offline` 零写分支、CLI 参数解析、退出码 `0`/`1`、`verify-db-baseline` 回归）
   - 新增：`backend/tests/integration/test_golden_counterexample_4_and_offline_replay.py`（黄金反例 ④ 全链路 + `python -m entrypoints.cli offline-replay` 端到端 + 8 张核心表零写入断言）

### 5.2 核心接口签名

```python
# backend/src/nexa/contracts/run.py
@dataclass(frozen=True, slots=True)
class OfflineReplayResult:
    tenant_id: str
    run_id: str
    snapshot_id: str
    scene_id: str
    scene_version: str
    manifest_digest: str
    mode: Literal["offline_replay"]
    source_status: RunStatus
    outcome_kind: Literal[
        "continue",
        "wait_approval",
        "reconcile",
        "manual_review",
        "succeeded",
        "failed",
        "blocked_version",
    ]
    result_payload: Mapping[str, Any] | None = None
    error_code: str | None = None
    candidate_events: tuple[CandidateEvent | Mapping[str, Any], ...] = ()
    blocked_reason: str | None = None

# backend/src/nexa/l2_application/execution/run_service.py
async def replay_offline(
    self,
    tenant_id: str,
    run_id: str,
    *,
    checkpoint_id: str | None = None,
    signal: ResumeSignal | None = None,
) -> OfflineReplayResult: ...

# backend/src/nexa/composition/wiring.py
def build_model_gateway(
    settings: NexaSettings,
    *,
    ledger_hook: RunLedgerHook | None = None,
    hooks: Sequence[ModelHook] = (),
    disable_ledger: bool = False,
) -> ModelGatewayPort | None: ...

def wire_offline_replay(
    settings: NexaSettings | None = None,
    *,
    scenario_registry: Mapping[str, Mapping[str, Scenario]] | None = None,
) -> AppContainer: ...

async def run_offline_replay(
    settings: NexaSettings | None = None,
    *,
    tenant_id: str,
    run_id: str,
    checkpoint_id: str | None = None,
    scenario_registry: Mapping[str, Mapping[str, Scenario]] | None = None,
) -> dict[str, Any]: ...
```

### 5.3 零写装配、事务与并发边界

1. **`role="offline_replay"` 纵深四层零写保障**：
   - **业务写端口**：`biz_write = ReplayBlockedWritePort()`（`is_production = False`，调用 `send` 或 `lookup` 必抛 `ReplayBlocked`）。
   - **模型记账路径**：`build_model_gateway(settings, disable_ledger=(role == "offline_replay"))`；当 `disable_ledger=True` 时 `ledger_hook = None`，`LedgerRecorder` 绝不调用 `PostgresModelRunLedger`，零 `model:attempt` 写入 `control.audit_logs`。
   - **审计写路径**：`role == "offline_replay"` 时，`AppContainer.audit_log = NoOpAuditLogPort()`、`KnowledgeService(..., audit=None, control_store=store)`、`ToolExecutor(tool_registry, policy, AuditService(NoOpAuditLogPort()))`，同时 `release_service = None`、`kb_service = None`、`job_queue = None`、`lease_sweeper = None`、`worker_runtime = None`。
   - **数据库引擎只读兜底**：
     - 当 `settings.database_url` 非空时，`run_pool` 以 `kwargs={"row_factory": dict_row, "options": "-c search_path=runtime,public -c default_transaction_read_only=on"}` 创建；
     - `PostgresControlRepository(..., read_only=True)` 同样以 `-c default_transaction_read_only=on` 连接；
     - `LegacyKnowledgeReader` 既有 `_READ_OPTIONS` 已含 `-c default_transaction_read_only=on`；
     - 当 `settings.database_url` 为空时保持无副作用实例化，兼容既有 `test_all_roles_and_scenario_view` 与 `test_offline_replay_blocks_writes`。
2. **`RunService.replay_offline` 执行契约**：
   - 仅执行只读查询：`get_run`、`get_snapshot`、可选 `list_unconsumed_signals(..., limit=1)`、`_check_snapshot_compatibility(snapshot)`、`_scenario_security(run)`。
   - 若版本门禁阻断，直接返回 `OfflineReplayResult(..., outcome_kind="blocked_version", error_code="blocked_version", blocked_reason=reason)`；若主体缺失或非 `active`，直接返回 `OfflineReplayResult(..., outcome_kind="failed", error_code="authorization_error")`。
   - 构造 `ScenarioRunContext("offline_replay", security, snapshot, run_id, run.session_id)` 调用 `scenario.advance(context, target_checkpoint_id, target_signal)`；`DeferredPostgresSaver` 的所有 `aput`/`aput_writes` 仅驻留内存会话并在返回后丢弃。
   - **严格禁止调用**：`acquire_lease`、`renew_lease`、`commit_transition`、`record_approval_decision`、`saver.flush`、`event_relay.notify_committed`、`job_queue.defer`、`outcome.finalize_success()`（避免 `FOR SHARE` 锁表或审计写）以及任何业务写端口。
3. **`entrypoints/cli.py` 边界与退出码**：
   - 仅导入 stdlib（`argparse`, `asyncio`, `json`, `sys`）与 `nexa.composition`（`AppContainer`, `NexaSettings`, `wire_cli`, `verify_db_baseline`, `run_offline_replay`），严禁导入 `nexa.contracts` / `nexa.l2_application` / `nexa.l6_adapters`。
   - 子命令 `verify-db-baseline` 行为 100% 保持不变。
   - 子命令 `offline-replay --tenant-id <tid> --run-id <rid> [--checkpoint-id <cid>]`：缺失 `DATABASE_URL` 打印错误到 stderr 并返回 `1`；成功产出 `OfflineReplayResult`（含 `succeeded`/`wait_approval`/`blocked_version`/`failed`）序列化为 JSON 打印到 stdout 并返回 `0`；捕获 Run/Snapshot 缺失、`ReplayBlocked` 或基础设施异常打印可读错误到 stderr 并返回 `1`。

### 5.4 PR 3 专项测试（含黄金反例 ④）与验收命令

- **单元测试（`tests/unit/test_nexa_composition.py`、`tests/unit/test_offline_replay_cli.py`、`tests/unit/test_nexa_contracts.py`）**：
  - `build_container("offline_replay", NexaSettings(database_url=..., model_config_path=...))` 验证 `biz_write` 为 `ReplayBlockedWritePort`、模型网关 `LedgerRecorder._hook is None`、`audit_log` 为 `NoOpAuditLogPort`、`run_pool` 选项含 `default_transaction_read_only=on`、`release_service is None` / `kb_service is None` / `job_queue is None`。
  - `RunService.replay_offline` 覆盖 `succeeded`、`wait_approval`、`blocked_version`、停用主体 `failed`、Run/Snapshot 缺失抛 `ResourceNotFoundError`，以 spy 断言所有写方法（`acquire_lease`/`commit_transition`/`notify_committed`/`finalize_success`）调用次数均为 `0`。
  - `entrypoints.cli` 子命令解析、`DATABASE_URL` 缺失返回 `1`、Run 不存在返回 `1`、成功输出合法 JSON 返回 `0`、`verify-db-baseline` 回归。
- **黄金反例 ④ 全链路 + CLI 零写入临时真 PG 集成测试（`tests/integration/test_golden_counterexample_4_and_offline_replay.py`）**：
  1. **步骤 1（冻结 v1 挂起）**：使用支持审批中断与实时 X1 `authorize` 校验的 v1 场景（如基于 `LangGraphScenarioBridge` 的可控版本化场景），启动 v1 Run 并挂起在 `WAITING_APPROVAL`，记录精确 `checkpoint_id` 与 `RunSnapshot`。
  2. **步骤 2（发布 v2 + 优雅退役 v1）**：通过 `ReleaseService` 发布 v1、v2 为 `active`；校验存在活跃引用时 `retire_release(v1, force=False)` 抛 `ActiveReferencesError`，随后 `retire_release(v1, force=True)` 将 v1 置为 `retiring`；验证此时新创建 v1 Run 被 `VersionConflict` 拒绝，未指定版本新建 Run 自动落到 v2。
  3. **步骤 3（v1 在途恢复不切 v2）**：对步骤 1 挂起的 v1 Run 提交审批信号并恢复，验证其严格按冻结 v1 快照与 v1 制品跑通至 `SUCCEEDED`（不切换 v2）。
  4. **步骤 4（`retired` / 制品缺失原子转 `BLOCKED_VERSION`）**：另起两个挂起 v1 Run，分别在恢复前将 v1 显式置为 `retired`（或将索引版本置 `retired`）与从 `scenario_registry` 移除 v1 制品，验证两者推进时均不进入场景逻辑、原子转 `RunStatus.BLOCKED_VERSION` 并落库 `run.blocked_version` 事件、未消费信号保持未消费。
  5. **步骤 5（恢复期实时 X1 复核）**：另起挂起 v1 Run，在恢复前修改 `control.policies`（添加显式 `deny` 规则）与修改 `control.principals`（撤销权限或停用主体），验证恢复期实时加载当前主体并逐操作调用 X1 `authorize` 立即拒绝越权执行。
  6. **步骤 6（`offline-replay` CLI 端到端与零写入快照断言）**：
     - 对真实已落库 Run（覆盖 `runtime_check`、`general_chat` 经 LiteLLM `mock_response`、`knowledge_qa` 经临时知识 schema + fake/mock 模型，以及暂停在 `WAITING_APPROVAL` 的 Run）执行 `run_offline_replay` 与真实子进程 `python -m entrypoints.cli offline-replay --tenant-id ... --run-id ...`；
     - 校验退出码为 `0` 且 stdout 为有效 JSON 回放报告；
     - 对比回放前后 8 张表的完整行数与内容摘要（`runtime.runs`、`runtime.run_events`、`runtime.run_checkpoint_refs`、`runtime.checkpoints` + `checkpoint_blobs` + `checkpoint_writes`、`runtime.run_signals`、`runtime.approvals`、`runtime.operation_ledger`、`control.audit_logs`）全部 **0 变化**；
     - 构造尝试调用 `biz_write.send` / `biz_write.lookup` 的探测场景，断言 `ReplayBlocked` 拦截且生产写与生产查单调用次数均为 `0`。
- **PR 3 验收命令**（在 `backend/` 下运行）：
  ```sh
  uv run pytest -rs \
    tests/unit/test_nexa_contracts.py \
    tests/unit/test_nexa_composition.py \
    tests/unit/test_offline_replay_cli.py \
    tests/unit/test_nexa_architecture_gates.py \
    tests/integration/test_golden_counterexample_4_and_offline_replay.py
  ```
  随后重跑 PR 1、PR 2 专项测试及下文「第七节 · 共同质量门禁」。验证 **AC-5**、**AC-6**、**AC-7** 全部通过后关闭 Issue #88。

---

## 六、15 条 `import-linter` 合约与静态架构门禁约束

本需求涉及 `contracts`、`l2_application`、`l6_adapters`、`composition`、`entrypoints` 五个模块区，实施期间必须严格遵守 `backend/pyproject.toml` 中的全部 **15 条 `import-linter` 合约** 及互补静态门禁：

| # | `import-linter` 合约名 | 对本需求实施的具体约束 |
|---|---|---|
| 1 | `contracts-zero-internal-and-driver-deps` | `nexa/contracts/control.py`、`errors.py`、`run.py`、`ports/{control,runstore}.py` 只能导入 Python 标准库与 `nexa.contracts.*` |
| 2 | `settings-no-business-imports` | `nexa/composition/settings.py` 不引入任何业务层（本期无需改动 `settings.py`） |
| 3 | `l3-no-direct-write-path` | L3 场景与测试场景不导入 `l4_capabilities.biz.commands` 或 `connector_write` |
| 4 | `l6-only-imports-contracts` | `control_repo.py`、`run_repo.py`、`alembic_runner.py` 仅导入 `nexa.contracts.*`、L6 自身与外部驱动，禁止导入 `l2_application`/`x1_governance`/`composition` |
| 5 | `x2-eval-decoupled-from-l3-catalog` | 不改动 `x2_observability.evaluation`，保持与 `l3_scenarios.catalog` 零耦合 |
| 6 | `entrypoints-only-via-composition` | `entrypoints/cli.py` **只能**导入 stdlib 与 `nexa.composition.*`，严禁导入 `nexa.contracts`/`l2_application`/`l6_adapters`（异常在 `cli.py` 内不依赖 `DomainError` 导入） |
| 7 | `l1-no-direct-skip-layers` | 不改动 `l1_interface`，保持合规 |
| 8 | `l1-no-l6-or-composition` | 不改动 `l1_interface`，保持合规 |
| 9 | `l2-no-reverse-or-l6-deps` | `l2_application/admin/*` 与 `run_service.py` 严禁导入 `l1_interface`、`l6_adapters`、`composition` |
| 10 | `l2-no-direct-write-commands` | `l2_application/admin/*` 与 `run_service.py` 严禁导入 `l4_capabilities`（本期甚至无需导入 `knowledge`）与 `nexa.contracts.ports.connector_write` |
| 11 | `l3-no-reverse-or-l6-deps` | 不在 `l3_scenarios` 中反向引用 `l2_application` 或 `l6_adapters` |
| 12 | `l4-no-reverse-or-l6-deps` | `l4_capabilities` 保持只依赖 `contracts` 与 `x1_governance` |
| 13 | `l5-no-reverse-or-l6-deps` | `l5_model_gateway` 保持单向依赖 |
| 14 | `business-layers-no-x2-evaluation` | `l2_application/admin/*` 不导入 `x2_observability.evaluation` |
| 15 | `no-external-drivers-outside-l6` | `l2_application/admin/*`、`run_service.py`、`contracts/*` 严禁导入 `psycopg`、`psycopg_pool`、`litellm`、`openai`、`llama_index`、`procrastinate` |

**互补静态门禁红线（容易踩坑）**：
- **Ruff `TID251`**：与合约 #15 联动，禁止驱动导入泄漏到 `l6_adapters`/`composition` 之外。
- **`test_nexa_architecture_gates.py`**：
  - `test_entrypoints_only_import_stdlib_or_composition`：AST 白名单检查 `entrypoints/cli.py`；
  - `test_scenario_layer_dependency_boundaries`：`l2_application/**` 禁止导入 `langgraph` / `langchain_core`；
  - `test_l2_has_no_scenario_graph_node_names`：AST 扫描 `l2_application/**/*.py` 的所有标识符、属性名与字符串常量，**严禁出现 20 个场景图节点名**（包括 `reply`、`retrieve`、`fast_route`、`generate_answer`、`plan_request`、`quality_gate`、`validate_answer` 等），编写 `l2_application/admin/*` 时注意避免使用 `retrieve`、`reply` 等命名。
- **`test_nexa_contracts.py`**：
  - `test_contracts_only_import_stdlib_or_contracts_modules` 与 `test_protocol_ports_and_scenario_signatures` 对所有端口方法名、位置/关键字参数种类、默认值及类型注解做精确反射断言，每次扩展端口必须在同一 PR 同步更新该测试。

---

## 七、AC-1 ~ AC-7 验收对照与每 PR 共同质量门禁

### 7.1 AC 验收矩阵

| AC | 交付 PR | 验收测试文件 / 命令 | 核心通过判定 |
|---|---|---|---|
| **AC-1** | PR 1 | `cd backend && uv run pytest -rs tests/integration/test_alembic_three_planes.py tests/unit/test_runtime_alembic_revision.py` | `0005` 零 DDL 仅含 `GRANT` 且幂等；`current == head == "0005"`、`_EMBEDDED_CONTROL_REVISION == "0005"`、`verify_db_baseline` 通过；`NEXA_DB_APP_ROLE` 可 `SELECT/INSERT/UPDATE` 3 张控制表、被拒 `DELETE`，`control.audit_logs` append-only 完好 |
| **AC-2** | PR 1 | `cd backend && uv run pytest -rs tests/unit/test_nexa_admin_services.py tests/integration/test_nexa_admin_services.py -k release` | 非管理员/停用主体被 X1 拒并写 `denied` 审计；管理员发布/激活成功落库与审计；活跃引用存在时 `force=False` 抛 `ActiveReferencesError`、`force=True` 转 `retiring`；全终态后归零并转 `retired` |
| **AC-3** | PR 1 | `cd backend && uv run pytest -rs tests/unit/test_nexa_admin_services.py tests/integration/test_nexa_admin_services.py -k kb` | 无 `kb:write` 被 X1 拒并写 `denied` 审计；注册/激活/`switch_active_index` 符合状态机且不破坏旧版本；禁退役当前活跃指针；`ref_key="default"` 兼容映射到 `default_kb_id` 并按 Run 去重统计活跃引用 |
| **AC-4** | PR 2 | `cd backend && uv run pytest -rs tests/unit/test_run_service.py tests/integration/test_nexa_cross_version_gate.py` | 无发布/索引记录兼容放行；`create_run` 拒 `retiring`/`retired`/`draft`/`building` 且默认选 `active`；在途 Run 放行 `retiring`；显式 `retired` / 制品缺失 / `state_codec_version` 或 `manifest_digest` 不匹配原子转 `BLOCKED_VERSION`、不消费信号、写 `run.blocked_version` 事件 |
| **AC-5** | PR 3（核心门禁 PR 2） | `cd backend && uv run pytest -rs tests/integration/test_golden_counterexample_4_and_offline_replay.py -k golden_counterexample_4` | 临时真 PG 端到端跑通：v1 挂起 → 发布 v2 + v1 `retiring` → 挂起 v1 恢复跑通不切 v2 → `retired`/制品缺失转 `BLOCKED_VERSION` → 恢复前改 `principals`/`policies` 实时 X1 复核生效 |
| **AC-6** | PR 3 | `cd backend && uv run pytest -rs tests/unit/test_nexa_composition.py tests/unit/test_offline_replay_cli.py tests/integration/test_golden_counterexample_4_and_offline_replay.py -k offline_replay` + 真实子进程 `uv run python -m entrypoints.cli offline-replay --tenant-id ... --run-id ...` | `offline_replay` 强制 `ReplayBlockedWritePort`、禁用 `PostgresModelRunLedger` 与 DB 审计写、只读连接池；CLI 输出有效 JSON 退出码 `0`（缺参数/Run/DSN 退出码 `1`），`verify-db-baseline` 无回归；8 张核心表零变化且生产写/查单调用均为 `0` |
| **AC-7** | PR 1, PR 2, PR 3 | 见 7.2 共同质量门禁 | `ruff check`、`ruff format --check`、`lint-imports`（`Contracts: 15 kept, 0 broken`）、全量 `pytest`、前端 `lint`/`typecheck`/`build` 全部退出码 `0`，且 `git diff` 确认 `frontend/` 与 `docs/req/88/spec.md` 无改动 |

### 7.2 每个 PR 的共同质量门禁与测试环境要求

每个 PR 改动前、改动后均须执行以下完整检查（全部退出码为 `0` 方可合入）：

```sh
# 1. 后端静态检查、15 条架构防腐合约与全量测试（必须在 backend/ 下执行）
cd backend
uv run ruff check .
uv run ruff format --check .
uv run lint-imports          # 必须明确输出 Contracts: 15 kept, 0 broken
uv run pytest -rs            # 默认排除 -m model，隔离临时真 PG 上集成测试不得因缺权限/扩展被 skip

# 2. 前端未改动回归校验（必须在 frontend/ 下执行）
cd ../frontend
npm run lint && npm run typecheck && npm run build

# 3. 范围与空白检查（仓库根执行）
cd ..
git diff --check
git diff --name-only origin/main...HEAD -- frontend/ docs/req/88/spec.md   # 必须为空
```

**测试环境硬性约束**：
- 设置 `LANGSMITH_TRACING=false`，不依赖真实外部模型供应商 API 或本地 BGE-M3 权重（使用 fake/mock provider 或 LiteLLM `mock_response`）。
- `DATABASE_URL` 指向本机隔离测试 PostgreSQL（测试账号具备 `CREATEDB` 与安装 `vector` 扩展权限），所有集成测试严格复用 `tests/integration/conftest.py` 的 `temp_database_url` / `migrated_temp_db`，**严禁删除或修改 `ingest_bge_m3_1024` 中的任何数据**。
- 任一 AC 依赖的集成测试若因缺失 `DATABASE_URL`、`CREATEDB` 权限或 `vector` 扩展被 `SKIPPED`，视为该 AC 未通过，须修复测试环境后重跑取绿。
