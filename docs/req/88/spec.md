ui: false

# 需求 88：落地 L2 管理面（ReleaseService / KBService）、跨版本退役保护与离线回放（P0-2）

- Issue：[Agile-Spark/nexa-agent#88](https://github.com/Agile-Spark/nexa-agent/issues/88)
- 基准分支：`main`（`origin/main`）
- 需求分级：`high`（涉及 L2 管理面写服务、受保护迁移路径 `migrations/` 权限变更、跨版本运行态阻断语义与 X1 鉴权边界）
- 界面标记说明：`ui: false`（纯后端 L2 管理面服务、控制面/运行态仓储与 `0005` 权限迁移、`RunService` 版本门禁与 `replay_offline`、以及 `entrypoints/cli.py` 离线回放子命令，不改动 `frontend/` 下任何页面、组件、样式或交互源码）。

## 背景与目标

对照 `nexa-agent-layered-architecture-v1.md` 与 `nexa-agent-detailed-design-v1.md`（基线 `main f6a0297`），Phase 1（I-0 ~ I-5）已完成三面表结构（`control.scene_releases`、`control.kbs`、`control.kb_index_versions`、`runtime.run_snapshots`、`runtime.snapshot_refs`）、15 条 `import-linter` 架构防腐合约及 `ReplayBlockedWritePort` 占位骨架，但 **L2 管理面（`backend/src/nexa/l2_application/admin/`）仍为空目录**，`RunService` 尚未校验 `control.*` 版本状态且缺少 `replay_offline()`，`offline_replay` 装配角色未挂载只读运行态与知识能力且未显式禁用模型记账写路径，导致顶层契约一（退役前活跃引用检查）与黄金反例 ④（跨版本恢复 / `BLOCKED_VERSION` 阻断 / 恢复期实时 X1 复核 / 离线回放零写）尚未闭合。

**目标**：
1. 在 `backend/src/nexa/l2_application/admin/` 落地 `ReleaseService` 与 `KBService`，管理 `control.scene_releases`、`control.kbs` 与 `control.kb_index_versions` 的发布、切换与退役；所有管理写操作强制经 X1 `PolicyEnginePort.authorize()` 实时鉴权并写入 `AuditLogPort` 审计，严格遵守 15 条 `import-linter` 合约。
2. 落地零 DDL 的 `0005` 权限迁移（仅含 `GRANT`），赋予 `NEXA_DB_APP_ROLE` 对控制面管理表的 `INSERT, UPDATE` 写权限（同步更新嵌入式修订常量），并在 `RunStorePort` / `PostgresRunRepository` 扩展非终态活跃引用统计 `count_active_snapshot_refs(...)`，落地退役前活跃引用门禁与 `force=True -> retiring` 优雅退场语义（含 `KBService` 对 `ref_key=default` 的兼容映射）。
3. 在 `RunService` 落地跨版本门禁：新建 Run 禁止选用 `retiring`/`retired`/`draft`/`building` 版本；恢复/推进在途 Run 时严格按冻结 `RunSnapshot` 解析版本与制品，`retiring` 放行在途 Run 恢复，缺失发布记录按存量兼容视为可用，仅当版本显式 `retired` 或所需制品缺失/不兼容时原子转 `RunStatus.BLOCKED_VERSION` 并写事件，同时恢复期实时加载当前 `principal` 并由场景/L4 逐操作调用 X1 `authorize`。
4. 在 `composition/wiring.py` 完善 `role="offline_replay"` 零写装配（强制注入 `ReplayBlockedWritePort`、显式禁用 `PostgresModelRunLedger` 与数据库审计写路径、只读数据库会话），实现 `RunService.replay_offline()` 并在 `backend/src/entrypoints/cli.py` 落地 `offline-replay` 子命令，完成黄金反例 ④ 全链路临时真 PG 集成验收。
5. 按 3 个独立可评审、全套门禁绿灯的 PR 串行交付。

## 范围 / 不做什么

### 范围

- **受保护路径的零 DDL 权限迁移（`backend/migrations/`，`approval_required_paths`）**：
  - 新增 `backend/migrations/versions/0005_grant_control_admin_writes.py`（`revision = "0005"`, `down_revision = "0004"`），仅包含 `GRANT` 语句，在配置 `NEXA_DB_APP_ROLE` 时向其授予 `control.scene_releases`、`control.kbs`、`control.kb_index_versions` 的 `INSERT, UPDATE` 权限；
  - 同步更新 `backend/src/nexa/l6_adapters/db/alembic_runner.py` 中的 `_EMBEDDED_CONTROL_REVISION = "0005"` 及 `backend/tests/unit/test_runtime_alembic_revision.py`；
  - **审批说明**：本变更触及 `.devflow/project.yaml` 中 `approval_required_paths` 的 `migrations/`，须按 `high` 级别走审批流程。
- **共享契约与端口扩展（`backend/src/nexa/contracts/`，零第三方依赖）**：
  - 新增不可变标准库 DTO：`SceneReleaseRecord`、`KBRecord`、`KBIndexVersionRecord`、`OfflineReplayResult` 及状态类型别名 `SceneReleaseStatus` / `KBIndexStatus`；
  - 在 `nexa/contracts/errors.py` 新增 `ActiveReferencesError(VersionConflict)`（`code = "active_references_exist"`）；
  - 扩展 `ControlStorePort`（`control.scene_releases`、`control.kbs`、`control.kb_index_versions` 的读写方法）与 `RunStorePort`（`count_active_snapshot_refs(...)`）。
- **L6 仓储适配实现（`backend/src/nexa/l6_adapters/repositories/`）**：
  - `PostgresControlRepository` 实现控制面 `scene_releases` / `kbs` / `kb_index_versions` 读写；
  - `PostgresRunRepository` 实现 `count_active_snapshot_refs(...)`，仅统计非终态 Run（`status NOT IN TERMINAL_RUN_STATUSES`）关联的 `runtime.snapshot_refs`（支持可选兼容别名键并按 Run 去重计数）。
- **L2 管理面服务（`backend/src/nexa/l2_application/admin/`）**：
  - `ReleaseService`：管理 `control.scene_releases` 的发布、激活与退役；
  - `KBService`：管理 `control.kbs` 与 `control.kb_index_versions` 的注册、活跃索引切换与退役（含 `ref_key=default` 兼容映射）；
  - 所有管理写操作强制经 X1 `PolicyEnginePort.authorize()` 实时鉴权并写入 `AuditLogPort` 审计。
- **L2 执行面跨版本保护与离线回放（`backend/src/nexa/l2_application/execution/run_service.py`）**：
  - `RunService.create_run()` 接入发布/索引版本可用性门禁（禁止选用 `retiring`/`retired` 等非 `active` 版本，存量无记录兼容放行）；
  - `RunService.advance_run()` / `_prepare_transition()` 落地跨版本冻结快照解析、制品与状态门禁（`retiring` 放行在途 Run，仅显式 `retired` 或制品缺失/不兼容时原子转 `RunStatus.BLOCKED_VERSION`）及恢复期实时 X1 复核；
  - 新增 `RunService.replay_offline(...)` 零写入离线回放方法。
- **装配与 CLI 入口（`backend/src/nexa/composition/`、`backend/src/entrypoints/cli.py`）**：
  - `AppContainer` 挂载 `release_service` 与 `kb_service`；
  - `wiring.py` 完善 `role="offline_replay"` 装配：强制注入 `ReplayBlockedWritePort`、显式禁用 `PostgresModelRunLedger` 与数据库审计写路径、只读连接池挂载 `run_store` / `DeferredPostgresSaver` / `knowledge` / `run_service`，并提供 `run_offline_replay(...)` 组合入口；
  - `entrypoints/cli.py` 保留 `verify-db-baseline` 并新增 `offline-replay --tenant-id ... --run-id ... [--checkpoint-id ...]` 子命令（严格仅导入 `nexa.composition`）。
- **单元与临时真 PG 集成测试（`backend/tests/unit/`、`backend/tests/integration/`）**：
  - 覆盖 `0005` 权限迁移与 `NEXA_DB_APP_ROLE` 权限/防篡改验证、`ReleaseService` / `KBService` 鉴权审计与退役门禁（含 `ref_key=default` 兼容）、`RunService` 跨版本恢复与 `BLOCKED_VERSION`、黄金反例 ④ 全链路与 `entrypoints/cli.py offline-replay` 零写入断言。

### 不做什么

- 不引入 `StateCodecMigrator` 自动改写挂起中的旧版本 Checkpoint。
- 零 DDL 变更：不新建或修改任何表、列、主键、外键、CHECK 约束或索引（复用现有 `control.*` 与 `runtime.snapshot_refs` 结构及既有 `snapshot_refs_resource_idx` 索引）。
- 不做 `KnowledgeQAScenario` manifest 与知识检索链路的完整 `kb_id` 化（完整 `kb_id` 化留给 `#90`，本需求仅在 `KBService` 与 `RunService` 对 `ref_key=default` 做兼容映射）。
- 不新增前端页面或 HTTP 管理面 UI，不改动 `frontend/` 下任何源码。
- 不实现 Phase 2 的业务写工具审批流与 `OperationLedger` 生产写连接器对账逻辑（仅保障 `offline_replay` 禁写与 `operation_ledger` 零变化）。
- 不删除或重建 `ingest_bge_m3_1024` 中的任何既有数据；不在默认 CI 中依赖真实模型供应商 API 或本地 BGE-M3 权重（`pytest -m model` 默认不跑）。

## 已确认的 5 项 Intake 澄清结论（硬性约束）

以下 5 项结论已在 Intake 阶段获用户全部确认，作为本规格与后续设计、实现、验收的硬性约束，不得偏离：

1. **`retiring` vs `retired` 阻断语义**：
   - `retiring`（优雅退场）：禁止新 Run 选用该版本，但**放行在途 Run 恢复与继续执行**，等待在途 Run 自然结束；
   - 仅当版本状态已显式为 `retired`，或运行时所需制品缺失 / `manifest_digest` / `state_codec_version` 不兼容时，阻断恢复并原子转 `RunStatus.BLOCKED_VERSION`，验收用例严格按此语义编写。
2. **`ref_key=default` 与 `kb_id` 映射**：
   - `KBService` 按 `kb_id` 查询 `runtime.snapshot_refs` 活跃引用，并对当前 `KnowledgeQAScenario` manifest 中使用的 `ref_key="default"` 做兼容映射（关联配置的默认 `kb_id` 且按 Run 去重统计）；`RunService` 校验 `snapshot.index_versions` 时采用一致的兼容映射规则；完整的 `kb_id` 化留给 `#90`。
3. **控制面写权限（`0005` 仅含 `GRANT` 迁移）**：
   - 新增仅包含 `GRANT` 的 Alembic `0005` 迁移，赋予 `NEXA_DB_APP_ROLE` 对 `control.scene_releases`、`control.kbs`、`control.kb_index_versions` 的 `INSERT, UPDATE` 写权限（不授 `DELETE`，不削弱 `control.audit_logs` 的 append-only 权限约束）；明确标注涉及 `migrations/` 受保护路径，按 `high` 级别走审批。
4. **存量 Run 无发布记录兼容**：
   - 当 `control.scene_releases`（或 `control.kb_index_versions`）中不存在对应版本记录时，按存量兼容视为可用，不阻断既有 Run 与存量测试；仅对显式标记为 `retired`（以及新建 Run 时显式标记为非 `active`）的版本执行阻断。
5. **X1 鉴权约定**：
   - 管理面写操作复用现有默认策略规则：`ReleaseService` 校验 `action="admin:access", resource="api:admin"`，`KBService` 校验 `action="kb:write", resource="kb:{kb_id}"`；
   - 恢复期（含 `advance_run` 与 `replay_offline`）沿用实时 `principal` 加载（从 `control.principals` 读取最新 `status`、`roles`、`scopes`、`allowed_kb_ids`）+ 场景/L4 逐操作实时调用 `PolicyEnginePort.authorize(...)`，历史快照绝不覆盖当前权限。

## 功能与行为规格

### 1. 零 DDL 权限迁移 `0005` 与仓储扩展

#### 1.1 `0005_grant_control_admin_writes.py`（`backend/migrations/versions/`）
- `revision = "0005"`，`down_revision = "0004"`，**零 DDL 变更**（不执行任何 `CREATE`/`ALTER`/`DROP` 表或索引语句）。
- 当环境变量 `NEXA_DB_APP_ROLE` 非空且对应 PostgreSQL 角色存在时（与 `0001` 角色校验逻辑一致，继续校验该角色非 superuser 且非 `control.audit_logs` owner/owner 成员）：
  - 执行 `GRANT INSERT, UPDATE ON control.scene_releases, control.kbs, control.kb_index_versions TO {role}`（与 `0001` 已授予的 `SELECT` 叠加，**不授予 `DELETE`**）；
  - 校验并保持 `control.audit_logs` 的权限不变（`SELECT=True, INSERT=True, UPDATE=False, DELETE=False, TRUNCATE=False`）。
- 重复执行 `alembic upgrade head` 幂等无副作用；未设置 `NEXA_DB_APP_ROLE` 时安全跳过。
- 同步更新 `backend/src/nexa/l6_adapters/db/alembic_runner.py` 中的 `_EMBEDDED_CONTROL_REVISION = "0005"` 及对应单元测试。

#### 1.2 契约模型与端口扩展（`backend/src/nexa/contracts/`，零外部依赖）
- **控制面管理 DTO**：
  - `SceneReleaseStatus = Literal["draft", "active", "retiring", "retired"]`
  - `KBIndexStatus = Literal["building", "active", "retiring", "retired"]`
  - `SceneReleaseRecord(tenant_id, scene_id, scene_version, manifest, status, created_at, updated_at)`
  - `KBRecord(tenant_id, kb_id, name, active_index_version, created_at, updated_at)`
  - `KBIndexVersionRecord(tenant_id, kb_id, index_version, embedding_model, dim, status, created_at, updated_at)`
  - `OfflineReplayResult(tenant_id, run_id, snapshot_id, scene_id, scene_version, manifest_digest, mode, source_status, outcome_kind, result_payload=None, error_code=None, candidate_events=(), blocked_reason=None)`
- **领域异常**：
  - `ActiveReferencesError(VersionConflict)`：`code = "active_references_exist"`，用于退役存在活跃引用的版本且未传 `force=True` 时抛出。
- **`ControlStorePort` 扩展方法**（`PostgresControlRepository` 实现）：
  - `get_scene_release(tenant_id, scene_id, scene_version) -> SceneReleaseRecord | None`
  - `list_scene_releases(tenant_id, scene_id=None, *, status=None) -> tuple[SceneReleaseRecord, ...]`
  - `upsert_scene_release(record: SceneReleaseRecord) -> SceneReleaseRecord`
  - `update_scene_release_status(tenant_id, scene_id, scene_version, status, *, updated_at) -> SceneReleaseRecord | None`
  - `get_kb(tenant_id, kb_id) -> KBRecord | None`
  - `upsert_kb(record: KBRecord) -> KBRecord`
  - `set_kb_active_index_version(tenant_id, kb_id, active_index_version, *, updated_at) -> KBRecord | None`
  - `get_kb_index_version(tenant_id, kb_id, index_version) -> KBIndexVersionRecord | None`
  - `list_kb_index_versions(tenant_id, kb_id, *, status=None) -> tuple[KBIndexVersionRecord, ...]`
  - `upsert_kb_index_version(record: KBIndexVersionRecord) -> KBIndexVersionRecord`
  - `update_kb_index_version_status(tenant_id, kb_id, index_version, status, *, updated_at) -> KBIndexVersionRecord | None`
- **`RunStorePort` 扩展方法**（`PostgresRunRepository` 实现）：
  - `count_active_snapshot_refs(tenant_id: str, ref_kind: str, ref_key: str, ref_version: str, *, alias_ref_keys: Sequence[str] = ()) -> int`
  - 语义：按租户连接 `runtime.snapshot_refs` → `runtime.run_snapshots` → `runtime.runs`，筛选 `ref_kind = %s`、`ref_key = ANY(%s)`（包含 `ref_key` 与去重后的 `alias_ref_keys`）、`ref_version = %s` 且 **`runs.status NOT IN TERMINAL_RUN_STATUSES`**（即排除 `succeeded`、`failed`、`cancelled`、`manual_review`、`blocked_version`，仅计 `queued`、`running`、`waiting_approval`、`reconciling`），返回 `COUNT(DISTINCT runs.run_id)`。

### 2. L2 管理面服务（`backend/src/nexa/l2_application/admin/`）

> **架构红线**：`nexa/l2_application/admin/` 严禁导入 `nexa.l1_interface`、`nexa.l4_capabilities`（除合约允许的只读路径外无需导入）、`nexa.l6_adapters`、`nexa.composition`、`nexa.contracts.ports.connector_write` 以及任何外部驱动（`psycopg`、`litellm` 等），严格保持 `import-linter` 15/15 KEPT。

#### 2.1 通用 X1 实时鉴权与审计约定
- 管理面服务构造注入 `ControlStorePort`、`RunStorePort`（或活跃引用查询协议）、`PolicyEnginePort` 与 `AuditLogPort`（不依赖 L6 具体实现）。
- 每次管理写操作执行前：
  1. 若 `control_store.get_principal(ctx.tenant_id, ctx.principal_id)` 可查得主体，实时验证 `principal.status == "active"` 并用最新 `roles`、`scopes`、`allowed_kb_ids` 刷新 `SecurityContext`（主体不存在或停用直接视为拒绝）；
  2. 实时调用 `await policy_engine.authorize(effective_ctx, action, resource, attrs)`；
  3. 鉴权失败 → 立即写入 `AuditLogPort`（`result="denied"`，`payload_jsonb` 记录拒绝原因与目标元数据）并抛出 `AuthorizationError`，绝不落库任何业务变更；
  4. 鉴权通过 → 执行校验与写库，并将业务结果（`result="ok"` 或活跃引用/状态冲突 `result="denied"`）写入 `AuditLogPort`（确保每条记录包含 `audit_id`、`tenant_id`、`principal_id`、`actor_id`、`action`、`target`、`result`、`request_id`、`payload_jsonb`）。

#### 2.2 `ReleaseService`（`control.scene_releases`）
- **X1 鉴权规则**：统一校验 `action="admin:access"`、`resource="api:admin"`，`attrs={"target_tenant_id": ctx.tenant_id, "scene_id": scene_id, "scene_version": scene_version, "operation": <op>}`。
- **核心操作**：
  1. `publish_release(ctx, *, scene_id, scene_version, manifest, status="active") -> SceneReleaseRecord`：
     - 校验 `scene_id` / `scene_version` 非空（符合可持久化字符串校验）、`manifest` 可合法 JSON 序列化、`status in ("draft", "active")`；
     - 不可覆盖已处于 `retired` 状态的同版本（抛 `VersionConflict`）；若已存在 `active`/`retiring` 同版本且 `manifest` 规范摘要不一致，拒绝覆盖（抛 `VersionConflict`，保障已发布版本不可变）；
     - 写入 `control.scene_releases` 并审计 `action="release:publish"`、`target=f"scene:{scene_id}@{scene_version}"`、`result="ok"`。
  2. `activate_release(ctx, *, scene_id, scene_version) -> SceneReleaseRecord`：
     - 发布记录不存在抛 `ResourceNotFoundError`；已 `retired` 抛 `VersionConflict`；
     - 将状态置为 `"active"` 并审计 `action="release:activate"`、`result="ok"`。
  3. `retire_release(ctx, *, scene_id, scene_version, force=False) -> SceneReleaseRecord`：
     - 发布记录不存在抛 `ResourceNotFoundError`；若已是 `"retired"` 幂等返回；
     - 查询 `active_refs = await run_store.count_active_snapshot_refs(ctx.tenant_id, "scene", scene_id, scene_version)`；
     - **存在活跃引用（`active_refs > 0`）**：
       - `force=False`（默认）：写入审计（`action="release:retire"`, `result="denied"`, `payload_jsonb={"reason": "active_references_exist", "active_refs": active_refs, "force": False}`）并抛出 `ActiveReferencesError`，记录状态保持不变；
       - `force=True`：将 `status` 更新为 `"retiring"`（禁止新 Run 选用，放行在途 Run 自然结束），写入审计（`result="ok"`, `payload_jsonb={"new_status": "retiring", "active_refs": active_refs, "force": True}`）；
     - **无活跃引用（`active_refs == 0`）**：
       - 将 `status` 更新为 `"retired"`，写入审计（`result="ok"`, `payload_jsonb={"new_status": "retired", "active_refs": 0, "force": force}`）。
  4. `get_release` / `list_releases`：租户隔离只读查询，校验 `admin:access / api:admin`。

#### 2.3 `KBService`（`control.kbs` & `control.kb_index_versions`）
- **X1 鉴权规则**：统一校验 `action="kb:write"`、`resource=f"kb:{kb_id}"`，`attrs={"target_tenant_id": ctx.tenant_id, "kb_id": kb_id, "operation": <op>}`。
- **`ref_key="default"` 兼容映射（硬性约束 #2）**：
  - 构造接受可选 `default_kb_id: str | None = None`（装配层由 `settings.knowledge_kb_id` 注入）；
  - 统计 `(tenant_id, kb_id, index_version)` 的活跃引用时：
    - 始终统计 `ref_kind="index", ref_key=kb_id, ref_version=index_version`；
    - 当 `default_kb_id is not None and kb_id == default_kb_id and kb_id != "default"` 时，自动传入 `alias_ref_keys=("default",)`，将 `KnowledgeQAScenario` manifest 写入的 `("index", "default", index_version)` 活跃引用一并按 Run 去重计入；当 `kb_id == "default"` 时直接命中 `ref_key="default"`。
- **核心操作**：
  1. `register_kb(ctx, *, kb_id, name, active_index_version=None) -> KBRecord`：
     - 创建/更新 `control.kbs` 元数据，审计 `action="kb:register"`、`target=f"kb:{kb_id}"`、`result="ok"`。
  2. `register_index_version(ctx, *, kb_id, index_version, embedding_model, dim, status="building") -> KBIndexVersionRecord`：
     - 校验 KB 存在（`ResourceNotFoundError`）、`dim > 0`、`status in ("building", "active")`、不覆盖已 `retired` 版本（`VersionConflict`）；
     - 写入 `control.kb_index_versions`，审计 `action="kb:register_index_version"`、`target=f"kb:{kb_id}@{index_version}"`、`result="ok"`。
  3. `activate_index_version(ctx, *, kb_id, index_version) -> KBIndexVersionRecord`：
     - 将 `building`（或已 `active`）索引版本标记为 `active`（已 `retired` 抛 `VersionConflict`，不存在抛 `ResourceNotFoundError`），审计 `action="kb:activate_index_version"`。
  4. `switch_active_index(ctx, *, kb_id, index_version) -> KBRecord`：
     - 校验 KB 与目标索引版本存在（`ResourceNotFoundError`）；
     - 目标索引版本状态必须为 `"active"`（`building` / `retiring` / `retired` 均抛 `VersionConflict` 拒绝切换）；
     - 仅切换 `control.kbs.active_index_version = index_version`，**不自动删除或将旧版本置 `retired`**，确保在途 Run 冻结快照继续可读；
     - 审计 `action="kb:switch_active_index"`、`target=f"kb:{kb_id}"`、`result="ok"`（记录 `previous_index_version` 与 `active_index_version`）。
  5. `retire_index_version(ctx, *, kb_id, index_version, force=False) -> KBIndexVersionRecord`：
     - 校验 KB 与目标索引版本存在（`ResourceNotFoundError`）；
     - **当前活跃指针保护**：若 `kb.active_index_version == index_version`，拒绝退役（抛 `VersionConflict` 并审计 `result="denied"`），须先切换活跃指针再退役；
     - 若已是 `"retired"` 幂等返回；
     - 调用 `count_active_snapshot_refs(ctx.tenant_id, "index", kb_id, index_version, alias_ref_keys=...)`（含上述 `ref_key="default"` 兼容映射）；
     - 存在活跃引用（`active_refs > 0`）：
       - `force=False`：审计 `result="denied"` 并抛 `ActiveReferencesError`；
       - `force=True`：更新 `status="retiring"`（禁止新 Run 选用，放行在途 Run 自然结束），审计 `result="ok"`；
     - 无活跃引用（`active_refs == 0`）：更新 `status="retired"`，审计 `result="ok"`。

### 3. `RunService` 跨版本保护、`BLOCKED_VERSION` 与恢复期实时 X1 复核

#### 3.1 新建 Run 版本选择与门禁（`RunService.create_run`）
- `RunService.__init__` 新增可选参数 `default_kb_id: str | None = None`（装配层透传 `settings.knowledge_kb_id`）。
- 当 `self.control_store is not None` 时：
  1. **场景发布门禁**：
     - 显式指定 `scene_version` 时：查询 `get_scene_release(ctx.tenant_id, scene_id, scene_version)`；若记录存在且 `status != "active"`（即 `draft` / `retiring` / `retired`），抛出 `VersionConflict` 拒绝创建；若记录不存在，按存量兼容（硬性约束 #4）继续查 `scenario_registry`。
     - 未显式指定 `scene_version` 时：查询 `list_scene_releases(ctx.tenant_id, scene_id)`；若存在发布记录，则仅从 `status == "active"` 且已注册于 `scenario_registry` 的版本中选择（确定性选取最新 `active` 版本），若无任何 `active` 版本（如全部为 `retiring`/`retired`/`draft`）抛出 `VersionConflict`；若 `control.scene_releases` 中无该场景任何记录，按存量兼容沿用现有 `scenario_registry` 首项选择逻辑。
  2. **知识库索引版本门禁**：
     - 解析目标场景的 `manifest.index_versions`，对每个 `(ref_key, index_version)` 按硬性约束 #2 映射到 `(tenant_id, kb_id, index_version)`（`ref_key == "default"` 优先查 `default_kb_id`，未命中且 `default_kb_id != "default"` 时回退查 `"default"`）；
     - 若 `control.kb_index_versions` 中记录显式存在且 `status != "active"`（如 `retiring`、`retired`、`building`），抛出 `VersionConflict` 拒绝创建新 Run；若记录不存在，按存量兼容放行。

#### 3.2 跨版本恢复门禁与原子 `BLOCKED_VERSION`（`RunService.advance_run` / `_prepare_transition`）
- 在途 Run 推进或恢复时，**严格按冻结 `RunSnapshot` 解析 `scene_id@scene_version`、`state_codec_version`、`manifest_digest` 与 `index_versions`**，绝不因新版本 `v2` 发布而切换在途 Run 的版本。
- 在调用 `scenario.advance(...)` 之前执行统一版本与制品门禁 `_check_snapshot_compatibility(snapshot)`：
  1. **制品存在性与不兼容检查**：
     - `scenario_registry` 中找不到 `(snapshot.scene_id, snapshot.scene_version)` → 阻断（`reason = "scene_artifact_missing"`）；
     - `scenario.manifest.state_codec_version != snapshot.state_codec_version` → 阻断（`reason = "state_codec_incompatible"`）；
     - `canonical_digest(scenario.manifest.document(snapshot.scene_id, snapshot.scene_version)) != snapshot.manifest_digest` → 阻断（`reason = "manifest_digest_mismatch"`）。
  2. **场景发布状态检查**（`control_store is not None`）：
     - 查 `get_scene_release(snapshot.tenant_id, snapshot.scene_id, snapshot.scene_version)`：
       - 记录不存在 → **兼容放行**（硬性约束 #4）；
       - `status == "retiring"` 或 `"active"` → **放行在途 Run**（硬性约束 #1）；
       - `status == "retired"` → 阻断（`reason = "scene_release_retired"`）。
  3. **知识库索引版本状态检查**（`control_store is not None` 且 `snapshot.index_versions` 非空）：
     - 对 `snapshot.index_versions` 中每一项按硬性约束 #2 映射并查询 `control.kb_index_versions`：
       - 记录不存在 → **兼容放行**（硬性约束 #4）；
       - `status == "retiring"` 或 `"active"` → **放行在途 Run**（硬性约束 #1）；
       - `status == "retired"` → 阻断（`reason = "kb_index_version_retired"`）。
- **原子阻断语义**：
  - 任一检查阻断时，绝不执行 `scenario.advance(...)`，不消费未消费的 `ResumeSignal`（`consumed_signal_ids = ()`），构造 `ScenarioOutcome("blocked_version", candidate_events=(CandidateEvent("run.blocked_version", {"reason": reason, "scene_id": snapshot.scene_id, "scene_version": snapshot.scene_version, "state_codec_version": snapshot.state_codec_version}),), error_code="blocked_version")`，在单事务内经 `commit_transition` 原子更新 `runtime.runs.status = 'blocked_version'`、`state_version + 1` 并写入 `run.blocked_version` 事件。
- **恢复期实时 X1 复核（硬性约束 #5）**：
  - 通过版本门禁后，沿用 `_scenario_security(run)` 从 `control.principals` 实时加载当前有效主体（`status`、`roles`、`scopes`、`allowed_kb_ids`）；若主体已停用/删除，立即转 `RunStatus.FAILED`（`error_code="authorization_error"`）；
  - 传入实时 `SecurityContext` 给 `scenario.advance(...)`，场景与 L4（`KnowledgeService` / `ToolExecutor`）逐操作实时调用 `PolicyEnginePort.authorize(...)`，历史快照绝不覆盖当前权限或策略。

### 4. 离线回放闭环（`RunService.replay_offline`、`offline_replay` 容器与 CLI）

#### 4.1 `RunService.replay_offline`（零写执行契约）
- 签名：`async def replay_offline(self, tenant_id: str, run_id: str, *, checkpoint_id: str | None = None, signal: ResumeSignal | None = None) -> OfflineReplayResult`
- 执行步骤（全程**只读、零持久化写入**）：
  1. 读取 `run = await self.run_store.get_run(tenant_id, run_id)` 与 `snapshot = await self.run_store.get_snapshot(tenant_id, run_id)`；任一缺失抛 `ResourceNotFoundError`；
  2. 确定 `target_checkpoint_id = checkpoint_id if checkpoint_id is not None else run.checkpoint_id`；若未显式传入 `signal` 且 `target_checkpoint_id is not None`，只读查询首条未消费信号（`list_unconsumed_signals(..., limit=1)`），**绝不标记已消费**；
  3. 执行与 `_prepare_transition` 完全一致的 `_check_snapshot_compatibility(snapshot)` 版本门禁：若阻断则直接返回 `OfflineReplayResult(..., outcome_kind="blocked_version", error_code="blocked_version", blocked_reason=reason)`；
  4. 实时加载 `_scenario_security(run)`：若主体缺失或非 `active`，直接返回 `OfflineReplayResult(..., outcome_kind="failed", error_code="authorization_error")`；
  5. 以 `ScenarioRunContext(mode="offline_replay", security=security, snapshot=snapshot, run_id=run_id, session_id=run.session_id)` 调用 `scenario.advance(context, target_checkpoint_id, target_signal)`；
  6. **严格禁写**：不调用 `acquire_lease`、`renew_lease`、`commit_transition`、`record_approval_decision`、`saver.flush`、`event_relay.notify_committed`、`job_queue.defer`、`finalize_success`（避免触发 `FOR UPDATE` 锁表或写审计）以及任何业务写/查单端口，仅封装并返回 `OfflineReplayResult`。

#### 4.2 `composition/wiring.py` 的 `role="offline_replay"` 零写装配
- 当 `role == "offline_replay"` 时：
  1. `biz_write` 强制注入 `ReplayBlockedWritePort()`（`is_production = False`，调用 `send` 或 `lookup` 必抛 `ReplayBlocked`）；
  2. **显式禁用模型记账写路径**：调用 `build_model_gateway(settings, ledger_hook=...)` 时显式禁用 `PostgresModelRunLedger`（注入空操作/内存只读 `NoOpModelRunLedger` 或 `disable_ledger=True`），防止模型调用向 `control.audit_logs` 写入任何 `model:attempt` 记录；
  3. **显式禁用审计写路径**：注入给 `KnowledgeService` 与 `ToolExecutor` 的审计端口采用空操作实现（或 `audit=None`），防止知识检索/工具执行向 `control.audit_logs` 写入任何记录；
  4. **只读运行态与检查点装配**：当 `settings.database_url` 非空时，以只读数据库会话选项（`-c search_path=runtime,public -c default_transaction_read_only=on`）创建 `AsyncConnectionPool`，装配 `DeferredPostgresSaver(pool)`（仅读取历史 checkpoint，缓冲写留在内存永不 flush）、`PostgresRunRepository(..., job_queue=None, pool=pool)`（不创建队列与 worker）、`KnowledgeService(..., audit=None, control_store=store)`（当配置了 `knowledge_schema` 时）、`scenario_registry` 与 `RunService(..., control_store=store, default_kb_id=settings.knowledge_kb_id)`；当 `settings.database_url` 为空时仍保持无副作用实例化（兼容既有 `test_all_roles_and_scenario_view` / `test_offline_replay_blocks_writes` 单测）；
  5. 提供 `wire_offline_replay(settings=None, *, scenario_registry=None)` 与异步组合入口 `run_offline_replay(settings, *, tenant_id, run_id, checkpoint_id=None, scenario_registry=None) -> Mapping[str, Any]`（负责正确打开/关闭 `run_pool` 并返回可 JSON 序列化结果），供 `entrypoints/cli.py` 调用。

#### 4.3 `backend/src/entrypoints/cli.py` 新增 `offline-replay` 子命令
- 严格遵守 `entrypoints-only-via-composition` 合约：`entrypoints/cli.py` **仅从 `nexa.composition` 导入**，禁止直接导入 `nexa.contracts` / `nexa.l2_application` / `nexa.l6_adapters`。
- 使用 `argparse` subparsers 同时支持：
  - `python -m entrypoints.cli verify-db-baseline`（完全保留原有行为）；
  - `python -m entrypoints.cli offline-replay --tenant-id <tenant_id> --run-id <run_id> [--checkpoint-id <checkpoint_id>]`：
    - 校验 `DATABASE_URL` 非空（缺失输出错误到 stderr 并返回退出码 `1`）；
    - 经 `nexa.composition.wiring.run_offline_replay(...)` 执行离线回放；
    - 成功产出回放报告（含 `succeeded` / `wait_approval` / `blocked_version` / `failed` 等可判定结果）时将结构化 JSON 打印到 stdout 并返回退出码 `0`；
    - 遇到 Run/Snapshot 不存在、`ReplayBlocked` 或存储/基础设施错误时打印可读错误到 stderr 并返回退出码 `1`。

### 5. 3 个 PR 串行交付拆分规划

本需求按以下 **3 个串行 PR** 递进合入 `main`，每个 PR 均独立保持全套门禁绿灯并具备明确的合并后独立验证点：

| PR | 主题 | 核心交付范围 | 合并后独立验证点 |
|---|---|---|---|
| **PR 1** | 管理面服务（`ReleaseService` / `KBService`）+ 仓储 + `0005` 权限迁移 | `0005_grant_control_admin_writes.py`（仅 `GRANT`，走 `migrations/` 受保护路径审批）+ `alembic_runner._EMBEDDED_CONTROL_REVISION = "0005"`；`contracts` 管理 DTO / `ActiveReferencesError` / `ControlStorePort` & `RunStorePort.count_active_snapshot_refs`；`control_repo` / `run_repo` 实现；`l2_application/admin/{release_service,kb_service}.py`（X1 鉴权 + 审计 + 活跃引用门禁 + `ref_key=default` 兼容）；`composition` 挂载；单测与临时真 PG 集成测试 | `alembic upgrade head` 幂等且 `NEXA_DB_APP_ROLE` 写控制面表/拒删/保 `audit_logs` 只追加；`ReleaseService` & `KBService` 鉴权审计与退役活跃引用门禁独立通过；可独立验证 **AC-1**、**AC-2**、**AC-3**、**AC-7** |
| **PR 2** | `RunService` 跨版本门禁与 `BLOCKED_VERSION` 阻断 | `RunService.create_run()` 发布与索引版本门禁（禁选 `retiring`/`retired`，存量无记录兼容）；`RunService._prepare_transition()` 冻结快照版本/制品/状态门禁（`retiring` 放行在途 Run，显式 `retired` 或制品缺失/不兼容原子转 `RunStatus.BLOCKED_VERSION`）；恢复期实时 `principal` 加载 + 场景/L4 逐操作 X1 `authorize`；`wiring.py` 透传 `default_kb_id`；单测与临时真 PG 集成测试 | 既有运行态与知识问答回归全绿；存量无发布记录兼容、发布 v2 后在途 v1 恢复、`retiring` 放行、`retired`/制品缺失转 `BLOCKED_VERSION` 与恢复期撤权阻断独立通过；可独立验证 **AC-4**、**AC-7** |
| **PR 3** | `offline-replay` CLI 闭环与黄金反例 ④ 全链路测试 | `OfflineReplayResult` DTO；`RunService.replay_offline()` 零写执行；`composition/wiring.py` 完善 `role="offline_replay"`（`ReplayBlockedWritePort` + 显式禁用 `PostgresModelRunLedger` 与 DB 审计写入 + 只读连接池 + `run_offline_replay`）；`entrypoints/cli.py` 新增 `offline-replay` 子命令；黄金反例 ④ 全链路与 CLI 端到端临时真 PG 集成测试 | `python -m entrypoints.cli offline-replay` 端到端跑通且断言零生产写/零查单/零库变更；黄金反例 ④ 完整场景端到端通过；**AC-5**、**AC-6**、**AC-7** 全部通过并关闭 Issue #88 |

## 验收标准

全部验收项均在本地离线环境（临时真 PG 隔离数据库 + fake/mock 模型或 LiteLLM `mock_response`，不依赖外部供应商 API 与真实 BGE-M3 权重，`pytest -m model` 默认不跑）验证，无 post-merge 项：

- **AC-1（`0005` 零 DDL 权限迁移与 `NEXA_DB_APP_ROLE` 权限边界，本地验证）**：在独立临时空 PostgreSQL 库（预装 `vector` 扩展）与非 owner 业务角色 `NEXA_DB_APP_ROLE` 下运行 `cd backend && uv run pytest tests/integration/test_alembic_three_planes.py tests/unit/test_runtime_alembic_revision.py`（及新增 `0005` 权限测试），确认：(1) `0005` 迁移脚本零 DDL 语句，仅含 `GRANT` 且重复执行 `alembic upgrade head` 幂等，`alembic current == head == "0005"` 且 `alembic_runner._EMBEDDED_CONTROL_REVISION == "0005"`、`verify_db_baseline` 通过；(2) 切换至 `NEXA_DB_APP_ROLE` 后可对 `control.scene_releases`、`control.kbs`、`control.kb_index_versions` 执行 `SELECT`、`INSERT`、`UPDATE`，执行 `DELETE` 被 `InsufficientPrivilege` 拒绝；(3) `control.audit_logs` 的 append-only 权限约束与防篡改触发器完好无损（`UPDATE`/`DELETE` 仍被拒绝）。
- **AC-2（`ReleaseService` 鉴权、审计与场景版本退役门禁，本地验证）**：执行 `cd backend && uv run pytest tests/unit/ tests/integration/` 中 `ReleaseService` 专项测试，确认：(1) 非管理员（无 `admin:access / api:admin` 权限或主体已停用）调用 `publish_release` / `activate_release` / `retire_release` 被 X1 `PolicyEnginePort.authorize` 实时拒绝抛出 `AuthorizationError` 并写入 `result="denied"` 审计日志；(2) 管理员发布与激活成功落库 `control.scene_releases` 并写入 `result="ok"` 审计日志；(3) 当存在非终态 Run（`queued`/`running`/`waiting_approval`/`reconciling`）的 `runtime.snapshot_refs` 引用该场景版本时，`retire_release(..., force=False)` 抛出 `ActiveReferencesError` 拒绝退役并写审计，而 `retire_release(..., force=True)` 将状态更新为 `retiring` 并写审计；(4) 所有关联 Run 进入终态（`TERMINAL_RUN_STATUSES`）后 `count_active_snapshot_refs` 返回 `0`，`retire_release` 将状态更新为 `retired` 并写审计。
- **AC-3（`KBService` 鉴权、审计、索引切换与 `ref_key=default` 兼容退役门禁，本地验证）**：执行 `cd backend && uv run pytest tests/unit/ tests/integration/` 中 `KBService` 专项测试，确认：(1) 无 `kb:write / kb:{kb_id}` 权限的主体调用 `KBService` 写操作被 X1 实时拒绝抛出 `AuthorizationError` 并写 `denied` 审计；(2) 具备权限的主体可注册 KB 与索引版本并执行 `switch_active_index`（拒绝切换至 `building`/`retiring`/`retired` 版本，且切换不破坏旧版本），全部写操作落库 `control.audit_logs`；(3) 禁止退役当前 `active_index_version` 指针指向的版本（抛 `VersionConflict`）；(4) 当存在非终态 Run 引用 `("index", kb_id, v1)` **或**通过 `KnowledgeQAScenario` manifest 引用 `("index", "default", v1)`（且 `kb_id == default_kb_id`）时，`retire_index_version(..., force=False)` 准确计入活跃引用并拒绝退役，`force=True` 置为 `retiring`，在途 Run 全部进入终态后再退役成功进入 `retired`。
- **AC-4（`RunService` 跨版本门禁、存量兼容、`retiring` 放行与 `BLOCKED_VERSION` 阻断，本地验证）**：执行 `cd backend && uv run pytest tests/unit/ tests/integration/` 中跨版本门禁测试，确认：(1) 缺失 `control.scene_releases` / `control.kb_index_versions` 记录时按存量兼容视为可用，新建与推进 Run 正常通过；(2) 版本处于 `retiring` 或 `retired` 时，`create_run` 拒绝新 Run 选用该版本（抛 `VersionConflict`），且未指定版本时优先选用 `active` 版本；(3) 在途 Run 推进/恢复时，若冻结快照对应的 `scene_version` 或 `index_version` 处于 `retiring` 状态则**放行恢复并正常完成**；(4) 若版本显式处于 `retired`（scene release 或 kb index version），或运行态 `scenario_registry` 制品缺失，或 `state_codec_version` / `manifest_digest` 不匹配，则 `advance_run` 不调用 `scenario.advance`、不消费未消费信号，原子转移为 `RunStatus.BLOCKED_VERSION` 并写入 `run.blocked_version` 事件。
- **AC-5（黄金反例 ④ 跨版本恢复与恢复期实时 X1 复核集成测试，本地验证）**：执行 `cd backend && uv run pytest tests/integration/` 中黄金反例 ④ 专项集成测试，在临时真 PG 上端到端验证：(1) 启动 v1 场景 Run 并挂起在 `WAITING_APPROVAL`（保留精确 `checkpoint_id` 与冻结 `RunSnapshot`）；(2) 通过 `ReleaseService` 发布 v2 为 `active`，并将 v1 经 `retire_release(force=True)` 置为 `retiring`；(3) 对挂起的 v1 Run 提交审批信号并恢复，验证其严格按冻结 v1 快照与 v1 制品跑通至 `SUCCEEDED`（不切至 v2）；(4) 针对另一挂起 v1 Run，将其引用制品移除或将版本显式置为 `retired` 后尝试恢复，验证其原子转 `RunStatus.BLOCKED_VERSION` 并落库 `run.blocked_version` 事件；(5) 针对另一挂起 v1 Run，在恢复前修改 `control.principals` / `control.policies` 撤销其主体的权限或停用主体，验证恢复期实时 X1 加载与逐操作 `authorize` 立即生效并拒绝越权执行（历史快照绝不覆盖当前权限）。
- **AC-6（`offline-replay` CLI 闭环与全链路零写入断言，本地验证）**：执行 `cd backend && uv run pytest tests/unit/ tests/integration/` 中离线回放测试及 `cd backend && uv run python -m entrypoints.cli offline-replay --tenant-id <tid> --run-id <rid>` 端到端命令验证，确认：(1) `build_container("offline_replay", ...)` 强制注入 `ReplayBlockedWritePort`（调用 `send`/`lookup` 必抛 `ReplayBlocked`），显式禁用 `PostgresModelRunLedger` 与 `KnowledgeService`/`ToolExecutor` 的数据库审计写路径，并以只读会话选项挂载运行态存储；(2) CLI 子命令 `offline-replay --tenant-id ... --run-id ...` 输出有效 JSON 回放报告并退出码 `0`（缺失 Run / `DATABASE_URL` 返回退出码 `1`），原有 `verify-db-baseline` 子命令不受影响；(3) 回放前后对比数据库断言：`runtime.runs`、`runtime.run_events`、`runtime.run_checkpoint_refs`、`runtime.checkpoints*`、`runtime.run_signals`、`runtime.approvals`、`runtime.operation_ledger` 与 `control.audit_logs` 行数与内容**全部零变化**，且生产写与生产查单调用次数均为 `0`。
- **AC-7（架构防腐门禁与全仓质量检查绿灯，本地验证）**：每个 PR 合入前及最终验收时，在 `backend/` 下执行 `uv run ruff check . && uv run ruff format --check . && uv run lint-imports && uv run pytest` 全部退出码为 `0`（其中 `uv run lint-imports` 明确输出 `Contracts: 15 kept, 0 broken`，确认 `l2-no-direct-write-commands`、`l2-no-reverse-or-l6-deps`、`entrypoints-only-via-composition`、`no-external-drivers-outside-l6` 等全部合约保持通过）；在 `frontend/` 下执行 `npm run lint && npm run typecheck && npm run build` 全部退出码为 `0`，且 `git diff` 确认未修改 `frontend/` 源码。

## 待确认问题

无。Intake 阶段确认的 5 项边界结论、3 PR 串行交付方案与 `offline_replay` 零写约束均已完整写入本规格，无遗留阻塞项。
