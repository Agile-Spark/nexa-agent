ui: false

# 需求 76：[Phase 1 · I-2] 引入 Alembic 建立三面 Schema 与 X1 最小身份/策略迁入

- Issue：[Agile-Spark/nexa-agent#76](https://github.com/Agile-Spark/nexa-agent/issues/76)
- 基准分支：`main`
- 需求分级：`high`（涉及 `approval_required_paths` 中的 `migrations/`、`backend/src/rag_agent/identity/`、`backend/src/api/admin/routers/auth.py`）
- 界面标记说明：`ui: false`（纯后端数据库迁移体系、X1 安全治理内核与认证入口底层切换，对前端 API 响应格式完全向后兼容，不改动任何前端页面、组件、样式或交互）。

## 背景与目标

本需求是 **Nexa Agent v1 架构重构（6 主层 + 2 实体横切面）** 的 **Phase 1 · I-2**，严格依据已定稿的《Nexa Agent 顶层分层架构设计规范 v1》、《Nexa Agent v1 详细设计方案》以及 #74 Runtime Spike 结论报告（[v1-runtime-spike-report.md](../../architecture/v1-runtime-spike-report.md)）和 #75 `nexa/` 6+2 架构骨架与防腐门禁推进。

此前单 Schema `ingest_bge_m3_1024` 将文档、向量、轨迹、账号与会话混放在一起，且权限模型受限于 `employee`/`admin` 二元角色。本需求建立控制面/知识面/运行态三面物理隔离的数据库底座，并将身份认证、多租户 RBAC/ABAC 策略与只追加审计收敛到实体化的 `X1` 安全治理内核，为后续 I-3（L2 原子 Run 状态机与 Procrastinate 调度）和 I-5（场景迁移）打下基础。

**目标**：
1. 引入 **Alembic 原生 SQL 迁移体系**（不引入 ORM），在单 PostgreSQL 数据库中建立固定的 `control`、`knowledge`、`runtime` 三面 Schema 与全部核心表（全表业务主键、外键、唯一键均以 `tenant_id` 为前缀），并由 Alembic 统一创建 `langgraph-checkpoint-postgres` 与 `procrastinate` 原生表（均归 `runtime` Schema）；提供幂等升级与系统目录基线校验。
2. 对 `control.audit_logs` 落地「非 owner 业务数据库角色 `REVOKE UPDATE/DELETE` + 数据库触发器禁止 `UPDATE/DELETE`」双兜底只追加保护，并通过真 PG 负例测试验证。
3. 扩展零第三方依赖的 `nexa/contracts/ports/control.py`（及必要最小 DTO/异常），在 `nexa/l6_adapters/repositories/` 实现控制面仓储与审计仓储，在 `nexa/x1_governance/` 落地身份认证、轻量多租户 RBAC/ABAC `PolicyEngine` 与统一门面（`authenticate` / `issue_context` / `authorize` / `audit`）。
4. 在本 Issue 同步切换现网 `api/admin` 认证入口接入 `X1` 门面，完成默认租户初始化、存量 `users` / `auth_sessions` 幂等数据迁移与角色/权限映射，同时保持过渡期 `rag_agent/infrastructure/db/migrate.py`、前端接口契约、存量业务与全部测试绿灯。

## 范围 / 不做什么

### 范围

本需求单 PR 交付，允许新增或改动的范围如下：
- **后端依赖与 Alembic 迁移体系**：
  - `backend/pyproject.toml`（及同步更新的 `backend/uv.lock`）：在 `[project] dependencies` 中新增 `alembic`（使用原生 SQL + `psycopg3` 驱动执行迁移，不引入 SQLAlchemy ORM 模型层）；
  - `backend/alembic.ini` 与迁移脚本目录（`backend/migrations/` 或 `backend/src/nexa/l6_adapters/db/migrations/`，以 `backend/` 为工作目录可直接运行 `uv run alembic upgrade head` / `uv run alembic current`）；
  - 首版与数据迁移 revision：创建 `control`/`knowledge`/`runtime` 三面 Schema 及全部业务表、约束、索引、`audit_logs` 防篡改触发器与权限回收语句、`langgraph-checkpoint-postgres` 3.3.0 与 `procrastinate` 3.12.0 原生表、默认租户与默认策略种子，以及存量 `ingest_bge_m3_1024.{users,auth_sessions}` 到 `control.{principals,auth_sessions}` 的幂等数据迁移；
  - 基线校验能力（如 `nexa/l6_adapters/db/baseline.py` 及 `entrypoints/cli.py` 校验子命令），校验 `alembic current` 处于 head 且 PostgreSQL 系统目录中所有 Schema、表、复合主外键、唯一约束与触发器齐全。
- **共享契约扩展（零第三方依赖）**：
  - `backend/src/nexa/contracts/ports/control.py`、`backend/src/nexa/contracts/security.py`、`backend/src/nexa/contracts/errors.py`：补充 `ControlStorePort` 所需方法及最小领域 DTO/异常（严禁引入任何第三方框架或数据库驱动）。
- **L6 基础设施适配器**：
  - `backend/src/nexa/l6_adapters/db/`：Alembic 环境配置、迁移/基线校验辅助工具与 `vector` 扩展只读检查；
  - `backend/src/nexa/l6_adapters/repositories/control_repo.py`：基于 `psycopg3` 实现 `ControlStorePort` 与 `AuditLogPort`（仅导入 `nexa.contracts` 与允许的驱动/标准库）。
- **X1 安全治理与策略内核**：
  - `backend/src/nexa/x1_governance/identity/`：迁入账号规范化、Argon2id 密码校验（含防时序枚举 `verify_dummy`）、会话签发/校验/空闲与绝对过期/撤销、账号管理逻辑；
  - `backend/src/nexa/x1_governance/policy/`：实现轻量 Python `PolicyEngine`（实现 `PolicyEnginePort`，支持多租户 RBAC + ABAC 规则判定）；
  - `backend/src/nexa/x1_governance/audit/`：实现 `AuditService`（经 `AuditLogPort` 追加写入 `control.audit_logs`）；
  - `backend/src/nexa/x1_governance/api.py`：实现 `X1` 统一门面（`authenticate`、`issue_context`、`authorize`、`audit` 及会话解析/续期/登出支撑方法）。
- **装配与现网 `api/admin` 认证切换**：
  - `backend/src/nexa/composition/{settings.py,container.py,wiring.py}`：补齐控制面数据库配置、默认租户配置与 `X1` / `ControlStorePort` / `PolicyEnginePort` / `AuditLogPort` 装配；
  - `backend/src/api/admin/{app.py,deps.py,security.py,routers/auth.py,routers/users.py}` 及 `backend/src/rag_agent/identity/` 过渡适配：将现网登录、会话校验、登出、管理员鉴权与账号管理/引导入口切换至 `X1` 门面（读写 `control` Schema），同时保持对外 HTTP API 契约与过渡期 `chat_sessions` 外键兼容。
- **单元与真 PG 集成测试**：
  - 独立临时数据库隔离 fixture（供 Alembic 迁移、三面约束负测、X1 与切换后的 `api/admin` 集成测试使用）；
  - 覆盖 Alembic 迁移幂等与基线校验、跨租户子表外键负测、`operation_ledger` 唯一约束负测、`audit_logs` 非 owner 权限拒绝与 owner 触发器拒绝双负测、`PolicyEngine` RBAC/ABAC 单测、X1 门面签发不可变 `SecurityContext` 与审计写入测试、存量数据迁移幂等测试及现网 `api/admin` 全量认证回归。

### 不做什么

- 不破坏或删除存量 `backend/src/rag_agent/infrastructure/db/migrate.py`（过渡期内保留供 `ingest_bge_m3_1024` 兼容运行）。
- 不在任何代码或迁移脚本中执行 `CREATE EXTENSION`（数据库与 `vector` 扩展由外部预创建，仅做只读检查）。
- 不实现 L2 `RunService` 状态机、L6 `DeferredPostgresSaver`、心跳续租、`lease_sweeper` 或 SSE 续传（留待 I-3）。
- 不实现知识面按 `kb_id + index_version` 切流或将入库/评测 Worker 迁移至 Procrastinate（留待 Phase 2；保留 `api/admin/workers.py` 不动）。
- 不实现 OIDC/SSO 外部身份提供商对接（本阶段完成本地账号 + Argon2id + Cookie 会话 + 多租户 RBAC/ABAC 策略基础能力，SSO 扩展口预留在 `x1_governance/identity/`）。
- 不修改 `frontend/` 下任何业务源码、不修改 `backend/Dockerfile`、`frontend/Dockerfile` 或 `payload/docker/`。

## 已确认的边界决策与设计假设

以下 5 项决策已在 Intake 阶段由用户明确确认，设计与实现必须严格遵循：

1. **三面 Schema 命名与测试隔离**：Alembic 迁移脚本固定写死 `control`、`knowledge`、`runtime` 三个 Schema 名（与存量 `ingest_bge_m3_1024` 共存）；所有涉及三面 Schema 的真 PG 集成测试统一使用**独立临时 PostgreSQL 数据库**隔离，并在测试结束后自动清理（`DROP DATABASE`），绝不污染业务库。
2. **存量认证切换与数据迁移**：在本 Issue 同步切换现网 `api/admin` 登录与鉴权入口接入 `X1` 门面，并幂等迁移存量 `users` / `auth_sessions` 数据到新 `control` Schema（含默认租户初始化、存量 `employee`/`admin` 到新 `roles`/`scopes` 的映射、API 向后兼容与不破坏现有测试）。
3. **表字段与策略模型权威来源**：严格以《Nexa Agent 顶层分层架构设计规范 v1》、《Nexa Agent v1 详细设计方案》与 #74 Runtime Spike 结论报告为依据，明确三面全部表结构、以 `tenant_id` 为前缀的复合主外键与唯一约束，以及 `PolicyEngine` RBAC/ABAC 规则格式。
4. **`contracts` 端口扩展与 `audit_logs` 只追加**：允许扩展 `nexa/contracts/ports/control.py`（及必要最小 DTO/异常，保持零第三方依赖）；`control.audit_logs` 采用「非 owner 业务 DB 角色 `REVOKE UPDATE, DELETE` + 数据库触发器禁止 `UPDATE/DELETE`」双兜底，并提供可验证的真 PG 负例测试。
5. **原生库表归属、校验口径与交付粒度**：由 Alembic 统一创建并管理三面全部表以及 `langgraph-checkpoint-postgres`、`procrastinate` 原生表（均归 `runtime` Schema，生产运行时不再调用 `setup()` 或 `apply_schema()`）；明确幂等与基线校验口径；本 Issue 单 PR 交付；延续仓库约定，数据库与 `vector` 扩展由外部预创建，迁移只检查不 `CREATE EXTENSION`；`rag_agent/infrastructure/db/migrate.py` 兼容过渡期保持不破坏。

## 功能与行为规格

### 1. Alembic 迁移体系与三面 Schema 规范

#### 1.1 运行机制与约束
- **工具与位置**：在 `backend/` 下配置 `alembic.ini` 与迁移目录，使用 `psycopg3` 连接 PostgreSQL 16+（支持本机 PostgreSQL 18.6），通过原生 SQL（`op.execute(...)`）管理所有 DDL 与数据迁移，不引入 SQLAlchemy ORM 模型定义。
- **扩展只读检查**：迁移入口（`env.py` 或首版迁移开头）必须检查 `SELECT 1 FROM pg_extension WHERE extname = 'vector'`；若未安装则立即抛出明确错误并中止迁移，**严禁在任何生产代码或迁移脚本中出现 `CREATE EXTENSION`**（现有 `test_no_create_extension.py` 扩展或同类静态检查覆盖新迁移脚本与 `nexa/`）。
- **固定三面 Schema**：迁移固定创建 `control`、`knowledge`、`runtime` 三个 Schema；与存量 `ingest_bge_m3_1024` 互不冲突；Alembic 版本表 `alembic_version` 放在 `control` Schema（或默认 `public` Schema，须在 `alembic.ini` 与基线校验中保持一致）。
- **幂等性**：对已是最新版本的数据库重复执行 `uv run alembic upgrade head` 必须退出码为 `0` 且无副作用（不报错、不重复插入种子或迁移数据）。
- **非 owner 业务角色权限配置**：支持通过环境变量（如 `NEXA_DB_APP_ROLE`，可选）指定非 owner 应用数据库角色；若配置且该角色在 `pg_roles` 中存在，迁移脚本对其授予三面业务表所需最小权限，并显式执行 `REVOKE UPDATE, DELETE ON control.audit_logs FROM <role>`（仅保留 `SELECT, INSERT`）。无论是否配置该角色，`control.audit_logs` 上的 `BEFORE UPDATE OR DELETE` 触发器均强制生效。

#### 1.2 控制面 `control` 表结构（8 张表）

> **全表强制约束**：三面所有业务表的主键、外键与唯一约束均必须以 `tenant_id` 为首列前缀（`control.tenants` 主键即 `tenant_id`）。

| 表名 | 核心列与类型 | 主键 / 外键 / 唯一与检查约束 |
|---|---|---|
| `control.tenants` | `tenant_id TEXT NOT NULL`, `name TEXT NOT NULL`, `status TEXT NOT NULL DEFAULT 'active'`, `created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()`, `updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()` | `PK(tenant_id)`；`CHECK (status IN ('active', 'suspended', 'archived'))` |
| `control.principals` | `tenant_id TEXT NOT NULL`, `principal_id TEXT NOT NULL`, `principal_kind TEXT NOT NULL DEFAULT 'user'`, `username TEXT NOT NULL`, `username_key TEXT NOT NULL`, `password_hash TEXT NOT NULL`, `roles TEXT[] NOT NULL DEFAULT ARRAY['employee']::TEXT[]`, `scopes TEXT[] NOT NULL DEFAULT ARRAY[]::TEXT[]`, `allowed_kb_ids TEXT[] NOT NULL DEFAULT ARRAY[]::TEXT[]`, `attributes JSONB NOT NULL DEFAULT '{}'::JSONB`, `status TEXT NOT NULL DEFAULT 'active'`, `created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()`, `updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()` | `PK(tenant_id, principal_id)`；`FK(tenant_id) -> control.tenants(tenant_id)`；`UNIQUE(tenant_id, username_key)`；`CHECK (username_key <> '')`；`CHECK (principal_kind IN ('user', 'service', 'system'))`；`CHECK (status IN ('active', 'disabled', 'locked'))` |
| `control.auth_sessions` | `tenant_id TEXT NOT NULL`, `token_digest TEXT NOT NULL`, `principal_id TEXT NOT NULL`, `csrf_token TEXT NOT NULL`, `created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()`, `last_seen_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()`, `expires_at TIMESTAMPTZ NOT NULL`, `revoked_at TIMESTAMPTZ` | `PK(tenant_id, token_digest)`；`FK(tenant_id, principal_id) -> control.principals(tenant_id, principal_id)`；辅助索引 `(token_digest)`、`(tenant_id, principal_id, revoked_at)`、`(tenant_id, expires_at)` |
| `control.policies` | `tenant_id TEXT NOT NULL`, `policy_version TEXT NOT NULL`, `rules_jsonb JSONB NOT NULL`, `active BOOLEAN NOT NULL DEFAULT FALSE`, `created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()`, `updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()` | `PK(tenant_id, policy_version)`；`FK(tenant_id) -> control.tenants(tenant_id)`；部分唯一索引 `UNIQUE(tenant_id) WHERE active = TRUE`（每租户最多一个激活版本） |
| `control.scene_releases` | `tenant_id TEXT NOT NULL`, `scene_id TEXT NOT NULL`, `scene_version TEXT NOT NULL`, `manifest_jsonb JSONB NOT NULL DEFAULT '{}'::JSONB`, `status TEXT NOT NULL DEFAULT 'active'`, `created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()`, `updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()` | `PK(tenant_id, scene_id, scene_version)`；`FK(tenant_id) -> control.tenants(tenant_id)`；`CHECK (status IN ('draft', 'active', 'retiring', 'retired'))` |
| `control.kbs` | `tenant_id TEXT NOT NULL`, `kb_id TEXT NOT NULL`, `name TEXT NOT NULL`, `active_index_version TEXT`, `created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()`, `updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()` | `PK(tenant_id, kb_id)`；`FK(tenant_id) -> control.tenants(tenant_id)` |
| `control.kb_index_versions` | `tenant_id TEXT NOT NULL`, `kb_id TEXT NOT NULL`, `index_version TEXT NOT NULL`, `embedding_model TEXT NOT NULL`, `dim INTEGER NOT NULL`, `status TEXT NOT NULL`, `created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()`, `updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()` | `PK(tenant_id, kb_id, index_version)`；`FK(tenant_id, kb_id) -> control.kbs(tenant_id, kb_id)`；`CHECK (dim > 0)`；`CHECK (status IN ('building', 'active', 'retiring', 'retired'))` |
| `control.audit_logs` | `tenant_id TEXT NOT NULL`, `audit_id TEXT NOT NULL`, `principal_id TEXT`, `actor_id TEXT`, `action TEXT NOT NULL`, `target TEXT NOT NULL`, `result TEXT NOT NULL`, `request_id TEXT`, `payload_jsonb JSONB NOT NULL DEFAULT '{}'::JSONB`, `created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()` | `PK(tenant_id, audit_id)`；`FK(tenant_id) -> control.tenants(tenant_id)`；索引 `(tenant_id, created_at DESC)`、`(tenant_id, principal_id, created_at DESC)`；**只追加双兜底**：`BEFORE UPDATE OR DELETE` 触发器无条件抛异常阻断 + 对非 owner 业务角色 `REVOKE UPDATE, DELETE` |

#### 1.3 知识索引面 `knowledge` 表结构（2 张表）

| 表名 | 核心列与类型 | 主键 / 外键 / 唯一与索引约束 |
|---|---|---|
| `knowledge.documents` | `tenant_id TEXT NOT NULL`, `kb_id TEXT NOT NULL`, `doc_id TEXT NOT NULL`, `title TEXT NOT NULL`, `storage_key TEXT NOT NULL`, `sha256 TEXT NOT NULL`, `status TEXT NOT NULL DEFAULT 'pending'`, `deleted_at TIMESTAMPTZ`, `created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()`, `updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()` | `PK(tenant_id, kb_id, doc_id)`；`FK(tenant_id, kb_id) -> control.kbs(tenant_id, kb_id)`；`UNIQUE(tenant_id, kb_id, sha256)`；`CHECK (status IN ('pending', 'queued', 'processing', 'ok', 'failed'))` |
| `knowledge.chunks` | `tenant_id TEXT NOT NULL`, `kb_id TEXT NOT NULL`, `index_version TEXT NOT NULL`, `doc_id TEXT NOT NULL`, `chunk_id TEXT NOT NULL`, `text TEXT NOT NULL`, `metadata_jsonb JSONB NOT NULL DEFAULT '{}'::JSONB`, `embedding vector`, `tsv tsvector`, `created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()` | `PK(tenant_id, kb_id, index_version, chunk_id)`；`FK(tenant_id, kb_id, index_version) -> control.kb_index_versions(tenant_id, kb_id, index_version)`；`FK(tenant_id, kb_id, doc_id) -> knowledge.documents(tenant_id, kb_id, doc_id)`；GIN 索引 `(tsv)`；B-Tree 索引 `(tenant_id, kb_id, index_version, doc_id)` |

#### 1.4 运行态 `runtime` 表结构（9 张业务表 + 2 组原生库表）

| 表名 | 核心列与类型 | 主键 / 外键 / 唯一与检查约束 |
|---|---|---|
| `runtime.chat_sessions` | `tenant_id TEXT NOT NULL`, `session_id TEXT NOT NULL`, `principal_id TEXT NOT NULL`, `active_run_id TEXT`, `title TEXT NOT NULL DEFAULT ''`, `created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()`, `updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()` | `PK(tenant_id, session_id)`；`FK(tenant_id, principal_id) -> control.principals(tenant_id, principal_id)` |
| `runtime.runs` | `tenant_id TEXT NOT NULL`, `run_id TEXT NOT NULL`, `session_id TEXT`, `principal_id TEXT NOT NULL`, `mode TEXT NOT NULL DEFAULT 'live'`, `status TEXT NOT NULL`, `state_version INTEGER NOT NULL DEFAULT 0`, `snapshot_id TEXT`, `checkpoint_id TEXT`, `last_seq INTEGER NOT NULL DEFAULT 0`, `lease_owner TEXT`, `lease_until TIMESTAMPTZ`, `fencing_token BIGINT NOT NULL DEFAULT 0`, `cancel_requested BOOLEAN NOT NULL DEFAULT FALSE`, `idempotency_key TEXT`, `result_payload JSONB`, `created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()`, `updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()` | `PK(tenant_id, run_id)`；`UNIQUE(tenant_id, idempotency_key)`；`FK(tenant_id, principal_id) -> control.principals(tenant_id, principal_id)`；`FK(tenant_id, session_id) -> runtime.chat_sessions(tenant_id, session_id)`；`CHECK (mode IN ('live', 'resume', 'offline_replay'))`；`CHECK (status IN ('queued', 'running', 'waiting_approval', 'reconciling', 'manual_review', 'blocked_version', 'succeeded', 'failed', 'cancelled'))`；部分索引 `(status, lease_until) WHERE status = 'running'` |
| `runtime.run_snapshots` | `tenant_id TEXT NOT NULL`, `snapshot_id TEXT NOT NULL`, `run_id TEXT NOT NULL`, `manifest_jsonb JSONB NOT NULL`, `manifest_digest TEXT NOT NULL`, `created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()` | `PK(tenant_id, snapshot_id)`；`FK(tenant_id, run_id) -> runtime.runs(tenant_id, run_id)` |
| `runtime.snapshot_refs` | `tenant_id TEXT NOT NULL`, `snapshot_id TEXT NOT NULL`, `ref_kind TEXT NOT NULL`, `ref_key TEXT NOT NULL`, `ref_version TEXT NOT NULL`, `created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()` | `PK(tenant_id, snapshot_id, ref_kind, ref_key, ref_version)`；`FK(tenant_id, snapshot_id) -> runtime.run_snapshots(tenant_id, snapshot_id)`；索引 `(tenant_id, ref_kind, ref_key, ref_version)` |
| `runtime.run_checkpoint_refs` | `tenant_id TEXT NOT NULL`, `run_id TEXT NOT NULL`, `checkpoint_id TEXT NOT NULL`, `state_version INTEGER NOT NULL`, `thread_id TEXT NOT NULL`, `created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()` | `PK(tenant_id, run_id, checkpoint_id)`；`UNIQUE(tenant_id, run_id, state_version)`；`FK(tenant_id, run_id) -> runtime.runs(tenant_id, run_id)`（`thread_id` 规范为 `f"{tenant_id}:{run_id}"`，桥接 `langgraph-checkpoint-postgres` 原生表并禁止按 `latest` 恢复） |
| `runtime.run_signals` | `tenant_id TEXT NOT NULL`, `run_id TEXT NOT NULL`, `signal_id TEXT NOT NULL`, `interrupt_id TEXT`, `kind TEXT NOT NULL`, `payload_jsonb JSONB NOT NULL DEFAULT '{}'::JSONB`, `consumed_at TIMESTAMPTZ`, `created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()` | `PK(tenant_id, run_id, signal_id)`；`FK(tenant_id, run_id) -> runtime.runs(tenant_id, run_id)`；`CHECK (kind IN ('approval', 'human_input', 'reconcile_result'))` |
| `runtime.run_events` | `tenant_id TEXT NOT NULL`, `run_id TEXT NOT NULL`, `seq INTEGER NOT NULL`, `state_version INTEGER NOT NULL`, `event_type TEXT NOT NULL`, `payload_jsonb JSONB NOT NULL DEFAULT '{}'::JSONB`, `visibility TEXT NOT NULL DEFAULT 'client'`, `causality_id TEXT`, `attempt INTEGER NOT NULL DEFAULT 0`, `published_at TIMESTAMPTZ`, `dead_lettered_at TIMESTAMPTZ`, `created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()` | `PK(tenant_id, run_id, seq)`；`FK(tenant_id, run_id) -> runtime.runs(tenant_id, run_id)`；`CHECK (seq >= 1)`；`CHECK (visibility IN ('client', 'internal'))` |
| `runtime.approvals` | `tenant_id TEXT NOT NULL`, `approval_id TEXT NOT NULL`, `run_id TEXT NOT NULL`, `principal_id TEXT NOT NULL`, `tool_name TEXT NOT NULL`, `tool_version TEXT NOT NULL`, `target_resource TEXT NOT NULL`, `canonical_args_hash TEXT NOT NULL`, `operation_id TEXT NOT NULL`, `status TEXT NOT NULL`, `expires_at TIMESTAMPTZ NOT NULL`, `decided_by TEXT`, `decided_at TIMESTAMPTZ`, `created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()`, `updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()` | `PK(tenant_id, approval_id)`；`FK(tenant_id, run_id) -> runtime.runs(tenant_id, run_id)`；`FK(tenant_id, principal_id) -> control.principals(tenant_id, principal_id)`；`CHECK (status IN ('pending', 'approved', 'rejected', 'expired', 'consumed', 'invalidated'))` |
| `runtime.operation_ledger` | `tenant_id TEXT NOT NULL`, `operation_id TEXT NOT NULL`, `run_id TEXT NOT NULL`, `logical_step TEXT NOT NULL`, `tool_name TEXT NOT NULL`, `tool_version TEXT NOT NULL`, `target_resource TEXT NOT NULL`, `canonical_args_hash TEXT NOT NULL`, `approval_id TEXT`, `fencing_token BIGINT NOT NULL`, `status TEXT NOT NULL`, `provider_ref TEXT`, `result_payload JSONB`, `created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()`, `updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()` | `PK(tenant_id, operation_id)`；**`UNIQUE(tenant_id, run_id, logical_step)`**；`FK(tenant_id, run_id) -> runtime.runs(tenant_id, run_id)`；`FK(tenant_id, approval_id) -> runtime.approvals(tenant_id, approval_id)`；`CHECK (status IN ('intent', 'in_flight', 'succeeded', 'failed', 'unknown', 'manual_review'))` |

- **原生库表归属（同归 `runtime` Schema，由 Alembic 统一创建）**：
  1. **`langgraph-checkpoint-postgres` 3.3.0 原生表**：在 `runtime` Schema 下创建 `checkpoint_migrations`、`checkpoints`、`checkpoint_blobs`、`checkpoint_writes` 及其官方索引（避免依赖运行时 `AsyncPostgresSaver.setup()` 的 `CREATE INDEX CONCURRENTLY`）。
  2. **`procrastinate` 3.12.0 原生表与数据库对象**：在 `runtime` Schema 下通过 Alembic 执行锁定版本 Procrastinate 官方 schema DDL，创建 `procrastinate_jobs`、`procrastinate_events`、`procrastinate_periodic_defers`、`procrastinate_workers` 及所需枚举/函数/触发器/索引。
  3. 生产运行时禁止再调用第三方库的 `setup()` 或 `schema_manager.apply_schema_async()`。

#### 1.5 基线校验口径
基线校验工具（可通过 CLI 或 Python API 调用）连接目标库并执行以下全部断言，任一项缺失均返回失败：
1. `alembic_version` 中当前版本号等于代码仓库中 Alembic 的 `head` revision；
2. `pg_namespace` 中存在 `control`、`knowledge`、`runtime` 三个 Schema；
3. `pg_tables` 中存在本节 1.2–1.4 所列的全部 19 张三面业务表 + `langgraph-checkpoint-postgres` 4 张原生表 + `procrastinate` 核心原生表（均位于各自所属 Schema）；
4. `pg_constraint` 中三面全部业务表的主键、外键与唯一约束均存在，且**每条主键、外键与唯一约束的首列均为 `tenant_id`**；`runtime.operation_ledger` 存在 `UNIQUE(tenant_id, run_id, logical_step)`；`runtime.runs` 存在 `UNIQUE(tenant_id, idempotency_key)`；
5. `pg_trigger` 中 `control.audit_logs` 存在防 `UPDATE/DELETE` 触发器。

### 2. 默认租户初始化、存量数据迁移与角色映射

1. **默认租户与默认策略种子（幂等）**：
   - Alembic 迁移在 `control.tenants` 中幂等写入默认租户：`tenant_id = 'default'`、`name = 'Default Tenant'`、`status = 'active'`（`ON CONFLICT (tenant_id) DO NOTHING`）；
   - 在 `control.policies` 中幂等写入默认生效策略：`tenant_id = 'default'`、`policy_version = 'v1-default'`、`active = TRUE`，内置默认 RBAC/ABAC 规则。
2. **存量角色到新 `roles`/`scopes` 映射**：
   - 存量 `admin` → `roles = ['admin']`，默认授予全量基础权限集合（含 `chat:read`、`chat:write`、`kb:read`、`kb:write`、`search:query`、`settings:read`、`users:read`、`users:write`、`audit:read`、`runs:read`、`runs:write`）；
   - 存量 `employee` → `roles = ['employee']`，默认授予员工问答权限集合（`chat:read`、`chat:write`、`runs:read`、`runs:write`）；
   - 突破二元限制：`control.principals.roles` 为 `TEXT[]`，`PolicyEngine` 支持任意自定义角色名（如 `kb_editor`、`auditor`）与细粒度 `scopes` / ABAC 属性组合。
3. **存量 `users` 与 `auth_sessions` 幂等数据迁移**：
   - Alembic 迁移检测源 Schema（默认 `ingest_bge_m3_1024`，可通过环境变量覆盖，用于测试）是否存在 `users` 与 `auth_sessions` 表：
     - 若存在，则以 `tenant_id = 'default'` 将 `users` 幂等迁入 `control.principals`（`principal_id = id::text`，`principal_kind = 'user'`，`status = CASE WHEN enabled THEN 'active' ELSE 'disabled' END`，`roles` 与 `scopes` 按上述映射填充，`ON CONFLICT (tenant_id, principal_id) DO NOTHING`）；
     - 将未过期的或全部存量 `auth_sessions` 幂等迁入 `control.auth_sessions`（`tenant_id = 'default'`，`principal_id = user_id::text`，保留 `token_digest`、`csrf_token`、`created_at`、`last_seen_at`、`expires_at`、`revoked_at`，`ON CONFLICT (tenant_id, token_digest) DO NOTHING`）；
     - 若为空库或源 Schema 不存在，则平滑跳过且不报错。

### 3. `nexa/contracts` 端口扩展与 `X1` 安全治理内核

#### 3.1 `contracts` 扩展（零第三方依赖）
- 扩展 `backend/src/nexa/contracts/ports/control.py`（及 `security.py` / `errors.py` 中最小不可变 DTO 与错误类型，仅依赖 Python 标准库）：
  - `ControlStorePort`：提供租户读取、主体 CRUD 与分页/计数（含管理员计数、按 `username_key` 查询与行锁/事务边界所需方法）、会话创建/读取/续期/单条撤销/按主体批量撤销、租户当前生效策略读取；
  - `PolicyEnginePort`：`authorize(ctx: SecurityContext, action: str, resource: str, attrs: Mapping[str, Any] | None = None) -> bool`；
  - `AuditLogPort`：`append(ctx: SecurityContext | None, event: Mapping[str, Any]) -> None`（支持认证前后审计事件写入，缺失 `ctx` 时事件内必须显式包含 `tenant_id`）。
- 严格遵守 `import-linter` 与 `ruff TID251` 门禁：`contracts`、`x1_governance`、`l1_interface`–`l5_model_gateway` **零 `psycopg` / `psycopg_pool` 导入**。

#### 3.2 `PolicyEngine` 轻量 RBAC/ABAC 规则格式与判定语义
- 规则存储在 `control.policies.rules_jsonb`，结构如下：
  - `default_effect`：`"deny"`（默认）或 `"allow"`；
  - `role_scopes`：`Mapping[str, list[str]]`，角色到默认 scopes 的映射；
  - `rules`：规则数组，每条规则含：
    - `id: str`
    - `effect: Literal["allow", "deny"]`
    - `roles: list[str]`（支持 `"*"` 或具体角色名）
    - `scopes: list[str]`（可选，要求主体具备其中全部或通配匹配的 scope）
    - `actions: list[str]`（支持 `"*"`、`"<prefix>:*"` 或精确动作名）
    - `resources: list[str]`（支持 `"*"`、`"<prefix>:*"` 或精确资源名）
    - `conditions: Mapping[str, Any]`（可选 ABAC 条件，至少支持：`kb_in_allowed_kbs: bool` 校验 `attrs["kb_id"] in ctx.allowed_kb_ids`、`owner_only: bool` 校验 `attrs["owner_id"] == ctx.principal_id`、`equals: Mapping[str, Any]` 校验 `attrs` 字段精确相等）。
- 判定语义（硬规则 + 显式拒绝优先 + 默认拒绝）：
  1. 若 `ctx.expires_at <= now`，直接返回 `False`；
  2. 若 `attrs` 包含 `target_tenant_id` 且 `attrs["target_tenant_id"] != ctx.tenant_id`，跨租户访问直接返回 `False`（即使为 `admin` 也不放行）；
  3. 遍历生效策略的 `rules`：若存在任一匹配规则的 `effect == "deny"`，立即返回 `False`；否则若存在任一匹配规则的 `effect == "allow"`，返回 `True`；均未命中则返回 `default_effect == "allow"`（默认 `False`）。

#### 3.3 `X1` 统一门面（`nexa/x1_governance/api.py`）
- 提供清晰门面方法：
  - `authenticate(tenant_id, username, password, *, request_id=None)`：规范化登录名、Argon2id 校验（账号不存在时执行 `verify_dummy` 防止耗时枚举）、校验账号状态 `active`、签发高熵会话 Token 与 CSRF Token、写入 `control.auth_sessions` 与 `control.audit_logs`、返回签发结果与不可变 `SecurityContext`（不携带密码或明文密钥）；
  - `issue_context(token, *, request_id=None, touch=False)`：通过 `token_digest` 解析会话，校验未撤销、账号仍 `active`、未超 30 分钟空闲超时与 8 小时绝对超时，实时从 `control.principals` 读取最新 `roles`/`scopes`/`allowed_kb_ids` 签发不可变 `SecurityContext`（不缓存角色）；
  - `authorize(ctx, action, resource, attrs=None)`：调用 `PolicyEnginePort.authorize`，必要时按策略记录审计；
  - `audit(ctx, action, target, result, payload=None)`：经 `AuditLogPort` 追加写入 `control.audit_logs`。

### 4. 现网 `api/admin` 认证切换与过渡期兼容

1. **认证入口切换**：
   - `POST /auth/login`、`GET /auth/me`、`POST /auth/logout` 与 `api/admin/deps.py` 中的 `require_login` / `require_admin` 切换为经由 `X1` 门面执行认证、签发 `SecurityContext`（挂载至 `request.state.security_context`）并通过 `X1.authorize(...)` 完成管理面路由鉴权，同时记录登录/登出/账号管理审计至 `control.audit_logs`。
   - 对前端的 JSON 响应结构（`id`、`username`、`role`、`csrf_token`、`enabled`）、HTTP 状态码（401/403/409/422/429/503）、Cookie 属性（`HttpOnly`、`SameSite=Lax`、`max_age=8h`）、`Cache-Control: no-store`、Origin/CSRF 校验、`X-Nexa-Poll: 1` 不续空闲、被拒请求不续空闲、校验错误不回显密码等全部现有安全约束保持 100% 不变。
2. **账号管理与过渡期外键兼容**：
   - `bootstrap_admin` 与 `/users`（列表、开户、启停、角色变更、重置密码、最后一名可用管理员保护）以 `control.principals` 为主源并通过 `X1` 门面记录审计；
   - 过渡期兼容：因存量 `{schema}.chat_sessions.owner_id` 仍存在指向 `{schema}.users(id)` 的外键（直到 I-3/I-5 迁移），在过渡期内通过 `bootstrap_admin` / `/users` 写入或更新账号时须同步维持 `{schema}.users` 兼容（或在 `api/admin` 启动时确保默认租户下 `control.principals` 与 `{schema}.users` 互不破坏现有 `test_chat_*`、`test_identity_*`、`test_kb_api` 集成测试）。
3. **测试隔离要求**：
   - 新增独立临时数据库 pytest fixture（基于 `DATABASE_URL` 连接维护库创建独立临时库 `nexa_test_<hex>`，验证 `vector` 扩展可用，测试结束强制终止连接并 `DROP DATABASE`）；
   - 所有 Alembic 迁移测试、三面约束负测、X1 集成测试及切换后依赖 `control` Schema 的 `api/admin` 集成测试均在隔离的临时数据库内运行，互不干扰且不污染宿主机业务库；无 `DATABASE_URL` 时集成测试自动 skip。

## 验收标准

- **AC-1（Alembic 迁移、原生库表归属、幂等与基线校验，本地验证）**：在独立临时空 PostgreSQL 库（预装 `vector` 扩展）上于 `backend/` 执行 `uv run alembic upgrade head` 退出码为 `0`；再次执行 `uv run alembic upgrade head` 退出码为 `0` 且无副作用（幂等）；运行基线校验命令/测试确认：`alembic current` 等于 `head`，`control` / `knowledge` / `runtime` 三面 Schema 全部 19 张业务表及 `langgraph-checkpoint-postgres`（4 张）与 `procrastinate` 原生表均已建立在对应 Schema 下，全部业务表的主键、外键与唯一约束均以 `tenant_id` 为前缀，且 `control.tenants` 已初始化默认租户 `default`、`control.policies` 已初始化默认激活策略；同时静态检查确认所有生产代码与 Alembic 迁移脚本中零 `CREATE EXTENSION` 语句。
- **AC-2（多租户物理隔离与 `operation_ledger` / `runs` 唯一约束真 PG 负测，本地验证）**：在独立临时 PostgreSQL 库上运行真 PG 负例集成测试，验证：(1) 跨租户子表外键插入（如租户 A 的 `run` 引用租户 B 的 `principal`/`chat_session`，或租户 A 的 `chunks` 引用租户 B 的 `documents`/`kb_index_versions`）被数据库 `ForeignKeyViolation` 物理拒绝；(2) `runtime.operation_ledger` 插入重复 `(tenant_id, run_id, logical_step)` 被 `UniqueViolation` 物理拒绝；(3) `runtime.runs` 插入重复非空 `(tenant_id, idempotency_key)` 被 `UniqueViolation` 物理拒绝（不同租户同 `idempotency_key` 允许）。
- **AC-3（`control.audit_logs` 只追加双兜底真 PG 负测，本地验证）**：在独立临时 PostgreSQL 库上运行真 PG 负例集成测试，验证：(1) 使用非 owner 业务数据库角色对 `control.audit_logs` 执行 `INSERT`/`SELECT` 成功，执行 `UPDATE` 与 `DELETE` 被 `InsufficientPrivilege` 拒绝；(2) 即使使用表 owner 角色对 `control.audit_logs` 执行 `UPDATE` 与 `DELETE`，也被数据库防篡改触发器抛出异常拒绝，且原审计记录完整未变。
- **AC-4（X1 统一门面与 `PolicyEngine` 多租户 RBAC/ABAC 单测与集成测试，本地验证）**：运行单元与集成测试验证：(1) `X1` 门面 `authenticate` 与 `issue_context` 稳定签发不可变 `SecurityContext`（赋值抛出 `FrozenInstanceError`，不包含密码或明文密钥）；(2) `PolicyEngine` 支持多角色（含突破二元限制的自定义角色如 `kb_editor`/`auditor`）、通配 `action`/`resource`、ABAC 条件（`kb_in_allowed_kbs`、`owner_only`、`equals`）、显式拒绝优先、默认拒绝与跨租户硬拒绝；(3) `X1.audit` 成功向 `control.audit_logs` 追加审计记录。
- **AC-5（现网 `api/admin` 认证入口切换与存量数据幂等迁移，本地验证）**：在独立临时 PostgreSQL 库上运行集成测试验证：(1) 预置存量 `ingest_bge_m3_1024.{users,auth_sessions}` 数据后执行 Alembic 迁移，数据幂等迁入 `control.{principals,auth_sessions}`（`tenant_id = 'default'`，角色正确映射），重复迁移无重复记录或报错；(2) 现网 `/auth/login`、`/auth/me`、`/auth/logout`、`/users` 及受保护业务路由均经 `X1` 门面完成认证、签发 `request.state.security_context`、经 `PolicyEngine` 鉴权并写入 `control.audit_logs`；(3) 存量 `rag_agent/infrastructure/db/migrate.py` 未被破坏，且既有全部认证/会话/知识库集成测试（`test_identity.py`、`test_identity_regressions.py`、`test_migrate.py`、`test_chat_*.py`、`test_kb_api.py` 等）全部通过。
- **AC-6（I-1 架构防腐门禁与存量工程全量回归，本地验证）**：在 `backend/` 下执行 `uv run ruff check . && uv run ruff format --check . && uv run lint-imports && uv run pytest` 全部退出码为 `0`（验证 `nexa.contracts` 零第三方依赖、`nexa.x1_governance` 与 `L1–L5` 零 `psycopg` 导入、`nexa.l6_adapters` 仅导入 `nexa.contracts`）；在 `frontend/` 下执行 `npm run lint && npm run typecheck && npm run build` 全部退出码为 `0`；核对 `git diff` 确认未修改 `frontend/` 源码。

## 待确认问题

无。Intake 阶段提出的 5 项范围与边界问题均已获用户全部确认并严格落入本规格，无遗留阻塞项。
