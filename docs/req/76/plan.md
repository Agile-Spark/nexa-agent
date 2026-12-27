risk: high

# 需求 76 实现方案：[Phase 1 · I-2] 引入 Alembic 建立三面 Schema 与 X1 最小身份/策略迁入

- 对应规格：[docs/req/76/spec.md](./spec.md)
- 风险等级：`high`（命中 `.devflow/project.yaml` 中的 `approval_required_paths`：`migrations/`、`backend/src/rag_agent/identity/`、`backend/src/api/admin/routers/auth.py`，且涉及数据库迁移体系引入、多租户主外键约束、只追加审计保护与现网认证入口切换）

---

## 1. 新增依赖与理由

在 `backend/pyproject.toml` 的 `[project] dependencies` 中新增 1 项直接依赖（并同步更新 `backend/uv.lock`）：

- `alembic>=1.14`：引入标准化的数据库版本化迁移工具。本方案仅使用 Alembic 执行原生 SQL（`op.execute(...)`）并通过已有的 `psycopg`（`postgresql+psycopg://`）驱动连接 PostgreSQL，**不引入 SQLAlchemy ORM 模型层**（SQLAlchemy 仅作为 Alembic 的传递依赖用于数据库连接与事务控制）。

不新增 `Casbin` 或其他权限框架；`PolicyEngine` 以轻量纯 Python 实现于 `nexa.x1_governance.policy`。

---

## 2. 架构分层与边界设计

### 2.1 Alembic 迁移体系与 Revision 组织

迁移目录放在 `backend/migrations/`，配置文件放在 `backend/alembic.ini`，保证以 `backend/` 为工作目录可直接运行 `uv run alembic upgrade head` 与 `uv run alembic current`。

1. **`backend/migrations/env.py`**：
   - 从环境变量 `DATABASE_URL`（或 `alembic.ini` / `config.attributes["database_url"]`）读取连接串，统一规范化为 `postgresql+psycopg://`（兼容 `postgresql://` 与 `postgres://`）；
   - 建立连接后**首要执行只读扩展检查**：`SELECT 1 FROM pg_extension WHERE extname = 'vector'`，缺失时立即抛异常中止，绝不执行 `CREATE EXTENSION`；
   - 先幂等确保 `CREATE SCHEMA IF NOT EXISTS control`，并将 Alembic 版本表固定在 `version_table_schema="control"`（即 `control.alembic_version`），避免 revision 内切换 `search_path` 时影响版本表定位；
   - 启用 `transaction_per_migration=True`，保证每个 revision 原子提交或回滚。

2. **三个 Revision 职责划分**：
   - **`0001_init_three_planes.py`**：
     - 创建 `control`、`knowledge`、`runtime` 三个固定 Schema；
     - 创建 `spec.md` 1.2–1.4 定义的 **19 张业务表**（控制面 8 张：`tenants`、`principals`、`auth_sessions`、`policies`、`scene_releases`、`kbs`、`kb_index_versions`、`audit_logs`；知识面 2 张：`documents`、`chunks`；运行态 9 张：`chat_sessions`、`runs`、`run_snapshots`、`snapshot_refs`、`run_checkpoint_refs`、`run_signals`、`run_events`、`approvals`、`operation_ledger`）；
     - 严格落实**全表主键、外键、唯一约束均以 `tenant_id` 为首列前缀**，`runtime.operation_ledger` 建 `UNIQUE(tenant_id, run_id, logical_step)`，`runtime.runs` 建 `UNIQUE(tenant_id, idempotency_key)`，`control.policies` 建部分唯一索引 `UNIQUE(tenant_id) WHERE active = TRUE`；
     - 落地 `control.audit_logs` **双兜底只追加保护**：
       1. 创建 `control.prevent_audit_log_mutation()` 触发器函数与 `BEFORE UPDATE OR DELETE ON control.audit_logs FOR EACH ROW` 触发器，无条件 `RAISE EXCEPTION`（表 owner 亦无法绕过）；
       2. 若环境变量 `NEXA_DB_APP_ROLE` 指定了存在于 `pg_roles` 的非 owner 业务角色，授予三面 Schema `USAGE` 与业务表最小读写权限，并显式执行 `REVOKE UPDATE, DELETE ON control.audit_logs FROM <role>`（仅保留 `SELECT, INSERT`）。
   - **`0002_runtime_native_tables.py`**：
     - **`langgraph-checkpoint-postgres` 3.3.0 原生表（归 `runtime` Schema）**：在 `runtime` Schema 创建 `checkpoint_migrations`、`checkpoints`、`checkpoint_blobs`、`checkpoint_writes`（含 `task_path TEXT NOT NULL DEFAULT ''`）及 3 个常规 `CREATE INDEX IF NOT EXISTS`（替代 `setup()` 中的 `CREATE INDEX CONCURRENTLY`，确保在 Alembic 事务内可执行），并幂等写入 `runtime.checkpoint_migrations` 版本记录 `0..9`；
     - **`procrastinate` 3.12.0 原生表与数据库对象（归 `runtime` Schema）**：将锁定版本 `procrastinate 3.12.0` 的官方 schema DDL 固化为静态 SQL 文件 `backend/migrations/sql/procrastinate_3_12_0.sql`，**移除**其开头的 `CREATE EXTENSION IF NOT EXISTS plpgsql` 语句并替换为只读检查 `pg_extension`（严守零 `CREATE EXTENSION` 约束）；在 `0002` 中先执行 `SET LOCAL search_path TO runtime, public;` 再执行该静态 SQL，创建 `procrastinate_workers`、`procrastinate_jobs`、`procrastinate_periodic_defers`、`procrastinate_events` 及其枚举、复合类型、索引、函数与触发器，全部落在 `runtime` Schema；
     - 生产运行时不再调用 `AsyncPostgresSaver.setup()` 或 `SchemaManager.apply_schema_async()`。
   - **`0003_seed_default_and_migrate_legacy_identity.py`**：
     - 幂等写入默认租户 `default`（`ON CONFLICT (tenant_id) DO NOTHING`）与默认激活策略 `v1-default`（含 `admin` / `employee` 默认 `role_scopes` 与 RBAC/ABAC 规则，`ON CONFLICT (tenant_id, policy_version) DO NOTHING`）；
     - 读取源 Schema 名（默认 `ingest_bge_m3_1024`，允许环境变量 `NEXA_LEGACY_SCHEMA` 覆盖供测试使用），检查 `to_regclass('<legacy_schema>.users')` 与 `to_regclass('<legacy_schema>.auth_sessions')`：
       - 若存在，幂等迁入 `control.principals`（`tenant_id = 'default'`、`principal_id = id::text`、`principal_kind = 'user'`、`status = CASE WHEN enabled THEN 'active' ELSE 'disabled' END`，`admin` 映射全量基础 scopes、`employee` 映射问答 scopes，`ON CONFLICT (tenant_id, principal_id) DO NOTHING`）及 `control.auth_sessions`（`ON CONFLICT (tenant_id, token_digest) DO NOTHING`）；
       - 若源 Schema 或源表不存在，平滑跳过且不报错。

3. **基线校验（`nexa/l6_adapters/db/baseline.py` 与 `entrypoints/cli.py`）**：
   - `verify_db_baseline(database_url: str)` 连接目标库，逐项校验：
     1. `control.alembic_version` 版本号等于本地 Alembic `ScriptDirectory.get_current_head()`；
     2. `pg_namespace` 存在 `control`、`knowledge`、`runtime`；
     3. `pg_tables` 存在全部 19 张三面业务表 + 4 张 LangGraph 原生表 + 4 张 Procrastinate 原生表（位于对应 Schema）；
     4. `pg_constraint` 中三面全部 19 张业务表的主键、外键、唯一约束首列均为 `tenant_id`，且存在 `runtime.operation_ledger(tenant_id, run_id, logical_step)` 与 `runtime.runs(tenant_id, idempotency_key)` 唯一约束；
     5. `pg_trigger` 中 `control.audit_logs` 存在防 `UPDATE/DELETE` 触发器；
     6. `control.tenants` 含 `default` 且 `control.policies` 含默认激活策略。
   - 在 `nexa/composition/wiring.py` 暴露基线校验入口，由 `entrypoints/cli.py` 调用（严格遵守 `entrypoints-only-via-composition` 门禁，`entrypoints/` 仅导入 stdlib 与 `nexa.composition`）。

### 2.2 `nexa/contracts` 扩展（零第三方依赖）

仅使用 Python 标准库，严格通过 `contracts-zero-internal-and-driver-deps` 门禁：

- **`backend/src/nexa/contracts/security.py`**：保留现有 `PrincipalKind`、`DataScope`、`SecurityContext`（字段与类型不变），新增最小不可变控制面 DTO（`@dataclass(frozen=True, slots=True)`）：
  - `TenantRecord(tenant_id, name, status, created_at, updated_at)`
  - `PrincipalRecord(tenant_id, principal_id, principal_kind, username, username_key, password_hash, roles, scopes, allowed_kb_ids, attributes, status, created_at, updated_at)`
  - `AuthSessionRecord(tenant_id, token_digest, principal_id, csrf_token, created_at, last_seen_at, expires_at, revoked_at, principal: PrincipalRecord | None = None)`
  - `PolicyRecord(tenant_id, policy_version, rules, active, created_at, updated_at)`
  - `IssuedAuthSession(token, csrf_token, token_digest, security_context: SecurityContext, username: str)`
- **`backend/src/nexa/contracts/errors.py`**：保留现有异常，新增继承自 `DomainError` 的最小治理异常：
  - `AuthenticationError(code="authentication_error")`
  - `AuthorizationError(code="authorization_error")`
  - `AccountConflictError(code="account_conflict")`
  - `LastAdminProtectedError(AccountConflictError, code="last_admin_protected")`
  - `ResourceNotFoundError(code="resource_not_found")`
  - `ControlStoreUnavailableError(code="control_store_unavailable")`
- **`backend/src/nexa/contracts/ports/control.py`**：
  - `ControlStorePort`（全 `async def`）：
    - `get_tenant(self, tenant_id: str) -> Mapping[str, Any] | None`
    - `count_principals(self, tenant_id: str) -> int`
    - `count_active_admins(self, tenant_id: str) -> int`
    - `get_principal(self, tenant_id: str, principal_id: str) -> PrincipalRecord | None`
    - `get_principal_by_username_key(self, tenant_id: str, username_key: str) -> PrincipalRecord | None`
    - `list_principals(self, tenant_id: str, *, limit: int, offset: int) -> tuple[tuple[PrincipalRecord, ...], int]`
    - `create_principal(self, record: PrincipalRecord) -> PrincipalRecord`
    - `update_principal(self, tenant_id: str, principal_id: str, *, status: str | None = None, roles: frozenset[str] | None = None, scopes: frozenset[str] | None = None, password_hash: str | None = None, updated_at: datetime) -> PrincipalRecord | None`
    - `create_auth_session(self, session: AuthSessionRecord) -> None`
    - `get_auth_session_by_digest(self, token_digest: str) -> AuthSessionRecord | None`
    - `touch_auth_session(self, tenant_id: str, token_digest: str, last_seen_at: datetime) -> None`
    - `revoke_auth_session(self, tenant_id: str, token_digest: str, revoked_at: datetime) -> None`
    - `revoke_principal_sessions(self, tenant_id: str, principal_id: str, revoked_at: datetime) -> None`
    - `get_active_policy(self, tenant_id: str) -> PolicyRecord | None`
    - `run_in_account_lock(self, tenant_id: str, fn: Callable[[ControlStorePort], Awaitable[T]]) -> T`（用于 `bootstrap_admin` / `create_user` / `patch_user` / `reset_password` 在同一事务 + `pg_advisory_xact_lock` 内串行执行，保持与现有并发安全语义一致）
  - `PolicyEnginePort`：保持 `async def authorize(self, ctx: SecurityContext, action: str, resource: str, attrs: Mapping[str, Any] | None = None) -> bool` 签名不变；
  - `AuditLogPort`：调整为 `async def append(self, ctx: SecurityContext | None, event: Mapping[str, Any]) -> None`（支持登录失败等未签发 `SecurityContext` 场景，缺失 `ctx` 时要求 `event` 显式提供 `tenant_id`）。

### 2.3 `X1` 与 `L6 control_repo` 分层边界（严格通过 `import-linter` 与 `ruff TID251`）

- **`nexa/l6_adapters/repositories/control_repo.py`**：
  - 仅导入 `nexa.contracts.*`、`psycopg`、标准库（满足 `l6-only-imports-contracts`）；
  - 实现 `PostgresControlRepository`（同时满足 `ControlStorePort` 与 `AuditLogPort`），使用 `psycopg.AsyncConnection` 执行参数化 SQL 操作 `control.*` 表，通过 `pg_advisory_xact_lock` 支持 `run_in_account_lock`，将 psycopg `UniqueViolation` / 连接异常映射为 `AccountConflictError` / `ControlStoreUnavailableError`。
- **`nexa/x1_governance/`**（**零 `psycopg` / `psycopg_pool` 导入**，仅依赖 `nexa.contracts.*`、标准库与 `argon2-cffi`）：
  - `identity/names.py`、`identity/passwords.py`、`identity/clock.py`：迁入账号规范化、Argon2id 密码哈希与防时序枚举 `verify_dummy`、可注入时钟；
  - `identity/roles.py`：定义默认角色到 scopes 映射（`admin`、`employee`）与自定义角色/scopes 合并辅助；
  - `policy/engine.py`：`PolicyEngine` 实现 `PolicyEnginePort`，支持从 `ControlStorePort.get_active_policy(ctx.tenant_id)` 读取租户规则并执行：
    1. 过期检查（`ctx.expires_at <= now` → `False`）；
    2. 跨租户硬拒绝（`attrs["target_tenant_id"] != ctx.tenant_id` → `False`）；
    3. 规则匹配（支持 `roles`、`scopes`、通配 `actions`/`resources`、ABAC `conditions` 中的 `kb_in_allowed_kbs`、`owner_only`、`equals`），显式 `deny` 优先于 `allow`，未命中回落 `default_effect == "allow"`（默认 `False`）；
  - `audit/service.py`：`AuditService` 经 `AuditLogPort` 统一组装 `audit_id`、`tenant_id`、`principal_id`、`actor_id`、`action`、`target`、`result`、`request_id`、`payload_jsonb` 并追加写入 `control.audit_logs`；
  - `api.py`：`X1GovernanceFacade`，提供 `authenticate`、`issue_context`、`touch_session`、`logout`、`authorize`、`audit`、`csrf_matches` 及账号管理方法（`bootstrap_admin`、`list_principals`、`create_principal`、`patch_principal`、`reset_password`）。

### 2.4 `api/admin` 认证切换与过渡期 `chat_sessions.owner_id` 外键兼容

1. **装配与生命周期**：
   - 扩展 `nexa/composition/{settings.py,container.py,wiring.py}`：在 `NexaSettings` 新增 `default_tenant_id: str = "default"`；在 `AppContainer` 新增 `control_store`、`policy_engine`、`audit_log`、`governance`；无 `database_url` 时保持轻量构造不触发 DB 连接（保证 `test_nexa_composition.py` 离线单测绿灯）。
   - `api/admin/app.py`：在 `lifespan` 中继续执行 `migrate(conn, loaded.schema)`（保持过渡期 `ingest_bge_m3_1024` 不被破坏），同时在 `app.state` 挂载构建 `X1GovernanceFacade` 的辅助（复用 `app.state.clock` 与 `loaded.database_url`）。
2. **认证入口与路由鉴权切换**：
   - `api/admin/security.py`、`api/admin/deps.py`、`api/admin/routers/auth.py`、`api/admin/routers/users.py` 切换为 `async def`，统一调用 `X1GovernanceFacade`：
     - `POST /auth/login` → `X1.authenticate(...)`（成功/失败均写 `control.audit_logs`）；
     - `GET /auth/me` & `require_login` → `X1.issue_context(token, request_id=..., touch=False)`，将不可变 `SecurityContext` 挂载到 `request.state.security_context`，同时构造兼容 `Principal` 挂载到 `request.state.principal`（供 `chat.py` 等存量路由无感复用）；符合 `should_touch(request)` 时调用 `X1.touch_session(...)`；
     - `POST /auth/logout` → `X1.logout(...)` 并记录审计；
     - `require_admin` → 调用 `X1.authorize(ctx, action="admin:access", resource="api:admin")`（同时保持对已降权管理员下一次请求立即 403，因为 `issue_context` 每次实时读取 `control.principals`）。
   - 对前端的 JSON 响应结构、HTTP 状态码、Cookie 属性、`Cache-Control: no-store`、Origin/CSRF、`X-Nexa-Poll: 1` 不续空闲、被拒请求不续空闲、422 不回显密码等所有既有约束 100% 保持不变。
   - **注意 CRLF 换行**：`api/admin/security.py`、`api/admin/routers/auth.py`、`api/admin/routers/users.py` 与 `rag_agent/identity/*.py` 原文件使用 CRLF，编辑时严格保持原换行符。
3. **过渡期 `{schema}.chat_sessions.owner_id` 外键兼容**：
   - 存量 `{schema}.chat_sessions.owner_id` 仍引用 `{schema}.users(id)`（且 `test_chat_persistence.py` 直接查询 `{schema}.users`）。
   - 策略：以 `control.principals` 为主源；在过渡期内，当 `bootstrap_admin` 或 `/users`（开户/启停/改角色/重置密码）写入 `control.principals` 后，若目标 `{schema}.users` 表存在，同步镜像 upsert/update 同 `id` 行到 `{schema}.users`；
   - 若目标数据库尚未执行 Alembic（无 `control.principals` 表，例如独立测试旧版迁移的 `test_migrate.py`），`rag_agent.identity.bootstrap.bootstrap_admin` 自动回退写入 `{schema}.users`，确保旧迁移单测与工具零破坏。

---

## 3. 改动与新增文件清单（按实施顺序）

### 阶段一：依赖与 Alembic 迁移体系
1. `backend/pyproject.toml` & `backend/uv.lock`（修改）：新增 `alembic>=1.14`。
2. `backend/alembic.ini`（新增）：配置 `script_location = migrations`，不硬编码数据库密码。
3. `backend/migrations/env.py`、`backend/migrations/script.py.mako`（新增）：`DATABASE_URL` 规范化、`vector` 扩展只读检查、`version_table_schema="control"`。
4. `backend/migrations/sql/procrastinate_3_12_0.sql`（新增）：锁定版本 Procrastinate 3.12.0 官方 DDL（剔除 `CREATE EXTENSION`，改为只读检查）。
5. `backend/migrations/versions/0001_init_three_planes.py`（新增）：三面 Schema、19 张业务表、复合主外键/唯一约束、`audit_logs` 触发器与 `NEXA_DB_APP_ROLE` 权限回收。
6. `backend/migrations/versions/0002_runtime_native_tables.py`（新增）：`langgraph-checkpoint-postgres` 3.3.0 与 `procrastinate` 3.12.0 原生对象（归 `runtime` Schema）。
7. `backend/migrations/versions/0003_seed_default_and_migrate_legacy_identity.py`（新增）：默认租户/默认策略幂等种子与存量 `users`/`auth_sessions` 幂等迁入。
8. `backend/src/nexa/l6_adapters/db/alembic_runner.py` & `backend/src/nexa/l6_adapters/db/baseline.py`（新增）：程序化执行 Alembic 升级/读取 head 与 PG 系统目录基线校验。

### 阶段二：共享契约、L6 仓储与 X1 安全治理内核
9. `backend/src/nexa/contracts/security.py`、`errors.py`、`ports/control.py`（修改）：补充控制面不可变 DTO、治理领域异常与 `ControlStorePort`/`AuditLogPort` 签名。
10. `backend/src/nexa/l6_adapters/repositories/control_repo.py`（新增）：基于 `psycopg` 异步实现 `ControlStorePort` 与 `AuditLogPort`。
11. `backend/src/nexa/x1_governance/identity/{__init__.py,names.py,passwords.py,clock.py,roles.py}`（新增）：迁入身份基础能力与角色/scopes 映射。
12. `backend/src/nexa/x1_governance/policy/{__init__.py,engine.py}`（新增）：实现轻量多租户 RBAC/ABAC `PolicyEngine`。
13. `backend/src/nexa/x1_governance/audit/{__init__.py,service.py}`（新增）：实现 `AuditService`。
14. `backend/src/nexa/x1_governance/api.py`（修改）：实现 `X1GovernanceFacade` 统一门面。
15. `backend/src/nexa/composition/{settings.py,container.py,wiring.py}` & `backend/src/entrypoints/cli.py`（修改）：补齐配置、容器与 `X1`/基线校验装配。

### 阶段三：现网 `api/admin` 切换与过渡期兼容
16. `backend/src/rag_agent/identity/{bootstrap.py,accounts.py,sessions.py,names.py,passwords.py}`（修改）：委托至 `X1` / `control` 主源，保留 `{schema}.users` 过渡期同步镜像与无 `control` Schema 回退兼容。
17. `backend/src/api/admin/{app.py,security.py,deps.py,routers/auth.py,routers/users.py}`（修改）：切换认证、会话、鉴权、账号管理与审计至 `X1GovernanceFacade`，挂载 `request.state.security_context` 并保持 `request.state.principal` 兼容投影。

### 阶段四：测试基础设施与全量测试
18. `backend/tests/integration/conftest.py`（修改）：新增 `temp_database_url`（独立临时 PG 库 `nexa_test_<hex>` + 自动清理）与 `migrated_temp_db` fixture，并将 `kb_settings` 切至 `migrated_temp_db` 隔离运行。
19. `backend/tests/unit/test_no_create_extension.py`（修改）：扩展静态检查覆盖 `backend/src/nexa/` 与 `backend/migrations/`（含 `.py` 与 `.sql`）。
20. `backend/tests/unit/test_nexa_contracts.py`（修改）：同步更新 `ControlStorePort`、`AuditLogPort` 与新增 DTO/异常契约断言。
21. `backend/tests/unit/test_x1_policy_engine.py`（新增）：`PolicyEngine` 与 `X1` 门面单测。
22. `backend/tests/integration/test_alembic_three_planes.py`（新增）：Alembic 升级幂等、基线校验、跨租户外键负测、`operation_ledger`/`runs` 唯一约束负测、`audit_logs` 双兜底负测。
23. `backend/tests/integration/test_x1_and_admin_auth_migration.py`（新增）：X1 集成测试、存量 `users`/`auth_sessions` 幂等迁移测试、切换后 `api/admin` 经 X1 认证/鉴权/`security_context`/审计日志集成验证。

---

## 4. AC 测试覆盖矩阵

| 验收标准 | 测试文件 / 命令 | 验证要点 |
|---|---|---|
| **AC-1**（Alembic 迁移、原生库表归属、幂等、基线校验与零 `CREATE EXTENSION`） | `tests/integration/test_alembic_three_planes.py`、`tests/unit/test_no_create_extension.py` | 独立临时空库执行 `uv run alembic upgrade head` 两次均退出 0 且无副作用；`verify_db_baseline` 断言 `alembic current == head`、三 Schema、19 业务表 + 4 LangGraph 表 + 4 Procrastinate 表、全表 PK/FK/UNIQUE 首列 `tenant_id`、默认租户与默认策略种子；静态检查确认 `src/` 与 `migrations/`（`.py` + `.sql`）零 `CREATE EXTENSION`。 |
| **AC-2**（多租户物理隔离与 `operation_ledger` / `runs` 唯一约束负测） | `tests/integration/test_alembic_three_planes.py` | 真 PG 负测：(1) 租户 A 的 `runtime.runs` 引用租户 B 的 `principal`/`chat_session`，及租户 A 的 `knowledge.chunks` 引用租户 B 的 `documents`/`kb_index_versions` 均抛 `ForeignKeyViolation`；(2) `runtime.operation_ledger` 重复 `(tenant_id, run_id, logical_step)` 抛 `UniqueViolation`；(3) `runtime.runs` 同租户重复非空 `idempotency_key` 抛 `UniqueViolation`，跨租户同 `idempotency_key` 成功。 |
| **AC-3**（`control.audit_logs` 双兜底只追加真 PG 负测） | `tests/integration/test_alembic_three_planes.py` | 真 PG 负测：(1) 临时创建非 owner 角色并经 `NEXA_DB_APP_ROLE` 执行迁移，使用该角色 `INSERT`/`SELECT` 成功，`UPDATE`/`DELETE` 抛 `InsufficientPrivilege`；(2) 使用表 owner 角色对 `control.audit_logs` 执行 `UPDATE`/`DELETE` 被防篡改触发器抛 `RaiseException` 拒绝且原记录完整未变。 |
| **AC-4**（X1 统一门面与 `PolicyEngine` RBAC/ABAC 单测与集成测试） | `tests/unit/test_x1_policy_engine.py`、`tests/integration/test_x1_and_admin_auth_migration.py` | 验证：(1) `authenticate`/`issue_context` 签发不可变 `SecurityContext`（赋值抛 `FrozenInstanceError`，不含密码/明文密钥）；(2) `PolicyEngine` 支持自定义角色（`kb_editor`/`auditor`）、通配 `action`/`resource`、ABAC（`kb_in_allowed_kbs`/`owner_only`/`equals`）、显式 deny 优先、默认 deny、过期拒与跨租户硬拒；(3) `X1.audit` 成功追加写入 `control.audit_logs`。 |
| **AC-5**（现网 `api/admin` 切换、存量数据幂等迁移与既有回归） | `tests/integration/test_x1_and_admin_auth_migration.py` + 既有 `test_identity.py`、`test_identity_regressions.py`、`test_migrate.py`、`test_chat_*.py`、`test_kb_api.py`、`test_route_policies.py` | 验证：(1) 预置 `ingest_bge_m3_1024.{users,auth_sessions}` 后运行 Alembic，数据幂等迁入 `control.{principals,auth_sessions}`，重复迁移无重复记录；(2) `/auth/login`、`/auth/me`、`/auth/logout`、`/users` 及受保护路由均经 X1 签发 `request.state.security_context`、经 `PolicyEngine` 鉴权并写入 `control.audit_logs`；(3) 既有全部集成测试在隔离临时库全绿。 |
| **AC-6**（架构防腐门禁与全量工程回归） | `cd backend && uv run ruff check . && uv run ruff format --check . && uv run lint-imports && uv run pytest`；`cd frontend && npm run lint && npm run typecheck && npm run build` | 全部退出码为 0；`git diff -- frontend/` 为空。 |

---

## 5. 关键风险与应对

1. **Procrastinate 3.12.0 官方 SQL 含 `CREATE EXTENSION IF NOT EXISTS plpgsql`**：通过固化静态 SQL 并替换为 `pg_extension` 只读检查彻底消除，避免触发零 `CREATE EXTENSION` 门禁或在受限数据库权限下失败。
2. **临时数据库隔离与 `vector` 扩展可用性**：`temp_database_url` fixture 在临时测试库内准备 `vector` 扩展（若权限不足则 `pytest.skip`），并在 `finally` 中先 `pg_terminate_backend` 再 `DROP DATABASE`，防止残留连接导致清理失败或污染宿主机业务库；生产代码与迁移脚本始终只读检查扩展。
3. **过渡期 `{schema}.chat_sessions.owner_id` 外键与既有测试兼容**：通过 `control.principals` 为主源 + `{schema}.users` 过渡期镜像同步，既完成现网认证向 `X1` 与 `control` Schema 的真实切换，又不破坏 `test_chat_*` 与 `test_migrate.py`。
4. **CRLF 换行与 `test_nexa_contracts.py` 严格签名检查**：编辑旧文件保持原 CRLF 换行；扩展 `ControlStorePort` 与 `AuditLogPort` 时同步更新 `test_nexa_contracts.py` 保持契约测试绿灯。
