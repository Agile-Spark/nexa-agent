risk: high

# #79 实施计划

依据 Agile-Spark/nexa-agent #79、已确认的 `docs/req/79/spec.md`（`1c715e5eb61abddbda7c41648d10e1cf4a70e474`，`ui: false`）及 `main`（编写时为 `2fcec8af4596be2db4530e2ebe5263717adcd157`）。I-1、I-3、I-4 已在基线提供分层契约、运行态和模型网关。按规格确认的五项边界实施。权限校验、checkpoint 恢复和默认 HTTP 行为变更使计划列为高风险。

## 合并顺序

| PR | 基于 | 独立交付与合并条件 | Issue |
|---|---|---|---|
| 1 | `main` | L3 轻内核、LangGraph bridge、`general_chat`。API 和 Worker 均能运行通用对话与 `runtime_check`，完成 AC-2，并通过本阶段专项和 AC-4 全套门禁。 | `Refs #79` |
| 2 | PR 1 合入后的 `main` | L4 只读知识、L6 知识适配、Worker 权限加载、`knowledge_qa`。两个场景均能经 `/runs` 执行，完成 AC-1 和 AC-3 新链路部分，并通过本阶段专项和累计门禁。 | `Refs #79` |
| 3 | PR 2 合入后的 `main` | L4 两个只读工具、旧 `POST /chat` 兼容入口和回归。负责人确认下文两项兼容和发布边界，AC-1 至 AC-5 及全套门禁全部通过后才合入。 | `Closes #79` |

每个分支以其直接前置 PR 已合入的 `main` 为基准评审。PR 1 和 PR 2 继续使用当前旧 `POST /chat`，PR 2 的知识问答直接走 L4 知识端口，PR 3 才接工具注册与执行器。每个阶段可单独启动 API 和 Worker，可独立验证，无合并后补跑项。

## PR 1 · L3 轻内核、bridge 与通用对话

1. 在 `backend/src/nexa/l3_scenarios/kernel/{loop,budget,memory,hitl,validation}.py` 抽取受控步进、步数/模型与工具调用次数/token/耗时预算、最近 8 条消息（默认 4 轮）装配、审批中断与恢复、组合校验。预算在操作前检查，模型调用后按实际 usage 入账，超限作受控收口。场景各持私有状态。
2. 在 `contracts/run.py` 用标准库协议扩展 `ScenarioCheckpointPort`，表达每次 advance 独占的 deferred session 和 `take_batch`，保留现有 `stage_checkpoint`。LangGraph saver 类型只在 bridge 和 L6 内解释。在 `l6_adapters/checkpointer/deferred_postgres.py` 复用现有独立缓冲及读取连接。由 `l3_scenarios/langgraph_bridge.py` 给图注入本次 session，使用固定线程键 `{tenant_id}:{run_id}`；首次输入初始状态，恢复指定精确 `checkpoint_id`，有信号时传 `Command(resume=signal.payload)`。正常、审批中断、受控异常分别交回 `succeeded`、`wait_approval`、`failed` 的候选结果与对应 batch。L2 和仓储沿用 fenced transition 原子提交，提交成功后由 EventRelay 通知。
3. 在 `l3_scenarios/catalog/general_chat/` 落地私有状态、输入校验、历史消息窗口、L5 `chat-default` 调用和输出校验。通过构造函数只注入模型端口、checkpoint 端口和规格允许的预算/逻辑模型名。按规格固定 scene version `1`、manifest 及公开终态字段 `scene_id/answer/citations/partial`，其中引用为空数组。通过 `composition/wiring.py` 同时注册 `runtime_check` 和 `general_chat`，保留显式 registry 注入，模型未配置时保持既有应用可启动。

**独立专项门禁**（在 `backend/` 运行）

```sh
uv run pytest -rs tests/unit/test_nexa_scenario_kernel.py tests/unit/test_nexa_general_chat.py tests/unit/test_nexa_architecture_gates.py tests/integration/test_nexa_general_chat.py tests/integration/test_run_execution_engine.py
```

内核与场景单测及真 PG 集成覆盖预算逐项熔断、空答/超长、记忆裁剪、无知识依赖、实际 LangGraph 中断和精确恢复、同线程重试缓冲隔离。真 PG 经正式 API 创建 Run、真实 Procrastinate Worker 推进、SSE 读取一次终态并核对 DB checkpoint/event。用仓储回滚和旧 fencing 用例证明失败提交不会发布候选事件。新增文件为 `test_nexa_scenario_kernel.py`（含 bridge）、两个目录下的 `test_nexa_general_chat.py`。通过下文共同门禁后合入。

## PR 2 · L4 只读知识与知识问答

1. 在 `contracts/ports/knowledge.py` 兼容扩展现有 `search` 签名及文档查询，保持原参数默认和位置调用，新过滤与关联参数走关键字。L4 `l4_capabilities/knowledge/` 通过只读存储端口调用 `l6_adapters/knowledge/`。适配器复用 `rag_agent/rag/retrieval/search.py`、BM25、RRF 与 `rag_agent/knowledge/documents.py` 的读路径；同步 I/O 在线程池内获取并归还连接，驱动异常映射为领域异常。通过 L4 统一授权、控制过滤、模式映射和重排降级，复用一次 RRF，按类别或文档 ID 限定候选，避免全库取 top-k 后再筛导致合法结果丢失。配置重排时经 L5 `arerank` 并传 `run_id`。存量单 schema 只绑定到明确配置的租户和 KB，未映射的租户/KB 封闭拒绝。
2. 在 `l2_application/execution/run_service.py` 注入现有 `ControlStorePort`，从持久 Run 的 `(tenant_id, principal_id)` 在每次进入场景前读取当前 `PrincipalRecord`（包括恢复），填入 roles、scopes、allowed_kb_ids 及主体类型。主体不存在或非 active 时以既有 fenced transition 提交 failed，在 `run.failed` 事件中持久化稳定 `error_code=authorization_error`；基线 Run 行没有 error_code 列。读取失败时禁止调用场景，沿用仓储故障与队列恢复路径，区分故障和实际禁用。保留无 ControlStore 的已有调用方式，生产 API/Worker 均由 composition 注入。
3. 在知识服务中，空 `kb_ids` 仅从当前租户已配置、主体获准的 KB 选取候选；空可访问集合禁止查询。显式指定的 KB 有任一不在允许集合，或任一 X1 `authorize(ctx, "kb:read", "kb:<id>")` 拒绝，整个调用在打开底层读路径前失败。每次调用重判，文档枚举、标题解析和指定文档查询同样受限。测试主动提供另一租户的文档 ID 和错误索引版本，验证返回与审计均无越权内容。
4. 在 `l3_scenarios/catalog/knowledge_qa/` 迁移 `graphs/{rag_qa,adaptive,agentic}.py`、`nodes/`、`planning/`、证据、动作和私有状态。保留 standard/adaptive/agentic、out_of_scope、证据不足固定回复和事实/高风险校验，移除寒暄路由及回退。动作只通过新只读端口实现 dense/sparse/hybrid、文档列表、指定文档搜索和标题解析，规划、改写、生成、模型裁判、重排统一经 L5，传 `run_id` 验证逐尝试计量。沿用 PR 1 bridge 和 kernel，按规格冻结 `knowledge_qa:1` manifest，留存内部结果的 intent/mode，公开事件只投影 `scene_id/answer/citations/partial`。保留证据片段与引用编号对应关系。
5. 在 `composition/{wiring,container,settings}.py` 配置真实知识适配器、模型和 X1，给 API/Worker 同一场景版本和 manifest。API 注册无需预热检索，Worker 独立装配其知识依赖；普通对话和 `runtime_check` 不触发知识初始化。涉及作用域的配置由部署显式提供，禁止将未配置解释为全库授权。

**独立专项门禁**

```sh
uv run pytest -rs tests/unit/test_nexa_knowledge.py tests/unit/test_nexa_knowledge_qa.py tests/unit/test_run_service.py tests/unit/test_nexa_architecture_gates.py tests/integration/test_nexa_knowledge_qa.py tests/integration/test_nexa_general_chat.py tests/integration/test_run_execution_engine.py
```

新增 `test_nexa_knowledge.py`、两个目录下的 `test_nexa_knowledge_qa.py`。覆盖真实 RRF/过滤/文档读、三条知识路径、越界/证据不足/有效引用、重排受控降级和 X1 放行/拒绝。在入队后、Worker 执行前修改主体 scopes/KB 或禁用主体，在两次读之间修改真实 X1 策略；分别断言权限更新、受控失败和获准执行，拒绝时知识读取为零。对 L2 全目录做 AST 检查，并将实际知识图内部节点改名后经真实 Worker 推进，用相同 L2 核对 checkpoint、结果与公开 SSE。通过共同门禁后合入。

## PR 3 · 只读工具与旧聊天兼容

1. 在 `contracts/{tool,errors}.py` 补最小标准库类型/领域异常，在 `l4_capabilities/tools/` 实现 registry、executor 和两个内置 handler。注册校验名称、版本和同名重复，支持查询、列表和 OpenAI schema 投影。执行严格依次校验注册、read effect、输入 schema、X1，任一步失败 handler 调用为零。schema 校验选用现有锁文件中的 `jsonschema` 并在 `backend/{pyproject.toml,uv.lock}` 声明直接依赖，覆盖无 args_model 的公开注册接口；有 Pydantic v2 参数模型时再 strict 校验。第三方 schema 实现限于 L4。
2. 工具实时请求 X1 action `tool:execute:<name>`、resource 为显式 target 或 `tool:<name>`、attrs 固定为工具名/版本/effect/required_scopes/tenant。直接 scope 或 X1 显式策略授权均须经过 X1 判定，缺省拒绝和显式 deny 优先。按规格区分审计 denied/ok/error，经 composition 注入 AuditLogPort；审计只记录必要标识和拒绝原因。定义 `kb_search_passages`（query、可选 kb_ids/category/top_k 1..20）和 `kb_list_documents`（可选 category/title_keywords），均为 read、never、要求 `kb:read`。工具授权后，handler 仍由 PR 2 知识服务执行 KB 授权。通过 `composition/{wiring,container}.py` 注册，保持本期知识问答直接复用 L4 知识端口。
3. 在 `l1_interface/http/chat_compat.py` 实现纯规则路由与响应投影。在 `api/admin/{app.py,routers/chat.py}` 使用现有请求校验、Cookie、Origin/CSRF、并发限制和路由策略，保留 `/chat` 与 `/api/chat` 访问形态（核对部署代理与现有路由，直连路径如缺失则沿用同一受保护入口）。显式旧模型/Agent factory 注入仍走原 POST 分支，默认调用真实 `RunService.create_run`。category 去空白后优先，其次使用旧寒暄正则的同等规则，其余走知识场景。等待使用已提交 Run 状态和有界轮询，复用现有 EventStreamPort 读取失败事件码；`composition/settings.py` 配置默认 60 秒。断连取消兼容等待并释放请求信号量，Run 生命周期归 Worker。鉴权与可重试前置错误在启动 SSE 之前返回。
4. 默认仅发送 `meta` 和唯一 `done` / `error`，按规格对 answer/citations/partial、trace_id、latency_ms、错误 code/message/request_id 白名单投影。仅 Accept 包含 application/json 且不含 text/event-stream 时返回同步 JSON。验证 401/403/404/409/422/429（`Retry-After: 1`）/503/504，验证 SSE 超时仅出 error，终态失败映射受控错误，原 `/runs` 游标续传、心跳和去重回归。旧历史、用量、删除和 trace 的旧数据读取继续按原语义验收。会话 ID 双向兼容按负责人确认的下述边界实施。

**独立专项门禁**

```sh
uv run pytest -rs tests/unit/test_nexa_tools.py tests/unit/test_nexa_chat_compat.py tests/integration/test_nexa_tools.py tests/integration/test_nexa_chat_compat.py tests/integration/test_chat_*.py tests/unit/test_agent_*.py tests/unit/test_qa_branch_baseline.py tests/integration/test_runs_api_and_sse.py
```

新增两个目录下的 `test_nexa_tools.py` 与 `test_nexa_chat_compat.py`。工具单测以 spy 断言门禁顺序、参数与 handler 未调用，覆盖未注册、写 effect、缺项/错类型/额外字段、X1 deny/allow、处理异常及审计。真 PG 用真实 X1 策略先拒绝再放行、再撤销，验证审计行与调用结果；单独验证工具放行但 KB 越权仍失败。兼容集成使用默认新分支和真实 Worker，覆盖寒暄/知识/category 优先、双 Accept、两轮复用、历史会话入口、跨用户/租户拒绝、同会话 409、全局 429、断连和 timeout。同一构建用未改动的前端验证打开旧会话、发送、显示 done 答复、二次发送与重开会话；旧注入路径用存量套件回归。最终重跑 PR 1、PR 2 专项及共同门禁后才能关闭 Issue。

## 每个 PR 的共同门禁与真 PG 环境

- 从对应前置合入 SHA 建立基线，后端修改前跑 ruff、pytest，修改后从 `backend/` 运行 `uv run ruff check . && uv run ruff format --check . && uv run lint-imports && uv run pytest -rs`，从 `frontend/` 运行 `npm run lint && npm run typecheck && npm run build`。按项目约定用 `uv sync` 与 `npm ci` 准备依赖。基线若失败，在相同 PG 和配置复现并记录，修复并取到绿灯后合入。
- `DATABASE_URL` 指向隔离的测试 PostgreSQL，真实安装 pgvector，准备可创建临时库及安装扩展的测试账号，沿用 `tests/integration/conftest.py` 的 `temp_database_url`、`migrated_temp_db`、`kb_settings` 和 `ingest_test_*`，用现有迁移升到实际 Alembic head。验证真实 control/knowledge/runtime、Procrastinate 队列与 legacy 测试 schema。设置 `LANGSMITH_TRACING=false`。清理限于测试创建的临时库/schema。
- seed 真实租户、主体、会话、知识库授权/政策、文档和小型向量数据。复用 FakeEmbedder 产生与索引维度匹配的向量，模型通过真实 L5 + fake provider 或 LiteLLM `mock_response`，固定规划、生成与重排结果。SSE 流程走真实 HTTP 流、Worker、事务和游标，保留提交后的持久化检查。默认 marker 排除真实模型测试，无外部模型 API 或权重要求。
- 验收报告按 PR 的 HEAD 记录命令、退出码、PG 角色/扩展/迁移是否就绪、专项测试执行数、全量 passed/skipped/deselected 和具体原因。任一 AC 所依赖用例被缺 DSN、vector、建库权限或 fixture 条件跳过时，该 AC 门禁失败，修复环境后重跑。验证 `git diff --check`、前端/保护路径/旧 Agent 与存量旧回归无改动、API 与 Worker 都过架构门禁。
- 沿用 `backend/pyproject.toml` 的 import-linter 与 `test_nexa_architecture_gates.py`，按需补 L2 禁 LangGraph、L3/L4 禁旧包旁路的 AST 断言。核对 L3 无 L1/L2/L6/composition/写端口/外部驱动，L4 无 L6 与外部驱动，其他层沿用现有单向限制。根据根 `AGENTS.md` 保持 LF/CRLF、旧路径测试和真实库隔离。`.devflow/project.yaml` 保护 `migrations/`、`auth/`、`.github/`、`backend/src/rag_agent/infrastructure/db/`、`backend/src/rag_agent/identity/` 和 `backend/src/api/admin/routers/auth.py`，并对照实际 `backend/migrations/`。本计划不安排上述路径改动。

## AC 对照

| AC | 完成阶段 | 验收证据 |
|---|---|---|
| AC-1 | PR 2 | L2 全目录零 LangGraph 导入、零两场景节点名依赖；实际知识图改名后真实 Worker 照常提交候选终态与 checkpoint，客户端 SSE 成功且不含内部字段。 |
| AC-2 | PR 1 | AST 与 `knowledge=None` 装配，正式 POST /runs 与 SSE 得到非空答复、空引用，PG 中有一个已提交客户端成功终态。 |
| AC-3 | PR 2、PR 3 | 真实 L1 到 L6 下三条知识路径、证据不足、引用和拒绝/放行；旧 POST 的 SSE/JSON、协议错误、会话归属及未修改的旧 Agent 和 /chat 回归全过。 |
| AC-4 | 每个 PR | ruff 检查和格式、lint-imports、全量 pytest、前端 lint/typecheck/build、路径 diff 检查。 |
| AC-5 | PR 3 | 两个只读工具实际注册与调用，四道门禁按顺序停止，X1 策略放行/拒绝/撤销，真实审计和知识层权限均有断言。 |

## 负责人确认与合并风险

1. **旧会话互通。** `SessionService.ensure_session` 目前只读 `runtime.chat_sessions`，旧历史接口只读 legacy 会话和 `chat:v1:<session_id>`，前端会沿用 SSE 返回的 ID，重开时历史 404 会离开会话。建议保持旧历史接口读原数据，允许在旧 POST 边界对已验证归属的 legacy ID 按需建立同 ID 的 runtime 会话，验证删除后无法借 runtime 记录继续。新会话/新消息重新加载还有可见性缺口。若要求新 Run 在现有工作台重开后仍显示会话与新消息，建议批准最小兼容投影（优先保留旧数据读取，新数据通过 Run 只读投影），先确认是否允许扩展现有历史查询和删除边界，以及新 trace/用量的预期。若保留纯旧表读法，需要明确接受新会话重开缺口。默认不把 404 当作通过，负责人未定前不切默认 POST 或将 AC-3 标为完成。
2. **存量授权与发布。** 基线默认策略有管理员 `kb:read`，员工缺知识 scope，旧账号的 `allowed_kb_ids` 默认可为空，默认策略没有 `tool:execute:*` 规则。建议由部署方在切流前为应保留知识问答资格的存量账号配置 KB 白名单和当前 X1 策略，并为两个内置工具配置精确 action/resource，保留未授权主体的真实拒绝。请负责人确认授予的租户、角色/账号范围和配置责任人。若改为代码交付种子策略，需要另行批准保护路径与迁移；专项 fixture 有 allow 规则仅证明功能，不能作为部署资格已具备的证据。
3. **协议细节与执行风险。** 规格未单列同步 JSON 下 failed/cancelled/blocked_version 的逐状态 HTTP 映射，建议模型不可用用 503、已知权限拒绝用 403、版本阻断或取消用 409、其他受控模型/内部失败用通用 500，超时独立为 504。语言模型调用预算、子图 namespace 与 exact checkpoint、单份终态发布、候选过滤覆盖率作为专项回归。其余五项 Intake 决策按确认规格执行。
