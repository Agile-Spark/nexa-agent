# Docker 部署

用 `docker compose` 一次拉起完整系统。本机开发流程见 [开发指南](development.md)；打包镜像、发布、升级、回滚与备份见 [发布文档](../payload/RELEASE.md)。

## 组成

| 服务 | 镜像 | 说明 |
|---|---|---|
| `db` | `pgvector/pgvector:pg17` | PostgreSQL + pgvector，数据在命名卷 `pgdata`；首次初始化时执行 `payload/docker/db-init/01-vector.sql` 安装 `vector` 扩展（应用本身只检查不创建） |
| `backend` | `backend/Dockerfile` | FastAPI 管理后台；入库 worker 仍由 API 按需拉起（同一镜像、同一容器内的子进程，全局仅 1 个） |
| `runtime-worker` | 与 `backend` 相同 | API 就绪后运行 `python -m entrypoints.worker`，消费 `/chat` 和 `/runs` 入队的 Run |
| `web` | `frontend/Dockerfile` | nginx 托管前端静态资源，并把 `/api/` 反代到 `backend:8000`（SSE 已关闭缓冲） |

对外只暴露 `web`（默认 `8080`）；`backend` 仅绑定 `127.0.0.1:8000` 方便调试；`db` 默认不暴露。

文件：

```
payload/docker/
├── docker-compose.yml
├── .env.example          # 复制为 payload/docker/.env（已被 git 忽略）
└── db-init/01-vector.sql
backend/Dockerfile · backend/.dockerignore
frontend/Dockerfile · frontend/nginx.conf · frontend/.dockerignore
```

## 部署步骤

在仓库根执行：

```bash
# 1. 配置：至少修改 POSTGRES_PASSWORD、RAG_KB_NAME，并填入所用模型的密钥
cp payload/docker/.env.example payload/docker/.env

# 2. 模型接入配置（chat / rerank）：沿用 model_config.yaml 的写法，密钥用 os.environ/NAME 引用，值写在 payload/docker/.env
cp backend/model_config.example.yaml backend/model_config.yaml

# 3. BGE-M3 权重放到 models/BAAI/bge-m3（容器只读挂载，运行时不联网下载，做法见开发指南 3.3）
# 4. 数据目录
mkdir -p data
```

首次部署在仓库根构建目标版本镜像，并单独启动数据库。已有部署按 [升级流程](../payload/RELEASE.md#7-升级) 先停掉旧版 API 和写入任务、备份，再执行预迁移。

```bash
docker compose --env-file payload/docker/.env -f payload/docker/docker-compose.yml build backend web
docker compose --env-file payload/docker/.env -f payload/docker/docker-compose.yml up -d --wait db
docker compose --env-file payload/docker/.env -f payload/docker/docker-compose.yml run --rm --no-deps -T \
  -v "$PWD/backend/alembic.ini:/app/alembic.ini:ro" \
  -v "$PWD/backend/migrations:/app/migrations:ro" \
  backend sh -ec 'alembic -c /app/alembic.ini upgrade head && python -m entrypoints.cli verify-db-baseline'
```

临时容器使用目标版本的后端镜像、Compose 网络和服务配置中的 `DATABASE_URL`。挂载的 Alembic 配置及脚本须来自同一版本。已有数据库须已安装 `vector`。只有迁移和基线校验都成功后，才继续启动服务。

```bash
docker compose --env-file payload/docker/.env -f payload/docker/docker-compose.yml up -d --no-build
docker compose --env-file payload/docker/.env -f payload/docker/docker-compose.yml exec backend python -m rag_agent.identity
```

API 和 `runtime-worker` 共用数据库、模型配置和 `RAG_CHAT_MODEL`。启用知识问答时，须在同一份 `.env` 设置 `NEXA_KNOWLEDGE_TENANT_ID`、`NEXA_KNOWLEDGE_KB_ID`、`NEXA_KNOWLEDGE_SCHEMA`，并在切流前为有资格的账号配置 KB 白名单与 X1 权限。

首位管理员只需在首次部署初始化。打开 <http://localhost:8080> 登录。当前 Compose 对外是 HTTP；正式试点需在受信入口终止 TLS，并限制直接访问后端。

常用命令：

```bash
docker compose -f payload/docker/docker-compose.yml ps
docker compose -f payload/docker/docker-compose.yml down            # 停止，保留数据库卷
docker compose -f payload/docker/docker-compose.yml down -v         # 连数据库卷一起删（会清空知识库，谨慎）
docker compose -f payload/docker/docker-compose.yml up -d --build backend runtime-worker   # 重建已完成预迁移的后端及 Run 消费者
```

## 挂载与路径

| 宿主机 | 容器内 | 说明 |
|---|---|---|
| `data/`（`DATA_DIR`） | `/data` | 上传的 PDF 在 `/data/uploads`，容器以 root 运行，不用处理权限 |
| `models/`（`MODELS_DIR`） | `/models`（只读） | 需要有 `BAAI/bge-m3` |
| `backend/model_config.yaml`（`MODEL_CONFIG_FILE`） | `/app/model_config.yaml`（只读） | 文件必须存在，否则 `/chat` 返回 503；旧版 compose 在文件缺失时会建出同名空目录，需先删掉 |
| 命名卷 `pgdata` | `/var/lib/postgresql/data` | 数据库 |

`DATABASE_URL`、`RAG_DATA_DIR`、`RAG_MODEL_CACHE`、`RAG_MODEL_CONFIG` 由 compose 固定为容器内路径，`payload/docker/.env` 里同名变量不生效。其余 `RAG_*`、供应商密钥、`LANGSMITH_*` 都在 `payload/docker/.env` 里配置，含义见 [backend/README.md](../backend/README.md)。

## 说明与注意

- **torch 默认装 CPU 版**：`backend/Dockerfile` 通过 `TORCH_BACKEND=cpu`（构建参数）避免拉取 nvidia-* 依赖，镜像小几个 GB。要 GPU 时在 `payload/docker/.env` 设 `TORCH_BACKEND=auto`（或 `cu128` 等）重新构建，并自行配置 NVIDIA container runtime；`RAG_EMBED_DEVICE` 容器内默认 `cpu`（没有 MPS）。
- **内存**：API 与入库 worker 各加载一份 BGE-M3，建议 8 GB 以上。
- **迁移并复用已有数据库**：compose 内的库是全新的。想沿用外部 PostgreSQL，可去掉 `db` 服务与 `backend` 对它的依赖，把共享的 `backend.environment.DATABASE_URL` 改成外部连接串（库需自行安装 `vector` 扩展）。
- **HTTPS / 域名**：`web` 只提供 HTTP，生产环境请在前面再放一层反向代理或负载均衡终结 TLS。
- **安全**：`payload/docker/.env`、`backend/model_config.yaml` 含密钥，已被 `.gitignore` 忽略，不要提交；镜像构建时它们也被 `.dockerignore` 排除。
- 镜像尚未在真实 Docker 守护进程上完整构建验证过（编写时本机 Docker daemon 未运行）：`docker compose config` 解析通过，torch CPU 依赖解析已用 `uv pip install --dry-run` 验证。首次构建如遇问题请反馈。
