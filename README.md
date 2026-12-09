# Knowledge Hub · Python Backend

面向企业文档的知识管理与智能问答服务。覆盖文档审核发布、全文与向量检索、知识图谱、带来源引用的 Agent 问答，以及用户、团队和权限管理。

## 核心能力

- **文档管理**：上传与解析、Markdown 正文、分类、审核、可见范围、版本恢复、匿名分享。
- **知识加工**：RabbitMQ 异步任务驱动分块、Embedding、Elasticsearch 索引和 Neo4j 图谱构建。
- **检索与问答**：全文和向量混合检索、重排、来源权限复核、图谱证据、按需公开搜索、流式响应。
- **会话与协作**：会话历史、短期上下文、可选长期记忆、点赞收藏、评论和站内通知。
- **工程支持**：内容追踪、离线评测、自动化测试、容器构建、按镜像摘要发布及失败恢复。

## 技术组成

| 职责 | 实现 |
| --- | --- |
| HTTP API 与校验 | Python 3.13、FastAPI、Pydantic |
| 关系数据 | PostgreSQL、SQLAlchemy、asyncpg |
| 正文与对象 | MongoDB、S3 兼容对象存储 |
| 搜索与图谱 | Elasticsearch、Neo4j |
| 缓存与消息 | Redis、RabbitMQ |
| 模型与工具 | LangChain、独立配置的回答 / Embedding / 重排 / 图谱客户端 |
| 记忆与追踪 | 可选 Mem0、Langfuse |

依赖的准确版本以 `pyproject.toml` 和 `uv.lock` 为准。

## 本地运行

准备 Python 3.13、uv 和 Docker Compose。在仓库根目录执行：

```sh
uv sync --locked
```

将 `.env.example` 复制为 `.env`，填写本机基础服务地址与所需供应商配置。配置说明见 [开发指南](docs/development.md)。本地 `docker-compose.yml` 提供开发用基础设施；启动服务会创建本地持久化数据。

```sh
docker compose up -d
```

首次使用空数据库时，显式初始化结构和管理员。已有数据库应使用对应迁移，不能重复执行空库初始化。

```sh
uv run --locked python -m app.scripts.create_tables
uv run --locked python -m app.scripts.manage_auth --help
uv run --locked uvicorn app.main:app --host 127.0.0.1 --port 8000
```

健康检查：`GET /health`。API 文档：`/docs`。前端通过 `/api` 代理访问后端；应用自身路由不包含 `/api` 前缀。

## 验证与部署

```sh
uv run --locked python -B -m unittest discover -s tests
python deploy/single-host/check-compose.py
python deploy/single-host/services/check_config.py
```

- [系统架构与数据流](docs/architecture.md)
- [开发与数据维护](docs/development.md)
- [测试与评测](docs/testing.md)
- [本地连接自部署记忆与追踪](docs/remote-dev-services.md)
- [单机部署与发布](deploy/single-host/README.md)
- [记忆和追踪服务部署](deploy/single-host/services/README.md)

## 当前边界

跨 PostgreSQL、MongoDB 和派生索引的操作不具备统一分布式事务；系统通过操作记录、快照复核和显式恢复控制一致性。通知采用 best-effort 投递。当前部署为单机，自动化测试和功能验收不构成高可用、容量或模型回答准确率保证。

[验证记录](docs/verification.md)
