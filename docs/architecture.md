# 系统架构

后端由 HTTP 接口、业务服务、数据访问和异步知识加工组成。API 的授权判断以当前用户、角色、操作权限及文档可见范围为依据。

```mermaid
flowchart LR
  Web[Web 工作台] --> API[FastAPI]
  API --> Services[业务服务与权限校验]
  Services --> PG[(PostgreSQL)]
  Services --> Mongo[(MongoDB 正文)]
  Services --> S3[(S3 文件)]
  Services --> MQ[RabbitMQ]
  MQ --> Pipeline[分块与知识加工]
  Pipeline --> ES[(Elasticsearch)]
  Pipeline --> Graph[(Neo4j)]
  Services --> Agent[Agent 检索与回答]
  Agent --> ES
  Agent --> Graph
  Agent --> Models[模型与公开搜索]
```

## 代码组织

| 目录 | 职责 |
| --- | --- |
| `app/api` | HTTP 路由、身份与操作权限入口 |
| `app/schemas` | 请求、响应和字段校验 |
| `app/services` | 文档、审核、协作、会话与检索编排 |
| `app/models` / `app/repositories` | 关系模型与正文访问 |
| `app/pipeline` / `app/mq` | 消息契约、消费者、分块与派生索引 |
| `app/core` | 配置、数据库连接、认证与模型客户端 |
| `app/evaluation` / `app/observability` | 离线评测与运行追踪 |
| `app/scripts` | 显式初始化、迁移和恢复命令 |

## 文档发布

上传文件存入 S3 兼容存储，正文存入 MongoDB，文档元数据和审核状态存入 PostgreSQL。审核发布后通过消息任务更新全文、向量和图谱索引。消费者对源版本进行复核；消息入队不代表索引已完成。

正文改写和版本恢复使用操作记录及版本校验。PostgreSQL 与 MongoDB 之间不构成原子事务；未完成操作通过 `recover_revision` 检查和恢复。只改变已发布文档可见范围时不重新解析正文或计算向量。

## 问答与证据

问题经意图识别进入知识库、图谱或公开搜索工具。检索结果经过源文权限、版本与正文复核，再参与重排和回答。流式接口传递消息分段、执行过程和引用；会话成功后按问答对保存，失败不留下半轮记录。取消、超时和预算均有显式边界。

Redis 提供短期上下文窗口，PostgreSQL 保存完整会话历史。可选 Mem0 用于长期记忆，按用户和代际隔离。Langfuse 启用时记录模型与工具内容并遮蔽凭据。

## 一致性与运行边界

- PostgreSQL 是元数据、授权与发布状态的事实来源；Elasticsearch 和 Neo4j 是派生数据。
- 图写入事务只覆盖单篇文档的 Neo4j 变更，不提供跨存储事务。
- 站内通知独立提交；投递失败不回滚已完成的互动。
- 发布由镜像摘要、提交号及持久化日志约束；回滚不撤销数据库结构升级。
