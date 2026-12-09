# 本地使用自部署记忆与追踪服务

本机运行应用和业务基础服务，Mem0 与 Langfuse 经 SSH 隧道连接自有服务器。业务数据库、文件、搜索索引和消息队列仍指向本机。

## 启动隧道

先配置能访问服务器的 SSH 身份与可信主机记录，在仓库根目录运行：

```powershell
./scripts/dev-services.ps1 -Server YOUR_SERVER -User YOUR_SSH_USER
```

终端保持打开。脚本只绑定本机回环地址：Mem0 为 `http://127.0.0.1:18888`，Langfuse 为 `http://127.0.0.1:18300`。断开隧道后这两个服务无法从本机访问，服务器本身继续运行。不要关闭主机密钥校验或把管理端口开放到公网。

## 本地配置

`.env` 不进入 Git，开发凭据单独保存。配置形态如下：

```dotenv
MEM0_ENABLED=true
MEM0_PROVIDER=selfhosted
MEM0_HOST=http://127.0.0.1:18888
MEM0_NAMESPACE=dev-lenovo
MEM0_API_KEY=<development-key>
LANGFUSE_ENABLED=true
LANGFUSE_BASE_URL=http://127.0.0.1:18300
LANGFUSE_ENVIRONMENT=development
LANGFUSE_PUBLIC_KEY=<development-project-public-key>
LANGFUSE_SECRET_KEY=<development-project-secret-key>
```

Langfuse 使用独立的 `Knowledge Hub Development` 项目和项目级凭据。开发权限不适用于线上项目。当前实例的 v4 `events_only` 模式通过 OpenTelemetry 接收数据；验收读回使用 `/api/public/v2/observations`，旧 traces 查询接口在此模式下不可用。

## Mem0 环境范围

所有正常新增、检索和清理都使用环境、业务用户以及 scope UUID。环境前缀同时加入 `user_id` 和 `run_id`，返回的 `kh_environment` 元数据必须与配置匹配；删除前验证整页记录，发现混入其他范围时不执行任何删除。

空 `MEM0_NAMESPACE` 保持原标识，兼容已有线上记忆。通过本机隧道连接时必须指定非空值。命名范围应稳定：更换后会切换可见记忆空间，旧远程记忆不会自动迁移或删除。不要复制线上 scope 数据到开发库。

这属于应用层隔离，独立 API Key 便于撤销和审计，但不等同于独立数据库权限。不要绕过客户端过滤、调用全局 reset 或批量管理接口。自部署仍消耗模型、Embedding 和服务器资源。

## 验证与边界

```sh
uv sync --locked
uv run --locked python -B -m unittest discover -s tests
```

新增回归覆盖固定隧道地址、命名范围校验、同一用户和 scope 的跨环境检索、删除隔离，以及旧格式兼容。真实连接验收使用限定合成资料，结束后清理记忆，仅保留开发项目中的合成追踪。

本地业务数据库尚未初始化时，平台连接测试可以独立完成；这不代表整套本机应用已经启动。首次准备本地数据库仍按开发指南执行。
