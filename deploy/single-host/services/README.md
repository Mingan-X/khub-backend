# 自部署 Mem0 与 Langfuse

本目录是固定版本的服务部署包，随通过CI的后端镜像交付。运行位置为现有服务器；复用现有PostgreSQL和RustFS，新增独立Langfuse Redis和ClickHouse。两个平台从空数据开始，云端旧数据和知识库既有数据均保留；不配置Langfuse追踪删除或到期任务。

服务版本和源码由 `images.lock.json`、`Mem0.Dockerfile`、`requirements.lock` 固定。Mem0使用官方API和Dashboard，源码commit为cae3d8cda89437863e047a311688d7f44cceef60，mem0ai Python包2.2.1；Langfuse4.93.0，ClickHouse25.12对应固定digest。Python依赖隔离在Mem0镜像内，不安装到知识库后端环境。

## 发布顺序

1. 提交代码，CI构建并验证Mem0镜像、知识库后端和测试；合并main后暂存后端。
2. 用单机README中的安装器升级受限发布工具。这次安装器还包含prepare_services.py、image_retention.py以及共享发布锁的stage-image.py。
3. GitHub Actions运行 **Prepare self-hosted services**，填写已暂存的后端40位提交。
4. 工作流通过受限SSH命令启动服务准备脚本：从该后端镜像提取本目录、生成私密凭据、备份knowledge_hub、创建独立数据库/角色及S3桶策略、构建Mem0并启动6个服务。构建发生在服务器，由Actions发起；不在人工SSH会话中随意安装最新代码。
5. 服务健康后，运行 **Deploy selected release**，选择后端/前端提交。该步骤检查新平台的认证、为本地记忆创建独立登记表、验证问答模型，再切换应用配置。镜像与应用配置按既有方式可回滚。

准备工作流不切换知识库端点；遇到错误会停止并保留现场及私密凭据供重试，不能用down -v清空。独立平台数据库迁移不支持通过回滚应用镜像自动撤销。平台升级应先备份数据库/对象存储并另行评审。

## 存储和账号

- PostgreSQL新增mem0_memory、mem0_app（khub_mem0账号）和langfuse（khub_langfuse账号）。各库撤销PUBLIC连接权限；不把现有khub超级用户凭据交给新服务。现有超级用户权限不在本次中降级。
- RustFS新增私有khub-langfuse桶与同名专用账号，只授予该桶的数据操作权限。通过官方RustFS CLI固定digest初始化。原knowledge-hub桶保持原配置。
- Mem0请求使用独立X-API-Key。API用户/会话范围由知识库后端校验；官方管理API不对网站普通用户暴露。
- Mem0记忆范围在kh_ai_memory_scope_local中登记；原kh_ai_memory_scope与云端待清理记录保持原样。回滚到cloud恢复原范围；切换不等于删除云端数据。
- 部署凭据保存于 `/opt/knowledge-hub/services/credentials.json`，root专用600权限。应用所需三项密钥保存于同目录app-secrets.json，发布时注入chat.env，不进入Git或镜像。
- Mem0长期记忆按原项目保守清理语义：先关闭代际阻止读取，按已验证ID删除，异步写入/超时存在时不把pending伪装成cleaned。

## 管理页面

本机 PowerShell建立隧道并保持窗口打开：

```powershell
ssh -N -o ExitOnForwardFailure=yes -L 127.0.0.1:18300:127.0.0.1:18300 -L 127.0.0.1:18301:127.0.0.1:18301 -L 127.0.0.1:18888:127.0.0.1:18888 -L 127.0.0.1:19000:127.0.0.1:19000 root@SERVER_HOST
```

- Langfuse：`http://127.0.0.1:18300`
- Mem0管理界面：`http://127.0.0.1:18301`
- 两者管理员邮箱均为 `admin@knowledge-hub.example.com`；密码为随机生成的不同密码。

密码仅在你自己的服务器终端读取，不贴到聊天：

```bash
python3 - <<'PY'
import json
from pathlib import Path
v=json.loads(Path('/opt/knowledge-hub/services/credentials.json').read_text())
print('Mem0 password:',v['MEM0_ADMIN_PASSWORD'])
print('Langfuse password:',v['LANGFUSE_ADMIN_PASSWORD'])
PY
```

服务器没有开放这些管理端口到公网。Langfuse媒体签名地址使用回环19000，因此查看附件需保留该转发；当前部署以文本追踪为主，媒体/CORS和批量导出不作为已验证能力，批量导出暂关闭。

## 运行与验证

`/opt/knowledge-hub/services/active.json`记录当前部署目录。在服务器中用该目录的compose.yml与.env执行 `docker compose --project-name khub-services ... ps`/logs。不要输出.env、mem0.env或完整环境。

验收：Mem0真实add/search、另一个用户不可读取、关闭范围后不再召回；Langfuse收到知识库trace并展示模型/工具调用；服务重启后数据保留；网页问答、引用和会话保存继续正常。当前6服务容器内存上限总计约9GiB，需结合既有服务观察实际峰值，不能把上限当作当前占用或稳定运行保证。

容器日志配置10MB×3轮转，仅限容器stdout/stderr。没有添加Langfuse追踪数据清理、对象过期或ClickHouse业务TTL。未来空间管理按用户需求另行配置。
