# 模型配置随 CI/CD 发布

文档问答和知识图谱抽取均配置为 PackyAPI 的 `bailian` 分组下的 `qwen3.7-plus`。发布流程会验证内部 JSON、流式工具调用、流式回答和图谱抽取。预检通过并激活版本后，新配置才会在线上生效。

## 发布流程与配置归属

```text
修改 chat-config.json → PR/测试 → 合并 main → 构建并暂存镜像
→ 手动运行 Deploy selected release
→ 从所选后端镜像读取配置 + 从 Actions Secret 接收密钥
→ 临时容器检查模型 → 保存旧镜像及旧配置
→ 更新 API → 更新 Web → 健康检查 → 记录 release.json
→ 按保留规则清理旧的本项目本地镜像
```

| 内容 | 位置 |
| --- | --- |
| 问答与图谱模型 ID、接口根地址 | Git 中的 `deploy/single-host/chat-config.json`，随镜像固定 |
| 当前 PackyAPI 凭据 | 后端仓库 Actions Secret `KH_CHAT_API_KEY`，发布时分别注入 `AI_CHAT_API_KEY` 和 `KG_API_KEY` |
| 下发后的模型配置与密钥 | 服务器 `/opt/knowledge-hub/chat.env`，权限 600 |
| 镜像摘要、提交号、公开配置指纹 | 服务器 `/opt/knowledge-hub/release.json`，不含密钥 |
| 数据库、Embedding、图谱开关/预算、网站地址等既有配置 | 服务器 `runtime.env`，不纳入本次模型配置发布 |

`chat.env` 在 Compose 中位于 `runtime.env` 之后，覆盖其中旧的 `AI_CHAT_*` 和 `KG_API_KEY/KG_BASE_URL/KG_MODEL`。本次不改写 `runtime.env`；回滚恢复完整旧覆盖层。问答配置也作用于意图识别、改写和会话摘要；图谱模型使用独立 `KG_*` 字段。

图谱公开配置必须同时包含 `KG_BASE_URL` 和 `KG_MODEL`。本发布协议接收一份 PackyAPI 凭据，要求图谱与问答根地址完全相同，才在发布边界将凭据赋值给两个独立字段；应用运行时不回退借用问答密钥。旧版本配置没有图谱字段时维持旧发布行为。不同供应商/不同密钥需要另行扩展协议，不能直接改成第二个地址。

模型预检原有三次合成问答/工具/流式请求后，新增一次真实 KG JSON Mode 抽取，复用项目的严格解析器，并检查合成实体与关系。任一步失败都不切换服务。预检不读业务文档、不写图、不消费队列；会产生供应商调用费用。

已有发布器需从新 CI 镜像运行本文件的安装流程升级 `release_config.py`；安装器只接受已知旧文件摘要，保留备份并验证服务器 Compose。升级后仍由 `Deploy selected release` 完成实际配置切换。发布不会重放死信；存量缺失图谱需核对精确文档 ID 后单独补建并验收。

当前仍是“自动构建、手动触发发布”，不是合并立即上线。发布只接受已暂存的两个完整提交号。密钥通过 SSH stdin 发送，不能放到提交、镜像构建参数或 SSH 命令行中。上线后的明文密钥仅由 root 管理；之前的密钥会随受限备份保留，以便回滚。

## 1. 本地检查并提交

下面在本机 PowerShell、后端仓库执行。提交前检查工作区与差异。

```powershell
Set-Location E:\K-HUB\my-project\knowledge-hub-backend
git status --short --branch
git switch -c feat/versioned-chat-config
.\.venv\Scripts\python.exe -B -m unittest discover -s tests -p test_release_config.py -v
python deploy/single-host/check-compose.py
git diff --check
git diff
```

查看新文件后，仅暂存本次文件：

```powershell
git add .dockerignore .gitignore Dockerfile README.md .github/workflows/backend-ci.yml .github/workflows/release.yml deploy/single-host tests/test_release_config.py
git diff --cached --stat
git commit -m "Deploy versioned chat configuration with model preflight and rollback"
git push -u origin feat/versioned-chat-config
```

在 GitHub 创建面向 `main` 的 PR，等待 CI 通过后合并。当前工作流在 PR 和 `main` 上执行；任意功能分支单独 push 不会触发构建。合并后等待 `main` 的 Backend CI 成功，确认镜像已暂存。

## 2. 保存 PackyAPI 密钥

在后端仓库 GitHub 页面：

`Settings → Secrets and variables → Actions → Secrets → New repository secret`

- Name：`KH_CHAT_API_KEY`
- Secret：你在 PackyAPI 创建的 `bailian` 分组密钥。

这是首次接入新供应商的必要输入。不要贴到聊天、提交文件或构建日志。以后只轮换密钥时，更新此 Secret 后重新运行发布工作流即可；会强制重建 API，避免镜像未变化而继续使用旧密钥。

## 3. 首次升级服务器发布工具（只做一次）

旧 SSH 发布入口只支持 `activate <两个提交>`，无法接收模型配置协议。升级的是已有的部署执行器；后续日常模型更换由 CI/CD 完成。此步骤不会启动/重建业务容器，也不会修改运行中的模型、数据库或网站地址。

本机先登录：

```powershell
ssh root@SERVER_HOST
```

下面在服务器 Bash 执行。输入第 1 步成功暂存的后端 **40 位提交号**。代码从该提交对应的镜像提取，提取容器不会启动。

```bash
(
set -eu
cd /opt/knowledge-hub
read -rp '已通过CI的后端40位提交号: ' khub_backend_commit
khub_image=$(python3 - "$khub_backend_commit" <<'PY'
import json, re, sys
from pathlib import Path
commit = sys.argv[1]
assert re.fullmatch(r'[a-f0-9]{40}', commit), '需要40位提交号'
receipt = json.loads(Path('staged/backend.json').read_text())
assert receipt['commit'] == commit, '服务器暂存的后端提交不匹配'
image = receipt['image']
assert re.fullmatch(r'ghcr.io/mingan-x/(?:khub|knowledge-hub)-backend@sha256:[a-f0-9]{64}', image)
print(image)
PY
)
khub_tools_dir=$(mktemp -d /root/khub-release-tools.XXXXXX)
khub_tools_container=$(docker create --network none "$khub_image")
trap 'docker rm "$khub_tools_container" >/dev/null' EXIT
docker cp "$khub_tools_container:/app/deploy/." "$khub_tools_dir"
python3 "$khub_tools_dir/install-release-tools.py"
python3 "$khub_tools_dir/install-release-tools.py" --apply
)
```

首次脚本先检查已安装发布脚本的 SHA256 是否等于已核实的旧版本或本次版本；未知改动会停下，避免覆盖手工变更。仅为服务器现有 Compose 添加可选的 `chat.env`，保留其它配置；先验证，再备份到 `releases/tools-*`，最后安装新的发布入口。重复执行相同版本没有变更。备份或验证失败时不要继续触发发布。

这不是自动更新任意服务器脚本的入口；将来修改部署执行器本身仍需要运维审核升级。旧版本工作流的 `activate` 命令升级后会被明确拒绝。仅靠把文件提交到 Git，并不会替换已安装的 SSH 执行器。

## 4. 通过 Actions 发布

在服务器取得目前暂存的两个提交（不包含密钥）：

```bash
cd /opt/knowledge-hub
python3 - <<'PY'
import json
from pathlib import Path
for role in ('backend', 'frontend'):
    receipt = json.loads((Path('staged') / f'{role}.json').read_text())
    print(role, receipt['commit'])
PY
```

核对后到后端仓库：

`Actions → Deploy selected release → Run workflow → Branch: main`

填写 `backend_commit` 和 `frontend_commit` 为上面两个完整提交号。前端没有改动时可选已有暂存前端版本。

发布步骤会进行三次合成问答请求（非流式 JSON、流式工具调用、工具结果回传后的回答），配置 KG 时再做一次图谱 JSON 抽取。会产生少量模型调用费用；不会上传知识库文档、运行业务消费者或创建会话。预检使用所选镜像中的现有模型客户端和实际超时设置。测试失败会保留线上镜像与配置。

预检通过后会短暂重建 API 和 Web。Web 重建用于让其 Nginx 解析新 API 地址。两者健康且 Web 能访问 API 后才记录成功。健康检查不等同于完整业务验收，最后仍需在网站验证真实文档问答。

## 5. 验收

服务器执行：

```bash
cd /opt/knowledge-hub
docker compose --env-file .env --env-file release.env ps
docker compose --env-file .env --env-file release.env exec -T api \
  /app/.venv/bin/python -c "from app.core.config import settings as s; print(s.ai_chat_base_url, s.ai_chat_model); print(s.kg_base_url, s.kg_model)"
curl -fsS https://SERVER_HOST/api/health
python3 -m json.tool release.json
```

确认问答与图谱两行都显示 PackyAPI 地址和 `qwen3.7-plus`，健康接口返回 `status: ok`。不要输出 `chat.env` 或完整容器环境。再在内置浏览器复验《必看说明》的问答，确认工具检索、引用、逐段回答以及刷新后的会话记录。

## 6. 失败与恢复边界

- 预检失败：没有激活新配置；Actions 给出失败阶段、异常类型和可用的 HTTP 状态，不输出供应商原始响应或密钥。
- 切换失败：自动恢复此前镜像、`chat.env` 和发布记录，再重建 API/Web。第一次迁移回滚会移除新增 overlay，让旧 `runtime.env` 生效。
- 自动回滚也失败，或进程被强制杀死：保留 `.pending-release.json`，拒绝下一次发布。排除服务健康问题后，服务器执行 `python3 /opt/knowledge-hub/activate.py --recover`，恢复同一份已保存快照。这是事故恢复命令，不是日常发布方式。
- 快照只覆盖镜像和问答配置，不包含数据库迁移回滚，也不保证外部供应商持续可用。旧密钥若已被供应商撤销，恢复旧配置也不能恢复其调用能力。
- 现有暂存文件每个组件只保留最近一个待发布提交。工作流会拒绝提交与暂存回执不匹配的发布；本次没有扩展为任意历史版本选择器。
- 单机脚本使用文件锁串行化发布；主机断电/进程强杀后的恢复依靠持久化日志和明确的恢复命令，不宣称跨文件完全原子或高可用无停机。

## 7. 发布后的镜像保留规则

成功激活版本后，流水线执行本项目镜像清理。处理以下运行镜像仓库，并兼容上一发布命名空间的回滚镜像：

- `ghcr.io/mingan-x/khub-backend`
- `ghcr.io/mingan-x/khub-frontend`

保护当前版、`release.json` 中 `previous_snapshot` 对应的上一版、两份暂存回执里的版本、所有运行中或已停止容器引用的镜像，以及创建未满24小时的镜像。没有仓库信息的悬空镜像、拥有其它仓库标签的镜像也跳过。只删除满足全部条件的旧镜像，不使用 `prune -a` 或强制删除。

暂存脚本在拉取镜像之前取得与发布相同的文件锁，避免镜像已下载但回执尚未写入时被清理。首次启用本规则，需要用第3步安装器同时更新 `stage-image.py`、`release_config.py` 和新增的 `image_retention.py`；仅更新发布脚本而不升级暂存脚本会缺少这一并发保护。安装器保留上一个已核实版本的摘要白名单。

清理失败只在Actions输出警告，不回滚已经成功的发布；当前结果写到服务器 `image-retention.json`。清理失败/缺少记录/未完成发布时优先保留镜像。回滚本身不触发清理。

预览候选镜像（不删除）可在服务器运行：

```bash
python3 /opt/knowledge-hub/image_retention.py
```

不会删除GHCR中的镜像、数据库存储卷、构建缓存或OpenResty/数据库等其它服务镜像。历史版本清单仍保留，但被清理的更早本地镜像需要从GHCR重新拉取才能恢复；这不等于扩展了现有流水线的历史版本选择能力。

## 本地与CI验证范围

`tests/test_release_config.py` 覆盖版本匹配、配置白名单、密钥输入、预检失败、首次/后续回滚、回滚失败恢复及真实模型客户端的受控 HTTP/SSE 协议测试。`check-compose.py` 用临时目录中的合成配置验证覆盖顺序，无需启动 Docker 容器。

`tests/test_image_retention.py` 使用合成Docker清单测试上述保留规则、缺失元数据、同一镜像多个引用、删除前新容器引用和删除失败场景，不执行真实Docker删除。

本机 Docker 引擎不可用时，不把静态测试称作镜像运行成功。Linux Docker 构建和完整测试仍由 CI 执行；新 PackyAPI 密钥、真实模型预检和网页验收在实际发布时验证。
