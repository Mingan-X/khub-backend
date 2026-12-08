# 开发与数据维护

## 配置

复制 `.env.example` 为 `.env` 后，按本机环境设置基础服务连接。开发 Compose 中的预设凭据只适用于受控本地环境，不能直接用于公网部署。

回答、图谱抽取、Embedding、重排、解析和公开搜索分别使用自己的配置组。填写凭据时同时确认供应商地址、模型、向量维度及开关；更换 Embedding 模型需评估现有索引空间。

`.env`、运行配置、凭据文件、验证输出和服务数据均由 Git 忽略。生产部署使用 `deploy/single-host` 的配置分层。

## 数据初始化与迁移

`python -m app.scripts.create_tables` 只处理空数据库，在已有表时拒绝执行。管理员通过 `python -m app.scripts.manage_auth --help` 查看管理操作，密码不写入提交或命令历史。

`app/scripts/migrate_v*.py` 是既有数据库的版本化迁移，编号属于持久化协议。升级前备份、检查目标版本和命令帮助；不要按文件名盲目重复执行全部迁移。应用正常启动验证结构，不代替显式迁移。

## 维护命令

```sh
python -m app.scripts.recover_revision
python -m app.scripts.backfill_search_v10
python -m app.evaluation --filter routing
```

上述入口默认检查或显示计划。恢复正文、回填索引及运行模型需要相应显式参数。先阅读帮助并限定操作范围；回填报告写入忽略的 `tmp/maintenance`。

## 开发流程

功能变更提交到分支，通过必要的单元测试和契约验证后合并 `main`。依赖变更同时更新清单和锁文件。主分支构建镜像并暂存，人工选择已暂存的提交触发发布。
