# 测试与评测

## 自动化回归

```sh
uv run --locked python -B -m unittest discover -s tests
python deploy/single-host/check-compose.py
python deploy/single-host/services/check_config.py
```

测试覆盖认证与权限、文档与审核、分块和索引契约、检索预算、来源校验、会话事务、记忆隔离、图谱证据、协作、发布恢复和镜像保留规则。供应商与存储边界使用受控对象，不能将这些测试等同于生产环境的外部服务验收。

CI 构建后端镜像和固定版本的配套服务镜像，并在禁用网络的后端测试容器中运行回归。

## 离线评测

```sh
python -m app.evaluation --filter routing
python -m app.evaluation --dataset /path/to/dataset.json --token-file /path/to/token-file --run
```

第一条只列出执行计划。实际执行需有效身份；知识库用例必须提供与当前可见资料一致的 manifest。默认九题数据集用于定义回归场景，不能在缺失对应资料时直接运行。

`--judge` 启用有调用上限的模型评分，`--publish` 发布已保存的合成报告。评测不写业务会话；模型调用与报告发布分别显式执行。默认输出位于 `tmp/evaluations`，不得将 Token、生产原文或未脱敏报告提交到仓库。

## 部署验收

新版本应验证健康接口、身份认证、文档读取、权限拒绝、搜索、图谱和流式问答。对修改的链路补做针对性验证。外部模型质量、压力容量、供应商可用性和跨存储故障恢复分别记录。
