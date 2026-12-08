# 基础环境：Python 3.13，使用精简的 Debian Bookworm 镜像
FROM python:3.13-slim-bookworm

# 从 Astral 提供的镜像中复制 uv，版本沿用本机已有版本
COPY --from=ghcr.io/astral-sh/uv:0.10.8 /uv /usr/local/bin/uv

# 不生成 Python 字节码缓存；日志及时输出；
# 使用基础镜像的 Python，不由 uv 另外下载解释器
ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    UV_PYTHON_DOWNLOADS=never

# 后续操作在容器内的 /app 目录进行
WORKDIR /app

# 先复制依赖声明和锁文件
COPY pyproject.toml uv.lock ./

# 按锁文件安装运行依赖，虚拟环境建立在 /app/.venv
RUN uv sync --locked --no-dev --no-install-project --no-cache

# 再复制业务代码
COPY app ./app

# 公开生产配置与探测脚本随镜像版本固定；密钥仅在发布时注入。
COPY deploy/single-host /app/deploy

# 创建普通用户，并让应用以该身份运行
RUN useradd --create-home --uid 10001 appuser
USER appuser

# 记录应用使用的容器端口
EXPOSE 8000

# 容器启动时，运行一个 Uvicorn 服务进程
CMD ["/app/.venv/bin/uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "8000", "--workers", "1"]
