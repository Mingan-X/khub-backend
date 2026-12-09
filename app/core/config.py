from pydantic_settings import BaseSettings, SettingsConfigDict
from pydantic import Field, SecretStr, field_validator, model_validator
from urllib.parse import urlsplit
from typing import Literal


class Settings(BaseSettings):
    app_name: str = "Knowledge Hub Backend"
    debug: bool = False
    cors_allowed_origins: list[str] = Field(default_factory=lambda: ["http://localhost:5173", "http://127.0.0.1:5173"], max_length=32)
    """精确浏览器来源白名单，环境变量为JSON数组；空列表禁用跨域。"""
    graph_overview_evidence_limit: int = Field(default=20000, ge=1, le=20000)
    """全景每类提及/关系证据上限；超限503，不以不完整结果计算统计。"""
    graph_overview_node_limit: int = Field(default=5000, ge=1, le=5000)
    graph_overview_edge_limit: int = Field(default=10000, ge=1, le=10000)

    @field_validator("cors_allowed_origins")
    @classmethod
    def validate_cors_origins(cls, values):
        """规范化纯Origin；拒绝通配符、路径、凭据及模糊匹配。"""
        origins = []
        for value in values:
            parts = urlsplit(value)
            if (parts.scheme not in {"http", "https"} or not parts.hostname
                    or parts.username is not None or parts.password is not None
                    or parts.path or "?" in value or "#" in value
                    or any(char.isspace() or char in "*\\\\<>%" for char in value)):
                raise ValueError("CORS来源必须是明确的HTTP(S) scheme/host/port")
            port = parts.port
            if port is not None and not 1 <= port <= 65535:
                raise ValueError("CORS端口超出范围")
            host = parts.hostname.lower()
            if ":" in host:
                host = "[" + host + "]"
            standard = 80 if parts.scheme == "http" else 443
            origin = parts.scheme + "://" + host + (":" + str(port) if port and port != standard else "")
            if origin not in origins:
                origins.append(origin)
        return origins
    document_require_approval: bool = True
    """默认发布需审；false 允许直接发布，显式提审仍需审核决策。"""

    jwt_secret: SecretStr | None = None
    """仅本机持久化的强密钥；TokenCodec 在启动时拒绝缺失或明显弱密钥。"""
    jwt_issuer: str = Field(default="knowledge-hub", min_length=1)
    jwt_audience: str = Field(default="knowledge-hub-api", min_length=1)
    jwt_access_seconds: int = Field(default=7200, ge=60, le=7200)
    jwt_session_seconds: int = Field(default=604800, ge=60, le=604800)
    password_hash_concurrency: int = Field(default=2, ge=1, le=8)
    """单进程同时执行的密码计算上限；不等同于多进程总资源预算。"""

    require_email_verification: bool = False
    redis_enabled: bool = True
    redis_host: str = "127.0.0.1"
    redis_port: int = Field(default=6379, ge=1, le=65535)
    redis_db: int = Field(default=0, ge=0, le=15)
    redis_password: SecretStr | None = None
    redis_ssl: bool = False
    redis_namespace: str = Field(default="khub-auth", pattern=r"^[a-zA-Z0-9_-]{1,80}$")
    redis_timeout_seconds: float = Field(default=5, gt=0, le=30)
    smtp_enabled: bool = True
    smtp_host: str = "127.0.0.1"
    smtp_port: int = Field(default=1025, ge=1, le=65535)
    smtp_username: str | None = None
    smtp_password: SecretStr | None = None
    smtp_use_tls: bool = False
    smtp_start_tls: bool = False
    smtp_from: str = "Knowledge Hub <noreply@knowledge-hub.local>"
    smtp_timeout_seconds: float = Field(default=30, gt=0, le=120)
    smtp_concurrency: int = Field(default=2, ge=1, le=8)
    app_public_url: str = "http://127.0.0.1:8000"
    activation_ttl_seconds: int = Field(default=86400, ge=60, le=86400)
    reset_code_ttl_seconds: int = Field(default=600, ge=60, le=600)
    email_cooldown_seconds: int = Field(default=60, ge=1, le=600)
    reset_code_max_attempts: int = Field(default=5, ge=1, le=10)

    @field_validator("smtp_username", mode="before")
    @classmethod
    def empty_smtp_username(cls, value):
        """示例文件留空表示不认证，本机Mailpit不会尝试空用户名AUTH。"""
        return None if isinstance(value, str) and not value.strip() else value

    @model_validator(mode="after")
    def validate_mail_settings(self):
        """TLS和STARTTLS不能同时选择；本机开发之外要求显式加密。"""
        if self.smtp_use_tls and self.smtp_start_tls:
            raise ValueError("SMTP TLS与STARTTLS不能同时开启")
        if self.smtp_enabled and not (self.smtp_use_tls or self.smtp_start_tls) and self.smtp_host not in {"127.0.0.1", "localhost", "::1", "mailpit"}:
            raise ValueError("远程SMTP必须使用TLS或STARTTLS")
        parts = urlsplit(self.app_public_url)
        if (parts.scheme not in {"http", "https"} or not parts.hostname or parts.username
                or parts.password or parts.query or parts.fragment or parts.path not in {"", "/"}):
            raise ValueError("APP_PUBLIC_URL必须是不含凭据/查询的API根地址")
        if parts.scheme != "https" and parts.hostname not in {"127.0.0.1", "localhost", "::1"}:
            raise ValueError("远程激活地址必须使用HTTPS")
        if self.email_cooldown_seconds > self.reset_code_ttl_seconds:
            raise ValueError("发码冷却不能长于验证码有效期")
        return self

    # region PostgreSQL 数据库配置开始
    postgres_host: str = "localhost"
    postgres_port: int = 5432
    postgres_user: str = "user"
    postgres_password: str = "123456"
    postgres_db: str = "knowledge_hub"
    # endregion PostgreSQL 数据库配置结束

    # region 雪花 ID 配置
    snowflake_worker_id: int = Field(default=1, ge=0, le=1023)
    snowflake_offset: int = Field(default=1704067200000, ge=0)
    # endregion 雪花 ID 配置结束

    # region MongoDB 配置开始
    mongo_uri: str = Field(
        min_length=1,
        description="MongoDB连接URI，包含地址和认证信息",
    )
    """Mongo连接地址；必须通过环境变量或.env提供。"""

    mongo_db: str = Field(
        default="knowledge_hub",
        min_length=1,
        description="文档正文所在的Mongo数据库",
    )
    """业务数据库名称，与认证数据库不是同一个概念。"""
    # endregion MongoDB 配置结束

    # region S3 兼容存储配置开始
    rustfs_endpoint: str = "http://127.0.0.1:9000"
    """当前后端和本机浏览器均能访问的 S3 API 地址。"""

    rustfs_public_endpoint: str | None = None
    """Browser-visible S3 endpoint for signing; defaults to the storage endpoint."""

    rustfs_region: str = "us-east-1"
    """S3 签名使用的区域。"""

    rustfs_bucket: str = "knowledge-hub-python"
    """个人项目保存原文件的私有 bucket。"""

    rustfs_access_key: str = "khub_dev"
    """本机开发环境的访问标识。"""

    rustfs_secret_key: SecretStr = SecretStr("khub_dev_local_123456")
    """签名密钥；SecretStr 避免打印配置对象时直接显示明文。"""

    rustfs_download_ttl: int = Field(default=900, ge=1, le=604800)
    """下载链接有效秒数，默认15分钟。"""
    # endregion S3 兼容存储配置结束

    # region MinerU 解析服务配置开始
    mineru_api_token: SecretStr | None = None
    """MinerU API Token；未配置时保留 None，调用解析接口时再检查。"""

    mineru_api_base: str = "https://mineru.net"
    """MinerU API 基础地址，具体接口路径由客户端拼接。"""

    mineru_model_version: str = "vlm"
    """解析模型； vlm 配置。"""

    mineru_language: str = "ch"
    """解析语言配置；中文设置。"""

    mineru_enable_formula: bool = True
    """是否启用公式识别。"""

    mineru_enable_table: bool = True
    """是否启用表格识别。"""

    mineru_poll_interval_seconds: float = Field(
        default=3.0,
        gt=0,
    )
    """两次进度查询之间的等待秒数，必须大于零。"""

    mineru_poll_timeout_seconds: float = Field(
        default=600.0,
        gt=0,
    )
    """轮询阶段的等待预算，不代表整个解析流程的总时限。"""
    # endregion MinerU 解析服务配置结束

    # region RabbitMQ 配置
    rabbitmq_enabled: bool = True
    """启用时启动阶段必须成功连接 RabbitMQ。"""

    rabbitmq_url: SecretStr = SecretStr(
        "amqp://khub_dev:khub_dev_local_123456@127.0.0.1:5672/?heartbeat=30"
    )
    """AMQP 地址；SecretStr 防止配置打印时暴露密码。"""

    rabbitmq_timeout_seconds: float = Field(default=10.0, gt=0, le=60)
    """连接、投递确认和健康检查的等待上限。"""

    rabbitmq_prefetch: int = Field(default=1, ge=1, le=100)
    """每个消费者可持有的未确认消息数量；本阶段先串行处理。"""
    # endregion RabbitMQ 配置

    # region 文档分块配置：明确使用字符单位
    rag_chunk_size_chars: int = Field(
        default=1024, ge=1, le=16384, description="最终块字符预算，包含标题前缀",
    )
    rag_chunk_overlap_chars: int = Field(
        default=128, ge=0, le=16383, description="正文重叠目标，实际可少于此值",
    )

    @model_validator(mode="after")
    def validate_chunk_budget(self) -> "Settings":
        """重叠必须小于总块预算；标题占用后可进一步降低重叠。"""
        if self.rag_chunk_overlap_chars >= self.rag_chunk_size_chars:
            raise ValueError("分块重叠必须小于块大小")
        return self
    # endregion 文档分块配置

    # region Embedding：百炼v4，Key和地址由本机配置提供。
    embedding_api_key: SecretStr | None = None
    """仅用于向量化的百炼Key，不自动读取其他供应商Key。"""
    embedding_base_url: str | None = None
    """与Key地域/业务空间匹配的OpenAI兼容Base URL。"""
    embedding_model: str = Field(default="text-embedding-v4", min_length=1, description="本轮采用的向量模型")
    """切换模型时需重新验证向量空间、维数和批量限制。"""
    embedding_dimension: int = Field(default=1024, ge=1, description="每个向量的维数")
    embedding_batch_size: int = Field(default=10, ge=1, le=10, description="框架每批文本条数")
    embedding_request_timeout_seconds: float = Field(default=30.0, gt=0, le=300)
    """单次HTTP读写等待超时；连接等待另设5秒。"""
    embedding_total_timeout_seconds: float = Field(default=300.0, gt=0, le=3600)
    """一次业务向量化的总预算，包含框架分批和SDK重试。"""
    embedding_max_retries: int = Field(default=2, ge=0, le=5)
    """每次请求交给SDK执行的重试上限，业务层不重复重试。"""

    @field_validator("embedding_base_url")
    @classmethod
    def validate_embedding_url(cls, value: str | None) -> str | None:
        """空地址表示未配置；已配置地址必须是无凭据/查询串的HTTPS地址。"""
        if value is None or not value.strip():
            return None
        value = value.strip().rstrip("/")
        parts = urlsplit(value)
        if (parts.scheme != "https" or not parts.hostname or parts.username is not None
                or parts.password is not None or parts.query or parts.fragment
                or any(char.isspace() or char in "<>{}" for char in value)):
            raise ValueError("Embedding Base URL必须是完整HTTPS地址，且不包含凭据或查询串")
        return value

    @field_validator("embedding_model")
    @classmethod
    def validate_embedding_model(cls, value: str) -> str:
        """模型名必须包含实际内容，保留供应商的原始大小写。"""
        if not value.strip():
            raise ValueError("Embedding模型名不能为空白")
        return value.strip()

    @model_validator(mode="after")
    def validate_embedding_dimension(self) -> "Settings":
        """校验当前v4模型支持的维数，其他模型需按实际能力另行验证。"""
        if self.embedding_model == "text-embedding-v4" and self.embedding_dimension not in {
            64, 128, 256, 512, 768, 1024, 1536, 2048,
        }:
            raise ValueError("text-embedding-v4不支持该向量维数")
        return self
    # endregion Embedding配置

    # V11：检索/重排/回答各自独立配置，不在运行时借用其它Key。
    rag_hybrid_top_k: int = Field(default=20, ge=1, le=50, description="每路召回窗口，精排前最多100候选")
    rag_rrf_c: float = Field(default=60, gt=0, le=10000, description="RRF排名平滑常数")
    rag_query_embedding_timeout_seconds: float = Field(default=20, gt=0, le=120)
    rag_retrieval_timeout_seconds: float = Field(default=60, gt=0, le=300)
    rag_request_timeout_seconds: float = Field(default=120, gt=0, le=600)
    rag_request_concurrency: int = Field(default=4, ge=1, le=16, description="每进程RAG/回答同时处理名额")
    rag_rerank_enabled: bool = True
    """用户已确认开启百炼qwen3-rerank；缺配置/失败明确记录RRF降级。"""
    rag_rerank_model: str = Field(default="qwen3-rerank", min_length=1, max_length=200)
    rerank_api_key: SecretStr | None = None
    rerank_base_url: str | None = "https://dashscope.aliyuncs.com"
    """原生API根地址；本机使用已验证的同一百炼业务空间域名。"""
    rag_rerank_timeout_seconds: float = Field(default=15, gt=0, le=120)
    rag_min_score: float = Field(default=0.4, ge=0, le=1, allow_inf_nan=False,
        description="仅成功精排应用的相关度门槛；0关闭，RRF降级不应用")
    web_search_enabled: bool = False
    bocha_api_key: SecretStr | None = None
    web_search_timeout_seconds: float = Field(default=10, gt=0, le=30)
    ai_chat_api_key: SecretStr | None = None
    ai_chat_base_url: str | None = None
    ai_chat_model: str | None = None
    ai_chat_timeout_seconds: float = Field(default=60, gt=0, le=300)
    ai_chat_max_tokens: int = Field(default=2048, ge=1, le=8192)
    langfuse_enabled: bool = False
    """显式启用后记录问题/答案/模型及工具输入输出；未配Key时保持关闭。"""
    langfuse_public_key: SecretStr | None = None
    langfuse_secret_key: SecretStr | None = None
    langfuse_base_url: str | None = None
    langfuse_timeout_seconds: int = Field(default=5, ge=1, le=15)
    langfuse_shutdown_seconds: int = Field(default=10, ge=1, le=30)
    langfuse_environment: str = Field(default='development', max_length=64, pattern=r'^[a-zA-Z0-9_-]+$')

    @field_validator('langfuse_base_url')
    @classmethod
    def valid_langfuse_url(cls, value):
        if value is None: return None
        if value.rstrip('/') in {'http://khub-langfuse-web:3000', 'http://127.0.0.1:18300'}:
            return value.rstrip('/')  # Private service alias or fixed SSH tunnel endpoint.
        p = urlsplit(value)
        if p.scheme != 'https' or not p.hostname or p.username or p.password or p.query or p.fragment or p.path not in ('', '/'):
            raise ValueError('LANGFUSE_BASE_URL必须是显式HTTPS根地址，无凭据、路径或查询参数')
        return value.rstrip('/')

    @model_validator(mode='after')
    def langfuse_configuration(self):
        if self.langfuse_enabled and not all((self.langfuse_base_url,
                self.langfuse_public_key and self.langfuse_public_key.get_secret_value().strip(),
                self.langfuse_secret_key and self.langfuse_secret_key.get_secret_value().strip())):
            raise ValueError('启用Langfuse需要显式Host及独立公私Key')
        return self

    chat_short_memory_ttl_seconds: int = Field(default=86400, ge=60, le=604800)
    chat_short_memory_max_messages: int = Field(default=20, ge=2, le=20, multiple_of=2)
    chat_context_tokens: int = Field(default=12000, ge=4000, le=24000)
    ai_query_rewrite_timeout_seconds: float = Field(default=15, gt=0, le=30)
    chat_summary_timeout_seconds: float = Field(default=15, gt=0, le=30)
    mem0_enabled: bool = False
    mem0_provider: Literal['cloud', 'selfhosted'] = 'cloud'
    mem0_api_key: SecretStr | None = None
    mem0_host: str = "https://api.mem0.ai"
    mem0_namespace: str = Field(default='', pattern=r'^(?:[a-z][a-z0-9_-]{0,31})?$')
    """Optional environment namespace; empty preserves existing production identities."""
    mem0_top_k: int = Field(default=5, ge=1, le=5)
    mem0_timeout_seconds: float = Field(default=10, gt=0, le=30)

    @field_validator("mem0_host")
    @classmethod
    def validate_mem0_host(cls, value):
        """Only allow the hosted API, private service alias or fixed SSH tunnel."""
        if value.rstrip("/") not in {'https://api.mem0.ai', 'http://khub-mem0:8000', 'http://127.0.0.1:18888'}:
            raise ValueError("MEM0_HOST仅允许Mem0云、固定内网服务或本机SSH隧道地址")
        return value.rstrip("/")

    @model_validator(mode='after')
    def mem0_provider_matches_host(self):
        expected = {'https://api.mem0.ai'} if self.mem0_provider == 'cloud' else {
            'http://khub-mem0:8000', 'http://127.0.0.1:18888'}
        if self.mem0_host not in expected:
            raise ValueError('MEM0_PROVIDER与MEM0_HOST不匹配，禁止向其它服务发送密钥')
        if self.mem0_host == 'http://127.0.0.1:18888' and not self.mem0_namespace:
            raise ValueError('通过本机隧道使用Mem0必须设置独立MEM0_NAMESPACE')
        return self

    _validate_ai_url = field_validator("ai_chat_base_url", "rerank_base_url")(validate_embedding_url.__func__)

    @field_validator("ai_chat_model")
    @classmethod
    def validate_ai_model(cls, value):
        """保留配置模型名，不默认为其它供应商模型；空回答模型表示未配置。"""
        return (value.strip() or None) if isinstance(value, str) else value

    _validate_rerank_model = field_validator("rag_rerank_model")(validate_embedding_model.__func__)

    @field_validator("rerank_base_url")
    @classmethod
    def validate_native_rerank_root(cls, value):
        """原生路径由适配器添加，根地址不能混入兼容模式路径。"""
        if value is not None and urlsplit(value).path:
            raise ValueError("RERANK_BASE_URL必须是原生API根地址")
        return value

    # region Elasticsearch：Elastic 官方 Python 异步客户端
    elasticsearch_enabled: bool = True
    """启用时启动必须连接并核对索引，失败不会静默跳过。"""
    elasticsearch_node: str = "http://127.0.0.1:9200"
    """本机开发 ES 地址；容器仅对宿主机开放端口。"""
    elasticsearch_chunk_index: str = Field(default="kh_chunk", pattern=r"^[a-z][a-z0-9_-]{0,127}$")
    """块索引名；独立验收可以使用另一个专用索引。"""
    elasticsearch_document_index: str = Field(default="kh_document_v10", pattern=r"^[a-z][a-z0-9_-]{0,127}$")
    """V10独立IK全文索引；不得用旧kh_document预览索引原地升级。"""
    query_source_limit: int = Field(default=10000, ge=1, le=10000)
    """PG授权来源预算；超限明确503，不静默截断结果。"""
    query_timeout_seconds: float = Field(default=30, gt=0, le=120)
    """ES/Neo4j查询整体预算，不使用模型加工的长等待时间。"""

    @model_validator(mode="after")
    def validate_index_names(self) -> "Settings":
        """阻止文档和向量块使用同一索引造成 mapping 与数据冲突。"""
        if self.elasticsearch_document_index == self.elasticsearch_chunk_index:
            raise ValueError("文档索引名不能与向量块索引名相同")
        return self
    elasticsearch_request_timeout_seconds: float = Field(default=15.0, gt=0, le=60)
    """单次 ES 请求等待上限，网络重试由 Elastic 客户端处理。"""
    elasticsearch_operation_timeout_seconds: float = Field(default=180.0, gt=0, le=600)
    """初始化或整批索引的总预算，包含 helper 分批和重试。"""

    @field_validator("elasticsearch_node")
    @classmethod
    def validate_elasticsearch_node(cls, value: str) -> str:
        """地址只承载服务位置，认证信息不能混入 URL。"""
        value = value.strip().rstrip("/")
        parts = urlsplit(value)
        if (parts.scheme not in {"http", "https"} or not parts.hostname
                or parts.username is not None or parts.password is not None
                or parts.query or parts.fragment or parts.path
                or any(char.isspace() or char in "<>{}" for char in value)):
            raise ValueError("ES 地址必须是无凭据、路径和查询串的 HTTP(S) 地址")
        return value
    # endregion Elasticsearch

    rag_pipeline_enabled: bool = True
    """启用后订阅V3发布任务；启动时检查MQ、ES和模型均已配置。"""
    search_pipeline_enabled: bool = True
    """V4 搜索消费者；需要 MQ/ES，不需要模型；可独立关闭。"""

    # V5：独立 KG 配置，不在业务代码中自动借用 Embedding 的认证信息。
    neo4j_enabled: bool = True
    neo4j_uri: str = "bolt://127.0.0.1:7687"
    neo4j_user: str = "neo4j"
    neo4j_password: SecretStr | None = None
    neo4j_database: str = "neo4j"
    neo4j_namespace: str = Field(default="knowledge-hub", pattern=r"^[a-zA-Z0-9_-]{1,80}$")
    """图数据隔离空间；所有节点、关系写入和删除均受此范围限制。"""
    neo4j_request_timeout_seconds: float = Field(default=30.0, gt=0, le=120)
    neo4j_operation_timeout_seconds: float = Field(default=180.0, gt=0, le=600)
    kg_pipeline_enabled: bool = True
    kg_api_key: SecretStr | None = None
    kg_base_url: str | None = None
    kg_model: str | None = Field(default=None, min_length=1, description="新KG供应商的模型ID；未选定时为空，不默认调用百炼")
    kg_max_entities: int = Field(default=12, ge=1, le=100)
    kg_max_relations: int = Field(default=15, ge=1, le=150)
    kg_request_timeout_seconds: float = Field(default=60.0, gt=0, le=300)
    kg_total_timeout_seconds: float = Field(default=600.0, gt=0, le=3600)
    """整篇串行抽取总预算；超时保留旧图，不 ACK。"""

    _validate_kg_url = field_validator("kg_base_url")(validate_embedding_url.__func__)
    @field_validator("kg_model", mode="before")
    @classmethod
    def validate_kg_model(cls, value):
        """未填写模型表示尚未配置；不从Embedding或历史供应商推断模型。"""
        return (value.strip() or None) if isinstance(value, str) else value

    @field_validator("neo4j_uri")
    @classmethod
    def validate_neo4j_uri(cls, value: str) -> str:
        """连接地址不混入密码；认证由 SecretStr 单独提供。"""
        parts = urlsplit(value)
        if (parts.scheme not in {"bolt", "bolt+s", "neo4j", "neo4j+s"}
                or not parts.hostname or parts.username is not None
                or parts.password is not None or parts.query or parts.fragment
                or parts.path or any(c.isspace() for c in value)):
            raise ValueError("Neo4j URI 必须是不含凭据、路径或查询串的 Bolt 地址")
        return value

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    @property
    def database_url(self) -> str:
        return (
            f"postgresql+asyncpg://{self.postgres_user}:{self.postgres_password}"
            f"@{self.postgres_host}:{self.postgres_port}/{self.postgres_db}"
        )


settings = Settings()
