"""复用Starlette协议实现；跨域可读性不代替Bearer认证/对象权限。"""

from fastapi.middleware.cors import CORSMiddleware


def configure_cors(app, config):
    """在普通用户middleware外层安装；预检不进入业务认证/模型调用。"""
    app.add_middleware(CORSMiddleware, allow_origins=config.cors_allowed_origins,
        allow_credentials=False, allow_methods=["GET", "POST", "PUT", "PATCH", "DELETE", "HEAD", "OPTIONS"],
        allow_headers=["Authorization", "Content-Type"],
        expose_headers=["X-RAG-Retrieval-Mode", "X-RAG-Rerank", "X-RAG-Stale-Candidates", "x-vercel-ai-ui-message-stream"], max_age=600)
