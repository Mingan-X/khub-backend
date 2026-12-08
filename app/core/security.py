"""JWT 和密码算法交给成熟库；这里只限定业务声明、用途与资源预算。"""

import secrets
import asyncio
from dataclasses import dataclass
from datetime import datetime, timezone
from uuid import UUID, uuid4

import anyio
import jwt
from fastapi import HTTPException
from pwdlib import PasswordHash

from app.core.config import Settings

ADMIN = "ROLE_ADMIN"
REVIEWER = "ROLE_REVIEWER"
USER = "ROLE_USER"


def utc_now() -> datetime:
    """统一使用带时区的 UTC 时间，不与旧文档的本地时间列混用。"""
    return datetime.now(timezone.utc)


def unauthorized() -> HTTPException:
    return HTTPException(401, "登录凭据无效或已失效", headers={"WWW-Authenticate": "Bearer"})


@dataclass(frozen=True)
class Principal:
    """由有效会话与实时角色构造，业务不能信任请求体里的身份。"""
    user_id: int
    username: str
    real_name: str | None
    role_codes: tuple[str, ...]
    session_id: str
    email: str | None = None
    avatar: str | None = None
    permissions: tuple[str, ...] = ()
    """当前请求查询到的有效权限码，不放进JWT长期缓存。"""
    team_ids: tuple[int, ...] = ()
    """当前有效直接成员/负责人团队，不继承父子团队。"""

    @property
    def is_admin(self) -> bool:
        return ADMIN in self.role_codes


class TokenCodec:
    """固定 HS256/issuer/audience；access 与 refresh 不可互换。"""

    def __init__(self, config: Settings):
        secret = config.jwt_secret.get_secret_value() if config.jwt_secret else ""
        if (len(secret.encode()) < 32 or len(set(secret)) < 12
                or secret.lower() in {"dev-secret-change-me", "your-secret-key"}):
            raise RuntimeError("JWT_SECRET 必须配置至少32字节的强随机密钥")
        self.secret = secret
        self.issuer = config.jwt_issuer
        self.audience = config.jwt_audience
        self.access_seconds = config.jwt_access_seconds
        self.session_seconds = config.jwt_session_seconds

    def encode(self, *, user_id: int, username: str, sid: str, jti: str,
               kind: str, now: datetime, expires: datetime) -> str:
        """expires 是既定绝对期限；刷新不得延长会话寿命。"""
        return jwt.encode({"sub": str(user_id), "username": username, "sid": sid,
                           "jti": jti, "type": kind, "iat": int(now.timestamp()),
                           "exp": int(expires.timestamp()), "iss": self.issuer,
                           "aud": self.audience}, self.secret, algorithm="HS256")

    def decode(self, token: str, kind: str) -> dict:
        """只返回已验签/验时/验用途的声明；所有失败统一401且不回显 token。"""
        try:
            if len(token) > 4096:
                raise ValueError("oversized")
            claims = jwt.decode(token, self.secret, algorithms=["HS256"],
                                issuer=self.issuer, audience=self.audience,
                                options={"require": ["sub", "sid", "jti", "type", "iat", "exp", "iss", "aud"],
                                         "strict_aud": True})
            sub = claims["sub"]
            if (claims["type"] != kind or not isinstance(sub, str) or not sub.isascii()
                    or not sub.isdecimal() or not 0 < int(sub) < 2**63
                    or not isinstance(claims["iat"], int) or isinstance(claims["iat"], bool)
                    or not isinstance(claims["exp"], int) or isinstance(claims["exp"], bool)
                    or claims["exp"] <= claims["iat"]):
                raise ValueError("claims")
            for key in ("sid", "jti"):
                if str(UUID(claims[key])) != claims[key]:
                    raise ValueError("uuid")
            return claims
        except (jwt.InvalidTokenError, ValueError, TypeError, AttributeError):
            raise unauthorized() from None


class PasswordService:
    """每进程限流的 Argon2id；线程结束前不释放计算名额。"""

    def __init__(self, concurrency: int):
        self.hasher = PasswordHash.recommended()
        self.limiter = anyio.CapacityLimiter(concurrency)
        self.dummy_hash: str | None = None

    async def _run(self, function, *args):
        """屏蔽原生 Task.cancel 对工作任务的取消，计算结束后才传播取消。"""
        operation = asyncio.create_task(anyio.to_thread.run_sync(function, *args, limiter=self.limiter))
        cancelled = False
        while True:
            try:
                result = await asyncio.shield(operation)
                break
            except asyncio.CancelledError:
                cancelled = True
                if operation.done():
                    # 应用整体关闭时工作任务也可能被取消，不能无限等待。
                    raise
            except Exception:
                if cancelled:
                    raise asyncio.CancelledError() from None
                raise
        if cancelled:
            raise asyncio.CancelledError()
        return result

    async def hash(self, password: str) -> str:
        try:
            return await self._run(self.hasher.hash, password)
        except Exception:
            raise HTTPException(503, "密码处理暂时不可用") from None

    async def prepare(self) -> None:
        """启动时生成不存在用户的校验哈希，减少用户名存在性的时序差异。"""
        self.dummy_hash = await self.hash(secrets.token_urlsafe(32))

    async def verify(self, password: str, encoded: str | None) -> tuple[bool, str | None]:
        if self.dummy_hash is None:
            raise HTTPException(503, "密码服务未初始化")
        try:
            valid, upgraded = await self._run(self.hasher.verify_and_update, password, encoded or self.dummy_hash)
        except Exception:
            raise HTTPException(503, "密码记录不可用于校验") from None
        return (bool(encoded) and valid), upgraded
