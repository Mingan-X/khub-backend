"""独立认证资源生命周期；关闭时释放Redis池，SMTP每次投递自行关闭连接。"""

from contextlib import asynccontextmanager
import logging
import re
from app.core.config import settings
from app.core.db import SessionLocal
from app.core.security import TokenCodec, PasswordService
from app.core.challenges import ChallengeService
from app.core.email import EmailService
from app.services.auth import AuthService
from app.services.user import UserService, RoleService
from app.services.email_auth import EmailAuthService
from app.services.permission import PermissionService
from app.services.team import TeamService


class AuthAccessLogFilter(logging.Filter):
    """保留GET验证兼容，但不把URL内的令牌写入uvicorn访问日志。"""
    def filter(self, record):
        """保留访问日志其他参数，仅遮蔽查询串中的token/code/password。"""
        if isinstance(record.args, tuple) and len(record.args) >= 3 and isinstance(record.args[2], str):
            values = list(record.args)
            values[2] = re.sub(r"(/shares/)[A-Za-z0-9_-]+", r"\1[REDACTED]", values[2])
            values[2] = re.sub(r"([?&](?:token|code|password)=)[^&\s]*", r"\1[REDACTED]", values[2], flags=re.I)
            record.args = tuple(values)
        return True


@asynccontextmanager
async def auth_resources(app):
    """准备认证资源与用户服务，启动失败或退出时关闭Redis池。"""
    codec = TokenCodec(settings)
    passwords = PasswordService(settings.password_hash_concurrency)
    await passwords.prepare()
    challenges = ChallengeService(settings, codec.secret)
    mailer = EmailService(settings)
    logger = logging.getLogger("uvicorn.access")
    if not any(isinstance(f, AuthAccessLogFilter) for f in logger.filters):
        logger.addFilter(AuthAccessLogFilter())
    try:
        await challenges.check()
        await mailer.check()
        flows = EmailAuthService(SessionLocal, passwords, challenges, mailer, settings)
        app.state.share_passwords = passwords
        app.state.challenges = challenges
        app.state.mailer = mailer
        app.state.email_auth_service = flows
        app.state.auth_service = AuthService(SessionLocal, codec, passwords, flows, settings.require_email_verification)
        app.state.user_service = UserService(SessionLocal, passwords, flows)
        app.state.role_service = RoleService(SessionLocal)
        app.state.permission_service = PermissionService(SessionLocal)
        app.state.team_service = TeamService(SessionLocal)
        yield
    finally:
        await challenges.close()
