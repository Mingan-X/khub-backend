"""真实异步 SMTP：每次发送独立连接，纯文本正文，本机Mailpit默认不转发。"""

import asyncio
from email.message import EmailMessage
from urllib.parse import urlencode
import aiosmtplib
from fastapi import HTTPException
from app.core.config import Settings


def validity_label(seconds):
    """邮件有效期与配置一致；整小时/分钟用用户易读单位。"""
    if seconds % 3600 == 0:
        return f"{seconds // 3600}小时"
    if seconds % 60 == 0:
        return f"{seconds // 60}分钟"
    return f"{seconds}秒"


class EmailService:
    """异步SMTP投递服务；配置与并发预算由Settings提供，不共享并发SMTP会话。"""
    def __init__(self, config: Settings):
        """保存SMTP配置并建立每进程投递名额，不发送邮件。"""
        self.config = config
        self.limiter = asyncio.Semaphore(config.smtp_concurrency)

    def options(self):
        """组装aiosmtplib连接参数；凭据只在调用内存中使用。"""
        return dict(hostname=self.config.smtp_host, port=self.config.smtp_port,
                    username=self.config.smtp_username,
                    password=self.config.smtp_password.get_secret_value() if self.config.smtp_password else None,
                    use_tls=self.config.smtp_use_tls, start_tls=self.config.smtp_start_tls,
                    timeout=self.config.smtp_timeout_seconds)

    async def send(self, recipient: str, subject: str, content: str):
        """SMTP接受不等于外部最终送达；失败/取消由调用方按nonce清理凭据。"""
        if not self.config.smtp_enabled:
            raise HTTPException(503, "邮件服务未启用")
        message = EmailMessage()
        message["From"] = self.config.smtp_from
        message["To"] = recipient
        message["Subject"] = subject
        message.set_content(content)
        try:
            async with asyncio.timeout(self.config.smtp_timeout_seconds), self.limiter:
                refused, _ = await aiosmtplib.send(message, **self.options())
                if refused:
                    raise RuntimeError("recipient refused")
        except Exception:
            raise HTTPException(503, "邮件投递未确认，请稍后重试") from None

    async def activation(self, email: str, username: str, token: str):
        """将固定API根地址与安全令牌组合为纯文本激活邮件。"""
        link = self.config.app_public_url.rstrip("/") + "/auth/verify-email?" + urlencode({"token": token})
        await self.send(email, "知识库邮箱验证", f"您好 {username}，请在{validity_label(self.config.activation_ttl_seconds)}内确认邮箱：\n{link}\n如非本人操作，请忽略。")

    async def reset_code(self, email: str, username: str, code: str):
        """发送六位找回码，SMTP接受结果不代表外部最终送达。"""
        await self.send(email, "知识库密码重置验证码", f"您好 {username}，验证码为 {code}，{validity_label(self.config.reset_code_ttl_seconds)}内有效。请勿泄露；如非本人操作，请忽略。")

    async def check(self):
        """只连接/EHLO/退出，不发邮件；详细状态由管理员入口暴露。"""
        if not self.config.smtp_enabled:
            return {"status": "disabled"}
        try:
            async with asyncio.timeout(self.config.smtp_timeout_seconds), self.limiter:
                async with aiosmtplib.SMTP(**self.options()):
                    pass
        except Exception:
            raise HTTPException(503, "SMTP连接不可用") from None
        return {"status": "ok"}
