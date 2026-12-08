"""邮箱流程编排：Redis单次消费，随后PG验证绑定并提交，失败需重新发码。"""

import asyncio
from types import SimpleNamespace
from fastapi import HTTPException
from sqlalchemy import select, func
from app.core.challenges import normalize_email
from app.models.auth import User
from app.services.user import locked_user, revoke_sessions, conflict
from sqlalchemy.exc import IntegrityError


GENERIC_SEND_MESSAGE = {"message": "若账号符合条件，邮件将发送，请查看邮箱"}


async def locked_challenge_user(db, user_id):
    """失效凭据不通过404泄露其曾经绑定的账号。"""
    try:
        return await locked_user(db, user_id)
    except HTTPException as exc:
        if exc.status_code == 404:
            raise HTTPException(400, "邮箱凭据已失效，请重新请求") from None
        raise


class EmailAuthService:
    """SMTP/Redis/PG的邮箱业务编排，明确不提供跨系统事务。"""
    def __init__(self, factory, passwords, challenges, mailer, config):
        """注入PG工厂、密码计算、Redis凭据、SMTP及业务配置。"""
        self.factory, self.passwords, self.challenges = factory, passwords, challenges
        self.mailer, self.config = mailer, config

    async def deliver(self, issued, callback):
        """失败/取消只删除相同nonce；清理错误不能覆盖原SMTP错误。"""
        try:
            await callback()
        except BaseException:
            try:
                await asyncio.shield(self.challenges.discard(issued))
            except BaseException:
                pass
            raise

    async def send_activation(self, user, purpose):
        """按照注册/邮箱变更用途选择邮箱，发当前版本令牌并执行nonce清理。"""
        email = user.pending_email if purpose == "email_change" else user.email
        issued = await self.challenges.issue_activation(user, email, purpose)
        await self.deliver(issued, lambda: self.mailer.activation(email, user.username, issued.secret))

    async def resend(self, username):
        """对公开用户名提供通用回复/冷却，重新发当前注册或pending邮箱令牌。"""
        async with self.factory() as db:
            user = (await db.scalars(select(User).where(User.username == username, User.deleted.is_(False)))).one_or_none()
        if user is not None and (user.pending_email or user.email and user.email_verified == 0):
            await self.send_activation(user, "email_change" if user.pending_email else "register")
        else:
            await self.challenges.reserve_generic(username)
        return GENERIC_SEND_MESSAGE

    @staticmethod
    def bound(user, data):
        """在用户行锁内复核凭据/邮箱版本；旧记录不能作用于新状态。"""
        if (user.deleted or str(user.credentials_version) != data["credentials_version"]
                or str(user.email_version) != data["email_version"]):
            raise HTTPException(400, "邮箱或凭据已变化，请重新请求")

    async def verify(self, token):
        """先原子消费令牌，再PG确认邮箱；注册激活不修改管理员禁用状态。"""
        data = await self.challenges.consume_activation(token)
        try:
            async with self.factory() as db, db.begin():
                user = await locked_challenge_user(db, int(data["user_id"]))
                self.bound(user, data)
                if data["purpose"] == "register" and user.email == data["email"] and user.email_verified == 0:
                    user.email_verified = 1  # 不改变管理员设置的status。
                elif data["purpose"] == "email_change" and user.pending_email == data["email"]:
                    user.email = user.pending_email
                    user.pending_email = None
                    user.email_verified = 1
                    user.credentials_version += 1
                    await revoke_sessions(db, user.id)
                else:
                    raise HTTPException(400, "激活链接与当前邮箱流程不匹配")
                user.email_version += 1
        except IntegrityError as exc:
            conflict(exc)
        return {"message": "邮箱确认成功，请登录；禁用状态需管理员处理"}

    async def send_reset(self, email):
        """只给有效且已验证邮箱发码，不存在账号也执行冷却并通用回复。"""
        email = normalize_email(email)
        async with self.factory() as db:
            user = (await db.scalars(select(User).where(func.lower(User.email) == email,
                User.deleted.is_(False), User.status == 1, User.email_verified == 1))).one_or_none()
        # 不存在/不可用账号也走冷却，使重复请求的状态不直接泄露账号存在性。
        candidate = user or SimpleNamespace(id=0, email=email, credentials_version=0, email_version=0)
        issued = await self.challenges.issue_reset(candidate)
        if user is not None:
            await self.deliver(issued, lambda: self.mailer.reset_code(email, user.username, issued.secret))
        return GENERIC_SEND_MESSAGE

    async def reset(self, email, code, new_password):
        """先消费正确码，再哈希和PG更新版本/撤销会话；后续失败需要重新发码。"""
        data = await self.challenges.consume_reset(email, code)
        # 错码不执行昂贵哈希；正确码消费后的哈希/PG失败统一需要重新发码。
        encoded = await self.passwords.hash(new_password)
        async with self.factory() as db, db.begin():
            user = await locked_challenge_user(db, int(data["user_id"]))
            self.bound(user, data)
            if (data["purpose"] != "reset" or user.email != normalize_email(email)
                    or user.status != 1 or user.email_verified != 1):
                raise HTTPException(400, "当前账号不能使用此找回凭据")
            user.password_hash = encoded
            user.credentials_version += 1
            user.email_version += 1
            await revoke_sessions(db, user.id)
        return {"message": "密码重置成功，请重新登录"}
