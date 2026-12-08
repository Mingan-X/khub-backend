"""认证业务：独立短 PG 事务，不占用文档服务的事务会话。"""

from datetime import timedelta
from uuid import uuid4

from fastapi import HTTPException
from sqlalchemy import select, update
from sqlalchemy.exc import IntegrityError, SQLAlchemyError

from app.core.security import ADMIN, REVIEWER, USER, PasswordService, Principal, TokenCodec, unauthorized, utc_now
from app.core.snowflake import next_snowflake_id_async
from app.models.auth import AuthSession, Role, User, UserRole
from app.schemas.auth import RegisterRequest, TokenResponse, UserInfo
from app.core.permissions import effective_permission_codes
from app.services.team_access import accessible_team_ids


async def role_codes(db, user_id: int) -> tuple[str, ...]:
    """只返回当前启用的角色；JWT 中不存可长期失真的权限快照。"""
    return tuple((await db.scalars(select(Role.code).join(UserRole, UserRole.role_id == Role.id)
                                  .where(UserRole.user_id == user_id, Role.status == 1)
                                  .order_by(Role.code))).all())


def user_info(user: User, roles: tuple[str, ...], permissions=(), team_ids=()) -> UserInfo:
    return UserInfo(user_id=str(user.id), username=user.username, real_name=user.real_name,
                    avatar=user.avatar, email=user.email, roles=list(roles), permissions=list(permissions), team_ids=[str(v) for v in team_ids])


class AuthService:
    """会话轮换依赖真实 PG 行锁；签名、哈希分别复用已有成熟库。"""

    def __init__(self, session_factory, codec: TokenCodec, passwords: PasswordService,
                 email_flows=None, require_email_verification=False):
        self.session_factory, self.codec, self.passwords = session_factory, codec, passwords
        self.email_flows, self.require_email_verification = email_flows, require_email_verification

    async def register(self, payload: RegisterRequest) -> dict:
        """先计算哈希，用户和默认角色关联在同一个事务提交；重名409。"""
        if self.require_email_verification and payload.email is None:
            raise HTTPException(422, "开启注册邮箱验证时必须提供邮箱")
        from app.core.challenges import normalize_email
        encoded = await self.passwords.hash(payload.password.get_secret_value())
        user_id = await next_snowflake_id_async()
        try:
            async with self.session_factory() as db, db.begin():
                role = (await db.scalars(select(Role).where(Role.code == USER, Role.status == 1))).one_or_none()
                if role is None:
                    raise HTTPException(503, "默认用户角色未初始化")
                user = User(id=user_id, username=payload.username, password_hash=encoded,
                    real_name=payload.real_name, email=normalize_email(payload.email) if payload.email else None,
                    email_verified=0 if self.require_email_verification else 1,
                    credentials_version=1, email_version=0, status=1)
                db.add(user)
                await db.flush()  # 先落实外键目标，再写关联；仍未提交。
                db.add(UserRole(user_id=user_id, role_id=role.id))
        except IntegrityError as exc:
            if getattr(exc.orig, "sqlstate", None) == "23505":
                raise HTTPException(409, "用户名或邮箱已存在") from None
            raise
        if self.require_email_verification:
            if self.email_flows is None:
                raise HTTPException(503, "账号已保存，但邮箱服务不可用，请稍后重发激活邮件")
            await self.email_flows.send_activation(user, "register")
            return {"userId": str(user_id), "message": "注册成功，请查收激活邮件", "emailVerificationRequired": True}
        return {"userId": str(user_id), "message": "注册成功"}

    def tokens(self, user: User, roles: tuple[str, ...], session: AuthSession, permissions=(), team_ids=()) -> TokenResponse:
        """access 的期限也受会话绝对期限限制；refresh 始终用原到期时间。"""
        now = utc_now()
        expires = min(now + timedelta(seconds=self.codec.access_seconds), session.expires_at)
        common = dict(user_id=user.id, username=user.username, sid=session.id, now=now)
        return TokenResponse(
            access_token=self.codec.encode(**common, jti=str(uuid4()), kind="access", expires=expires),
            refresh_token=self.codec.encode(**common, jti=session.refresh_jti, kind="refresh", expires=session.expires_at),
            expires_in=int(expires.timestamp()) - int(now.timestamp()), user_info=user_info(user, roles, permissions, team_ids))

    async def login(self, username: str, password: str) -> TokenResponse:
        """校验哈希时释放数据库连接；随后重新检查账号，创建独立登录会话。"""
        async with self.session_factory() as db:
            user = (await db.scalars(select(User).where(User.username == username, User.deleted.is_(False)))).one_or_none()
        old_hash = user.password_hash if user else None
        valid, upgraded = await self.passwords.verify(password, old_hash)
        if not valid or user.status != 1 or user.email_verified != 1:
            raise unauthorized()
        async with self.session_factory() as db, db.begin():
            current = (await db.scalars(select(User).where(User.id == user.id).with_for_update())).one_or_none()
            if current is None or current.deleted or current.status != 1 or current.email_verified != 1 or current.password_hash != old_hash:
                raise unauthorized()
            if upgraded:
                current.password_hash = upgraded
            now = utc_now()
            current.last_login_at = now
            session = AuthSession(id=str(uuid4()), user_id=current.id, refresh_jti=str(uuid4()),
                                  created_at=now, expires_at=now + timedelta(seconds=self.codec.session_seconds))
            db.add(session)
            roles = await role_codes(db, current.id)
            response = self.tokens(current, roles, session, await effective_permission_codes(db, current.id, roles),
                                   await accessible_team_ids(db, current.id))
        return response  # 必须提交成功后才把 token 返回客户端。

    async def current(self, token: str) -> Principal:
        """验签后检查会话、账号、实时角色；退出后复制的 access 也会被拒绝。"""
        claims = self.codec.decode(token, "access")
        async with self.session_factory() as db:
            row = (await db.execute(select(AuthSession, User).join(User, User.id == AuthSession.user_id)
                                    .where(AuthSession.id == claims["sid"], User.id == int(claims["sub"]),
                                           User.status == 1, User.email_verified == 1, User.deleted.is_(False),
                                           AuthSession.revoked_at.is_(None), AuthSession.expires_at > utc_now()))).one_or_none()
            if row is None or claims["exp"] > int(row[0].expires_at.timestamp()):
                raise unauthorized()
            session, user = row
            roles = await role_codes(db, user.id)
            return Principal(user.id, user.username, user.real_name, roles, session.id, user.email, user.avatar,
                             await effective_permission_codes(db, user.id, roles), await accessible_team_ids(db, user.id))

    async def refresh(self, token: str) -> TokenResponse:
        """锁会话并消费当前 jti；旧 refresh 401，且不会延长原会话期限。"""
        claims = self.codec.decode(token, "refresh")
        async with self.session_factory() as db, db.begin():
            session = (await db.scalars(select(AuthSession).where(AuthSession.id == claims["sid"])
                                       .with_for_update())).one_or_none()
            if (session is None or session.user_id != int(claims["sub"]) or session.revoked_at is not None
                    or session.expires_at <= utc_now() or session.refresh_jti != claims["jti"]
                    or claims["exp"] != int(session.expires_at.timestamp())):
                raise unauthorized()
            user = await db.get(User, session.user_id)
            if user is None or user.deleted or user.status != 1 or user.email_verified != 1:
                raise unauthorized()
            session.refresh_jti = str(uuid4())
            roles = await role_codes(db, user.id)
            response = self.tokens(user, roles, session, await effective_permission_codes(db, user.id, roles),
                                   await accessible_team_ids(db, user.id))
        return response

    async def logout(self, actor: Principal) -> dict:
        """只撤销当前 sid；其他设备对应的会话不受影响。"""
        async with self.session_factory() as db, db.begin():
            await db.execute(update(AuthSession).where(AuthSession.id == actor.session_id,
                             AuthSession.user_id == actor.user_id, AuthSession.revoked_at.is_(None))
                             .values(revoked_at=utc_now()))
        return {"message": "已退出登录"}

    async def reviewer_ids(self) -> list[str]:
        """用户和角色都需启用；同时有两个审核角色的账号只返回一次。"""
        async with self.session_factory() as db:
            return [str(value) for value in (await db.scalars(select(User.id).join(UserRole, UserRole.user_id == User.id)
                    .join(Role, Role.id == UserRole.role_id).where(User.deleted.is_(False), User.status == 1, User.email_verified == 1,
                    Role.status == 1, Role.code == REVIEWER).distinct().order_by(User.id))).all()]
