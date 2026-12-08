"""用户/角色业务：管理员变更共享ADMIN角色行锁，用户及角色关系单事务。"""

from fastapi import HTTPException
from sqlalchemy import select, update, delete, func, or_, exists
from sqlalchemy.exc import IntegrityError
from app.core.security import ADMIN, REVIEWER, USER, Principal, utc_now, unauthorized
from app.core.challenges import normalize_email
from app.core.snowflake import next_snowflake_id_async
from app.models.auth import User, Role, UserRole, AuthSession
from app.models.document import Document
from app.schemas.user import UserResponse, UserListResponse, RoleResponse
from app.services.auth import role_codes


def conflict(exc):
    """只把真实唯一冲突映射409；其余驱动错误由全局处理，不泄露SQL。"""
    if getattr(exc.orig, "sqlstate", None) == "23505":
        raise HTTPException(409, "用户名、邮箱、角色或权限编码已被使用") from None
    raise exc


async def revoke_sessions(db, user_id):
    """供密码/邮箱/角色/状态变化复用，在调用方的PG事务内执行。"""
    await db.execute(update(AuthSession).where(AuthSession.user_id == user_id,
        AuthSession.revoked_at.is_(None)).values(revoked_at=utc_now()))


async def locked_user(db, user_id):
    user = (await db.scalars(select(User).where(User.id == user_id, User.deleted.is_(False)).with_for_update())).one_or_none()
    if user is None:
        raise HTTPException(404, "用户不存在")
    return user


async def admin_guard(db, actor):
    """统一先锁ADMIN，再实时复核调用者；避免并发撤销最后管理员。"""
    if ADMIN not in actor.role_codes:
        raise HTTPException(403, "需要管理员角色")
    role = (await db.scalars(select(Role).where(Role.code == ADMIN).with_for_update())).one_or_none()
    if role is None or role.status != 1:
        raise HTTPException(403, "管理员角色不可用")
    valid = (await db.execute(select(User.id).join(UserRole, UserRole.user_id == User.id).join(
        AuthSession, AuthSession.user_id == User.id).where(User.id == actor.user_id, UserRole.role_id == role.id,
        User.status == 1, User.email_verified == 1, User.deleted.is_(False),
        AuthSession.id == actor.session_id, AuthSession.revoked_at.is_(None), AuthSession.expires_at > utc_now()))).scalar_one_or_none()
    if valid is None:
        raise unauthorized()
    return role


async def preserve_last_admin(db, user, admin_role, *, status=None, deleted=False, roles=None):
    """在ADMIN行锁下计数；不把管理员注销登录视为管理员账号被移除。"""
    binding = await db.get(UserRole, (user.id, admin_role.id))
    was_admin = binding is not None and user.status == 1 and user.email_verified == 1 and not user.deleted
    removing = deleted or status == 0 or roles is not None and ADMIN not in roles
    if was_admin and removing:
        count = (await db.execute(select(func.count()).select_from(User).join(UserRole, UserRole.user_id == User.id)
            .where(UserRole.role_id == admin_role.id, User.status == 1, User.email_verified == 1,
                   User.deleted.is_(False)))).scalar_one()
        if count <= 1:
            raise HTTPException(409, "必须保留至少一个有效管理员")


async def assign_roles(db, user_id, codes):
    """先验证再删除/插入；全部使用调用方事务，无中途提交。"""
    codes = list(dict.fromkeys(codes))
    roles = list((await db.scalars(select(Role).where(Role.code.in_(codes), Role.status == 1)
        .order_by(Role.id).with_for_update())).all()) if codes else []
    if len(roles) != len(codes):
        raise HTTPException(404, "角色不存在或已停用")
    await db.execute(delete(UserRole).where(UserRole.user_id == user_id))
    db.add_all([UserRole(user_id=user_id, role_id=r.id) for r in roles])
    await db.flush()
    return codes


async def to_response(db, user, codes=None):
    return UserResponse(id=str(user.id), username=user.username, email=user.email, real_name=user.real_name,
        avatar=user.avatar, status=user.status, last_login_at=user.last_login_at,
        created_at=user.created_at, updated_at=user.updated_at, role_codes=list(await role_codes(db, user.id) if codes is None else codes),
        pending_email=user.pending_email, email_verified=user.email_verified)


class UserService:
    """用户管理与资料/密码业务，复用成熟哈希和显式PG事务。"""
    def __init__(self, factory, passwords, email_flows):
        """注入独立PG会话工厂、密码服务与邮箱编排服务。"""
        self.factory, self.passwords, self.email_flows = factory, passwords, email_flows

    async def get(self, user_id):
        """读取未删除用户并返回无密码VO，不提交数据。"""
        async with self.factory() as db:
            user = await db.get(User, user_id)
            if user is None or user.deleted:
                raise HTTPException(404, "用户不存在")
            return await to_response(db, user)

    async def page(self, query):
        """COUNT/分页共用过滤，批量读取页内角色，返回稳定分页VO。"""
        filters = [User.deleted.is_(False)]
        if query.keyword and query.keyword.strip():
            key = "%" + query.keyword.strip() + "%"
            filters.append(or_(User.username.ilike(key), User.real_name.ilike(key), User.email.ilike(key)))
        if query.status is not None:
            filters.append(User.status == query.status)
        if query.role_code:
            filters.append(exists(select(UserRole.user_id).join(Role, Role.id == UserRole.role_id)
                .where(UserRole.user_id == User.id, Role.code == query.role_code, Role.status == 1)))
        async with self.factory() as db:
            total = (await db.execute(select(func.count()).select_from(User).where(*filters))).scalar_one()
            users = (await db.scalars(select(User).where(*filters).order_by(User.created_at.desc(), User.id.desc())
                .offset((query.page-1)*query.page_size).limit(query.page_size))).all()
            # 页内角色一次读取，避免每个用户再发一条查询；COUNT仍共用相同filters。
            by_user = {u.id: [] for u in users}
            if by_user:
                assignments = (await db.execute(select(UserRole.user_id, Role.code).join(Role, Role.id == UserRole.role_id)
                    .where(UserRole.user_id.in_(by_user), Role.status == 1).order_by(Role.code))).all()
                for user_id, code in assignments:
                    by_user[user_id].append(code)
            return UserListResponse(items=[await to_response(db, u, by_user[u.id]) for u in users], total=total,
                page=query.page, page_size=query.page_size)

    async def create(self, actor, payload):
        """管理员创建用户和角色同事务提交；唯一冲突409，预置账号免激活。"""
        encoded = await self.passwords.hash(payload.password.get_secret_value())
        user_id = await next_snowflake_id_async()
        try:
            async with self.factory() as db, db.begin():
                await admin_guard(db, actor)
                user = User(id=user_id, username=payload.username, password_hash=encoded,
                    real_name=payload.real_name, email=normalize_email(payload.email) if payload.email else None,
                    avatar=payload.avatar, status=payload.status, email_verified=1,
                    credentials_version=1, email_version=0)
                db.add(user)
                await db.flush()
                await assign_roles(db, user_id, payload.role_codes)
        except IntegrityError as exc:
            conflict(exc)
        return await self.get(user_id)

    async def replace_roles(self, actor, user_id, codes):
        """锁ADMIN与用户，保留最后管理员，角色全量替换并撤销旧会话。"""
        codes = list(dict.fromkeys(codes))
        async with self.factory() as db, db.begin():
            role = await admin_guard(db, actor)
            user = await locked_user(db, user_id)
            await preserve_last_admin(db, user, role, roles=codes)
            await assign_roles(db, user_id, codes)
            await revoke_sessions(db, user_id)
        return {"userId": str(user_id), "roleCodes": codes}

    async def roles(self, user_id):
        """读取用户有效角色，BIGINT保持字符串。"""
        result = await self.get(user_id)
        return {"userId": str(user_id), "roleCodes": result.role_codes}

    async def update(self, actor, user_id, payload, *, personal=False):
        """本人/管理员资料变更；新邮箱先存pending，PG提交后发送确认邮件。"""
        changes = payload.model_dump(exclude_unset=True)
        current_password = changes.pop("current_password", None)
        email_change = "email" in changes
        proposed = normalize_email(changes["email"]) if changes.get("email") is not None else None
        snapshot = None
        if personal and email_change:
            async with self.factory() as db:
                snapshot = await db.get(User, user_id)
            if snapshot is None or snapshot.deleted:
                raise HTTPException(404, "用户不存在")
            if proposed != snapshot.email or snapshot.pending_email is not None:
                if current_password is None:
                    raise HTTPException(422, "变更或清空邮箱需要currentPassword")
                valid, _ = await self.passwords.verify(current_password.get_secret_value(), snapshot.password_hash)
                if not valid:
                    raise HTTPException(400, "当前密码错误")
        send_user = None
        try:
            async with self.factory() as db, db.begin():
                admin_role = None if personal else await admin_guard(db, actor)
                if personal and actor.user_id != user_id:
                    raise HTTPException(403, "只能修改本人资料")
                user = await locked_user(db, user_id)
                if personal and (user.status != 1 or user.email_verified != 1):
                    raise unauthorized()
                if snapshot is not None and (snapshot.password_hash != user.password_hash or snapshot.credentials_version != user.credentials_version):
                    raise HTTPException(409, "凭据已变化，请重新确认密码")
                if "status" in changes:
                    await preserve_last_admin(db, user, admin_role, status=changes["status"])
                    if user.status != changes["status"]:
                        user.status = changes["status"]
                        await revoke_sessions(db, user_id)
                for name in ("real_name", "avatar"):
                    if name in changes:
                        setattr(user, name, changes[name])
                if email_change and (proposed != user.email or user.pending_email is not None):
                    if proposed is not None and proposed != user.email:
                        occupied = (await db.execute(select(User.id).where(func.lower(User.email) == proposed,
                            User.deleted.is_(False), User.id != user_id))).scalar_one_or_none()
                        if occupied is not None:
                            raise HTTPException(409, "邮箱已被使用")
                        user.pending_email = proposed
                        user.email_version += 1
                        send_user = user
                    else:
                        user.pending_email = None
                        user.email_version += 1
                        if proposed is None:
                            user.email = None
                            user.email_verified = 1
                            user.credentials_version += 1
                            await revoke_sessions(db, user_id)
                await db.flush()
        except IntegrityError as exc:
            conflict(exc)
        if send_user is not None:
            await self.email_flows.send_activation(send_user, "email_change")
        return await self.get(user_id)

    async def delete(self, actor, user_id):
        """受最后管理员保护的软删；保留文档和角色关联、撤销该用户登录。"""
        async with self.factory() as db, db.begin():
            role = await admin_guard(db, actor)
            user = await locked_user(db, user_id)
            await preserve_last_admin(db, user, role, deleted=True)
            user.deleted = True
            user.email_version += 1
            user.credentials_version += 1
            await revoke_sessions(db, user_id)
        return {"message": "删除成功"}

    async def password(self, actor, user_id, new_password, old_password=None, *, personal=False):
        """确认本人旧密码或管理员权限，锁用户后更新版本/哈希并撤销全部会话。"""
        snapshot = None
        if personal:
            if actor.user_id != user_id:
                raise HTTPException(403, "只能修改本人密码")
            async with self.factory() as db:
                snapshot = await db.get(User, user_id)
            if snapshot is None or snapshot.deleted:
                raise HTTPException(404, "用户不存在")
            valid, _ = await self.passwords.verify(old_password, snapshot.password_hash)
            if not valid:
                raise HTTPException(400, "原密码错误")
        encoded = await self.passwords.hash(new_password)
        async with self.factory() as db, db.begin():
            if not personal:
                await admin_guard(db, actor)
            user = await locked_user(db, user_id)
            if personal and (user.status != 1 or user.email_verified != 1):
                raise unauthorized()
            if snapshot is not None and (user.password_hash != snapshot.password_hash or user.credentials_version != snapshot.credentials_version):
                raise HTTPException(409, "密码已变化，请重新验证")
            user.password_hash = encoded
            user.credentials_version += 1
            user.email_version += 1
            await revoke_sessions(db, user_id)
        return {"message": "密码修改成功，请重新登录"}

    async def statistics(self, user_id):
        """只汇总本人未删除文档，空集合计数和累计值均为0。"""
        async with self.factory() as db:
            user = await db.get(User, user_id)
            if user is None or user.deleted:
                raise HTTPException(404, "用户不存在")
            row = (await db.execute(select(func.count(), func.coalesce(func.sum(Document.view_count), 0),
                func.coalesce(func.sum(Document.like_count), 0), func.coalesce(func.sum(Document.comment_count), 0))
                .where(Document.author_id == user_id, Document.deleted.is_(False)))).one()
        return dict(zip(("documentCount", "viewCount", "likeCount", "commentCount"), row))


def role_response(role):
    """将Role模型映射为角色视图；角色编码承担权限身份，名称仅用于展示。"""
    return RoleResponse(id=str(role.id), role_name=role.name, role_code=role.code,
                        description=role.description, status=role.status)


class RoleService:
    """管理员角色CRUD，内置角色保护与关联检查由PG事务协调。"""
    def __init__(self, factory):
        """保存独立PG会话工厂。"""
        self.factory = factory

    async def get(self, role_id):
        """读取角色详情，不存在时404。"""
        async with self.factory() as db:
            role = await db.get(Role, role_id)
            if role is None:
                raise HTTPException(404, "角色不存在")
            return role_response(role)

    async def list(self):
        """读取启用角色并按名称/ID稳定排序。"""
        async with self.factory() as db:
            rows = (await db.scalars(select(Role).where(Role.status == 1).order_by(Role.name, Role.id))).all()
            return [role_response(row) for row in rows]

    async def create(self, actor, payload):
        """在管理员事务中创建唯一编码角色，返回角色视图。"""
        role_id = await next_snowflake_id_async()
        try:
            async with self.factory() as db, db.begin():
                await admin_guard(db, actor)
                role = Role(id=role_id, code=payload.role_code, name=payload.role_name,
                            description=payload.description, status=1)
                db.add(role)
                await db.flush()
        except IntegrityError as exc:
            conflict(exc)
        return role_response(role)

    async def update(self, actor, role_id, payload):
        """在管理员锁下改角色显示属性/状态，内置ADMIN不能停用。"""
        async with self.factory() as db, db.begin():
            await admin_guard(db, actor)
            role = (await db.scalars(select(Role).where(Role.id == role_id).with_for_update())).one_or_none()
            if role is None:
                raise HTTPException(404, "角色不存在")
            if role.code == ADMIN and payload.status == 0:
                raise HTTPException(400, "不能停用内置管理员角色")
            for name, value in payload.model_dump(exclude_unset=True).items():
                setattr(role, "name" if name == "role_name" else name, value)
        return role_response(role)

    async def delete(self, actor, role_id):
        """在管理员事务内删除无关联自定义角色，内置角色不能删除。"""
        async with self.factory() as db, db.begin():
            await admin_guard(db, actor)
            role = (await db.scalars(select(Role).where(Role.id == role_id).with_for_update())).one_or_none()
            if role is None:
                raise HTTPException(404, "角色不存在")
            if role.code in (ADMIN, REVIEWER, USER):
                raise HTTPException(400, "内置角色不能删除")
            bound = (await db.execute(select(func.count()).select_from(UserRole).where(UserRole.role_id == role_id))).scalar_one()
            if bound:
                raise HTTPException(400, "角色仍有关联用户，无法删除")
            from app.models.rbac import RolePermission
            permissions = (await db.execute(select(func.count()).select_from(RolePermission).where(RolePermission.role_id == role_id))).scalar_one()
            if permissions:
                raise HTTPException(400, "角色仍有权限关联，请先解除授权")
            await db.delete(role)
        return {"message": "删除成功"}
