"""权限目录、直接/角色授权业务；所有管理写操作共用ADMIN锁和PG事务。"""

from fastapi import HTTPException
from sqlalchemy import select, delete, update, func
from sqlalchemy.exc import IntegrityError
from app.core.snowflake import next_snowflake_id_async
from app.core.permission_catalog import BUILTIN_PERMISSION_IDS
from app.core.permissions import effective_permission_codes
from app.models.auth import Role, UserRole, AuthSession
from app.models.rbac import Permission, RolePermission, UserPermission
from app.schemas.rbac import PermissionResponse, PermissionPage
from app.services.user import admin_guard, locked_user, revoke_sessions, conflict
from app.services.auth import role_codes
from app.services.hierarchy import validate_parent, build_tree


async def locked_permission(db, permission_id):
    """锁住未删除权限；目录管理与授权验证使用同一管理锁顺序。"""
    row = (await db.scalars(select(Permission).where(Permission.id == permission_id,
        Permission.deleted.is_(False)).with_for_update())).one_or_none()
    if row is None:
        raise HTTPException(404, "权限不存在")
    return row


async def permission_binding_count(db, permission_id):
    """直接/角色任一关联存在，即不能删除或改变其授权身份。"""
    role_count = (await db.execute(select(func.count()).select_from(RolePermission)
        .where(RolePermission.permission_id == permission_id))).scalar_one()
    user_count = (await db.execute(select(func.count()).select_from(UserPermission)
        .where(UserPermission.permission_id == permission_id))).scalar_one()
    return role_count + user_count


class PermissionService:
    """显式关系模型，不把目录apiUrl/method变成动态路由权限。"""
    def __init__(self, factory):
        """注入PG会话工厂，认证和管理事务不共用请求读会话。"""
        self.factory = factory

    async def list(self, parent_id=None):
        """有效列表/子列表按sort、创建时间、ID稳定排序。"""
        conditions = [Permission.deleted.is_(False), Permission.status == 1]
        if parent_id is not None:
            conditions.append(Permission.parent_id == parent_id)
        async with self.factory() as db:
            if parent_id not in (None, 0):
                row = await db.get(Permission, parent_id)
                if row is None or row.deleted:
                    raise HTTPException(404, "父权限不存在")
            rows = (await db.scalars(select(Permission).where(*conditions).order_by(
                Permission.sort, Permission.created_at, Permission.id))).all()
            return [PermissionResponse.model_validate(row) for row in rows]

    async def get(self, permission_id):
        """单项详情包含状态，软删项404。"""
        async with self.factory() as db:
            row = await db.get(Permission, permission_id)
            if row is None or row.deleted:
                raise HTTPException(404, "权限不存在")
            return PermissionResponse.model_validate(row)

    async def page(self, query):
        """统计/页共享条件，管理分页可显示禁用但未删除项。"""
        from sqlalchemy import or_
        filters = [Permission.deleted.is_(False)]
        if query.keyword and query.keyword.strip():
            pattern = "%" + query.keyword.strip() + "%"
            filters.append(or_(Permission.permission_name.ilike(pattern), Permission.permission_code.ilike(pattern)))
        async with self.factory() as db:
            count = (await db.execute(select(func.count()).select_from(Permission).where(*filters))).scalar_one()
            rows = (await db.scalars(select(Permission).where(*filters).order_by(Permission.sort,
                Permission.created_at, Permission.id).offset((query.page-1)*query.page_size).limit(query.page_size))).all()
            return PermissionPage(items=[PermissionResponse.model_validate(r) for r in rows], total=count,
                                  page=query.page, page_size=query.page_size)

    async def tree(self):
        """管理树只显示启用节点，但校验整棵未删除父树。"""
        async with self.factory() as db:
            rows = (await db.scalars(select(Permission).where(Permission.deleted.is_(False))
                .order_by(Permission.sort, Permission.created_at, Permission.id))).all()
            return build_tree(rows, PermissionResponse)

    async def create(self, actor, payload):
        """生成一次ID，先验证拟父树，再在PG事务新增。"""
        permission_id = await next_snowflake_id_async()
        try:
            async with self.factory() as db, db.begin():
                await admin_guard(db, actor)
                values = payload.model_dump()
                values["parent_id"] = int(values["parent_id"])
                await validate_parent(db, Permission, permission_id, values["parent_id"])
                row = Permission(id=permission_id, **values)
                db.add(row)
                await db.flush()
        except IntegrityError as exc:
            conflict(exc)
        return PermissionResponse.model_validate(row)

    async def update(self, actor, permission_id, payload):
        """保护内置/已绑定code；状态变化影响的是本条权限，不递归禁用子项。"""
        try:
            async with self.factory() as db, db.begin():
                await admin_guard(db, actor)
                row = await locked_permission(db, permission_id)
                changes = payload.model_dump(exclude_unset=True)
                if "permission_code" in changes and changes["permission_code"] != row.permission_code:
                    if permission_id in BUILTIN_PERMISSION_IDS:
                        raise HTTPException(400, "内置权限编码不可修改")
                    if await permission_binding_count(db, permission_id):
                        raise HTTPException(409, "权限已绑定，请先解除授权再修改编码")
                if "parent_id" in changes:
                    changes["parent_id"] = int(changes["parent_id"])
                    await validate_parent(db, Permission, permission_id, changes["parent_id"])
                for name, value in changes.items():
                    setattr(row, name, value)
                await db.flush()
                await db.refresh(row)
        except IntegrityError as exc:
            conflict(exc)
        return PermissionResponse.model_validate(row)

    async def delete(self, actor, permission_id):
        """叶节点且无关联才能软删，全局唯一code仍保留不可复用。"""
        async with self.factory() as db, db.begin():
            await admin_guard(db, actor)
            row = await locked_permission(db, permission_id)
            if permission_id in BUILTIN_PERMISSION_IDS:
                raise HTTPException(400, "内置权限不可删除")
            children = (await db.execute(select(func.count()).select_from(Permission).where(
                Permission.parent_id == permission_id, Permission.deleted.is_(False)))).scalar_one()
            if children or await permission_binding_count(db, permission_id):
                raise HTTPException(400, "权限仍有子节点或关联授权")
            row.deleted = True
        return {"message": "删除成功"}

    async def role_ids(self, role_id):
        """返回保存的关联，不把禁用角色的配置误认为生效权限。"""
        async with self.factory() as db:
            if await db.get(Role, role_id) is None:
                raise HTTPException(404, "角色不存在")
            ids = (await db.scalars(select(RolePermission.permission_id).where(RolePermission.role_id == role_id)
                .order_by(RolePermission.permission_id))).all()
            return {"roleId": str(role_id), "permissionIds": [str(v) for v in ids]}

    async def user_ids(self, user_id):
        """用户详情区分有效code与直接绑定ID，二者用途不同。"""
        from app.models.auth import User
        async with self.factory() as db:
            user = await db.get(User, user_id)
            if user is None or user.deleted:
                raise HTTPException(404, "用户不存在")
            ids = (await db.scalars(select(UserPermission.permission_id).where(UserPermission.user_id == user_id)
                .order_by(UserPermission.permission_id))).all()
            codes = await effective_permission_codes(db, user_id, await role_codes(db, user_id))
            return {"userId": str(user_id), "permissionCodes": list(codes), "directPermissionIds": [str(v) for v in ids]}

    async def assign(self, actor, target_id, ids, *, role=False):
        """一次验证、全量替换、撤销受影响会话在同PG事务中完成。"""
        ids = list(dict.fromkeys(int(v) for v in ids))
        model = RolePermission if role else UserPermission
        target_field = model.role_id if role else model.user_id
        async with self.factory() as db, db.begin():
            await admin_guard(db, actor)
            if role:
                target = (await db.scalars(select(Role).where(Role.id == target_id).with_for_update())).one_or_none()
                if target is None:
                    raise HTTPException(404, "角色不存在")
            else:
                await locked_user(db, target_id)
            rows = (await db.scalars(select(Permission).where(Permission.id.in_(ids), Permission.status == 1,
                Permission.deleted.is_(False)).order_by(Permission.id).with_for_update())).all() if ids else []
            if len(rows) != len(ids):
                raise HTTPException(404, "部分权限不存在或已禁用")
            await db.execute(delete(model).where(target_field == target_id))
            db.add_all([model(**{"role_id" if role else "user_id": target_id, "permission_id": p}) for p in ids])
            await db.flush()
            if role:
                users = select(UserRole.user_id).where(UserRole.role_id == target_id)
                from app.core.security import utc_now
                await db.execute(update(AuthSession).where(AuthSession.user_id.in_(users), AuthSession.revoked_at.is_(None))
                    .values(revoked_at=utc_now()))
            else:
                await revoke_sessions(db, target_id)
        return {"roleId" if role else "userId": str(target_id), "permissionIds": [str(v) for v in ids]}
