"""一个SQL语句合并有效授权；权限数组来自当前PG，不写入JWT。"""

from sqlalchemy import select, union
from app.core.security import ADMIN
from app.core.permission_catalog import ADMIN_OPERATION_PERMISSIONS
from app.models.auth import Role, UserRole
from app.models.rbac import Permission, RolePermission, UserPermission


def permission_statement(user_id):
    """两种来源均过滤权限有效性，角色来源额外过滤Role.status。"""
    direct = select(Permission.permission_code.label("code")).join(UserPermission,
        UserPermission.permission_id == Permission.id).where(UserPermission.user_id == user_id,
        Permission.status == 1, Permission.deleted.is_(False))
    via_role = select(Permission.permission_code.label("code")).join(RolePermission,
        RolePermission.permission_id == Permission.id).join(Role, Role.id == RolePermission.role_id).join(
        UserRole, UserRole.role_id == Role.id).where(UserRole.user_id == user_id,
        Role.status == 1, Permission.status == 1, Permission.deleted.is_(False))
    combined = union(direct, via_role).subquery()
    return select(combined.c.code).order_by(combined.c.code)


async def effective_permission_codes(db, user_id, roles):
    """相加去重；ADMIN追加内置操作权限码，父节点不构成授权继承。"""
    codes = set((await db.scalars(permission_statement(user_id))).all())
    if ADMIN in roles:
        codes.update(ADMIN_OPERATION_PERMISSIONS)
    return tuple(sorted(codes))


def has_any_permission(actor, required):
    """只检查当前权限这一层，不代替角色/对象/会话门禁。"""
    return actor.is_admin or not required or bool(set(required).intersection(actor.permissions))
