"""用户和角色管理接口；公开路由没有客户端指定的调用者身份。"""

from typing import Annotated
from fastapi import APIRouter, Depends, Path, Query, Request
from app.api.auth import get_current_user, admin_user, require_permissions
from app.core.security import Principal
from app.schemas.user import (CreateUserRequest, UpdateProfileRequest, UpdateUserRequest, QueryUserRequest,
    AssignRolesRequest, ChangePasswordRequest, PasswordRequest, UserResponse, UserListResponse,
    CreateRoleRequest, UpdateRoleRequest, RoleResponse)


def user_service(request: Request):
    """获取应用生命周期创建的共享用户服务。"""
    return request.app.state.user_service


def role_service(request: Request):
    """获取应用生命周期创建的共享角色服务。"""
    return request.app.state.role_service


users = APIRouter(prefix="/users", tags=["users"], dependencies=[Depends(get_current_user)])
roles = APIRouter(prefix="/roles", tags=["roles"], dependencies=[Depends(admin_user)])


@users.put("/me", response_model=UserResponse)
async def update_me(payload: UpdateProfileRequest, actor: Principal = Depends(get_current_user), service=Depends(user_service)):
    """仅从Principal确定本人ID，返回更新VO或待确认邮箱。"""
    return await service.update(actor, actor.user_id, payload, personal=True)


@users.get("/me/stats")
async def my_statistics(actor: Principal = Depends(get_current_user), service=Depends(user_service)):
    """返回当前用户未删除文档的计数/浏览/点赞/评论汇总。"""
    return await service.statistics(actor.user_id)


@users.put("/password/change")
async def change_password(payload: ChangePasswordRequest, actor: Principal = Depends(get_current_user), service=Depends(user_service)):
    """使用登录者ID和旧密码改密，成功后所有旧登录均失效。"""
    return await service.password(actor, actor.user_id, payload.new_password.get_secret_value(),
                                  payload.old_password.get_secret_value(), personal=True)


@users.get("/page", response_model=UserListResponse)
async def page_users(query: Annotated[QueryUserRequest, Query()], actor: Principal = Depends(admin_user), service=Depends(user_service)):
    """管理员分页查询，roleCode/status/keyword来自校验后的Query模型。"""
    return await service.page(query)


@users.post("", response_model=UserResponse, status_code=201)
async def create_user(payload: CreateUserRequest, actor: Principal = Depends(admin_user), service=Depends(user_service)):
    """管理员预置用户与角色，返回无密码VO，成功201。"""
    return await service.create(actor, payload)


@users.get("/{user_id}", response_model=UserResponse)
async def get_user(user_id: int = Path(gt=0, le=2**63-1), actor: Principal = Depends(admin_user), service=Depends(user_service)):
    """管理员按正BIGINT查看用户，未找到404。"""
    return await service.get(user_id)


@users.put("/{user_id}", response_model=UserResponse)
async def update_user(payload: UpdateUserRequest, user_id: int = Path(gt=0, le=2**63-1),
                      actor: Principal = Depends(admin_user), service=Depends(user_service)):
    """管理员改资料/状态；邮箱变更仍需确认，不直接认定已验证。"""
    return await service.update(actor, user_id, payload)


@users.delete("/{user_id}")
async def delete_user(user_id: int = Path(gt=0, le=2**63-1), actor: Principal = Depends(admin_user), service=Depends(user_service)):
    """管理员软删用户，最后有效管理员不能删除。"""
    return await service.delete(actor, user_id)


@users.put("/{user_id}/password/reset")
async def reset_user_password(payload: PasswordRequest, user_id: int = Path(gt=0, le=2**63-1),
                              actor: Principal = Depends(admin_user), service=Depends(user_service)):
    """管理员重置目标密码并撤销目标的全部会话。"""
    return await service.password(actor, user_id, payload.new_password.get_secret_value())


@users.get("/{user_id}/roles")
async def get_user_roles(user_id: int = Path(gt=0, le=2**63-1), actor: Principal = Depends(admin_user), service=Depends(user_service)):
    """管理员读取目标用户有效角色编码。"""
    return await service.roles(user_id)


@users.put("/{user_id}/roles", dependencies=[Depends(require_permissions("system:user"))])
async def replace_user_roles(payload: AssignRolesRequest, user_id: int = Path(gt=0, le=2**63-1),
                             actor: Principal = Depends(admin_user), service=Depends(user_service)):
    """管理员全量替换角色，去重、原子提交并保留最后管理员。"""
    return await service.replace_roles(actor, user_id, payload.role_codes)


@roles.get("/list", response_model=list[RoleResponse])
async def list_roles(service=Depends(role_service)):
    """管理员读取启用角色列表。"""
    return await service.list()


@roles.post("", response_model=RoleResponse, status_code=201)
async def create_role(payload: CreateRoleRequest, actor: Principal = Depends(admin_user), service=Depends(role_service)):
    """管理员创建唯一编码角色，编码之后不可编辑。"""
    return await service.create(actor, payload)


@roles.get("/{role_id}", response_model=RoleResponse)
async def get_role(role_id: int = Path(gt=0, le=2**63-1), service=Depends(role_service)):
    """管理员读取角色详情，包含状态。"""
    return await service.get(role_id)


@roles.put("/{role_id}", response_model=RoleResponse)
async def update_role(payload: UpdateRoleRequest, role_id: int = Path(gt=0, le=2**63-1),
                      actor: Principal = Depends(admin_user), service=Depends(role_service)):
    """管理员改名称/描述/状态，不可停用内置ADMIN。"""
    return await service.update(actor, role_id, payload)


@roles.delete("/{role_id}")
async def delete_role(role_id: int = Path(gt=0, le=2**63-1), actor: Principal = Depends(admin_user), service=Depends(role_service)):
    """管理员删除无关联自定义角色，内置角色不能删除。"""
    return await service.delete(actor, role_id)
