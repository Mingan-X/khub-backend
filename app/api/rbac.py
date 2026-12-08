"""权限与团队管理入口；角色条件与权限码条件两层都保留。"""

from typing import Annotated
from fastapi import APIRouter, Depends, Request, Path, Query
from app.api.auth import admin_user, require_permissions, get_current_user
from app.core.security import Principal
from app.schemas.rbac import (PermissionCreate, PermissionUpdate, PermissionResponse, PermissionPage, QueryPermission,
    AssignPermissionIds, TeamCreate, TeamUpdate, TeamResponse, TeamDetail, TeamPage, QueryTeam, MemberIds)


def permission_service(request: Request):
    """取得生命周期创建的权限服务。"""
    return request.app.state.permission_service


def team_service(request: Request):
    """取得生命周期创建的团队服务。"""
    return request.app.state.team_service


permissions = APIRouter(prefix="/permissions", tags=["permissions"], dependencies=[Depends(admin_user)])
teams = APIRouter(prefix="/teams", tags=["teams"], dependencies=[Depends(admin_user), Depends(require_permissions("system:team"))])
my_teams = APIRouter(prefix="/teams", tags=["teams"])


@my_teams.get("/mine", response_model=list[TeamResponse])
async def mine(actor: Principal = Depends(get_current_user), service=Depends(team_service)):
    return await service.mine(actor)


bindings = APIRouter(tags=["permission-bindings"], dependencies=[Depends(admin_user)])
permission_read = require_permissions("system:permission")
role_permission = require_permissions("system:role")
user_permission = require_permissions("system:user")


@permissions.get("/list", response_model=list[PermissionResponse], dependencies=[Depends(permission_read)])
async def list_permissions(service=Depends(permission_service)):
    """管理员查看启用且未删除的权限目录。"""
    return await service.list()


@permissions.get("/tree", dependencies=[Depends(permission_read)])
async def permission_tree(service=Depends(permission_service)):
    """管理员查看有效权限树，不解释为授权继承。"""
    return await service.tree()


@permissions.get("/page", response_model=PermissionPage, dependencies=[Depends(permission_read)])
async def permission_page(query: Annotated[QueryPermission, Query()], service=Depends(permission_service)):
    """管理分页共用统计条件，可看到禁用项。"""
    return await service.page(query)


@permissions.post("", response_model=PermissionResponse, status_code=201)
async def create_permission(payload: PermissionCreate, actor: Principal = Depends(require_permissions("system:permission:create")), service=Depends(permission_service)):
    """在角色/权限两门禁后创建，返回字符串ID。"""
    return await service.create(actor, payload)


@permissions.get("/{permission_id}/children", response_model=list[PermissionResponse], dependencies=[Depends(permission_read)])
async def permission_children(permission_id: int = Path(ge=0, le=2**63-1), service=Depends(permission_service)):
    """查询子目录；0是树根，不是权限实体ID。"""
    return await service.list(permission_id)


@permissions.get("/{permission_id}", response_model=PermissionResponse, dependencies=[Depends(permission_read)])
async def get_permission(permission_id: int = Path(gt=0, le=2**63-1), service=Depends(permission_service)):
    """管理员读取单项详情，删除项404。"""
    return await service.get(permission_id)


@permissions.put("/{permission_id}", response_model=PermissionResponse)
async def update_permission(payload: PermissionUpdate, permission_id: int = Path(gt=0, le=2**63-1),
                            actor: Principal = Depends(require_permissions("system:permission:edit")), service=Depends(permission_service)):
    """保护权限code并检查父链，显示属性可编辑。"""
    return await service.update(actor, permission_id, payload)


@permissions.delete("/{permission_id}")
async def delete_permission(permission_id: int = Path(gt=0, le=2**63-1),
                            actor: Principal = Depends(require_permissions("system:permission:delete")), service=Depends(permission_service)):
    """仅无子/无绑定的自定义权限可软删。"""
    return await service.delete(actor, permission_id)


@bindings.get("/roles/{role_id}/permissions", dependencies=[Depends(role_permission)])
async def get_role_permissions(role_id: int = Path(gt=0, le=2**63-1), service=Depends(permission_service)):
    """读取保存的角色权限ID。"""
    return await service.role_ids(role_id)


@bindings.put("/roles/{role_id}/permissions")
async def assign_role_permissions(payload: AssignPermissionIds, role_id: int = Path(gt=0, le=2**63-1),
                                  actor: Principal = Depends(role_permission), service=Depends(permission_service)):
    """管理员全量替换角色授权，事务提交后旧会话失效。"""
    return await service.assign(actor, role_id, payload.permission_ids, role=True)


@bindings.get("/users/{user_id}/permissions", dependencies=[Depends(user_permission)])
async def get_user_permissions(user_id: int = Path(gt=0, le=2**63-1), service=Depends(permission_service)):
    """区分合并有效code与用户直接绑定ID。"""
    return await service.user_ids(user_id)


@bindings.put("/users/{user_id}/permissions")
async def assign_user_permissions(payload: AssignPermissionIds, user_id: int = Path(gt=0, le=2**63-1),
                                  actor: Principal = Depends(user_permission), service=Depends(permission_service)):
    """管理员全量替换用户直接授权，不覆盖角色授权。"""
    return await service.assign(actor, user_id, payload.permission_ids)


@teams.get("/tree")
async def team_tree(root_only: bool = Query(default=False, alias="rootOnly"), service=Depends(team_service)):
    """管理员团队树；要求管理员身份认证。"""
    return await service.tree(root_only)


@teams.get("/page", response_model=TeamPage)
async def team_page(query: Annotated[QueryTeam, Query()], service=Depends(team_service)):
    """管理员查询团队页，状态0筛选有效。"""
    return await service.page(query)


@teams.post("", response_model=TeamResponse, status_code=201)
async def create_team(payload: TeamCreate, actor: Principal = Depends(admin_user), service=Depends(team_service)):
    """校验父链和负责人，负责人不隐式成为成员。"""
    return await service.create(actor, payload)


@teams.get("/{team_id}", response_model=TeamDetail)
async def team_detail(team_id: int = Path(gt=0, le=2**63-1), service=Depends(team_service)):
    """返回团队详情与有效成员数。"""
    return await service.detail(team_id)


@teams.put("/{team_id}", response_model=TeamResponse)
async def update_team(payload: TeamUpdate, team_id: int = Path(gt=0, le=2**63-1),
                      actor: Principal = Depends(admin_user), service=Depends(team_service)):
    """管理员变更父链/资料，允许显式清空负责人。"""
    return await service.update(actor, team_id, payload)


@teams.delete("/{team_id}")
async def delete_team(team_id: int = Path(gt=0, le=2**63-1), actor: Principal = Depends(admin_user), service=Depends(team_service)):
    """叶团队软删和成员清理同PG事务。"""
    return await service.delete(actor, team_id)


@teams.get("/{team_id}/members")
async def team_members(team_id: int = Path(gt=0, le=2**63-1), service=Depends(team_service)):
    """列表与成员数共同排除已删除用户。"""
    return await service.members(team_id)


@teams.post("/{team_id}/members", response_model=bool)
async def add_members(payload: MemberIds, team_id: int = Path(gt=0, le=2**63-1),
                      actor: Principal = Depends(admin_user), service=Depends(team_service)):
    """请求体保持ID数组，去重后幂等批量加入。"""
    return await service.change_members(actor, team_id, payload.root)


@teams.delete("/{team_id}/members", response_model=bool)
async def remove_members(payload: MemberIds, team_id: int = Path(gt=0, le=2**63-1),
                         actor: Principal = Depends(admin_user), service=Depends(team_service)):
    """幂等移除成员，不自动清空leaderId。"""
    return await service.change_members(actor, team_id, payload.root, remove=True)
