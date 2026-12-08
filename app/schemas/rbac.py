"""V9 DTO/VO：ID字符串、严格类型/长度、null与省略区分。"""

from datetime import datetime
from typing import Annotated
from pydantic import Field, field_serializer, field_validator, model_validator, ConfigDict, RootModel
from app.schemas.auth import AuthBody


def bigint(value, *, root=False):
    """关系ID使用规范十进制字符串，根允许0，不接受前导零。"""
    if value is None:
        return None
    import re
    if not isinstance(value, str) or not re.fullmatch(r"0|[1-9][0-9]{0,18}", value):
        raise ValueError("ID必须是规范十进制字符串")
    if int(value) > 2**63-1 or int(value) < (0 if root else 1):
        raise ValueError("ID超出范围")
    return value


class PermissionCreate(AuthBody):
    """menu/api路径只是元数据，不能改变服务端门禁声明。"""
    permission_name: str = Field(min_length=1, max_length=50)
    permission_code: str = Field(min_length=1, max_length=100)
    permission_type: int = Field(strict=True, ge=1, le=3)
    parent_id: str = "0"
    menu_url: str | None = Field(default=None, max_length=200)
    api_url: str | None = Field(default=None, max_length=500)
    method: str | None = Field(default=None, max_length=10)
    icon: str | None = Field(default=None, max_length=50)
    sort: int = Field(default=0, strict=True, ge=-(2**31), le=2**31-1)
    status: int = Field(default=1, strict=True, ge=0, le=1)

    @field_validator("permission_name", "permission_code")
    @classmethod
    def content(cls, value):
        if not value.strip():
            raise ValueError("名称和编码不能为空白")
        if any(c in value for c in "\r\n\x00"):
            raise ValueError("名称和编码不能含控制字符")
        return value.strip()

    @field_validator("parent_id")
    @classmethod
    def parent(cls, value):
        return bigint(value, root=True)

    @field_validator("method")
    @classmethod
    def verb(cls, value):
        if value is not None:
            value = value.upper()
            if value not in {"GET", "POST", "PUT", "PATCH", "DELETE", "HEAD", "OPTIONS"}:
                raise ValueError("HTTP方法无效")
        return value


class PermissionUpdate(AuthBody):
    """省略保留，nullable字段null清空；非空列拒绝null。"""
    permission_name: str | None = Field(default=None, min_length=1, max_length=50)
    permission_code: str | None = Field(default=None, min_length=1, max_length=100)
    permission_type: int | None = Field(default=None, strict=True, ge=1, le=3)
    parent_id: str | None = None
    menu_url: str | None = Field(default=None, max_length=200)
    api_url: str | None = Field(default=None, max_length=500)
    method: str | None = Field(default=None, max_length=10)
    icon: str | None = Field(default=None, max_length=50)
    sort: int | None = Field(default=None, strict=True, ge=-(2**31), le=2**31-1)
    status: int | None = Field(default=None, strict=True, ge=0, le=1)
    _parent = field_validator("parent_id")(PermissionCreate.parent.__func__)
    _method = field_validator("method")(PermissionCreate.verb.__func__)

    @model_validator(mode="after")
    def required_columns(self):
        for key in ("permission_name", "permission_code", "permission_type", "parent_id", "sort", "status"):
            if key in self.model_fields_set and getattr(self, key) is None:
                raise ValueError(key + "不能为null")
        for key in ("permission_name", "permission_code"):
            if getattr(self, key) is not None:
                setattr(self, key, PermissionCreate.content(getattr(self, key)))
        return self


class AssignPermissionIds(AuthBody):
    """权限ID数组去重，空列表表示清空这一来源。"""
    permission_ids: list[str] = Field(max_length=500)

    @field_validator("permission_ids")
    @classmethod
    def ids(cls, values):
        return list(dict.fromkeys(bigint(v) for v in values))


class QueryPermission(AuthBody):
    """管理分页参数，页码从1开始。"""
    keyword: str | None = Field(default=None, max_length=255)
    page: int = Field(default=1, ge=1)
    page_size: int = Field(default=20, ge=1, le=100)


class PermissionResponse(AuthBody):
    """BIGINT转字符串，路径/方法为展示元数据。"""
    model_config = ConfigDict(**AuthBody.model_config, from_attributes=True)
    id: int
    parent_id: int
    permission_name: str
    permission_code: str
    permission_type: int
    menu_url: str | None
    api_url: str | None
    method: str | None
    icon: str | None
    sort: int
    status: int
    created_at: datetime
    updated_at: datetime
    deleted: bool

    @field_serializer("id", "parent_id")
    def id_string(self, value):
        return str(value)


class PermissionPage(AuthBody):
    """分页列表和完整匹配计数。"""
    items: list[PermissionResponse]
    total: int
    page: int
    page_size: int


class TeamCreate(AuthBody):
    """创建组织元数据，不自动创建成员关系。"""
    team_name: str = Field(min_length=1, max_length=100)
    team_code: str | None = Field(default=None, max_length=50)
    description: str | None = Field(default=None, max_length=500)
    leader_id: str | None = None
    parent_id: str = "0"
    sort: int = Field(default=0, strict=True, ge=-(2**31), le=2**31-1)
    status: int = Field(default=1, strict=True, ge=0, le=1)
    _name = field_validator("team_name")(PermissionCreate.content.__func__)
    _parent = field_validator("parent_id")(PermissionCreate.parent.__func__)

    @field_validator("leader_id")
    @classmethod
    def leader(cls, value):
        return bigint(value)


class TeamUpdate(AuthBody):
    """团队资料patch，负责人/描述可清空。"""
    team_name: str | None = Field(default=None, min_length=1, max_length=100)
    team_code: str | None = Field(default=None, max_length=50)
    description: str | None = Field(default=None, max_length=500)
    leader_id: str | None = None
    parent_id: str | None = None
    sort: int | None = Field(default=None, strict=True, ge=-(2**31), le=2**31-1)
    status: int | None = Field(default=None, strict=True, ge=0, le=1)
    _parent = field_validator("parent_id")(PermissionCreate.parent.__func__)
    _leader = field_validator("leader_id")(TeamCreate.leader.__func__)

    @model_validator(mode="after")
    def required_columns(self):
        for key in ("team_name", "parent_id", "sort", "status"):
            if key in self.model_fields_set and getattr(self, key) is None:
                raise ValueError(key + "不能为null")
        if self.team_name is not None:
            self.team_name = PermissionCreate.content(self.team_name)
        return self


class QueryTeam(QueryPermission):
    """团队管理页可按状态0/1筛选。"""
    status: int | None = Field(default=None, ge=0, le=1)


class MemberIds(RootModel[list[str]]):
    """请求体直接使用用户 ID 数组。"""
    root: list[str] = Field(max_length=500)

    @field_validator("root")
    @classmethod
    def ids(cls, values):
        return list(dict.fromkeys(bigint(v) for v in values))


class TeamResponse(AuthBody):
    """团队VO，负责人字段与成员记录独立。"""
    model_config = ConfigDict(**AuthBody.model_config, from_attributes=True)
    id: int
    parent_id: int
    leader_id: int | None
    team_name: str
    team_code: str | None
    description: str | None
    sort: int
    status: int
    created_at: datetime
    updated_at: datetime
    deleted: bool

    @field_serializer("id", "parent_id", "leader_id")
    def id_string(self, value):
        return None if value is None else str(value)


class TeamDetail(TeamResponse):
    """团队详情附有效成员数。"""
    member_count: int


class TeamPage(AuthBody):
    """团队分页VO。"""
    items: list[TeamResponse]
    total: int
    page: int
    page_size: int
