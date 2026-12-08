"""V8 用户/角色管理契约：BIGINT 字符串，显式 null 清空，密码隐藏表示。"""

from datetime import datetime
from pydantic import Field, SecretStr, EmailStr, field_validator, model_validator
from app.schemas.auth import AuthBody, RegisterRequest


class CreateUserRequest(RegisterRequest):
    """管理员预置账号，默认普通角色，不需要外部邮箱激活。"""
    avatar: str | None = Field(default=None, max_length=500)
    status: int = Field(default=1, strict=True, ge=0, le=1)
    role_codes: list[str] = Field(default_factory=lambda: ["ROLE_USER"], min_length=1, max_length=50)


class UpdateProfileRequest(AuthBody):
    """仅修改本人；变更/清空邮箱需要当前密码，其他字段不需要。"""
    real_name: str | None = Field(default=None, max_length=100)
    avatar: str | None = Field(default=None, max_length=500, description="仅存头像地址，不在此接口上传文件")
    email: EmailStr | None = Field(default=None, max_length=255)
    current_password: SecretStr | None = Field(default=None, max_length=128)


class UpdateUserRequest(AuthBody):
    """管理员更新用户；账号启用和邮箱验证是两个独立条件。"""
    real_name: str | None = Field(default=None, max_length=100)
    avatar: str | None = Field(default=None, max_length=500)
    email: EmailStr | None = Field(default=None, max_length=255)
    status: int | None = Field(default=None, strict=True, ge=0, le=1)

    @model_validator(mode="after")
    def non_null_status(self):
        if "status" in self.model_fields_set and self.status is None:
            raise ValueError("status不能为null")
        return self


class QueryUserRequest(AuthBody):
    keyword: str | None = Field(default=None, max_length=255)
    role_code: str | None = Field(default=None, max_length=50)
    status: int | None = Field(default=None, ge=0, le=1)
    page: int = Field(default=1, ge=1)
    page_size: int = Field(default=20, ge=1, le=100)


class AssignRolesRequest(AuthBody):
    """全量替换；空列表表示移除全部角色，仍受最后管理员保护。"""
    role_codes: list[str] = Field(max_length=50)

    @field_validator("role_codes")
    @classmethod
    def non_empty_codes(cls, value):
        if any(not v.strip() or len(v) > 50 for v in value):
            raise ValueError("角色编码不能为空或超过50字符")
        return list(dict.fromkeys(value))


class PasswordRequest(AuthBody):
    new_password: SecretStr = Field(min_length=12, max_length=128)


class ChangePasswordRequest(PasswordRequest):
    old_password: SecretStr = Field(min_length=1, max_length=128)


class SendResetCodeRequest(AuthBody):
    email: EmailStr = Field(max_length=255)


class ResetPasswordEmailRequest(PasswordRequest, SendResetCodeRequest):
    code: str = Field(pattern=r"^[0-9]{6}$")


class ResendActivationRequest(AuthBody):
    username: str = Field(min_length=3, max_length=50)


class UserResponse(AuthBody):
    """不包含密码、哈希和凭据版本；保留公开用户视图字段。"""
    id: str
    username: str
    email: str | None
    real_name: str | None
    avatar: str | None
    status: int
    last_login_at: datetime | None
    created_at: datetime
    updated_at: datetime
    role_codes: list[str]
    pending_email: str | None = None
    email_verified: int


class UserListResponse(AuthBody):
    items: list[UserResponse]
    total: int
    page: int
    page_size: int


class CreateRoleRequest(AuthBody):
    role_name: str = Field(min_length=1, max_length=100)
    role_code: str = Field(pattern=r"^[A-Z][A-Z0-9_]{1,49}$")
    description: str | None = Field(default=None, max_length=200)

    @field_validator("role_name")
    @classmethod
    def name_content(cls, value):
        if not value.strip():
            raise ValueError("角色名称不能为空白")
        return value.strip()


class UpdateRoleRequest(AuthBody):
    role_name: str | None = Field(default=None, min_length=1, max_length=100)
    description: str | None = Field(default=None, max_length=200)
    status: int | None = Field(default=None, strict=True, ge=0, le=1)

    @model_validator(mode="after")
    def non_null_required(self):
        for key in ("role_name", "status"):
            if key in self.model_fields_set and getattr(self, key) is None:
                raise ValueError(key + "不能为null")
        if self.role_name is not None:
            self.role_name = CreateRoleRequest.name_content(self.role_name)
        return self


class RoleResponse(AuthBody):
    id: str
    role_name: str
    role_code: str
    description: str | None
    status: int
