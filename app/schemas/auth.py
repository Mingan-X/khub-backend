"""使用 JSON 登录契约，校验与响应均使用 camelCase。"""

from pydantic import BaseModel, ConfigDict, Field, SecretStr, EmailStr, field_validator
from pydantic.alias_generators import to_camel


class AuthBody(BaseModel):
    model_config = ConfigDict(alias_generator=to_camel, populate_by_name=True, extra="forbid")


class LoginRequest(AuthBody):
    """密码原样处理：空格也是密码的一部分，不 trim 或截断。"""
    username: str = Field(min_length=3, max_length=50)
    password: SecretStr = Field(min_length=1, max_length=128)

    @field_validator("username")
    @classmethod
    def clean_username(cls, value: str) -> str:
        if value != value.strip() or not value.strip():
            raise ValueError("用户名不能有首尾空格")
        return value


class RegisterRequest(LoginRequest):
    """注册只赋普通用户角色；不接受角色或账号 ID。"""
    password: SecretStr = Field(min_length=12, max_length=128)
    real_name: str | None = Field(default=None, max_length=100)
    email: EmailStr | None = Field(default=None, max_length=255)


class RefreshRequest(AuthBody):
    refresh_token: SecretStr = Field(min_length=1, max_length=4096)


class UserInfo(AuthBody):
    user_id: str
    username: str
    real_name: str | None = None
    avatar: str | None = None
    email: str | None = None
    roles: list[str]
    permissions: list[str] = Field(default_factory=list)
    team_ids: list[str] = Field(default_factory=list)


class TokenResponse(AuthBody):
    access_token: str
    refresh_token: str
    token_type: str = "Bearer"
    expires_in: int
    user_info: UserInfo
