"""认证依赖与路由；业务请求使用 HTTP Bearer，登录使用 JSON 请求体。"""

from fastapi import APIRouter, Depends, HTTPException, Request, Response, Query
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from sqlalchemy.exc import SQLAlchemyError

from app.core.security import ADMIN, REVIEWER, Principal, unauthorized
from app.schemas.auth import LoginRequest, RefreshRequest, RegisterRequest, TokenResponse, UserInfo
from app.services.auth import AuthService
from app.schemas.user import SendResetCodeRequest, ResetPasswordEmailRequest, ResendActivationRequest
from app.core.permissions import has_any_permission

bearer = HTTPBearer(auto_error=False)


def public(endpoint):
    """显式标记无需认证的入口，供应用默认保护依赖读取。"""
    endpoint.public = True
    return endpoint


def get_auth_service(request: Request) -> AuthService:
    return request.app.state.auth_service


async def get_current_user(request: Request, credentials: HTTPAuthorizationCredentials | None = Depends(bearer),
                           service: AuthService = Depends(get_auth_service)) -> Principal:
    """独立短认证会话；不让 PG 自动开启的读事务污染文档写事务。"""
    if hasattr(request.state, "actor"):
        return request.state.actor
    if credentials is None or credentials.scheme.lower() != "bearer":
        raise unauthorized()
    return await service.current(credentials.credentials)


async def default_auth_guard(request: Request, credentials: HTTPAuthorizationCredentials | None = Depends(bearer)):
    """新增业务路由默认要求认证；只有明确标记 public 才能跳过。"""
    if getattr(request.scope.get("endpoint"), "public", False):
        return
    actor = await get_current_user(request, credentials, get_auth_service(request))
    request.state.actor = actor


def require_roles(*codes: str):
    """接口角色门禁；没有匹配角色返回403，不替代对象权限检查。"""
    async def dependency(actor: Principal = Depends(get_current_user)) -> Principal:
        if not set(codes).intersection(actor.role_codes):
            raise HTTPException(403, "当前角色无权执行此操作")
        return actor
    return dependency


reviewer_user = require_roles(ADMIN, REVIEWER)
admin_user = require_roles(ADMIN)


def require_permissions(*codes):
    """ADMIN豁免，否则任一码匹配；不代替另行声明的角色门禁。"""
    async def dependency(actor: Principal = Depends(get_current_user)):
        if not has_any_permission(actor, codes):
            raise HTTPException(403, "缺少接口要求的权限码")
        return actor
    return dependency
router = APIRouter(prefix="/auth", tags=["auth"])


@router.post("/register", status_code=201)
@public
async def register(payload: RegisterRequest, response: Response, service: AuthService = Depends(get_auth_service)):
    response.headers["Cache-Control"] = "no-store"
    return await service.register(payload)


@router.post("/login", response_model=TokenResponse)
@public
async def login(payload: LoginRequest, response: Response, service: AuthService = Depends(get_auth_service)):
    response.headers["Cache-Control"] = "no-store"
    return await service.login(payload.username, payload.password.get_secret_value())


@router.post("/refresh", response_model=TokenResponse)
@public
async def refresh(payload: RefreshRequest, response: Response, service: AuthService = Depends(get_auth_service)):
    response.headers["Cache-Control"] = "no-store"
    return await service.refresh(payload.refresh_token.get_secret_value())


@router.get("/me", response_model=UserInfo)
async def me(response: Response, actor: Principal = Depends(get_current_user)):
    response.headers["Cache-Control"] = "private, no-store"
    # 附属展示信息在服务中读取，避免依赖 JWT 中的姓名。
    return UserInfo(user_id=str(actor.user_id), username=actor.username, real_name=actor.real_name,
                    email=actor.email, avatar=actor.avatar, roles=list(actor.role_codes), permissions=list(actor.permissions),
                    team_ids=[str(v) for v in actor.team_ids])


@router.get("/reviewer-ids", response_model=list[str])
async def reviewers(actor: Principal = Depends(reviewer_user), service: AuthService = Depends(get_auth_service)):
    return await service.reviewer_ids()


@router.post("/logout")
async def logout(response: Response, actor: Principal = Depends(get_current_user),
                 service: AuthService = Depends(get_auth_service)):
    response.headers["Cache-Control"] = "no-store"
    return await service.logout(actor)


def email_auth_service(request: Request):
    """取得应用生命周期中的邮箱业务编排服务。"""
    return request.app.state.email_auth_service


@router.get("/verify-email")
@public
async def verify_email(token: str = Query(min_length=1, max_length=256), service=Depends(email_auth_service)):
    """消费激活令牌并确认邮箱；公开兼容GET，响应不含令牌。"""
    return await service.verify(token)


@router.post("/email/resend-activation")
@public
async def resend_activation(payload: ResendActivationRequest, service=Depends(email_auth_service)):
    """公开重发当前激活邮件，返回通用消息并共享冷却。"""
    return await service.resend(payload.username)


@router.post("/password/reset/send-code")
@public
async def send_reset_code(payload: SendResetCodeRequest, service=Depends(email_auth_service)):
    """公开申请邮箱找回码，不以404暴露注册邮箱。"""
    return await service.send_reset(payload.email)


@router.post("/password/reset")
@public
async def email_reset_password(payload: ResetPasswordEmailRequest, service=Depends(email_auth_service)):
    """验证一次性六位码并重置密码，成功需重新登录。"""
    return await service.reset(payload.email, payload.code, payload.new_password.get_secret_value())
