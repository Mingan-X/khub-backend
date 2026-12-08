"""协作操作复核实时身份，不复用聊天专用search权限门禁。"""
from sqlalchemy import select
from fastapi import HTTPException
from app.models.auth import User,AuthSession
from app.core.security import utc_now,unauthorized
from app.core.permissions import effective_permission_codes
from app.services.auth import role_codes
from app.services.team_access import accessible_team_ids


async def current_actor_in_transaction(db,actor):
    user=await db.scalar(select(User).where(User.id==actor.user_id))
    session=await db.scalar(select(AuthSession).where(AuthSession.id==actor.session_id,AuthSession.user_id==actor.user_id))
    if user is None or user.deleted or user.status!=1 or user.email_verified!=1 or session is None or session.revoked_at is not None or session.expires_at<=utc_now():raise unauthorized()
    roles=await role_codes(db,user.id);codes=await effective_permission_codes(db,user.id,roles);teams=await accessible_team_ids(db,user.id)
    if set(roles)!=set(actor.role_codes) or set(codes)!=set(actor.permissions) or set(teams)!=set(actor.team_ids):raise HTTPException(409,'权限在操作期间变化，请刷新')
