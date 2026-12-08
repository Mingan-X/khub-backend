"""V15团队读权与绑定规则：直接成员∪负责人，启用且未删除，无树继承。"""

from sqlalchemy import select, exists, or_
from fastapi import HTTPException
from app.models.rbac import Team, TeamMember


def member_condition(user_id):
    """EXISTS避免成员/负责人并集导致重复文档和错误计数。"""
    return or_(Team.leader_id == user_id, exists(select(TeamMember.team_id).where(
        TeamMember.team_id == Team.id, TeamMember.user_id == user_id)))


def accessible_teams(user_id):
    return select(Team).where(Team.deleted.is_(False), Team.status == 1, member_condition(user_id))


async def accessible_team_ids(db, user_id):
    """逐请求读当前关系，ID只作响应/快照，不写入JWT。"""
    return tuple((await db.scalars(accessible_teams(user_id).with_only_columns(Team.id).order_by(Team.id))).all())


async def validate_binding(db, actor, team_id, *, lock=False):
    """新建/改变关联才调用；锁Team与现有团队管理串行，不持锁等待模型。"""
    if actor is None or team_id is None:
        return
    statement = select(Team).where(Team.id == int(team_id), Team.deleted.is_(False), Team.status == 1)
    if lock:
        statement = statement.with_for_update(read=True)
    row = (await db.scalars(statement)).one_or_none()
    if row is None:
        raise HTTPException(403, "所选团队不可用，请刷新团队列表")
    if not actor.is_admin and row.leader_id != actor.user_id:
        member = await db.scalar(select(TeamMember.user_id).where(
            TeamMember.team_id == row.id, TeamMember.user_id == actor.user_id))
        if member is None:
            raise HTTPException(403, "只能选择自己所属的有效团队")


async def team_availability(db, ids):
    """展示只返回关联团队是否有效，不泄漏其它团队名称。"""
    ids = {int(value) for value in ids if value is not None}
    if not ids:
        return set()
    return set((await db.scalars(select(Team.id).where(Team.id.in_(ids), Team.deleted.is_(False), Team.status == 1))).all())
