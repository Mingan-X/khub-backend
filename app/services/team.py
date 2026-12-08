"""团队组织管理，V15有效直接成员/负责人授予已发布团队稿读取权。"""

from fastapi import HTTPException
from sqlalchemy import select, func, delete, or_
from sqlalchemy.dialects.postgresql import insert
from app.models.auth import User
from app.models.rbac import Team, TeamMember
from app.schemas.rbac import TeamResponse, TeamDetail, TeamPage
from app.services.user import admin_guard
from app.services.hierarchy import validate_parent, build_tree
from app.core.snowflake import next_snowflake_id_async
from app.services.team_access import accessible_teams


async def locked_team(db, team_id):
    """统一管理锁在前，团队行锁在后；软删对象不能继续修改成员。"""
    row = (await db.scalars(select(Team).where(Team.id == team_id, Team.deleted.is_(False)).with_for_update())).one_or_none()
    if row is None:
        raise HTTPException(404, "团队不存在")
    return row


async def validate_users(db, ids):
    """新成员/负责人必须是启用、已满足验证条件且未删除的账号。"""
    found = (await db.scalars(select(User.id).where(User.id.in_(ids), User.status == 1,
        User.email_verified == 1, User.deleted.is_(False)).order_by(User.id).with_for_update())).all() if ids else []
    if len(found) != len(ids):
        raise HTTPException(404, "部分用户不存在、已禁用或未验证")


def member_statement(team_id):
    """名单和memberCount共同排除已删除用户，保留禁用成员的管理可见性。"""
    return select(TeamMember.user_id.label("userId"), TeamMember.member_role.label("memberRole"),
        User.username, User.real_name.label("realName")).join(User, User.id == TeamMember.user_id).where(
        TeamMember.team_id == team_id, User.deleted.is_(False))


class TeamService:
    """组织管理与当前有效团队查询；文档读权由统一对象权限服务判定。"""
    def __init__(self, factory):
        """注入独立短PG会话工厂。"""
        self.factory = factory

    async def mine(self, actor):
        """只列当前有效团队，不暴露全树，不通过成员身份授予管理权限。"""
        async with self.factory() as db:
            rows = (await db.scalars(accessible_teams(actor.user_id).order_by(Team.sort, Team.created_at, Team.id))).all()
            return [TeamResponse.model_validate(row) for row in rows]

    async def create(self, actor, payload):
        """校验父链及可选负责人，负责人字段不隐式插入成员关联。"""
        team_id = await next_snowflake_id_async()
        async with self.factory() as db, db.begin():
            await admin_guard(db, actor)
            values = payload.model_dump()
            values["parent_id"] = int(values["parent_id"])
            values["leader_id"] = None if values["leader_id"] is None else int(values["leader_id"])
            await validate_parent(db, Team, team_id, values["parent_id"])
            if values["leader_id"] is not None:
                await validate_users(db, [values["leader_id"]])
            row = Team(id=team_id, **values)
            db.add(row)
            await db.flush()
        return TeamResponse.model_validate(row)

    async def update(self, actor, team_id, payload):
        """允许清空负责人/描述，关键非空列null已由DTO拒绝。"""
        async with self.factory() as db, db.begin():
            await admin_guard(db, actor)
            row = await locked_team(db, team_id)
            changes = payload.model_dump(exclude_unset=True)
            if "parent_id" in changes:
                changes["parent_id"] = int(changes["parent_id"])
                await validate_parent(db, Team, team_id, changes["parent_id"])
            if "leader_id" in changes and changes["leader_id"] is not None:
                changes["leader_id"] = int(changes["leader_id"])
                await validate_users(db, [changes["leader_id"]])
            for name, value in changes.items():
                setattr(row, name, value)
            await db.flush()
            await db.refresh(row)
        return TeamResponse.model_validate(row)

    async def delete(self, actor, team_id):
        """有未删子团队则拒绝；软删与成员清理一起提交。"""
        async with self.factory() as db, db.begin():
            await admin_guard(db, actor)
            row = await locked_team(db, team_id)
            children = (await db.execute(select(func.count()).select_from(Team).where(Team.parent_id == team_id,
                Team.deleted.is_(False)))).scalar_one()
            if children:
                raise HTTPException(400, "存在子团队，不能删除")
            row.deleted = True
            await db.execute(delete(TeamMember).where(TeamMember.team_id == team_id))
        return {"message": "删除成功"}

    async def detail(self, team_id):
        """详情的memberCount与名单使用同一过滤查询。"""
        async with self.factory() as db:
            row = await db.get(Team, team_id)
            if row is None or row.deleted:
                raise HTTPException(404, "团队不存在")
            count = (await db.execute(select(func.count()).select_from(member_statement(team_id).subquery()))).scalar_one()
            return TeamDetail(**TeamResponse.model_validate(row).model_dump(), member_count=count)

    async def page(self, query):
        """管理页包含禁用团队，计数/取页共用筛选。"""
        filters = [Team.deleted.is_(False)]
        if query.keyword and query.keyword.strip():
            pattern = "%" + query.keyword.strip() + "%"
            filters.append(or_(Team.team_name.ilike(pattern), Team.team_code.ilike(pattern)))
        if query.status is not None:
            filters.append(Team.status == query.status)
        async with self.factory() as db:
            count = (await db.execute(select(func.count()).select_from(Team).where(*filters))).scalar_one()
            rows = (await db.scalars(select(Team).where(*filters).order_by(Team.sort, Team.created_at.desc(), Team.id)
                .offset((query.page-1)*query.page_size).limit(query.page_size))).all()
            return TeamPage(items=[TeamResponse.model_validate(r) for r in rows], total=count,
                            page=query.page, page_size=query.page_size)

    async def tree(self, root_only=False):
        """返回管理员可访问的完整团队树；rootOnly仅返回根团队。"""
        async with self.factory() as db:
            rows = (await db.scalars(select(Team).where(Team.deleted.is_(False))
                .order_by(Team.sort, Team.created_at, Team.id))).all()
            return build_tree(rows, TeamResponse, root_only=root_only)

    async def members(self, team_id):
        """返回用户ID/成员身份/姓名；系统角色独立。"""
        async with self.factory() as db:
            team = await db.get(Team, team_id)
            if team is None or team.deleted:
                raise HTTPException(404, "团队不存在")
            rows = (await db.execute(member_statement(team_id).order_by(TeamMember.user_id))).mappings().all()
            return [{**row, "userId": str(row["userId"])} for row in rows]

    async def change_members(self, actor, team_id, ids, *, remove=False):
        """去重、验证和幂等批量增删在一个PG事务，移除成员不改leaderId。"""
        ids = list(dict.fromkeys(int(v) for v in ids))
        async with self.factory() as db, db.begin():
            await admin_guard(db, actor)
            await locked_team(db, team_id)
            if remove:
                await db.execute(delete(TeamMember).where(TeamMember.team_id == team_id, TeamMember.user_id.in_(ids)))
            else:
                await validate_users(db, ids)
                if ids:
                    await db.execute(insert(TeamMember).values([{"team_id": team_id, "user_id": uid, "member_role": "member"}
                        for uid in ids]).on_conflict_do_nothing(index_elements=[TeamMember.team_id, TeamMember.user_id]))
        return True
