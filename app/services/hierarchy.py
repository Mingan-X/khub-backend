"""权限/团队父树的业务验证，调用者持有统一管理锁，不实现自制分布式锁。"""

from fastapi import HTTPException
from sqlalchemy import select

MAX_TREE_DEPTH = 64


def validate_parent_map(parents):
    """检查所有祖先链，包含移动节点下的后代深度，拒绝自指、环和断链。"""
    for node in parents:
        seen = set()
        cursor = node
        while cursor:
            if cursor in seen:
                raise HTTPException(400, "父节点关系不能形成循环")
            if cursor not in parents:
                raise HTTPException(404, "父节点不存在或已删除")
            seen.add(cursor)
            if len(seen) > MAX_TREE_DEPTH:
                raise HTTPException(400, "树深度不能超过64层")
            cursor = parents[cursor]


async def validate_parent(db, model, node_id, parent_id):
    """单次查询整树，在管理锁内以拟修改关系校验，防交叉改父竞争。"""
    rows = (await db.execute(select(model.id, model.parent_id).where(model.deleted.is_(False)))).all()
    parents = dict(rows)
    parents[node_id] = parent_id
    validate_parent_map(parents)


def build_tree(rows, response_model, *, root_only=False):
    """邻接表构造，根0；启用子节点不会因父菜单禁用而自动撤销其权限码。"""
    validate_parent_map({row.id: row.parent_id for row in rows})
    children = {}
    for row in rows:
        if row.status == 1:
            children.setdefault(row.parent_id, []).append(row)
    def render(row):
        body = response_model.model_validate(row).model_dump(mode="json", by_alias=True)
        if not root_only:
            body["children"] = [render(child) for child in children.get(row.id, [])]
        return body
    return [render(row) for row in children.get(0, [])]
