"""V10搜索和图谱入口；功能门禁加源文范围核验，两者都必须满足。"""

from typing import Annotated
from fastapi import APIRouter, Depends, Query, Request
from app.api.auth import bearer, get_auth_service, require_permissions
from app.core.permissions import has_any_permission
from app.core.security import unauthorized
from fastapi import HTTPException
from app.schemas.query import (SearchRequest, SearchResponse, GraphQuery, GraphSearch,
                               GraphNode, GraphEdge, GraphHit)
from app.schemas.graph_overview import GraphOverviewQuery, GraphOverviewResponse

router = APIRouter(tags=["search", "graph"])
search_user = require_permissions("search")


@router.get("/graph/overview", response_model=GraphOverviewResponse)
async def overview(request: Request, query: Annotated[GraphOverviewQuery, Query()], actor=Depends(search_user)):
    """全景画布/统计/热门/最近均按当前用户来源，查完再复核权限和PG状态。"""
    service, reauthenticate = context(request)
    return await service.execute(actor, reauthenticate, lambda sources: service.graph.overview(query, sources))


def context(request):
    """重新认证直接访问AuthService，绕过本请求state.actor缓存。"""
    async def reauthenticate():
        credentials = await bearer(request)
        if credentials is None:
            raise unauthorized()
        actor = await get_auth_service(request).current(credentials.credentials)
        if not has_any_permission(actor, ("search",)):
            raise HTTPException(403, "缺少search权限")
        return actor
    return request.app.state.authorized_query_service, reauthenticate


@router.post("/search", response_model=SearchResponse)
async def search(payload: SearchRequest, request: Request, actor=Depends(search_user)):
    """检索当前可读发布全文，返回元数据/高亮和权限过滤后的精确分页。"""
    service, reauthenticate = context(request)
    return await service.execute(actor, reauthenticate, lambda sources: service.search.search(payload, sources),
                                 category_id=payload.category_id, author_id=payload.author_id)


@router.get("/graph/nodes", response_model=list[GraphNode])
async def nodes(request: Request, query: Annotated[GraphQuery, Query()], actor=Depends(search_user)):
    """列出当前可读来源提及的实体，类型/描述取获授权块证据。"""
    service, reauthenticate = context(request)
    return await service.execute(actor, reauthenticate, lambda sources: service.graph.nodes(query, sources))


@router.get("/graph/edges", response_model=list[GraphEdge])
async def edges(request: Request, query: Annotated[GraphQuery, Query()], actor=Depends(search_user)):
    """列出获授权文档和块产生的关系，不凭两个端点公开推断关系公开。"""
    service, reauthenticate = context(request)
    return await service.execute(actor, reauthenticate, lambda sources: service.graph.edges(query, sources))


@router.get("/graph/search", response_model=list[GraphHit])
async def graph_search(request: Request, query: Annotated[GraphSearch, Query()], actor=Depends(search_user)):
    """只查本图空间的实体/文档/块，权限和来源过滤先于结果上限。"""
    service, reauthenticate = context(request)
    return await service.execute(actor, reauthenticate, lambda sources: service.graph.search(query, sources))
