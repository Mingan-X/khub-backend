"""图查询按文档证据授权，不返回跨私有来源的实体属性或关系。"""

import asyncio
from fastapi import HTTPException
from app.schemas.query import GraphNode, GraphEdge, GraphHit


# 查询片段只来自代码常量，用户输入全部作为参数。
SOURCE_MATCH = """
UNWIND $sources AS s
MATCH (d:KnowledgeDocument {namespace:$ns,id:s.id})
WHERE d.status=1 AND d.isPublic=s.isPublic AND d.title=s.title
  AND coalesce(d.summary,'')=coalesce(s.summary,'')
  AND coalesce(d.categoryId,'')=coalesce(s.categoryId,'')
  AND coalesce(d.authorId,'')=coalesce(s.authorId,'')
  AND coalesce(d.teamId,'')=coalesce(s.teamId,'')
  AND d.publishTime=s.publishTime
"""
MENTION_MATCH = """
MATCH (d)-[:HAS_CHUNK]->(c:DocumentChunk {namespace:$ns,documentId:s.id})
      -[m:MENTIONS {documentId:s.id}]->(e:KnowledgeEntity {namespace:$ns})
"""


class GraphQueryService:
    """复用图构建服务官方Driver/Session取消与释放路径，事务仅执行读查询。"""

    def __init__(self, graph, config):
        self.graph, self.config = graph, config

    async def _query(self, statement, sources, model, **parameters):
        async def read(tx):
            return await self.graph._run(tx, statement, ns=self.graph.namespace,
                                          sources=[source.fields for source in sources], **parameters)
        try:
            async with asyncio.timeout(self.config.query_timeout_seconds):
                rows = await self.graph._operate(read, write=False)
            # 输出只采用明确契约字段；不暴露原始properties或内部来源记录。
            return [model.model_validate(row["data"]).model_dump(mode="json", by_alias=True) for row in rows]
        except Exception:
            raise HTTPException(503, "图谱查询暂时不可用") from None

    async def nodes(self, request, sources):
        """获准提及内按类型筛选，同名实体稳定选择一条来源说明。"""
        statement = SOURCE_MATCH + MENTION_MATCH + """
WHERE $type IS NULL OR m.entityType=$type
WITH e,m,d,c ORDER BY d.id,c.chunkId
WITH e,head(collect(m)) AS mention
RETURN {id:e.name,name:e.name,type:mention.entityType,description:mention.description} AS data
ORDER BY data.name LIMIT $limit
"""
        return await self._query(statement, sources, GraphNode, type=request.type,
                                 limit=min(request.limit or 200, 500))

    async def edges(self, request, sources):
        """关系必须能回溯获准源文的同一块及两个端点提及。"""
        statement = SOURCE_MATCH + """
MATCH (d)-[:HAS_CHUNK]->(c:DocumentChunk {namespace:$ns,documentId:s.id})
MATCH (a:KnowledgeEntity {namespace:$ns})-[r:RELATED_TO {namespace:$ns,documentId:s.id}]
      ->(b:KnowledgeEntity {namespace:$ns})
WHERE r.chunkId=c.chunkId
 AND EXISTS {(c)-[:MENTIONS {documentId:s.id}]->(a)}
 AND EXISTS {(c)-[:MENTIONS {documentId:s.id}]->(b)}
WITH a,b,r,d,c ORDER BY d.id,c.chunkId
WITH a.name AS source,b.name AS target,r.relation AS relation,head(collect(r.weight)) AS weight
RETURN {source:source,target:target,relation:relation,weight:weight} AS data
ORDER BY data.source,data.target,data.relation LIMIT $limit
"""
        return await self._query(statement, sources, GraphEdge, limit=request.limit or 500)

    async def search(self, request, sources):
        """三类业务节点分别在来源内匹配，合并排序后统一限制数量。"""
        entities = SOURCE_MATCH + MENTION_MATCH + """
WHERE toLower(e.name) CONTAINS toLower($keyword)
 OR toLower(coalesce(m.description,'')) CONTAINS toLower($keyword)
WITH e,m,d,c ORDER BY d.id,c.chunkId
WITH e,head(collect(m)) AS mention
RETURN {id:e.name,name:e.name,label:'KnowledgeEntity',type:mention.entityType,
        description:mention.description} AS data
"""
        documents = SOURCE_MATCH + """
WITH d WHERE toLower(d.title) CONTAINS toLower($keyword)
 OR toLower(coalesce(d.summary,'')) CONTAINS toLower($keyword)
RETURN {id:d.id,name:d.title,label:'KnowledgeDocument',type:null,description:null,
        title:d.title,documentId:d.id,summary:d.summary} AS data
"""
        chunks = SOURCE_MATCH + """
MATCH (d)-[:HAS_CHUNK]->(c:DocumentChunk {namespace:$ns,documentId:s.id})
WHERE toLower(coalesce(c.heading,'')) CONTAINS toLower($keyword)
 OR toLower(coalesce(c.content,'')) CONTAINS toLower($keyword)
RETURN {id:c.chunkId,name:coalesce(c.heading,c.chunkId),label:'DocumentChunk',type:null,
        description:null,heading:c.heading,documentId:c.documentId,
        snippet:substring(c.content,0,160)} AS data
"""
        statement = "CALL { " + " UNION ".join((entities, documents, chunks)) + " } RETURN data ORDER BY data.label,data.name,data.id LIMIT $limit"
        return await self._query(statement, sources, GraphHit, keyword=request.keyword, limit=request.limit)

    async def overview(self, request, sources):
        """复用独立全景组装器，完整返回仍由上层复核PG/会话后才发送。"""
        from app.services.graph_overview import GraphOverviewService
        return await GraphOverviewService(self.graph, self.config).overview(request, sources)
