"""Validate the actual KG JSON extraction client with one synthetic document.

No graph/database/queue writes. The exact application parser must accept the
response and retain grounded entities and a relation before release proceeds.
"""
from app.core.extraction import create_extraction_service


async def check_kg(config, *, transport=None):
    """Return constrained diagnostics; never emit credentials or provider bodies."""
    try:
        async with create_extraction_service(config, transport=transport) as service:
            if not service.configured:
                return {'ok': False, 'phase': 'kg-json', 'error_type': 'MissingModel'}
            result = await service.extract(
                '星河科技设有财务部。财务部负责差旅报销审批。', None, '部署验证合成资料')
        names = {entity.name for entity in result.entities}
        if (len(names) < 2 or not result.relations
                or not {'星河科技', '财务部'} <= names
                or not any(relation.source in names and relation.target in names
                           for relation in result.relations)):
            raise ValueError('KG probe did not extract the synthetic facts')
        return {'ok': True, 'phase': 'kg-json', 'entities': len(names),
                'relations': len(result.relations)}
    except Exception as exc:
        status = getattr(exc, 'http_status', None)
        return {'ok': False, 'phase': 'kg-json', 'error_type': type(exc).__name__,
                'http_status': status if type(status) is int else None}
