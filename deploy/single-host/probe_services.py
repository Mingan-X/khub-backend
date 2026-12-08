"""Verify authenticated access to prepared services before app activation."""
import asyncio
import json
import httpx
from app.core.config import settings


async def main():
    if settings.mem0_provider != 'selfhosted':
        raise ValueError('Expected self-hosted settings')
    async with httpx.AsyncClient(timeout=15, trust_env=False, follow_redirects=False) as http:
        memories=await http.get(settings.mem0_host+'/memories',
            params={'user_id':'kh-deployment-probe','run_id':'health','top_k':1},
            headers={'X-API-Key':settings.mem0_api_key.get_secret_value()})
        memories.raise_for_status()
        if not isinstance(memories.json().get('results'),list):raise ValueError('Invalid memory response')
        health=await http.get(settings.langfuse_base_url+'/api/public/health')
        health.raise_for_status()
        projects=await http.get(settings.langfuse_base_url+'/api/public/projects',
            auth=(settings.langfuse_public_key.get_secret_value(),settings.langfuse_secret_key.get_secret_value()))
        projects.raise_for_status()
        if not projects.json().get('data'):raise ValueError('Langfuse project unavailable')
    print('Self-hosted service authentication and health OK')


if __name__=='__main__':
    try:asyncio.run(main())
    except Exception as exc:
        print(json.dumps({'error_type':type(exc).__name__}))
        raise SystemExit(1) from None
