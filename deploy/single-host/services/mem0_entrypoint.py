"""Configure official Mem0 from mounted env before serving; never log credentials."""
import json
import os
import subprocess
from sqlalchemy import create_engine, text
from sqlalchemy.engine import URL


def configuration():
    e = os.environ
    return {
        'vector_store': {'provider': 'pgvector', 'config': {
            'host': e['POSTGRES_HOST'], 'port': 5432, 'user': e['POSTGRES_USER'],
            'password': e['POSTGRES_PASSWORD'], 'dbname': e['POSTGRES_DB'],
            'collection_name': 'memories', 'embedding_model_dims': int(e['MEM0_EMBEDDING_DIMENSIONS']),
            'hnsw': True, 'minconn': 1, 'maxconn': 5}},
        'llm': {'provider': 'openai', 'config': {
            'model': e['MEM0_LLM_MODEL'], 'api_key': e['MEM0_LLM_KEY'],
            'openai_base_url': e['MEM0_LLM_URL'], 'max_tokens': 2048}},
        'embedder': {'provider': 'openai', 'config': {
            'model': e['MEM0_EMBEDDING_MODEL'], 'api_key': e['MEM0_EMBEDDING_KEY'],
            'openai_base_url': e['MEM0_EMBEDDING_URL'], 'embedding_dims': int(e['MEM0_EMBEDDING_DIMENSIONS'])}},
        'history_db_path': '/app/history/history.db',
    }


if __name__ == '__main__':
    # Official server migrations affect only the new mem0_app database.
    subprocess.run(['alembic', 'upgrade', 'head'], check=True)
    e = os.environ
    url = URL.create('postgresql+psycopg', username=e['POSTGRES_USER'], password=e['POSTGRES_PASSWORD'],
        host=e['POSTGRES_HOST'], port=5432, database=e['APP_DB_NAME'])
    engine = create_engine(url, hide_parameters=True)
    with engine.begin() as connection:
        connection.execute(text("INSERT INTO settings (key,value) VALUES ('config_overrides',:config) "
            "ON CONFLICT (key) DO UPDATE SET value=EXCLUDED.value"), {'config': json.dumps(configuration())})
    engine.dispose()
    os.execvp('uvicorn', ['uvicorn', 'main:app', '--host', '0.0.0.0', '--port', '8000', '--workers', '1'])
