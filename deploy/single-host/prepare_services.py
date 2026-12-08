#!/usr/bin/python3
"""Prepare versioned Mem0/Langfuse on the existing host through the release gate.

Fresh dedicated databases/bucket, no cloud API writes and no trace deletion.
Credentials are generated once and retained privately, never printed to CI.
"""
import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import secrets
import subprocess
import sys
import time
import urllib.request
import urllib.error
import uuid
from urllib.parse import quote

from release_config import ROOT, ReleaseError, private_write

SERVICES = ROOT / 'services'


def run(args, *, data=None, timeout=120, cwd=ROOT):
    result = subprocess.run(args, input=data, cwd=cwd, capture_output=True, timeout=timeout)
    if result.returncode:
        raise ReleaseError('Service preparation command failed: ' + args[0]
            + ' exit ' + str(result.returncode))
    return result.stdout


def core():
    return ['docker', 'compose', '--env-file', '.env', '--env-file', 'release.env']


def sql(statement, database='postgres'):
    return run(core() + ['exec', '-T', 'postgres', 'psql', '-U', 'khub', '-d', database,
        '-At', '-v', 'ON_ERROR_STOP=1'], data=statement.encode()).decode().strip()


def envfile(values):
    if any(not isinstance(v, str) or any(c in v for c in "'\r\n\x00") for v in values.values()):
        raise ReleaseError('Invalid environment value')
    return ''.join(f"{k}='{v}'\n" for k, v in sorted(values.items())).encode()


def credential_data():
    path = SERVICES / 'credentials.json'
    if path.exists():
        return json.loads(path.read_bytes())
    values = {name: secrets.token_hex(24) for name in (
        'MEM0_PG_PASSWORD', 'MEM0_API_KEY', 'MEM0_JWT_SECRET', 'MEM0_ADMIN_PASSWORD',
        'LANGFUSE_PG_PASSWORD', 'LANGFUSE_AUTH_SECRET', 'LANGFUSE_SALT',
        'CLICKHOUSE_PASSWORD', 'LANGFUSE_REDIS_PASSWORD', 'LANGFUSE_S3_SECRET',
        'LANGFUSE_ADMIN_PASSWORD')}
    values.update(LANGFUSE_ENCRYPTION_KEY=secrets.token_hex(32),
        LANGFUSE_S3_KEY='khub-langfuse', LANGFUSE_PUBLIC_KEY='pk-lf-' + str(uuid.uuid4()),
        LANGFUSE_SECRET_KEY='sk-lf-' + secrets.token_hex(32))
    private_write(path, json.dumps(values).encode())
    return values


def provision_databases(values):
    for role, password, databases in (
        ('khub_mem0', values['MEM0_PG_PASSWORD'], ('mem0_memory', 'mem0_app')),
        ('khub_langfuse', values['LANGFUSE_PG_PASSWORD'], ('langfuse',))):
        if not re.fullmatch(r'[a-f0-9]{48}', password):
            raise ReleaseError('Invalid generated database credential')
        if sql(f"SELECT 1 FROM pg_roles WHERE rolname='{role}';") != '1':
            sql(f"CREATE ROLE {role} LOGIN PASSWORD '{password}' NOSUPERUSER NOCREATEDB NOCREATEROLE CONNECTION LIMIT 20;")
        for database in databases:
            owner = sql(f"SELECT pg_get_userbyid(datdba) FROM pg_database WHERE datname='{database}';")
            if owner and owner != role:
                raise ReleaseError('Existing service database has unexpected owner')
            if not owner:
                sql(f'CREATE DATABASE {database} OWNER {role};')
            sql(f'REVOKE ALL ON DATABASE {database} FROM PUBLIC; GRANT CONNECT ON DATABASE {database} TO {role};')
    sql('CREATE EXTENSION IF NOT EXISTS vector;', 'mem0_memory')


def runtime_settings():
    # Only the selected keys cross this pipe, and remain in process memory.
    code = """import json
from app.core.config import settings as s
names=['ai_chat_api_key','ai_chat_base_url','ai_chat_model','embedding_api_key','embedding_base_url','embedding_model','embedding_dimension','rustfs_access_key','rustfs_secret_key']
print(json.dumps({n:(getattr(s,n).get_secret_value() if hasattr(getattr(s,n),'get_secret_value') else getattr(s,n)) for n in names}))
"""
    return json.loads(run(core() + ['exec', '-T', 'api', '/app/.venv/bin/python', '-c', code]))


def http_json(path, *, key=None, data=None, method=None):
    request = urllib.request.Request('http://127.0.0.1:18888' + path,
        data=json.dumps(data).encode() if data is not None else None,
        headers={'Content-Type': 'application/json', **({'X-API-Key': key} if key else {})}, method=method)
    with urllib.request.urlopen(request, timeout=60) as response:
        return json.load(response)


def prepare(commit):
    if not re.fullmatch(r'[a-f0-9]{40}', commit):
        raise ReleaseError('Expected full staged backend commit')
    receipt = json.loads((ROOT / 'staged/backend.json').read_bytes())
    if receipt.get('commit') != commit or not re.fullmatch(
            r'ghcr.io/mingan-x/(?:khub|knowledge-hub)-backend@sha256:[a-f0-9]{64}', receipt.get('image','')):
        raise ReleaseError('Staged backend does not match')
    if (ROOT / '.pending-release.json').exists():
        raise ReleaseError('Recover pending application release first')
    SERVICES.mkdir(mode=0o700, exist_ok=True)
    version = SERVICES / 'versions' / commit
    version.mkdir(parents=True, mode=0o700, exist_ok=True)
    container = run(['docker', 'create', '--network', 'none', receipt['image']]).decode().strip()
    try:
        run(['docker', 'cp', container + ':/app/deploy/services/.', str(version)])
    finally:
        run(['docker', 'rm', container])
    values = credential_data()
    settings = runtime_settings()
    if not settings.get('embedding_api_key'):
        raise ReleaseError('Existing embedding provider must be configured')
    backup = SERVICES / 'before-initialization.dump'
    if not backup.exists():
        private_write(backup, run(core()+['exec','-T','postgres','pg_dump','-U','khub',
            '-d','knowledge_hub','-Fc'],timeout=120))
    provision_databases(values)
    values['RELEASE_COMMIT'] = commit
    values['LANGFUSE_DATABASE_URL'] = 'postgresql://khub_langfuse:' + values['LANGFUSE_PG_PASSWORD'] + '@postgres:5432/langfuse?connection_limit=8'
    private_write(version / '.env', envfile(values))
    mem0_env = {
        'POSTGRES_HOST': 'postgres', 'POSTGRES_PORT': '5432', 'POSTGRES_USER': 'khub_mem0',
        'POSTGRES_PASSWORD': values['MEM0_PG_PASSWORD'], 'POSTGRES_DB': 'mem0_memory', 'APP_DB_NAME': 'mem0_app',
        'ADMIN_API_KEY': values['MEM0_API_KEY'], 'JWT_SECRET': values['MEM0_JWT_SECRET'],
        'AUTH_DISABLED': 'false', 'MEM0_TELEMETRY': 'false', 'DASHBOARD_URL': 'http://127.0.0.1:18301',
        'MEM0_LLM_MODEL': settings['ai_chat_model'], 'MEM0_LLM_KEY': settings['ai_chat_api_key'],
        'MEM0_LLM_URL': settings['ai_chat_base_url'], 'MEM0_EMBEDDING_MODEL': settings['embedding_model'],
        'MEM0_EMBEDDING_URL': settings['embedding_base_url'], 'MEM0_EMBEDDING_KEY': settings['embedding_api_key'],
        'MEM0_EMBEDDING_DIMENSIONS': str(settings['embedding_dimension']),
        'OPENAI_API_KEY': settings['ai_chat_api_key'],
    }
    private_write(version / 'mem0.env', envfile(mem0_env))
    # IAM provisioning uses the official RustFS CLI pinned in images.lock.json.
    locks = json.loads((version / 'images.lock.json').read_bytes())
    cli = next(x['image'].split(':')[0] + '@' + x['digest'] for x in locks if x['image'].startswith('rustfs/rc:'))
    # Docker's raw --env-file does not unquote dotenv; write raw for this CLI only.
    private_write(version / 'rc.env', ('RC_HOST_store=http://' + quote(settings['rustfs_access_key'],safe='')
        + ':' + quote(settings['rustfs_secret_key'],safe='') + '@rustfs:9000\n').encode())
    policy = {'Version':'2012-10-17','Statement':[
        {'Effect':'Allow','Action':['s3:GetBucketLocation','s3:ListBucket','s3:ListBucketMultipartUploads'], 'Resource':['arn:aws:s3:::khub-langfuse']},
        {'Effect':'Allow','Action':['s3:GetObject','s3:PutObject','s3:DeleteObject','s3:AbortMultipartUpload','s3:ListMultipartUploadParts'], 'Resource':['arn:aws:s3:::khub-langfuse/*']} ]}
    private_write(version / 's3-policy.json', json.dumps(policy).encode())
    # The official rc image runs as user rc. This policy has no secrets and its
    # read-only bind mount must be readable by that user; env files stay 0600.
    os.chmod(version / 's3-policy.json', 0o644)
    def rc(args):
        return run(['docker','run','--rm','--network','khub_default','--env-file',str(version/'rc.env'),
            '-v',str(version/'s3-policy.json')+':/policy.json:ro',cli,*args], timeout=120)
    try:
        rc(['mb','--ignore-existing','store/khub-langfuse'])
        rc(['admin','user','add','store/',values['LANGFUSE_S3_KEY'],values['LANGFUSE_S3_SECRET']])
        rc(['admin','policy','create','store/','khub-langfuse','/policy.json'])
        rc(['admin','policy','attach','store/','khub-langfuse','--user',values['LANGFUSE_S3_KEY']])
    finally:
        (version / 'rc.env').unlink(missing_ok=True)
    compose=['docker','compose','--project-name','khub-services','--env-file',str(version/'.env'),'-f',str(version/'compose.yml')]
    print('Service credentials and dedicated databases/bucket prepared', flush=True)
    run(compose + ['config','-q'],cwd=version)
    run(compose + ['pull','--ignore-buildable'],timeout=900,cwd=version)
    print('Building pinned Mem0 API and dashboard',flush=True)
    run(compose + ['build','mem0'],timeout=900,cwd=version)
    run(compose + ['build','mem0-dashboard'],timeout=900,cwd=version)
    print('Starting self-hosted services',flush=True)
    run(compose + ['up','-d','--wait','--wait-timeout','600'],timeout=650,cwd=version)
    setup=http_json('/auth/setup-status')
    if setup.get('needsSetup'):
        http_json('/auth/register', data={'name':'admin','email':'admin@knowledge-hub.example.com','password':values['MEM0_ADMIN_PASSWORD']})
    private_write(SERVICES / 'app-secrets.json',json.dumps({
        'MEM0_API_KEY':values['MEM0_API_KEY'],'LANGFUSE_PUBLIC_KEY':values['LANGFUSE_PUBLIC_KEY'],
        'LANGFUSE_SECRET_KEY':values['LANGFUSE_SECRET_KEY']}).encode())
    private_write(SERVICES / 'active.json',json.dumps({'commit':commit,'directory':str(version),
        'image':receipt['image'],'prepared_at':time.time()}).encode())
    print('Self-hosted services ready. Application configuration has not switched.',flush=True)


if __name__ == '__main__':
    import fcntl
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('backend_commit')
    args=parser.parse_args()
    os.umask(0o077)
    try:
        with (ROOT/'.promotion.lock').open('a') as lock:
            fcntl.flock(lock,fcntl.LOCK_EX)
            prepare(args.backend_commit)
    except Exception as exc:
        # No traceback containing provider keys or generated passwords.
        raise SystemExit('Service preparation stopped: '+type(exc).__name__+
            (': '+str(exc) if isinstance(exc,ReleaseError) else '')) from None
