"""Publish the selected backend's public model configuration and stdin API key.

The model overlay manages chat and optional same-provider KG configuration.
Other runtime settings remain server-owned. Recovery survives a killed release.
"""
import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import signal
import subprocess
import sys
import tempfile
import uuid

ROOT = Path('/opt/knowledge-hub')
CHAT_ENV_BLOCK = '    - path: ./chat.env\n      required: false\n'
PUBLIC_KEYS = {'AI_CHAT_BASE_URL', 'AI_CHAT_MODEL'}
KG_KEYS = {'KG_BASE_URL', 'KG_MODEL'}
SERVICE_ENV = {'MEM0_ENABLED': 'true', 'MEM0_PROVIDER': 'selfhosted',
    'MEM0_HOST': 'http://khub-mem0:8000', 'LANGFUSE_ENABLED': 'true',
    'LANGFUSE_BASE_URL': 'http://khub-langfuse-web:3000'}
ROLES = ('backend', 'frontend')


class ReleaseError(Exception):
    """Safe for CI logs; never include keys or unfiltered subprocess errors."""


def image_pattern(role):
    return r'ghcr.io/mingan-x/(?:khub|knowledge-hub)-' + role + r'@sha256:[a-f0-9]{64}'


def json_object(raw):
    def unique(pairs):
        result = {}
        for key, value in pairs:
            if key in result:
                raise ReleaseError('Duplicate JSON field')
            result[key] = value
        return result
    try:
        return json.loads(raw, object_pairs_hook=unique)
    except (ValueError, UnicodeError) as exc:
        raise ReleaseError('Invalid JSON') from exc


def validate_config(raw):
    if len(raw) > 8192:
        raise ReleaseError('Model configuration is too large')
    config = json_object(raw)
    if (not isinstance(config, dict) or set(config) != {'schema_version', 'environment'}
            or type(config['schema_version']) is not int or config['schema_version'] != 1):
        raise ReleaseError('Unsupported model configuration schema')
    env = config['environment']
    allowed = (PUBLIC_KEYS, PUBLIC_KEYS | SERVICE_ENV.keys(),
               PUBLIC_KEYS | KG_KEYS, PUBLIC_KEYS | KG_KEYS | SERVICE_ENV.keys())
    if not isinstance(env, dict) or set(env) not in allowed:
        raise ReleaseError('Only complete public chat/KG and fixed service groups may be configured')
    if set(env) & SERVICE_ENV.keys() and any(env.get(k) != v for k, v in SERVICE_ENV.items()):
        raise ReleaseError('Invalid fixed self-hosted service configuration')
    if any(not isinstance(v, str) or not 1 <= len(v) <= 500 for v in env.values()):
        raise ReleaseError('Invalid model configuration value')
    for prefix in ('AI_CHAT', 'KG') if KG_KEYS <= env.keys() else ('AI_CHAT',):
        if not re.fullmatch(r'https://[A-Za-z0-9.-]+(?::443)?(?:/[A-Za-z0-9._~-]+)*/v1', env[prefix + '_BASE_URL']):
            raise ReleaseError('Model endpoint must be a credential-free HTTPS /v1 URL')
        if not re.fullmatch(r'[A-Za-z0-9][A-Za-z0-9._:/-]{0,199}', env[prefix + '_MODEL']):
            raise ReleaseError('Invalid model identifier')
    # This protocol receives one credential. Never forward it to a second origin.
    if KG_KEYS <= env.keys() and env['KG_BASE_URL'] != env['AI_CHAT_BASE_URL']:
        raise ReleaseError('Shared-credential KG must use the exact chat endpoint')
    return config


def validate_key(raw):
    # Bearer-token characters only: forbids newlines and dotenv interpolation.
    if not re.fullmatch(rb'[A-Za-z0-9._~+/=-]{16,4096}', raw):
        raise ReleaseError('Missing or invalid chat API key on stdin')
    return raw.decode('ascii')


def private_write(path, data):
    path = Path(path)
    fd, name = tempfile.mkstemp(prefix='.' + path.name + '.', dir=path.parent)
    temporary = Path(name)
    try:
        with os.fdopen(fd, 'wb') as stream:
            stream.write(data)
            stream.flush()
            os.fsync(stream.fileno())
        os.chmod(temporary, 0o600)
        os.replace(temporary, path)
        if os.name == 'posix':
            directory = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY)
            try:
                os.fsync(directory)
            finally:
                os.close(directory)
    finally:
        temporary.unlink(missing_ok=True)


def image_environment(images):
    return ''.join(f'{role.upper()}_IMAGE={images[role]}\n' for role in ROLES).encode()


def validate_image_environment(raw):
    try:
        lines = [line.split('=', 1) for line in raw.decode().splitlines() if line]
        values = dict(lines)
    except (ValueError, UnicodeError) as exc:
        raise ReleaseError('Invalid saved image manifest') from exc
    if len(lines) != 2 or set(values) != {'BACKEND_IMAGE', 'FRONTEND_IMAGE'}:
        raise ReleaseError('Invalid saved image manifest')
    for role in ROLES:
        if not re.fullmatch(image_pattern(role), values[role.upper() + '_IMAGE']):
            raise ReleaseError('Invalid saved image digest')


class ReleaseManager:
    def __init__(self, root=ROOT, runner=None):
        self.root = Path(root)
        self.run = runner or self._run

    def _run(self, args, purpose, timeout=240):
        try:
            result = subprocess.run(args, cwd=self.root, stdin=subprocess.DEVNULL,
                stdout=subprocess.PIPE, stderr=subprocess.PIPE, timeout=timeout, check=False)
        except (OSError, subprocess.TimeoutExpired) as exc:
            raise ReleaseError(f'{purpose}: {type(exc).__name__}') from exc
        if result.returncode:
            detail = ''
            if purpose == 'model preflight':
                try:
                    error = json.loads(result.stdout.decode().splitlines()[-1])
                    # Only constrained diagnostic tokens can leave the container.
                    safe = {k: error[k] for k in ('phase', 'error_type', 'http_status') if k in error
                        and re.fullmatch(r'[A-Za-z0-9_-]{1,80}|None', str(error[k]))}
                    detail = ' ' + json.dumps(safe)
                except (ValueError, IndexError, TypeError):
                    pass
            raise ReleaseError(f'{purpose}: exit {result.returncode}{detail}')
        return result.stdout

    def compose(self, manifest):
        return ['docker', 'compose', '--env-file', '.env', '--env-file', str(manifest)]

    def selection(self, backend, frontend):
        images = {}
        for role, commit in zip(ROLES, (backend, frontend)):
            if not re.fullmatch(r'[a-f0-9]{40}', commit):
                raise ReleaseError('Expected full commit IDs')
            receipt = json_object((self.root / 'staged' / f'{role}.json').read_bytes())
            if not isinstance(receipt, dict) or receipt.get('commit') != commit:
                raise ReleaseError(f'{role} receipt differs from requested commit')
            image = receipt.get('image')
            if not isinstance(image, str) or not re.fullmatch(image_pattern(role), image):
                raise ReleaseError('Invalid staged image digest')
            self.run(['docker', 'image', 'inspect', image], f'inspect {role}')
            images[role] = image
        return images

    def image_config(self, image):
        code = ("from pathlib import Path; import sys; "
                "data=Path('/app/deploy/chat-config.json').read_bytes(); "
                "assert len(data)<=8192; sys.stdout.buffer.write(data)")
        raw = self.run(['docker', 'run', '--rm', '--network', 'none', '--read-only',
            '--cap-drop', 'ALL', '--security-opt', 'no-new-privileges',
            '--entrypoint', '/app/.venv/bin/python', image, '-c', code], 'read image configuration')
        return validate_config(raw)

    def start(self, manifest):
        for service in ('api', 'web'):
            self.run(self.compose(manifest) + ['up', '-d', '--no-deps', '--force-recreate',
                '--wait', '--wait-timeout', '150', service], f'start {service}')
        self.run(self.compose(manifest) + ['exec', '-T', 'web', 'wget', '-q', '-O',
            '/dev/null', 'http://127.0.0.1:8080/api/health'], 'web-to-api health')

    def restore(self, snapshot):
        previous_images = (snapshot / 'release.env').read_bytes()
        validate_image_environment(previous_images)
        if (snapshot / 'chat.env').exists():
            private_write(self.root / 'chat.env', (snapshot / 'chat.env').read_bytes())
        else:
            (self.root / 'chat.env').unlink(missing_ok=True)
        private_write(self.root / 'release.env', previous_images)
        if (snapshot / 'release.json').exists():
            private_write(self.root / 'release.json', (snapshot / 'release.json').read_bytes())
        else:
            (self.root / 'release.json').unlink(missing_ok=True)
        self.start(self.root / 'release.env')
        (self.root / '.pending-release.json').unlink()

    def recover(self):
        journal = json_object((self.root / '.pending-release.json').read_bytes())
        identifier = journal.get('snapshot') if isinstance(journal, dict) else None
        if not isinstance(identifier, str) or not re.fullmatch(r'[a-f0-9]{32}', identifier):
            raise ReleaseError('Invalid recovery journal')
        self.restore(self.root / 'releases' / identifier)
        print('Recovered previous image and model configuration')

    def deploy(self, backend, frontend, key_bytes):
        if (self.root / '.pending-release.json').exists():
            raise ReleaseError('Unfinished release: run activate.py --recover before deploying again')
        if CHAT_ENV_BLOCK not in (self.root / 'compose.yml').read_text(encoding='utf-8'):
            raise ReleaseError('Install the configuration-aware release tools first')
        active = self.root / 'release.env'
        previous_images = active.read_bytes()
        validate_image_environment(previous_images)
        key = validate_key(key_bytes)
        images = self.selection(backend, frontend)
        config = self.image_config(images['backend'])
        env = {**config['environment'], 'AI_CHAT_API_KEY': key}
        if KG_KEYS <= env.keys():
            # Explicit deployment-time assignment, never a runtime key fallback.
            env['KG_API_KEY'] = key
        if env.get('MEM0_PROVIDER') == 'selfhosted':
            active_services = self.root / 'services' / 'active.json'
            if not active_services.exists():
                raise ReleaseError('Run Prepare self-hosted services before activating this release')
            service_secrets = json_object((self.root / 'services' / 'app-secrets.json').read_bytes())
            required = {'MEM0_API_KEY', 'LANGFUSE_PUBLIC_KEY', 'LANGFUSE_SECRET_KEY'}
            if not isinstance(service_secrets, dict) or set(service_secrets) != required:
                raise ReleaseError('Invalid self-hosted service credentials')
            env.update({name: validate_key(value.encode()) for name, value in service_secrets.items()})
        chat_data = ''.join(f"{name}='{value}'\n" for name, value in sorted(env.items())).encode()

        with tempfile.TemporaryDirectory(prefix='.release-candidate-', dir=self.root) as directory:
            candidate = Path(directory)
            manifest = candidate / 'release.env'
            private_write(manifest, image_environment(images))
            private_write(candidate / 'chat.env', chat_data)
            self.run(self.compose(manifest) + ['config', '-q'], 'validate compose')
            if env.get('MEM0_PROVIDER') == 'selfhosted':
                self.run(self.compose(manifest) + ['run', '--rm', '--no-deps', '-T',
                    '--env-from-file', str(candidate / 'chat.env'),
                    '--entrypoint', '/app/.venv/bin/python', 'api', '-m', 'deploy.probe_services'],
                    'self-hosted service preflight')
                # Additive table only: rollback images can still use cloud scopes.
                self.run(self.compose(manifest) + ['run', '--rm', '--no-deps', '-T',
                    '--entrypoint', '/app/.venv/bin/python', 'api', '-m', 'app.scripts.migrate_selfhost'],
                    'self-hosted memory migration')
            container = 'khub-model-probe-' + uuid.uuid4().hex
            try:
                self.run(self.compose(manifest) + ['run', '--rm', '--no-deps', '-T',
                    '--name', container, '--env-from-file', str(candidate / 'chat.env'),
                    '--entrypoint', '/app/.venv/bin/python', 'api',
                    '-m', 'deploy.probe_chat',
                    *(['--include-kg'] if KG_KEYS <= env.keys() else [])],
                    'model preflight', timeout=420 if KG_KEYS <= env.keys() else 240)
            finally:
                # A timed-out Compose client may leave its one-off container.
                try:
                    self.run(['docker', 'rm', '-f', container], 'clean model probe', timeout=30)
                except ReleaseError:
                    pass

            identifier = uuid.uuid4().hex
            snapshot = self.root / 'releases' / identifier
            snapshot.mkdir(parents=True, mode=0o700)
            private_write(snapshot / 'release.env', previous_images)
            for name in ('chat.env', 'release.json'):
                source = self.root / name
                if source.exists():
                    private_write(snapshot / name, source.read_bytes())
            public = {'backend_commit': backend, 'frontend_commit': frontend, 'images': images,
                'chat_config': config, 'config_sha256': hashlib.sha256(
                    json.dumps(config, sort_keys=True).encode()).hexdigest(), 'previous_snapshot': identifier}
            private_write(snapshot / 'requested.json', json.dumps(public, indent=2).encode())
            private_write(self.root / '.pending-release.json', json.dumps({'snapshot': identifier}).encode())
            try:
                private_write(self.root / 'chat.env', chat_data)
                self.start(manifest)
                private_write(active, manifest.read_bytes())
                private_write(self.root / 'release.json', json.dumps(public, indent=2).encode())
                (self.root / '.pending-release.json').unlink()
            except BaseException as failure:
                try:
                    self.restore(snapshot)
                except BaseException as rollback_failure:
                    raise ReleaseError('Deployment and rollback failed; recovery journal retained. '
                        'Run activate.py --recover after resolving service health.') from rollback_failure
                raise ReleaseError('Deployment failed; previous image and model configuration restored') from failure
        print('Active', backend, frontend, config['environment']['AI_CHAT_MODEL'])
        self.cleanup_images()

    def cleanup_images(self):
        # Activation is committed already. Cleanup failure must not roll it back
        # or turn a healthy release into a failed deployment.
        try:
            from image_retention import prune
            report = prune(self.root, apply=True)
            private_write(self.root / 'image-retention.json', json.dumps(report, indent=2).encode())
            print('Image cleanup:', len(report['removed']), 'removed;', len(report['failed']), 'skipped failures')
            if report['failed']:
                print('::warning::Some old project images could not be removed; release remains active.')
        except Exception as exc:
            print('::warning::Image cleanup skipped (' + type(exc).__name__ + '); release remains active.')


def main():
    import fcntl  # Linux entry point; pure helpers remain testable on Windows.
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument('--config-from-image', action='store_true')
    mode.add_argument('--recover', action='store_true')
    parser.add_argument('commits', nargs='*')
    args = parser.parse_args()
    if len(args.commits) != (0 if args.recover else 2):
        parser.error('Expected two commits for deploy, none for recover')
    os.umask(0o077)
    def interrupted(signum, frame):
        raise InterruptedError('Release interrupted')
    signal.signal(signal.SIGTERM, interrupted)
    signal.signal(signal.SIGHUP, interrupted)
    try:
        with (ROOT / '.promotion.lock').open('a') as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            manager = ReleaseManager()
            if args.recover:
                manager.recover()
            else:
                manager.deploy(*args.commits, sys.stdin.buffer.read(4097))
    except ReleaseError as exc:
        sys.exit(str(exc))
    except Exception as exc:
        sys.exit('Release stopped: ' + type(exc).__name__)


if __name__ == '__main__':
    main()
