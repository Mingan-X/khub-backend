"""Prune only old project images after a successful release, under promotion lock.

Never prune volumes, build cache, registry packages or unrelated repositories.
Malformed/missing protection metadata aborts cleanup rather than guessing.
"""
from datetime import datetime, timezone, timedelta
import json
from pathlib import Path
import re
import subprocess

REPOSITORIES = {'ghcr.io/mingan-x/knowledge-hub-backend',
                'ghcr.io/mingan-x/knowledge-hub-frontend',
                'ghcr.io/mingan-x/khub-backend',
                'ghcr.io/mingan-x/khub-frontend'}
MINIMUM_AGE = timedelta(hours=24)


class RetentionError(Exception):
    pass


def image_refs(raw):
    try:
        lines = [row.split('=', 1) for row in raw.decode('utf-8').splitlines() if row]
        values = dict(lines)
    except (ValueError, UnicodeError) as exc:
        raise RetentionError('Invalid image manifest') from exc
    if len(lines) != 2 or set(values) != {'BACKEND_IMAGE', 'FRONTEND_IMAGE'}:
        raise RetentionError('Invalid image manifest')
    for role in ('BACKEND', 'FRONTEND'):
        if not re.fullmatch(r'ghcr.io/mingan-x/(?:khub|knowledge-hub)-' + role.lower()
                + r'@sha256:[a-f0-9]{64}', values[role + '_IMAGE']):
            raise RetentionError('Invalid protected reference')
    return set(values.values())


def protected_references(root):
    root = Path(root)
    if (root / '.pending-release.json').exists():
        raise RetentionError('Unfinished release; cleanup disabled')
    refs = image_refs((root / 'release.env').read_bytes())
    current = json.loads((root / 'release.json').read_bytes())
    previous = current.get('previous_snapshot')
    if not isinstance(previous, str) or not re.fullmatch(r'[a-f0-9]{32}', previous):
        raise RetentionError('Missing previous snapshot')
    refs.update(image_refs((root / 'releases' / previous / 'release.env').read_bytes()))
    for role in ('backend', 'frontend'):
        receipt = json.loads((root / 'staged' / f'{role}.json').read_bytes())
        ref = receipt.get('image')
        if not isinstance(ref, str) or not re.fullmatch(
                r'ghcr.io/mingan-x/(?:khub|knowledge-hub)-' + role + r'@sha256:[a-f0-9]{64}', ref):
            raise RetentionError('Invalid staging receipt')
        refs.add(ref)
    return refs


def repository(ref):
    if '@' in ref:
        return ref.split('@', 1)[0]
    # A registry may have a port; only strip a colon after the last slash.
    return ref.rsplit(':', 1)[0] if ':' in ref.rsplit('/', 1)[-1] else ref


def candidate_ids(images, protected, now):
    candidates = []
    for image in images:
        identifier = image.get('Id', '')
        if not re.fullmatch(r'sha256:[a-f0-9]{64}', identifier):
            raise RetentionError('Malformed Docker image ID')
        refs = set(image.get('RepoTags') or []) | set(image.get('RepoDigests') or [])
        # Do not infer ownership from dangling IDs or delete an image also tagged
        # in an unrelated repository. A retained tag and digest may share an ID.
        if not refs or any(repository(ref) not in REPOSITORIES for ref in refs):
            continue
        if identifier in protected:
            continue
        try:
            created = datetime.fromisoformat(image['Created'].replace('Z', '+00:00'))
            if created.tzinfo is None:
                raise ValueError('Naive timestamp')
        except (ValueError, KeyError, TypeError) as exc:
            raise RetentionError('Invalid Docker image creation time') from exc
        if now - created < MINIMUM_AGE:
            continue
        candidates.append(identifier)
    return sorted(set(candidates))


def docker(args):
    result = subprocess.run(['docker', *args], capture_output=True, timeout=45, check=False)
    if result.returncode:
        # Docker output could contain environment details, so never print it here.
        raise RetentionError('Docker cleanup operation failed')
    return result.stdout


def inspect_images(refs, runner):
    return json.loads(runner(['image', 'inspect', *sorted(refs)])) if refs else []


def prune(root, *, runner=docker, now=None, apply=False):
    """Caller must hold .promotion.lock shared with image staging and release."""
    now = now or datetime.now(timezone.utc)
    refs = protected_references(root)
    protected = {item['Id'] for item in inspect_images(refs, runner)}
    containers = runner(['ps', '-aq']).decode().split()
    if containers:
        # Includes stopped containers; deleting their images can break restart.
        protected.update(c['Image'] for c in json.loads(runner(['inspect', *containers])))
    ids = set(runner(['image', 'ls', '--all', '--quiet', '--no-trunc']).decode().split())
    images = inspect_images(ids, runner)
    candidates = candidate_ids(images, protected, now)
    removed, failed = [], []
    for identifier in candidates:
        if not apply:
            continue
        try:
            # Recheck live references immediately before deletion. The shared
            # lock protects CI staging; no --force handles operator-created refs.
            if runner(['ps', '-aq', '--filter', 'ancestor=' + identifier]).strip():
                continue
            runner(['image', 'rm', identifier])
            removed.append(identifier)
        except RetentionError:
            failed.append(identifier)
    return {'candidates': candidates, 'removed': removed, 'failed': failed}


if __name__ == '__main__':
    import fcntl
    import os
    # Operator inspection is read-only; automatic apply is called by release.
    root = Path('/opt/knowledge-hub')
    os.umask(0o077)
    with (root / '.promotion.lock').open('a') as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        print(json.dumps(prune(root), indent=2))
