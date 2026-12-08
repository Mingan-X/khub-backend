#!/usr/bin/python3
"""One-time, operator-run upgrade of the restricted release entry point.

No containers are recreated here. Refuse unfamiliar installed scripts instead
of overwriting an operator's changes. The files must come from a reviewed release.
"""
import argparse
import hashlib
import os
from pathlib import Path
import subprocess
import tempfile
import time

from release_config import CHAT_ENV_BLOCK, ROOT, ReleaseError, private_write

LEGACY_HASHES = {
    'image_retention.py': {'0add5d759d5421a0255a87086783ac1646ad37f6458756650b81408e83c4e0b5'},
    'prepare_services.py': {'9a86595dd3738c1f3b8f4bfa8a03ff8ff23d5aa07705f1770103278b14ab33d9',
        '3ed8efcc9aaa117e7facc6081ec0226f8fa6fa2270c1d92f0a34f1b4384e5386'},
    'activate.py': {'de476bb59b3b76eee645db21b1092239a19a01baff4a90aeda022aca0a227e8b',
        'b2350845f2418ff1b7d950f515a90e7dfe62a9e6de1a85cb736749efe9ea8dc0'},
    'release-gate.py': {'da5838bf9357ebf808baf69a4bc3dc34b48d4d0c678473c0ababc10b05d22ccd',
        'f25396a7791d377fd75769ac4747533430603aedaa08f811ef9961932be80214'},
    'release_config.py': {'6e7e640419723bc9319c37d184fb092d7fd9e49d368ebc83d8e139d067681daf',
        'd95050f9008c7063a3494c6d23b49b8153f325f76e68a2d08804a35d16c79a39',
        'aefa3f465e3809d26232b3066ac7b424f96ea180be8f3a02139ee6e1b9f50303'},
    'stage-image.py': {'0d8e2497796775265647b9531732917d2fb5ae05edf26bda4d278d6f9df0b379',
        '2f276e882f525f5b891f34ce88dae8206f10baa66c84f8b82016d6b7a1109b6d'},
}
TOOL_FILES = ('image_retention.py', 'prepare_services.py', 'release_config.py', 'stage-image.py', 'activate.py', 'release-gate.py')


def plan(root, source):
    if (root / '.pending-release.json').exists():
        raise ReleaseError('Recover the unfinished release before upgrading tools')
    result = {}
    for name in TOOL_FILES:
        # A Windows checkout may have CRLF; Linux executable shebangs require LF.
        data = (source / name).read_bytes().replace(b'\r\n', b'\n')
        compile(data, name, 'exec')
        target = root / name
        if target.exists():
            current = target.read_bytes()
            if current != data and hashlib.sha256(current).hexdigest() not in LEGACY_HASHES.get(name, set()):
                raise ReleaseError('Installed file differs from the known version: ' + name)
        elif name in ('activate.py', 'release-gate.py', 'stage-image.py'):
            raise ReleaseError('Missing existing deployment script: ' + name)
        result[name] = data
    current = (root / 'compose.yml').read_text(encoding='utf-8')
    anchor = '    env_file:\n    - ./runtime.env\n'
    if current.count(anchor) != 1:
        raise ReleaseError('Unexpected Compose env_file block; review manually')
    if CHAT_ENV_BLOCK not in current:
        current = current.replace(anchor, anchor + CHAT_ENV_BLOCK, 1)
    result['compose.yml'] = current.encode()
    return result


def install(root, source, apply=False):
    updates = plan(root, source)
    # Validate the candidate with the real project's paths, without printing env.
    with tempfile.TemporaryDirectory(prefix='.release-tools-', dir=root) as directory:
        candidate = Path(directory) / 'compose.yml'
        private_write(candidate, updates['compose.yml'])
        checked = subprocess.run(['docker', 'compose', '--project-directory', str(root),
            '-f', str(candidate), '--env-file', str(root / '.env'),
            '--env-file', str(root / 'release.env'), 'config', '-q'],
            stdout=subprocess.PIPE, stderr=subprocess.PIPE, timeout=30)
        if checked.returncode:
            raise ReleaseError('Candidate Compose validation failed')
    changed = [name for name, data in updates.items()
        if not (root / name).exists() or (root / name).read_bytes() != data]
    if not changed:
        print('Release tools already installed; nothing changed')
        return
    print('Validated files:', ', '.join(changed))
    if not apply:
        print('Check only. Run again with --apply to install; containers will not restart.')
        return
    backup = root / 'releases' / ('tools-' + str(time.time_ns()))
    backup.mkdir(parents=True, mode=0o700)
    before = {}
    for name in changed:
        before[name] = (root / name).read_bytes() if (root / name).exists() else None
        if before[name] is not None:
            private_write(backup / name, before[name])
    try:
        # Install the gate last so the new command cannot reach partial tooling.
        for name in ('image_retention.py', 'prepare_services.py', 'release_config.py', 'stage-image.py', 'activate.py', 'compose.yml', 'release-gate.py'):
            if name in changed:
                private_write(root / name, updates[name])
                os.chmod(root / name, 0o700 if name.endswith('.py') else 0o600)
    except BaseException:
        for name, data in before.items():
            if data is None:
                (root / name).unlink(missing_ok=True)
            else:
                private_write(root / name, data)
                os.chmod(root / name, 0o700 if name.endswith('.py') else 0o600)
        raise
    print('Installed release tools; backup:', backup)


if __name__ == '__main__':
    import fcntl
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--apply', action='store_true')
    args = parser.parse_args()
    os.umask(0o077)
    try:
        with (ROOT / '.promotion.lock').open('a') as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            install(ROOT, Path(__file__).resolve().parent, args.apply)
    except ReleaseError as exc:
        raise SystemExit(str(exc)) from None
