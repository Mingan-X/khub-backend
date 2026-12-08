#!/usr/bin/python3
"""Restricted SSH entry point: pull a single repository digest, then stage its receipt."""
import json
import fcntl
import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile

component = sys.argv[1]
if component not in ('backend', 'frontend'):
    sys.exit('unknown component')
repo_pattern = r'ghcr\.io/mingan-x/(?:khub|knowledge-hub)-' + component
pattern = r'stage (' + repo_pattern + r'@sha256:[a-f0-9]{64}) ([a-f0-9]{40}) ([a-zA-Z0-9-]{1,39})'
match = re.fullmatch(pattern, os.environ.get('SSH_ORIGINAL_COMMAND', ''))
if not match:
    sys.exit('expected stage with repository digest and commit')
image, commit, actor = match.groups()
token = sys.stdin.buffer.read(2049)
if not 15 <= len(token) <= 2048:
    sys.exit('invalid registry login input')
os.umask(0o077)
# Lock before pulling, not only before writing the receipt: otherwise cleanup
# can delete a newly pulled digest in the gap before its staging record exists.
with Path('/opt/knowledge-hub/.promotion.lock').open('a') as lock:
    fcntl.flock(lock, fcntl.LOCK_EX)
    with tempfile.TemporaryDirectory(dir='/run') as directory:
        command = ['docker', '--config', directory]
        subprocess.run(command + ['login', 'ghcr.io', '--username', actor, '--password-stdin'], input=token, check=True, stdout=subprocess.DEVNULL)
        subprocess.run(command + ['pull', image], check=True)
    with tempfile.NamedTemporaryFile(mode='w', dir='/opt/knowledge-hub/staged', delete=False) as receipt:
        json.dump({'image': image, 'commit': commit}, receipt)
    os.replace(receipt.name, Path('/opt/knowledge-hub/staged') / (component + '.json'))
print('Staged', component, commit, image)
