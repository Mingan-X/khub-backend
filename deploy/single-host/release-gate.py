#!/usr/bin/python3
"""Accept only the configuration-aware release protocol; stdin contains the key."""
import os
import re
import sys

def parse_command(command):
    match = re.fullmatch(r'activate-config ([0-9a-f]{40}) ([0-9a-f]{40})', command)
    if not match:
        raise ValueError('Expected activate-config and two full, staged commit IDs')
    return match.groups()


if __name__ == '__main__':
    services = re.fullmatch(r'prepare-services ([0-9a-f]{40})', os.environ.get('SSH_ORIGINAL_COMMAND', ''))
    if services:
        os.execv('/usr/bin/python3', ['python3', '/opt/knowledge-hub/prepare_services.py', services.group(1)])
    try:
        commits = parse_command(os.environ.get('SSH_ORIGINAL_COMMAND', ''))
    except ValueError as exc:
        sys.exit(str(exc))
    program = '/opt/knowledge-hub/activate.py'
    os.execv(program, [program, '--config-from-image', *commits])
