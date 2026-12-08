"""Offline Compose verification with synthetic values; no Docker daemon needed."""
import json
from pathlib import Path
import re
import subprocess
import tempfile


def main():
    source = Path(__file__).resolve().parent
    compose = (source / 'compose.yml').read_text(encoding='utf-8')
    required = set(re.findall(r'\$\{([A-Z][A-Z0-9_]*):\?', compose))
    with tempfile.TemporaryDirectory(prefix='khub-compose-check-') as directory:
        root = Path(directory)
        (root / 'compose.yml').write_text(compose, encoding='utf-8')
        (root / '.env').write_text(''.join(f'{key}=fixture-only\n' for key in sorted(required)), encoding='utf-8')
        (root / 'release.env').write_text('BACKEND_IMAGE=backend:fixture\nFRONTEND_IMAGE=frontend:fixture\n', encoding='utf-8')
        (root / 'runtime.env').write_text('AI_CHAT_MODEL=legacy\nAI_CHAT_API_KEY=legacy-fixture-key\nPOSTGRES_HOST=postgres\n', encoding='utf-8')
        command = ['docker', 'compose', '--project-directory', str(root), '-f', str(root / 'compose.yml'),
            '--env-file', str(root / '.env'), '--env-file', str(root / 'release.env'), 'config', '--format', 'json']
        def environment():
            raw = subprocess.check_output(command, cwd=root, stderr=subprocess.PIPE)
            return json.loads(raw)['services']['api']['environment']
        assert environment()['AI_CHAT_MODEL'] == 'legacy'
        (root / 'chat.env').write_text("AI_CHAT_MODEL='qwen3.7-flash'\nAI_CHAT_API_KEY='new-fixture-key'\n", encoding='utf-8')
        env = environment()
        assert env['AI_CHAT_MODEL'] == 'qwen3.7-flash'
        assert env['AI_CHAT_API_KEY'] == 'new-fixture-key'
        assert env['POSTGRES_HOST'] == 'postgres'
        help_text = subprocess.check_output(['docker', 'compose', 'run', '--help'], text=True, encoding='utf-8')
        assert '--env-from-file' in help_text, 'Deployment requires Compose run --env-from-file'
    print('Compose optional overlay, precedence and CLI support: OK (synthetic data only)')


if __name__ == '__main__':
    main()
