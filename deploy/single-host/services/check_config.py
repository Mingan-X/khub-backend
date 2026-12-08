"""Offline rendering of private-only service topology using synthetic secrets."""
import json
from pathlib import Path
import re
import subprocess
import tempfile


def main():
    source=Path(__file__).resolve().parent
    text=(source/'compose.yml').read_text(encoding='utf-8')
    names=set(re.findall(r'\$\{([A-Z][A-Z0-9_]*):\?',text))
    with tempfile.TemporaryDirectory(prefix='kh-services-check-') as directory:
        root=Path(directory)
        (root/'compose.yml').write_text(text,encoding='utf-8')
        (root/'.env').write_text(''.join(k+'=fixture-only\n' for k in sorted(names)),encoding='utf-8')
        (root/'mem0.env').write_text('MEM0_TELEMETRY=false\n',encoding='utf-8')
        rendered=subprocess.check_output(['docker','compose','-f',str(root/'compose.yml'),
            '--env-file',str(root/'.env'),'config','--format','json'],cwd=root)
        services=json.loads(rendered)['services']
        assert len(services)==6
        for name,service in services.items():
            for port in service.get('ports',[]):assert port.get('host_ip')=='127.0.0.1',(name,port)
            assert 'logging' in service and 'mem_limit' in service
        assert 'postgres' not in services and 'rustfs' not in services
        assert services['langfuse-redis']['command'][-3]=='noeviction'
    locks=json.loads((source/'images.lock.json').read_bytes())
    assert all(re.fullmatch('sha256:[a-f0-9]{64}',r['digest']) for r in locks)
    print('Self-hosted topology: 6 services; shared PG/S3; loopback ports; pinned images OK')


if __name__=='__main__':main()
