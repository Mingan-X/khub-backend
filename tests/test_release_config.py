"""Release fault injection: run without Docker, network or real credentials."""
import contextlib
import importlib.util
import io
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

SOURCE = Path(__file__).resolve().parents[1] / 'deploy' / 'single-host'
if not SOURCE.exists():
    SOURCE = Path('/app/deploy')  # CI mounts tests at /tests.


def load_module(name, filename):
    spec = importlib.util.spec_from_file_location(name, SOURCE / filename)
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


release = load_module('release_config', 'release_config.py')
gate = load_module('kh_release_gate', 'release-gate.py')
installer = load_module('kh_release_installer', 'install-release-tools.py')
probe = load_module('kh_release_probe', 'probe_chat.py')
kg_probe = load_module('kh_kg_probe', 'probe_kg.py')
CONFIG = {'schema_version': 1, 'environment': {
    'AI_CHAT_BASE_URL': 'https://cf.api.fan/v1', 'AI_CHAT_MODEL': 'qwen3.7-flash'}}
NEW_KEY = b'sk-deployment-fixture-never-a-real-key'
KG_ENV = {'KG_BASE_URL': 'https://cf.api.fan/v1', 'KG_MODEL': 'qwen3.7-flash'}
COMMITS = ('a' * 40, 'b' * 40)
IMAGES = {role: 'ghcr.io/mingan-x/khub-' + role + '@sha256:' + digit * 64
    for role, digit in zip(release.ROLES, ('c', 'd'))}
OLD_IMAGES = {role: 'ghcr.io/mingan-x/knowledge-hub-' + role + '@sha256:' + digit * 64
    for role, digit in zip(release.ROLES, ('1', '2'))}


class SchemaTests(unittest.TestCase):
    def test_checked_in_config_valid(self):
        checked = release.validate_config((SOURCE / 'chat-config.json').read_bytes())
        self.assertEqual(checked['environment'], {
            'AI_CHAT_BASE_URL': 'https://cf.api.fan/v1',
            'AI_CHAT_MODEL': 'qwen3.7-plus',
            'KG_BASE_URL': 'https://cf.api.fan/v1',
            'KG_MODEL': 'qwen3.7-plus',
            **release.SERVICE_ENV,
        })

    def test_config_cannot_carry_secrets_or_unrelated_environment(self):
        for key in ('AI_CHAT_API_KEY', 'KG_API_KEY', 'POSTGRES_PASSWORD', 'PYTHONPATH'):
            with self.subTest(key=key):
                value = {'schema_version': 1, 'environment': {**CONFIG['environment'], key: 'injected'}}
                with self.assertRaises(release.ReleaseError):
                    release.validate_config(json.dumps(value).encode())

    def test_kg_configuration_is_optional_complete_and_same_endpoint(self):
        for extra in ({}, KG_ENV, {**KG_ENV, **release.SERVICE_ENV}):
            value = {**CONFIG, 'environment': {**CONFIG['environment'], **extra}}
            self.assertEqual(release.validate_config(json.dumps(value).encode()), value)
        for extra in ({'KG_MODEL': 'qwen3.7-flash'}, {'KG_BASE_URL': KG_ENV['KG_BASE_URL']},
                      {**KG_ENV, 'KG_BASE_URL': 'https://other.test/v1'},
                      {**KG_ENV, 'KG_MODEL': "x'\nKEY=bad"}):
            with self.subTest(extra=extra), self.assertRaises(release.ReleaseError):
                release.validate_config(json.dumps({**CONFIG, 'environment': {**CONFIG['environment'], **extra}}).encode())

    def test_url_and_model_cannot_inject_dotenv_or_credentials(self):
        for address in ('http://example.test/v1', 'https://key@example.test/v1',
                        'https://example.test/v1?key=secret', 'https://example.test/v1\nEVIL=1'):
            value = {'schema_version': 1, 'environment': {**CONFIG['environment'], 'AI_CHAT_BASE_URL': address}}
            with self.subTest(address=address), self.assertRaises(release.ReleaseError):
                release.validate_config(json.dumps(value).encode())
        value = {'schema_version': 1, 'environment': {**CONFIG['environment'], 'AI_CHAT_MODEL': "x'\nEVIL=1"}}
        with self.assertRaises(release.ReleaseError):
            release.validate_config(json.dumps(value).encode())

    def test_duplicate_json_fields_rejected(self):
        with self.assertRaises(release.ReleaseError):
            release.validate_config(b'{"schema_version":1,"schema_version":1,"environment":{}}')

    def test_key_not_truncated_and_newline_not_accepted(self):
        self.assertEqual(release.validate_key(NEW_KEY), NEW_KEY.decode())
        for value in (b'', NEW_KEY + b'\n', b'x' * 4097, b'x' * 16 + b'${SECRET}'):
            with self.subTest(length=len(value)), self.assertRaises(release.ReleaseError):
                release.validate_key(value)

    def test_gate_only_accepts_versioned_protocol(self):
        self.assertEqual(gate.parse_command('activate-config ' + ' '.join(COMMITS)), COMMITS)
        for command in ('activate ' + ' '.join(COMMITS), 'bash',
                'activate-config ' + ' '.join(COMMITS) + '; id', 'activate-config a b'):
            with self.subTest(command=command), self.assertRaises(ValueError):
                gate.parse_command(command)


class TransactionTests(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory()
        self.addCleanup(self.temporary.cleanup)
        self.root = Path(self.temporary.name)
        (self.root / 'staged').mkdir()
        (self.root / 'compose.yml').write_text('services:\n  api:\n    env_file:\n    - ./runtime.env\n' + release.CHAT_ENV_BLOCK)
        self.old_manifest = release.image_environment(OLD_IMAGES)
        (self.root / 'release.env').write_bytes(self.old_manifest)
        self.runtime = b"POSTGRES_PASSWORD='fixture-only'\nAI_CHAT_MODEL='old-model'\n"
        (self.root / 'runtime.env').write_bytes(self.runtime)
        for role, commit in zip(release.ROLES, COMMITS):
            (self.root / 'staged' / (role + '.json')).write_text(json.dumps({'commit': commit, 'image': IMAGES[role]}))
        self.calls = []
        self.config = json.loads(json.dumps(CONFIG))
        self.failures = {}
        self.preflight_environments = []
        self.start_environments = []
        self.manager = release.ReleaseManager(self.root, self.runner)
        # Separate retention tests use a fake Docker inventory. Transaction tests
        # must never invoke an actual Docker cleanup on the developer machine.
        cleanup_patch = patch.object(self.manager, 'cleanup_images')
        self.cleanup = cleanup_patch.start()
        self.addCleanup(cleanup_patch.stop)
        self.output = io.StringIO()
        self.redirect = contextlib.redirect_stdout(self.output)
        self.redirect.__enter__()
        self.addCleanup(self.redirect.__exit__, None, None, None)

    def runner(self, args, purpose, timeout=240):
        self.calls.append((args, purpose))
        if purpose == 'model preflight':
            self.preflight_environments.append(Path(args[args.index('--env-from-file') + 1]).read_bytes())
            self.assertFalse(any(part == NEW_KEY.decode() for part in args))
        if purpose.startswith('start '):
            path = self.root / 'chat.env'
            self.start_environments.append(path.read_bytes() if path.exists() else None)
        if self.failures.get(purpose, 0):
            self.failures[purpose] -= 1
            raise release.ReleaseError('Injected failure: ' + purpose)
        if purpose == 'read image configuration':
            self.assertIn(IMAGES['backend'], args)
            return json.dumps(self.config).encode()
        return b''

    def assert_untouched(self):
        self.assertEqual((self.root / 'release.env').read_bytes(), self.old_manifest)
        self.assertEqual((self.root / 'runtime.env').read_bytes(), self.runtime)
        self.assertFalse((self.root / 'chat.env').exists())
        self.assertFalse((self.root / '.pending-release.json').exists())

    def test_preflight_failure_changes_no_active_files_or_services(self):
        self.failures['model preflight'] = 1
        with self.assertRaises(release.ReleaseError):
            self.manager.deploy(*COMMITS, NEW_KEY)
        self.assert_untouched()
        self.assertFalse(self.start_environments)
        self.cleanup.assert_not_called()
        self.assertFalse(list(self.root.glob('.release-candidate-*')))
        self.assertTrue(any(p == 'clean model probe' for _, p in self.calls))

    def test_staged_commit_mismatch_stops_before_probe(self):
        with self.assertRaises(release.ReleaseError):
            self.manager.deploy('0' * 40, COMMITS[1], NEW_KEY)
        self.assert_untouched()
        self.assertFalse(self.preflight_environments)

    def test_success_records_config_with_image_and_keeps_key_private(self):
        self.manager.deploy(*COMMITS, NEW_KEY)
        self.assertEqual((self.root / 'release.env').read_bytes(), release.image_environment(IMAGES))
        self.assertIn(NEW_KEY, (self.root / 'chat.env').read_bytes())
        self.assertEqual(self.preflight_environments[0], self.start_environments[0])
        manifest = (self.root / 'release.json').read_bytes()
        self.assertNotIn(NEW_KEY, manifest)
        data = json.loads(manifest)
        self.assertEqual(data['backend_commit'], COMMITS[0])
        self.assertEqual(data['chat_config'], CONFIG)
        self.assertEqual((self.root / 'runtime.env').read_bytes(), self.runtime)
        self.assertNotIn(NEW_KEY.decode(), self.output.getvalue())
        self.assertFalse((self.root / '.pending-release.json').exists())
        self.cleanup.assert_called_once_with()
        if os.name == 'posix':
            self.assertEqual((self.root / 'chat.env').stat().st_mode & 0o777, 0o600)

    def test_failed_first_release_removes_overlay_before_rollback(self):
        self.failures['start web'] = 1
        with self.assertRaisesRegex(release.ReleaseError, 'previous image.*restored'):
            self.manager.deploy(*COMMITS, NEW_KEY)
        self.assert_untouched()
        self.assertEqual(self.start_environments[-2:], [None, None])

    def test_failed_later_release_restores_old_key_and_manifest(self):
        old_chat = b"AI_CHAT_API_KEY='previous-fixture-token'\nAI_CHAT_MODEL='previous-model'\n"
        (self.root / 'chat.env').write_bytes(old_chat)
        (self.root / 'release.json').write_bytes(b'{"old":true}')
        self.failures['web-to-api health'] = 1
        with self.assertRaises(release.ReleaseError):
            self.manager.deploy(*COMMITS, NEW_KEY)
        self.assertEqual((self.root / 'chat.env').read_bytes(), old_chat)
        self.assertEqual((self.root / 'release.json').read_bytes(), b'{"old":true}')
        self.assertEqual((self.root / 'release.env').read_bytes(), self.old_manifest)
        self.assertEqual(self.start_environments[-2:], [old_chat, old_chat])

    def test_kg_release_assigns_key_explicitly_and_probes_before_activation(self):
        self.config['environment'].update(KG_ENV)
        self.manager.deploy(*COMMITS, NEW_KEY)
        overlay = (self.root / 'chat.env').read_bytes()
        self.assertIn(b"KG_API_KEY='" + NEW_KEY + b"'", overlay)
        self.assertIn(b"AI_CHAT_API_KEY='" + NEW_KEY + b"'", overlay)
        self.assertIn(b"KG_MODEL='qwen3.7-flash'", overlay)
        call = next(args for args, purpose in self.calls if purpose == 'model preflight')
        self.assertIn('--include-kg', call)
        self.assertEqual(self.preflight_environments[0], self.start_environments[0])
        self.assertEqual((self.root / 'runtime.env').read_bytes(), self.runtime)
        self.assertNotIn(NEW_KEY, (self.root / 'release.json').read_bytes())

    def test_kg_probe_failure_leaves_previous_provider_active(self):
        self.config['environment'].update(KG_ENV)
        self.failures['model preflight'] = 1
        old = b"KG_BASE_URL='https://previous.test/v1'\nKG_API_KEY='previous-fixture-token'\n"
        (self.root / 'chat.env').write_bytes(old)
        with self.assertRaises(release.ReleaseError):
            self.manager.deploy(*COMMITS, NEW_KEY)
        self.assertEqual((self.root / 'chat.env').read_bytes(), old)
        self.assertEqual((self.root / 'release.env').read_bytes(), self.old_manifest)
        self.assertFalse(self.start_environments)
        self.assertFalse((self.root / '.pending-release.json').exists())

    def test_failed_kg_activation_restores_previous_kg_key_and_endpoint(self):
        self.config['environment'].update(KG_ENV)
        old = b"KG_BASE_URL='https://previous.test/v1'\nKG_API_KEY='previous-fixture-token'\n"
        (self.root / 'chat.env').write_bytes(old)
        self.failures['web-to-api health'] = 1
        with self.assertRaises(release.ReleaseError):
            self.manager.deploy(*COMMITS, NEW_KEY)
        self.assertEqual((self.root / 'chat.env').read_bytes(), old)
        self.assertEqual(self.start_environments[-2:], [old, old])

    def test_legacy_release_does_not_copy_chat_key_into_kg(self):
        self.manager.deploy(*COMMITS, NEW_KEY)
        self.assertNotIn(b'KG_API_KEY', (self.root / 'chat.env').read_bytes())
        call = next(args for args, purpose in self.calls if purpose == 'model preflight')
        self.assertNotIn('--include-kg', call)

    def test_rollback_failure_blocks_new_deploy_until_explicit_recovery(self):
        self.failures['start api'] = 2
        with self.assertRaisesRegex(release.ReleaseError, 'rollback failed'):
            self.manager.deploy(*COMMITS, NEW_KEY)
        self.assertTrue((self.root / '.pending-release.json').exists())
        previous_calls = len(self.calls)
        with self.assertRaisesRegex(release.ReleaseError, 'Unfinished release'):
            self.manager.deploy(*COMMITS, NEW_KEY)
        self.assertEqual(len(self.calls), previous_calls)
        self.manager.recover()
        self.assert_untouched()

    def test_configuration_only_release_recreates_api_and_web(self):
        (self.root / 'release.env').write_bytes(release.image_environment(IMAGES))
        self.manager.deploy(*COMMITS, NEW_KEY)
        starts = [(args, p) for args, p in self.calls if p.startswith('start ')]
        self.assertEqual([p for _, p in starts], ['start api', 'start web'])
        self.assertTrue(all('--force-recreate' in args and '--no-deps' in args for args, _ in starts))

    def test_recovery_rejects_path_traversal(self):
        (self.root / '.pending-release.json').write_text('{"snapshot":"../../outside"}')
        with self.assertRaises(release.ReleaseError):
            self.manager.recover()
        self.assertFalse(self.calls)

    def test_subprocess_error_does_not_relay_secret(self):
        completed = subprocess.CompletedProcess([], 1, b'', NEW_KEY)
        with patch.object(release.subprocess, 'run', return_value=completed):
            with self.assertRaises(release.ReleaseError) as caught:
                self.manager._run(['docker', 'compose'], 'validate compose')
        self.assertNotIn(NEW_KEY.decode(), str(caught.exception))


class InstallerTests(unittest.TestCase):
    def test_install_plan_preserves_server_compose_changes(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            for name in installer.TOOL_FILES:
                (root / name).write_bytes((SOURCE / name).read_bytes().replace(b'\r\n', b'\n'))
            original = 'services:\n  api:\n    env_file:\n    - ./runtime.env\n  custom:\n    image: operator-owned\n'
            (root / 'compose.yml').write_text(original)
            updates = installer.plan(root, SOURCE)
            self.assertIn(b'operator-owned', updates['compose.yml'])
            self.assertEqual(updates['compose.yml'].count(release.CHAT_ENV_BLOCK.encode()), 1)
            self.assertEqual((root / 'compose.yml').read_text(), original)
            (root / 'compose.yml').write_bytes(updates['compose.yml'])
            self.assertEqual(installer.plan(root, SOURCE)['compose.yml'], updates['compose.yml'])

    def test_install_rejects_unknown_existing_release_script(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / 'stage-image.py').write_bytes((SOURCE / 'stage-image.py').read_bytes().replace(b'\r\n', b'\n'))
            (root / 'activate.py').write_text('print("operator changes")')
            with self.assertRaisesRegex(release.ReleaseError, 'differs'):
                installer.plan(root, SOURCE)

    def test_upgrade_recognizes_last_release_scripts_and_backs_up_stage(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            for name in installer.TOOL_FILES:
                (root / name).write_bytes((SOURCE / name).read_bytes().replace(b'\r\n', b'\n'))
            (root / 'compose.yml').write_text('services:\n  api:\n    env_file:\n    - ./runtime.env\n')
            changes = installer.plan(root, SOURCE)
            self.assertIn('stage-image.py', changes)
            self.assertIn('image_retention.py', changes)


class CleanupIntegrationTests(unittest.TestCase):
    def test_cleanup_failure_is_only_a_warning(self):
        import types
        manager = release.ReleaseManager(Path('unused'))
        output = io.StringIO()
        fake = types.SimpleNamespace(prune=lambda *a, **kw: (_ for _ in ()).throw(RuntimeError('fixture')))
        with patch.dict(sys.modules, {'image_retention': fake}), contextlib.redirect_stdout(output):
            manager.cleanup_images()
        self.assertIn('::warning::', output.getvalue())
        self.assertIn('release remains active', output.getvalue())


class ProbeTests(unittest.IsolatedAsyncioTestCase):
    async def test_real_client_payload_and_streamed_tool_roundtrip(self):
        import httpx2
        from app.core.ai import create_answer_model
        from pydantic import SecretStr
        from types import SimpleNamespace
        config = SimpleNamespace(ai_chat_api_key=SecretStr(NEW_KEY.decode()),
            ai_chat_base_url='https://model.test/v1', ai_chat_model='fixture-chat',
            ai_chat_timeout_seconds=2, ai_chat_max_tokens=2048)
        calls = []

        def transport(request):
            body = json.loads(request.content)
            calls.append(body)
            self.assertEqual(body['model'], 'fixture-chat')
            if not body['stream']:
                return httpx2.Response(200, json={'id': 'internal', 'object': 'chat.completion',
                    'created': 1, 'model': 'fixture-chat', 'choices': [{'index': 0,
                        'message': {'role': 'assistant', 'content': '{"ok":true}'}, 'finish_reason': 'stop'}]})
            self.assertTrue(body['parallel_tool_calls'])
            if body['messages'][-1]['role'] != 'tool':
                marker = body['messages'][-1]['content'].split(': ')[-1]
                deltas = [{'role': 'assistant', 'reasoning_content': 'check'},
                    {'tool_calls': [{'index': 0, 'id': 'echo-1', 'type': 'function',
                        'function': {'name': 'deployment_echo', 'arguments': json.dumps({'marker': marker})}}]}]
                reason = 'tool_calls'
            else:
                self.assertEqual(body['messages'][-2]['reasoning_content'], 'check')
                marker = body['messages'][-1]['content']
                deltas = [{'content': marker[:6]}, {'content': marker[6:]}]
                reason = 'stop'
            events = [{'id': 'stream', 'object': 'chat.completion.chunk', 'created': 1,
                'model': 'fixture-chat', 'choices': [{'index': 0, 'delta': d, 'finish_reason': None}]}
                for d in deltas]
            events.append({'id': 'stream', 'object': 'chat.completion.chunk', 'created': 1,
                'model': 'fixture-chat', 'choices': [{'index': 0, 'delta': {}, 'finish_reason': reason}]})
            data = ''.join('data: ' + json.dumps(e) + '\n\n' for e in events) + 'data: [DONE]\n\n'
            return httpx2.Response(200, text=data, headers={'content-type': 'text/event-stream'})

        async with create_answer_model(config, transport=httpx2.MockTransport(transport)) as answer:
            result = await probe.check_model(answer.model, 2, 2)
        self.assertTrue(result['ok'], result)
        self.assertEqual(len(calls), 3)
        self.assertGreaterEqual(result['answer_chunks'], 2)

    async def test_probe_reports_provider_status_without_body(self):
        from types import SimpleNamespace
        from unittest.mock import AsyncMock
        class UpstreamError(Exception):
            status_code = 503
        model = SimpleNamespace(ainvoke=AsyncMock(side_effect=UpstreamError(NEW_KEY.decode())))
        result = await probe.check_model(model, 1, 1)
        self.assertEqual(result['http_status'], 503)
        self.assertEqual(result['phase'], 'internal-json')
        self.assertNotIn(NEW_KEY.decode(), json.dumps(result))

    async def test_probe_rejects_truncated_internal_json(self):
        from langchain_core.messages import AIMessage
        from types import SimpleNamespace
        from unittest.mock import AsyncMock
        model = SimpleNamespace(ainvoke=AsyncMock(return_value=AIMessage(
            content='{"ok":true}', response_metadata={'finish_reason': 'length'})))
        self.assertFalse((await probe.check_model(model, 1, 1))['ok'])


class KgProbeTests(unittest.IsolatedAsyncioTestCase):
    async def run_probe(self, payload=None, *, status=200, finish='stop'):
        import httpx2
        from app.core.config import Settings
        config = Settings(_env_file=None, mongo_uri='mongodb://localhost',
            kg_api_key=NEW_KEY.decode(), kg_base_url=KG_ENV['KG_BASE_URL'],
            kg_model=KG_ENV['KG_MODEL'], kg_request_timeout_seconds=2)
        calls = []
        def transport(request):
            body = json.loads(request.content)
            calls.append(body)
            self.assertEqual(body['model'], 'qwen3.7-flash')
            self.assertEqual(body['response_format'], {'type': 'json_object'})
            if status != 200:
                return httpx2.Response(status, json={'error': {'message': NEW_KEY.decode(), 'type': 'unavailable'}})
            return httpx2.Response(200, json={'id': 'kg-probe', 'object': 'chat.completion',
                'created': 1, 'model': 'qwen3.7-flash', 'choices': [{'index': 0,
                    'message': {'role': 'assistant', 'content': json.dumps(payload)}, 'finish_reason': finish}]})
        result = await kg_probe.check_kg(config, transport=httpx2.MockTransport(transport))
        self.assertEqual(len(calls), 1)
        self.assertNotIn(NEW_KEY.decode(), json.dumps(result))
        return result

    async def test_actual_json_mode_contract_accepts_grounded_graph(self):
        result = await self.run_probe({'entities': [{'name': '星河科技'}, {'name': '财务部'}],
            'relations': [{'source': '财务部', 'target': '星河科技', 'relation': 'BELONGS_TO'}]})
        self.assertTrue(result['ok'], result)
        self.assertEqual(result['relations'], 1)

    async def test_empty_or_truncated_extraction_blocks_release(self):
        self.assertFalse((await self.run_probe({'entities': [], 'relations': []}))['ok'])
        self.assertFalse((await self.run_probe({'entities': [], 'relations': []}, finish='length'))['ok'])

    async def test_provider_failure_is_safe_and_not_retried(self):
        result = await self.run_probe(status=503)
        self.assertFalse(result['ok'])
        self.assertEqual(result['phase'], 'kg-json')
        self.assertEqual(result['http_status'], 503)


if __name__ == '__main__':
    unittest.main()
