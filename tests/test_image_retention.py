"""Conservative image retention with a synthetic Docker inventory, no deletions."""
from datetime import datetime, timedelta, timezone
import importlib.util
import json
from pathlib import Path
import tempfile
import unittest

SOURCE = Path(__file__).resolve().parents[1] / 'deploy' / 'single-host'
if not SOURCE.exists():
    SOURCE = Path('/app/deploy')
spec = importlib.util.spec_from_file_location('kh_retention', SOURCE / 'image_retention.py')
retention = importlib.util.module_from_spec(spec)
spec.loader.exec_module(retention)
NOW = datetime(2026, 12, 4, tzinfo=timezone.utc)
BACKEND = 'ghcr.io/mingan-x/knowledge-hub-backend'
FRONTEND = 'ghcr.io/mingan-x/knowledge-hub-frontend'


def ident(n):
    return 'sha256:' + f'{n:064x}'


def ref(n, repository=BACKEND):
    return repository + '@' + ident(n)


def image(n, *, repo=BACKEND, age=48, tags=None):
    return {'Id': ident(n), 'RepoDigests': [ref(n, repo)], 'RepoTags': tags or [],
        'Created': (NOW - timedelta(hours=age)).isoformat()}


def manifest(back, front):
    return f'BACKEND_IMAGE={ref(back)}\nFRONTEND_IMAGE={ref(front, FRONTEND)}\n'


class RetentionTests(unittest.TestCase):
    def test_new_release_can_preserve_previous_repository_for_rollback(self):
        new_backend = 'ghcr.io/mingan-x/khub-backend'
        current = ('BACKEND_IMAGE=' + ref(12, new_backend)
            + '\nFRONTEND_IMAGE=' + ref(2, FRONTEND) + '\n')
        (self.root / 'release.env').write_text(current)
        refs = retention.protected_references(self.root)
        self.assertIn(ref(12, new_backend), refs)
        self.assertIn(ref(3), refs)
        self.assertIn(ref(4), refs)
        self.assertEqual(retention.candidate_ids(
            [image(12, repo=new_backend), image(3), image(13, repo=new_backend)],
            {ident(12), ident(3)}, NOW), [ident(13)])

    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.snapshot = 'a' * 32
        (self.root / 'releases' / self.snapshot).mkdir(parents=True)
        (self.root / 'staged').mkdir()
        (self.root / 'release.env').write_text(manifest(1, 2))
        (self.root / 'release.json').write_text(json.dumps({'previous_snapshot': self.snapshot}))
        (self.root / 'releases' / self.snapshot / 'release.env').write_text(manifest(3, 2))
        for role, n, repo in [('backend', 4, BACKEND), ('frontend', 2, FRONTEND)]:
            (self.root / 'staged' / f'{role}.json').write_text(json.dumps({'image': ref(n, repo)}))
        self.images = [image(1), image(2, repo=FRONTEND), image(3), image(4), image(5),
            image(6, repo=FRONTEND), image(7, age=1), image(8, repo='postgres'),
            image(9, tags=['unrelated/private:tag']),
            {'Id': ident(10), 'RepoTags': [], 'RepoDigests': [], 'Created': 'bad'}, image(11)]
        self.containers = [{'Image': ident(1)}, {'Image': ident(2)}, {'Image': ident(11)}]
        self.commands = []
        self.rm_failures = set()
        self.late_container = set()

    def docker(self, args):
        self.commands.append(args)
        if args[:2] == ['image', 'inspect']:
            selected = []
            for name in args[2:]:
                found = next((i for i in self.images if name == i['Id'] or name in i['RepoDigests']), None)
                if found is None:
                    raise retention.RetentionError('Missing protected image')
                selected.append(found)
            return json.dumps(selected).encode()
        if args == ['ps', '-aq']:
            return b'container1\ncontainer2\nstopped3\n'
        if args[0] == 'inspect':
            return json.dumps(self.containers).encode()
        if args[:2] == ['image', 'ls']:
            return '\n'.join(i['Id'] for i in self.images).encode()
        if args[:2] == ['ps', '-aq']:
            return b'new-container' if args[-1].split('=', 1)[-1] in self.late_container else b''
        if args[:2] == ['image', 'rm']:
            self.assertEqual(len(args), 3)
            self.assertNotIn('--force', args)
            if args[2] in self.rm_failures:
                raise retention.RetentionError('Image now referenced')
            return b'removed'
        self.fail('Unexpected Docker call: ' + repr(args))

    def prune(self, apply=True):
        return retention.prune(self.root, runner=self.docker, now=NOW, apply=apply)

    def test_protects_active_previous_staged_stopped_and_recent(self):
        result = self.prune()
        self.assertEqual(result['removed'], [ident(5), ident(6)])
        self.assertEqual(result['failed'], [])

    def test_dry_run_never_deletes(self):
        self.assertEqual(self.prune(False)['candidates'], [ident(5), ident(6)])
        self.assertFalse(any(c[:2] == ['image', 'rm'] for c in self.commands))

    def test_unfinished_release_aborts_before_docker(self):
        (self.root / '.pending-release.json').write_text('{}')
        with self.assertRaises(retention.RetentionError):
            self.prune()
        self.assertFalse(self.commands)

    def test_missing_previous_snapshot_fails_closed(self):
        (self.root / 'releases' / self.snapshot / 'release.env').unlink()
        with self.assertRaises(FileNotFoundError):
            self.prune()
        self.assertFalse(self.commands)

    def test_untrusted_snapshot_path_rejected(self):
        (self.root / 'release.json').write_text('{"previous_snapshot":"../../secret"}')
        with self.assertRaises(retention.RetentionError):
            self.prune()
        self.assertFalse(self.commands)

    def test_malformed_staging_prevents_deletion(self):
        (self.root / 'staged' / 'backend.json').write_text('{"image":"unrelated:latest"}')
        with self.assertRaises(retention.RetentionError):
            self.prune()
        self.assertFalse(self.commands)

    def test_missing_protected_image_prevents_deletion(self):
        self.images = [i for i in self.images if i['Id'] != ident(3)]
        with self.assertRaises(retention.RetentionError):
            self.prune()
        self.assertFalse(any(c[:2] == ['image', 'rm'] for c in self.commands))

    def test_alias_reference_resolves_same_underlying_image(self):
        self.images[2]['Id'] = ident(5)
        self.images = [i for i in self.images if i['RepoDigests'] != [ref(5)]]
        self.assertEqual(self.prune()['removed'], [ident(6)])

    def test_late_container_reference_is_skipped(self):
        self.late_container.add(ident(5))
        self.assertEqual(self.prune()['removed'], [ident(6)])

    def test_removal_failure_continues_without_force(self):
        self.rm_failures.add(ident(5))
        result = self.prune()
        self.assertEqual(result['removed'], [ident(6)])
        self.assertEqual(result['failed'], [ident(5)])

    def test_bad_creation_time_aborts_before_any_removal(self):
        self.images[5]['Created'] = 'not-a-timestamp'
        with self.assertRaises(retention.RetentionError):
            self.prune()
        self.assertFalse(any(c[:2] == ['image', 'rm'] for c in self.commands))


if __name__ == '__main__':
    unittest.main()
