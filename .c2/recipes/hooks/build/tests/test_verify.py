"""Bounded evidence/failure tests, plus generation of current-candidate loader fixtures."""
import importlib.util
import io
from itertools import product
import json
import os
import re
import signal
from pathlib import Path
import subprocess
import sys
import tempfile
import time
import unittest
from unittest.mock import patch

sys.dont_write_bytecode = True
HERE = Path(__file__).resolve().parent
RUNNER = HERE.parent / 'verify.py'
spec = importlib.util.spec_from_file_location('verify', RUNNER)
verify = importlib.util.module_from_spec(spec)
spec.loader.exec_module(verify)

PACKAGES = [verify.PROJECTS, verify.COMMAND, verify.INTEGRATION, verify.PREFIX+'pkg/pgjobdb/installer',
            verify.INTEGRATION+'/internal/jobdbtest', verify.INTEGRATION+'/internal/jobdbtest/engineconformance',
            verify.INTEGRATION+'/internal/jobdbtest/usageparity', verify.INTEGRATION+'/workflow']


class ReadyWorkPhaseTests(unittest.TestCase):
    def test_requires_explicit_phase_a_outcomes(self):
        parent = verify.READY_WORK_PHASE_A
        cases = [parent] + [parent + '/' + child for child in verify.READY_WORK_PHASE_A_CHILDREN]
        events = [{'Test': case, 'Action': 'pass'} for case in cases]
        self.assertEqual(set(verify.validate_outcomes(events, [parent])), set(cases))
        for case in (parent + '/existing/supersession', parent + '/fresh/plain/dependency-settlement'):
            missing = [event for event in events if event['Test'] != case]
            with self.assertRaisesRegex(ValueError, 'missing required test outcomes'):
                verify.validate_outcomes(missing, [parent])
            for action in ('skip', 'fail'):
                with self.assertRaisesRegex(ValueError, 'required test did not pass'):
                    verify.validate_outcomes(missing + [{'Test': case, 'Action': action}], [parent])

    def test_other_conformance_cannot_replace_phase_a(self):
        with self.assertRaisesRegex(ValueError, 'missing required PostgreSQL ready-work Phase A'):
            verify.select_tests(verify.INTEGRATION, ['TestOtherConformance'], 'conformance')

    def test_unavailable_fixture_revision_fails_without_using_candidate_or_recipe_base(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(verify, 'execute', return_value=1) as execute:
            result = {'commands': [], 'base': 'some-other-base'}
            revision = '37f17a75bf35d74705fbb42d76464cb890e94ea3'
            with self.assertRaisesRegex(RuntimeError, 'required format-18 fixture revision unavailable: ' + revision):
                verify.build_ready_work_fixture(Path(tmp), Path(tmp), {}, result, io.StringIO())
            execute.assert_called_once()
            self.assertEqual(result['commands'], [['git', 'archive', '--format=tar', revision]])
            self.assertNotIn('ready_work_fixture_revision', result)

class NativeRunnerSimulation(unittest.TestCase):
    """Simulate the configured native worker for mocked runner tests."""
    def setUp(self):
        super().setUp()
        for name, value in (('system', 'Linux'), ('machine', 'aarch64')):
            override = patch.object(verify.platform, name, return_value=value)
            override.start()
            self.addCleanup(override.stop)


class EvidenceTests(NativeRunnerSimulation):
    def setUp(self):
        super().setUp()
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        for b in verify.BEHAVIORS:
            (self.root / (b + '.json')).write_text(json.dumps({'behavior': b, 'status': 'passed', 'candidate': 'fixture', 'base': 'base'}))
            (self.root / (b + '.log')).write_text('test evidence\n')
        self.env = patch.dict(os.environ, INBOX=str(self.root), OUTBOX=str(self.root), CANDIDATE='fixture', BASE='base')
        self.env.start(); self.addCleanup(self.env.stop)

    def test_success_and_forced_check_failure(self):
        verify.aggregate()
        self.assertIn('service_free: passed', (self.root / 'verification.md').read_text())
        (self.root / 'installer.json').write_text(json.dumps({'behavior': 'installer', 'status': 'failed', 'candidate': 'fixture', 'base': 'base'}))
        verify.aggregate()
        self.assertIn('installer: failed', (self.root / 'verification.md').read_text())

    def test_mixed_candidate_fails(self):
        path = self.root / 'installer.json'
        record = json.loads(path.read_text())
        record['candidate'] = 'different-candidate'
        path.write_text(json.dumps(record))
        with self.assertRaisesRegex(ValueError, 'candidate or base mismatch'):
            verify.aggregate()

    def test_missing_and_malformed_evidence_fail(self):
        for content in ('invalid json', '{"behavior":"installer","status":"skipped"}'):
            (self.root / 'installer.json').write_text(content)
            with self.assertRaises((ValueError, json.JSONDecodeError)): verify.aggregate()
        (self.root / 'runtime.log').unlink()
        (self.root / 'installer.json').write_text(json.dumps({'behavior': 'installer', 'status': 'passed', 'candidate': 'fixture', 'base': 'base'}))
        with self.assertRaises(FileNotFoundError): verify.aggregate()

    def test_empty_log_fails(self):
        (self.root / 'installer.log').write_text('')
        with self.assertRaises(ValueError): verify.aggregate()

    def test_native_tests_override_worker_locale(self):
        source = self.root / 'source'; source.mkdir()
        (source / 'go.mod').write_text('module example.test/fixture')
        (source / 'go.sum').write_text('')
        for directory in ('.c2', 'cmd', 'pkg'): (source/directory).mkdir()
        observed = []
        def command(argv, log, **kwargs):
            if argv[:2] == ['go', 'list']:
                kwargs['stdout'].write('\n'.join(PACKAGES)+'\n')
            elif argv[:2] == ['go', 'test']:
                Path(argv[argv.index('-o') + 1]).touch()
            elif argv[:3] == ['go', 'tool', 'test2json']:
                kwargs['stdout'].write(json.dumps({'Test':'TestLocal', 'Action':'pass'})+'\n')
            elif '-test.list=.' in argv:
                kwargs['stdout'].write('TestLocal\nTestPostgresConsumerExactWaitCommands\nTestPostgresProjectCommands\n')
            elif '-test.v=test2json' in argv:
                observed.append(kwargs['env'])
            return 0
        with patch.dict(os.environ, ROOT=str(source), LANG='C', LC_ALL='C'), patch.object(verify, 'execute', side_effect=command):
            verify.run('service_free')
        self.assertEqual(len(observed), 1)
        self.assertEqual(observed[0]['LANG'], 'C.UTF-8')
        self.assertEqual(observed[0]['LC_ALL'], 'C.UTF-8')
        result = json.loads((self.root / 'service_free.json').read_text())
        self.assertEqual(result['status'], 'passed')
        self.assertEqual(result['test_locale'], 'C.UTF-8')

    def test_named_test_outcomes(self):
        output = "=== RUN   TestA\n--- PASS: TestA (0.01s)\n    --- SKIP: TestB/leaf (0.00s)\n--- FAIL: TestC (0.02s)\n"
        self.assertEqual(verify.test_outcomes(output), {
            'passed': 1, 'failed': 1, 'skipped': 1,
            'failed_names': ['TestC'], 'skipped_names': ['TestB/leaf']})

    def test_build_ignores_workspace_and_inherited_flags_and_skip_fails(self):
        source = self.root / 'source'; source.mkdir()
        (source / 'go.mod').write_text('module example.test/fixture')
        (source / 'go.sum').write_text('')
        for directory in ('.c2', 'cmd', 'pkg'): (source/directory).mkdir()
        def command(argv, log, **kwargs):
            if argv[0] == 'go':
                self.assertEqual(kwargs['env']['GOWORK'], 'off')
                self.assertEqual(kwargs['env']['GOFLAGS'], '')
                if argv[1] == 'list': kwargs['stdout'].write('\n'.join(PACKAGES)+'\n')
                elif argv[1] == 'test': Path(argv[argv.index('-o') + 1]).touch()
                elif argv[1:3] == ['tool', 'test2json']:
                    kwargs['stdout'].write(json.dumps({'Test':'TestRequired', 'Action':'skip'})+'\n')
            elif '-test.list=.' in argv:
                kwargs['stdout'].write('TestRequired\nTestPostgresConsumerExactWaitCommands\nTestPostgresProjectCommands\n')
            elif argv[0] != 'python3':
                kwargs['stdout'].write('--- SKIP: TestRequired (0.00s)\n')
            return 0
        with patch.dict(os.environ, ROOT=str(source), GOWORK='/foreign/go.work', GOFLAGS='-overlay=/foreign/overlay.json'), patch.object(verify, 'execute', side_effect=command):
            verify.run('service_free')
        result = json.loads((self.root / 'service_free.json').read_text())
        self.assertEqual(result['status'], 'failed')
        self.assertEqual(result['outcomes']['skipped_names'], ['TestRequired'])

    def test_scratch_cleanup_failure_prevents_pass(self):
        root = self.root / 'source'; root.mkdir()
        (root / 'go.mod').write_text('module example.test/fixture')
        (root / 'go.sum').write_text('')
        scratch = self.root / 'scratch'; scratch.mkdir()
        class BrokenCleanup:
            def __enter__(self): return str(scratch)
            def __exit__(self, *args): raise OSError('forced scratch cleanup failure')
        def command(argv, log, **kwargs):
            if argv[1] == 'list': kwargs['stdout'].write('\n'.join(PACKAGES)+'\n')
            return 0
        with patch.dict(os.environ, ROOT=str(root)), patch.object(verify.tempfile, 'TemporaryDirectory', return_value=BrokenCleanup()), patch.object(verify, 'execute', side_effect=command):
            verify.run('service_free')
        record = json.loads((self.root / 'service_free.json').read_text())
        self.assertEqual(record['status'], 'failed')
        self.assertIn('scratch cleanup failure', record['error'])

    def test_explicit_scratch_does_not_fall_back(self):
        with patch.dict(os.environ, TMPDIR=str(self.root / 'absent')), \
             patch.object(verify, 'execute') as execute:
            verify.run('conformance')
        execute.assert_not_called()
        record = json.loads((self.root / 'conformance.json').read_text())
        self.assertEqual(record['status'], 'failed')
        self.assertIn(str(self.root / 'absent'), record['error'])

    def test_detached_daemon_is_stopped_and_reaped(self):
        marker = self.root / 'daemon.pid'
        program = "import os,time; p=os.fork(); os._exit(0) if p else None; os.setsid(); open(%r,'w').write(str(os.getpid())); time.sleep(30)" % str(marker)
        with (self.root / 'daemon.log').open('w') as log:
            self.assertEqual(verify.execute([sys.executable, '-c', program], log), 0)
        if marker.exists() and marker.read_text().strip():
            with self.assertRaises(ProcessLookupError): os.kill(int(marker.read_text()), 0)
        with self.assertRaises(ChildProcessError): os.waitpid(-1, os.WNOHANG)

    def test_report_write_failure_prevents_pass(self):
        with patch.object(Path, 'write_text', side_effect=OSError('forced evidence write failure')):
            with self.assertRaisesRegex(OSError, 'forced evidence'):
                verify.aggregate()

    def test_cancellation_propagates(self):
        ready = self.root / 'cancel-ready'
        script = """
import importlib.util
from pathlib import Path
import signal
s = importlib.util.spec_from_file_location('v', {runner!r})
v = importlib.util.module_from_spec(s)
s.loader.exec_module(v)
install = signal.signal

def notify(signum, handler):
    old = install(signum, handler)
    if signum == signal.SIGINT:
        Path({ready!r}).touch()
    return old

signal.signal = notify
with open({log!r}, 'w') as f:
    v.execute([{python!r}, '-c', 'import time; time.sleep(30)'], f)
""".format(runner=str(RUNNER), ready=str(ready), log=str(self.root / 'cancel.log'), python=sys.executable)
        p = subprocess.Popen([sys.executable, '-B', '-c', script])
        try:
            deadline = time.monotonic() + 5
            while not ready.exists() and p.poll() is None and time.monotonic() < deadline:
                time.sleep(0.02)
            self.assertTrue(ready.exists(), 'runner did not install cancellation handlers')
            p.send_signal(signal.SIGTERM)
            self.assertEqual(p.wait(timeout=10), 143)
        finally:
            if p.poll() is None:
                p.kill(); p.wait()

    def test_cancellation_unwinds_wait_before_reaping(self):
        calls = []

        class Child:
            pid = 123
            waiting = False

            def wait(child, timeout):
                self.assertFalse(child.waiting, 'cancellation reentered subprocess.wait')
                calls.append(timeout)
                if timeout == 1800:
                    child.waiting = True
                    try:
                        signal.raise_signal(signal.SIGTERM)
                    finally:
                        child.waiting = False
                return -signal.SIGTERM

        with (self.root / 'interrupt.log').open('w') as log, \
                patch.object(verify.subprocess, 'Popen', return_value=Child()), \
                patch.object(verify.os, 'killpg') as kill_group, \
                patch.object(verify, 'enable_subreaper'), patch.object(verify, 'cleanup_children') as cleanup:
            with self.assertRaises(SystemExit) as stopped:
                verify.execute(['child'], log)
        self.assertEqual(stopped.exception.code, 143)
        self.assertEqual(calls, [1800, 2])
        kill_group.assert_called_once_with(Child.pid, signal.SIGTERM)
        cleanup.assert_called_once_with()

    def test_missing_tool_records_failure(self):
        with patch.dict(os.environ, PATH='', ROOT=str(HERE.parents[4])):
            verify.run('installer')
        result = json.loads((self.root / 'installer.json').read_text())
        self.assertEqual(result['status'], 'failed')
        self.assertIn('No such file', result['error'])

    def test_unsupported_native_platform_refuses_before_commands(self):
        for system, machine in (('Linux', 'riscv64'), ('Darwin', 'arm64')):
            with self.subTest(system=system, machine=machine), \
                    patch.object(verify.platform, 'system', return_value=system), \
                    patch.object(verify.platform, 'machine', return_value=machine), \
                    patch.object(verify, 'execute') as execute:
                verify.run('installer')
                result = json.loads((self.root / 'installer.json').read_text())
                self.assertEqual(result['status'], 'failed')
                self.assertEqual(result['error'], 'verification requires native Linux arm64 or amd64')
                self.assertEqual(result['commands'], [])
                execute.assert_not_called()

    def test_launch_error_fails(self):
        with (self.root / 'launch.log').open('w') as log:
            with self.assertRaises(FileNotFoundError): verify.execute(['/nonexistent/verify-command'], log)

    def test_timeout_kills_process_group(self):
        with (self.root / 'timeout.log').open('w') as log:
            p = subprocess.Popen([sys.executable, '-c', 'import time; time.sleep(30)'], start_new_session=True)
            with patch.object(verify.subprocess, 'Popen', return_value=p), patch.object(p, 'wait', side_effect=[subprocess.TimeoutExpired('fixture', 1800), 0]):
                with self.assertRaisesRegex(RuntimeError, 'timed out'): verify.execute(['fixture'], log)
            p.wait()



class SelectionTests(NativeRunnerSimulation):
    def test_complete_disjoint_partitions_and_nested_packages(self):
        names = ['TestLocal', 'TestConsumerGoalsRejectBeforeHTTP', 'TestPostgresConsumerExactWaitCommands', 'TestPostgresProjectCommands']
        free = verify.select_tests(verify.COMMAND, names, 'service_free')
        runtime = verify.select_tests(verify.COMMAND, names, 'runtime')
        self.assertEqual(set(free) | set(runtime), set(names))
        self.assertFalse(set(free) & set(runtime))
        names = ['TestPostgresRuntimeConformance', 'TestWorkflowRuntimeConformance', verify.READY_WORK_PHASE_A,
                 'TestOther'] + sorted(verify.REQUIRED_FORMAT18 | verify.REQUIRED_CONSUMER | verify.REQUIRED_GOALS | verify.REQUIRED_PROJECT_RUNTIME | verify.REQUIRED_RESOURCE | verify.REQUIRED_CELL_RUNTIME | verify.REQUIRED_CELL_CONFIGURATION_RUNTIME.keys())
        conf = verify.select_tests(verify.INTEGRATION, names, 'conformance')
        runtime = verify.select_tests(verify.INTEGRATION, names, 'runtime')
        self.assertEqual(set(conf) | set(runtime), set(names))
        self.assertFalse(set(conf) & set(runtime))
        selected = verify.select_packages(PACKAGES + [verify.INTEGRATION+'/future/nested'], 'runtime')
        self.assertEqual(set(selected), set(PACKAGES)-{verify.PROJECTS, verify.PREFIX+'pkg/pgjobdb/installer'} | {verify.INTEGRATION+'/future/nested'})
        self.assertIn(verify.COMMAND, verify.select_packages(PACKAGES, 'service_free'))

    def test_required_goal_and_installer_outcomes(self):
        for package, required in ((verify.INTEGRATION, verify.REQUIRED_FORMAT18 | verify.REQUIRED_CONSUMER | verify.REQUIRED_GOALS | verify.REQUIRED_PROJECT_RUNTIME | verify.REQUIRED_RESOURCE | verify.REQUIRED_CELL_RUNTIME),
                                  (verify.PREFIX+'pkg/pgjobdb/installer', verify.REQUIRED_INSTALLER),
                                  (verify.PROJECTS, verify.REQUIRED_PROJECTS),
                                  (verify.ENGINE_CONFORMANCE_PACKAGE, verify.REQUIRED_RETRY_HISTORY)):
            for omitted in required:
                with self.assertRaises(ValueError): verify.select_tests(package, sorted(required-{omitted}), 'runtime')
            names = sorted(required)
            for action in ('fail', 'skip'):
                events = [{'Test': n, 'Action': action if n == names[0] else 'pass'} for n in names]
                with self.assertRaises(ValueError): verify.validate_outcomes(events, names)
            with self.assertRaises(ValueError): verify.validate_outcomes([], names)

    def test_native_regressions_require_passing_child_outcomes(self):
        for parent, children in {
            'TestRetainedGoalProtectionDefinitions': ['project_search_path'],
            'TestTenantConfiguration': ['reopen_and_connection_ownership'],
            'TestResourceBackoffHTTPPostgres': ['goal_free_submission_response'] + [
                name for scope in ('tenant', 'project', 'delegated') for name in (
                    scope, scope + '/H02_strict_request_before_mutation', scope + '/H04_binding',
                    scope + '/H03_H07_expired_exact_receipt_after_reopen')],
            'TestResourceBackoffWorkflowPostgres': [
                'acknowledged_local', 'acknowledged_external', 'failed_before_commit_unselected', 'lost_after_commit',
                'cancel_resumed_wait',
            ],
        }.items():
            with self.subTest(parent=parent):
                events = [{'Test': name, 'Action': 'pass'} for name in [parent] + [parent + '/' + child for child in children]]
                verify.validate_outcomes(events, [parent])
                for index in range(1, len(events)):
                    remaining = events[:index] + events[index+1:]
                    case = events[index]['Test']
                    with self.assertRaisesRegex(ValueError, 'missing required test outcomes: ' + case):
                        verify.validate_outcomes(remaining, [parent])
                    for outcome in ('fail', 'skip'):
                        with self.assertRaisesRegex(ValueError, 'did not pass: ' + case):
                            verify.validate_outcomes(remaining + [{'Test': case, 'Action': outcome}], [parent])

    def test_resource_children_cannot_be_omitted_skipped_or_failed(self):
        parent = 'TestResourceBackoffConformance'
        events = [{'Test': parent, 'Action': 'pass'}] + [
            {'Test': parent + '/' + name, 'Action': 'pass'} for name in sorted(verify.REQUIRED_RESOURCE_CHILDREN)]
        verify.validate_outcomes(events, [parent])
        for index in range(1, len(events)):
            with self.assertRaisesRegex(ValueError, 'resource cases'):
                verify.validate_outcomes(events[:index] + events[index+1:], [parent])
            for action in ('fail', 'skip'):
                changed = [dict(e) for e in events]
                changed[index]['Action'] = action
                with self.assertRaisesRegex(ValueError, 'did not pass'):
                    verify.validate_outcomes(changed, [parent])
        for identifier in ('B09b_', 'B11a_', 'B11_'):
            self.assertTrue(any(n.startswith(identifier) for n in verify.REQUIRED_RESOURCE_CHILDREN))

    def test_retry_history_selection(self):
        names = sorted(verify.REQUIRED_RETRY_HISTORY) + ['TestOther']
        self.assertEqual(verify.select_tests(verify.ENGINE_CONFORMANCE_PACKAGE, names, 'runtime'), names)
        with self.assertRaisesRegex(ValueError, 'retry history tests'):
            verify.select_tests(verify.ENGINE_CONFORMANCE_PACKAGE, ['TestOther'], 'runtime')

    def test_missing_focused_tests_or_packages_fail(self):
        with self.assertRaisesRegex(ValueError, 'command tests'):
            verify.select_tests(verify.COMMAND, ['TestLocal'], 'runtime')
        with self.assertRaisesRegex(ValueError, 'consumer tests'):
            verify.select_tests(verify.INTEGRATION, ['TestConformance'], 'runtime')
        with self.assertRaisesRegex(ValueError, 'task delegation tests'):
            verify.select_tests(verify.TASK_DELEGATION_PACKAGE, ['TestLocal'], 'runtime')
        with self.assertRaisesRegex(ValueError, 'missing required packages'):
            verify.select_packages(PACKAGES[:-1], 'runtime')
        with self.assertRaises(ValueError): verify.select_tests('fixture', [], 'runtime')

    def test_required_database_skips_fail_even_after_zero_exit(self):
        for name in ('TestPostgresConsumerExactWaitCommands', 'TestConsumerHTTPRetiresAttachment', 'TestInstaller', 'TestPostgresTaskDelegation'):
            for action in ('skip', 'fail'):
                with self.assertRaisesRegex(ValueError, 'did not pass'):
                    verify.validate_outcomes([{'Test':name, 'Action':action}], [name])
        with self.assertRaisesRegex(ValueError, 'did not pass'):
            verify.validate_outcomes([{'Test':'TestConsumerHTTPRetiresAttachment','Action':'pass'},
                                      {'Test':'TestConsumerHTTPRetiresAttachment/database','Action':'skip'}],
                                     ['TestConsumerHTTPRetiresAttachment'])
        with self.assertRaisesRegex(ValueError, 'missing required test outcomes'):
            verify.validate_outcomes([], ['TestDatabase'])
        with self.assertRaisesRegex(ValueError, 'did not pass'):
            verify.validate_outcomes([{'Test':'TestPostgresTaskDelegation','Action':'pass'},
                                      {'Test':'TestPostgresTaskDelegation/signed/harness-engine','Action':'skip'}],
                                     ['TestPostgresTaskDelegation'])
        for name in ('TestConformance/optional', 'TestSubmissionAvailability/nested'):
            with self.assertRaisesRegex(ValueError, 'did not pass'):
                verify.validate_outcomes([{'Test':name.split('/')[0], 'Action':'pass'},
                                          {'Test':name, 'Action':'skip'}],
                                         [name.split('/')[0]])

    def test_required_lifecycle_and_configuration_cases(self):
        for parent, children in (verify.REQUIRED_LIFECYCLE_CHILDREN | verify.REQUIRED_CELL_CONFIGURATION_INSTALLER | verify.REQUIRED_CELL_CONFIGURATION_RUNTIME).items():
            events = [{'Test': name, 'Action': 'pass'} for name in (parent, *(parent + '/' + child for child in children))]
            self.assertEqual(len(verify.validate_outcomes(events, [parent])), len(events))
            for index in range(1, len(events)):
                with self.assertRaisesRegex(ValueError, 'missing required test outcomes'):
                    verify.validate_outcomes(events[:index] + events[index+1:], [parent])
                for action in ('fail', 'skip'):
                    with self.assertRaisesRegex(ValueError, 'did not pass'):
                        verify.validate_outcomes(events[:index] + [dict(events[index], Action=action)] + events[index+1:], [parent])

    def test_both_http_families_require_each_action_and_removed_route(self):
        paths = set(verify.REQUIRED_LIFECYCLE_CHILDREN['TestPostgresCellLifecycleHTTP'])
        for family in ('tenants', 'projects'):
            for action in ('retire', 'restore'):
                for case in ('quoted_space_in_tag', 'well_formed_stale_tag'):
                    self.assertIn(f'{family}/strong_preconditions/{action}/{case}', paths)
                for case in ('missing_read_grant', 'missing_action_grant', 'hidden_cell'):
                    self.assertIn(f'{family}/authorization/{action}/{case}', paths)
            for action in ('archive', 'unarchive'):
                self.assertIn(f'{family}/archive_routes_absent/{action}', paths)

    def test_required_lease_drift_tests_cannot_be_omitted(self):
        installer = verify.PREFIX + 'pkg/pgjobdb/installer'
        for package, required, test in (
            (installer, verify.REQUIRED_INSTALLER,
             'TestStatusViewDriftRejected'),
            (verify.PROJECTS, verify.REQUIRED_PROJECTS, 'TestProjectSchedulerClockDrift'),
        ):
            with self.subTest(test=test), self.assertRaisesRegex(ValueError, 'missing required'):
                verify.select_tests(package, sorted(required - {test}), 'installer')

    def test_required_format18_fresh_cannot_be_missing_or_skipped(self):
        fresh = 'TestPostgresFormat18FreshInitializeAndRun'
        required = (verify.REQUIRED_FORMAT18 | verify.REQUIRED_CONSUMER | verify.REQUIRED_GOALS |
                    verify.REQUIRED_PROJECT_RUNTIME | verify.REQUIRED_RESOURCE | verify.REQUIRED_CELL_RUNTIME |
                    verify.REQUIRED_CELL_CONFIGURATION_RUNTIME.keys())
        with self.assertRaisesRegex(ValueError, 'missing focused consumer tests'):
            verify.select_tests(verify.INTEGRATION, sorted(required - {fresh}), 'runtime')
        self.assertIn(fresh, verify.select_tests(verify.INTEGRATION, sorted(required), 'runtime'))
        with self.assertRaisesRegex(ValueError, 'missing required test outcomes: ' + fresh):
            verify.validate_outcomes([], [fresh])
        with self.assertRaisesRegex(ValueError, 'did not pass: ' + fresh + ': skip'):
            verify.validate_outcomes([{'Test': fresh, 'Action': 'skip'}], [fresh])
        self.assertEqual(verify.validate_outcomes([{'Test': fresh, 'Action': 'pass'}], [fresh]), {fresh: 'pass'})

    def test_required_format18_cast_refusals_cannot_be_missing_or_skipped(self):
        parent = 'TestPostgresFormat18RejectStandaloneCastWithoutWrites'
        required = (verify.REQUIRED_FORMAT18 | verify.REQUIRED_CONSUMER | verify.REQUIRED_GOALS |
                    verify.REQUIRED_PROJECT_RUNTIME | verify.REQUIRED_RESOURCE | verify.REQUIRED_CELL_RUNTIME |
                    verify.REQUIRED_CELL_CONFIGURATION_RUNTIME.keys())
        with self.assertRaisesRegex(ValueError, 'missing focused consumer tests'):
            verify.select_tests(verify.INTEGRATION, sorted(required - {parent}), 'runtime')
        self.assertIn(parent, verify.select_tests(verify.INTEGRATION, sorted(required), 'runtime'))
        cases = [parent + '/' + path for path in ('raw_bootstrap', 'installer_apply', 'public_initialize')]
        events = [{'Test': name, 'Action': 'pass'} for name in [parent] + cases]
        self.assertEqual(verify.validate_outcomes(events, [parent]), dict.fromkeys([parent] + cases, 'pass'))
        for case in cases:
            with self.subTest(case=case):
                remaining = [event for event in events if event['Test'] != case]
                with self.assertRaisesRegex(ValueError, 'missing required test outcomes: ' + case):
                    verify.validate_outcomes(remaining, [parent])
                with self.assertRaisesRegex(ValueError, 'did not pass: ' + case + ': skip'):
                    verify.validate_outcomes(remaining + [{'Test': case, 'Action': 'skip'}], [parent])

    def test_required_cell_configuration_installer_parents_cannot_be_omitted(self):
        package = verify.PREFIX + 'pkg/pgjobdb/installer'
        required = verify.REQUIRED_INSTALLER | verify.REQUIRED_CELL_CONFIGURATION_INSTALLER.keys()
        for test in verify.REQUIRED_CELL_CONFIGURATION_INSTALLER:
            with self.subTest(test=test), self.assertRaisesRegex(ValueError, 'missing required'):
                verify.select_tests(package, sorted(required - {test}), 'installer')

    def test_cell_configuration_runtime_suite_is_required_and_in_the_right_lanes(self):
        required = (verify.REQUIRED_FORMAT18 | verify.REQUIRED_CONSUMER | verify.REQUIRED_GOALS | verify.REQUIRED_PROJECT_RUNTIME
                    | verify.REQUIRED_RESOURCE | verify.REQUIRED_CELL_RUNTIME | verify.REQUIRED_CELL_CONFIGURATION_RUNTIME.keys()
                    | {verify.READY_WORK_PHASE_A})
        for lane in ('conformance', 'runtime'):
            selected = verify.select_tests(verify.INTEGRATION, sorted(required), lane)
            configuration = set(selected) & verify.REQUIRED_CELL_CONFIGURATION_RUNTIME.keys()
            conformance = {'TestPostgresCellConfigurationConformance'}
            self.assertEqual(configuration, conformance if lane == 'conformance' else verify.REQUIRED_CELL_CONFIGURATION_RUNTIME.keys() - conformance)
            for test in verify.REQUIRED_CELL_CONFIGURATION_RUNTIME:
                with self.subTest(lane=lane, test=test), self.assertRaisesRegex(ValueError, 'missing focused consumer'):
                    verify.select_tests(verify.INTEGRATION, sorted(required - {test}), lane)

    def test_batches_keep_early_and_late_failures_and_complete_selection(self):
        for bad_batch in (None, 0, 1):
            with self.subTest(bad_batch=bad_batch), tempfile.TemporaryDirectory() as tmp:
                root = Path(tmp)
                (root/'go.mod').write_text('module fixture')
                (root/'go.sum').write_text('')
                names = ['TestRetainedGoalConcurrentInitialHistory'] + ['TestCase%02d' % i for i in range(20)]
                runs, pending = [], []
                def command(argv, log, **kwargs):
                    if argv[:2] == ['go', 'list']: kwargs['stdout'].write(verify.INTEGRATION + '\n')
                    elif argv[0] == 'go' and argv[1] in ('build', 'test'): Path(argv[argv.index('-o')+1]).touch()
                    elif argv[:2] == ['go', 'clean']: pass
                    elif '-test.list=.' in argv: kwargs['stdout'].write('\n'.join(names))
                    elif argv[:3] == ['go', 'tool', 'test2json']:
                        kwargs['stdout'].write(''.join(json.dumps(e) + '\n' for e in pending))
                    else:
                        batch = argv[-1].removeprefix('-test.run=^(').removesuffix(')$').split('|')
                        index = len(runs); runs.append(batch); pending.clear()
                        for name in batch:
                            pending.append({'Test': name, 'Action': 'fail' if index == bad_batch and name == batch[-1] else 'pass'})
                        for e in pending:
                            if e['Action'] in ('pass', 'fail'):
                                kwargs['stdout'].write('--- ' + e['Action'].upper() + ': ' + e['Test'] + ' (0.01s)\n')
                        return int(any(e['Action'] == 'fail' for e in pending))
                    return 0
                with patch.dict(os.environ, ROOT=tmp, OUTBOX=tmp), patch.object(verify, 'execute', side_effect=command), \
                     patch.object(verify, 'select_packages', return_value=[verify.INTEGRATION]), \
                     patch.object(verify, 'select_tests', return_value=names):
                    verify.run('runtime')
                record = json.loads((root/'runtime.json').read_text())
                self.assertEqual([n for batch in runs for n in batch], names)
                self.assertEqual(len(runs), 2)
                self.assertEqual(record['status'], 'passed' if bad_batch is None else 'failed')
                self.assertEqual(record['outcomes']['failed'], 0 if bad_batch is None else 1)
                self.assertEqual(len(record['test_exit_codes'][verify.INTEGRATION]), 2)
                if bad_batch is None:
                    self.assertEqual(len(record['tests'][verify.INTEGRATION]), len(names))

    def test_native_binaries_build_before_private_caches_are_reclaimed(self):
        for behavior, cleanup_exit in product(('service_free', 'runtime'), (0, 1)):
            with self.subTest(behavior=behavior, cleanup_exit=cleanup_exit), tempfile.TemporaryDirectory() as tmp:
                root = Path(tmp)
                (root / 'go.mod').write_text('module fixture')
                (root / 'go.sum').write_text('')
                packages = [verify.INTEGRATION, verify.ENGINE_CONFORMANCE_PACKAGE]
                binaries, stages = [], []

                def command(argv, log, **kwargs):
                    if argv[0] == 'python3':
                        self.assertEqual(behavior, 'service_free')
                    elif argv[:2] == ['go', 'list']:
                        kwargs['stdout'].write('\n'.join(packages) + '\n')
                    elif argv[:2] in (['go', 'build'], ['go', 'test']):
                        out = Path(argv[argv.index('-o') + 1])
                        out.touch()
                        self.assertEqual(Path(kwargs['env']['TMPDIR']), out.parent)
                        if argv[1] == 'test':
                            binaries.append(out)
                            stages.append('compile')
                    elif argv[:2] == ['go', 'clean']:
                        self.assertEqual(argv, ['go', 'clean', '-cache', '-modcache'])
                        self.assertEqual(len(binaries), len(packages))
                        for binary in binaries:
                            self.assertTrue(binary.is_file())
                        self.assertEqual(Path(kwargs['env']['GOCACHE']), binaries[0].parent / 'cache')
                        self.assertEqual(Path(kwargs['env']['GOMODCACHE']), binaries[0].parent / 'modules')
                        stages.append('clean')
                        return cleanup_exit
                    elif '-test.list=.' in argv:
                        self.assertIn('clean', stages)
                        stages.append('enumerate')
                        kwargs['stdout'].write('TestCase\n')
                    elif argv[:3] == ['go', 'tool', 'test2json']:
                        kwargs['stdout'].write('{"Test":"TestCase","Action":"pass"}\n')
                    else:
                        self.assertIn('clean', stages)
                        if 'test' in stages:
                            self.assertFalse(binaries[0].exists())
                        kwargs['stdout'].write('--- PASS: TestCase (0.01s)\n')
                        stages.append('test')
                    return 0

                with patch.dict(os.environ, ROOT=tmp, OUTBOX=tmp), patch.object(verify, 'execute', side_effect=command), \
                     patch.object(verify, 'select_packages', return_value=packages), \
                     patch.object(verify, 'select_tests', return_value=['TestCase']):
                    verify.run(behavior)
                record = json.loads((root / (behavior + '.json')).read_text())
                if cleanup_exit:
                    self.assertEqual(record['status'], 'failed')
                    self.assertIn('cache cleanup failed', record['error'])
                    self.assertEqual(stages, ['compile', 'compile', 'clean'])
                else:
                    self.assertEqual(record['status'], 'passed')
                    self.assertEqual(stages, ['compile', 'compile', 'clean', 'enumerate', 'test', 'enumerate', 'test'])
                    self.assertEqual([sample['stage'] for sample in record['scratch_space']],
                                     ['scratch_parent', 'before_build', 'before_cache_cleanup', 'before_native_tests'])

    def test_focused_failure_affects_behavior(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root/'go.mod').write_text('module fixture')
            (root/'go.sum').write_text('')
            for directory in ('.c2', 'cmd', 'pkg'): (root/directory).mkdir()
            def command(argv, log, **kwargs):
                if argv[0] == 'python3': return 1
                if argv[:2] == ['go','list']: kwargs['stdout'].write('\n'.join(PACKAGES)+'\n')
                elif argv[:2] == ['go','test']: Path(argv[argv.index('-o')+1]).touch()
                elif '-test.list=.' in argv: kwargs['stdout'].write('TestLocal\nTestPostgresConsumerExactWaitCommands\nTestPostgresProjectCommands\n')
                elif argv[:3] == ['go','tool','test2json']: kwargs['stdout'].write(json.dumps({'Test':'TestLocal','Action':'pass'})+'\n')
                return 0
            with patch.dict(os.environ, ROOT=tmp, OUTBOX=tmp), patch.object(verify,'execute',side_effect=command):
                verify.run('service_free')
            self.assertEqual(json.loads((root/'service_free.json').read_text())['status'], 'failed')

    def test_prerequisite_failure_records_failed_acceptance(self):
        for phase in ('enumerate', 'compile', 'launch', 'database'):
            with self.subTest(phase=phase), tempfile.TemporaryDirectory() as tmp:
                root=Path(tmp); (root/'go.mod').write_text('module fixture'); (root/'go.sum').write_text('')
                for directory in ('.c2', 'cmd', 'pkg'): (root/directory).mkdir()
                def command(argv, log, **kwargs):
                    if argv[0]=='python3': return 0
                    if argv[:2]==['go','list']:
                        if phase=='enumerate': return 1
                        kwargs['stdout'].write('\n'.join(PACKAGES)+'\n')
                    elif argv[:2]==['go','test']:
                        if phase=='compile': return 1
                        Path(argv[argv.index('-o')+1]).touch()
                    elif argv[:2]==['go','clean']: pass
                    elif '-test.list=.' in argv: kwargs['stdout'].write('TestLocal\nTestPostgresConsumerExactWaitCommands\nTestPostgresProjectCommands\n')
                    elif argv[:3]==['go','tool','test2json']: kwargs['stdout'].write(json.dumps({'Test':'TestLocal','Action':'fail'})+'\n')
                    elif phase=='launch': raise OSError('forced launch failure')
                    else: log.write('database startup failed\n'); return 1
                    return 0
                with patch.dict(os.environ,ROOT=tmp,OUTBOX=tmp), patch.object(verify,'execute',side_effect=command): verify.run('service_free')
                self.assertEqual(json.loads((root/'service_free.json').read_text())['status'],'failed')

    def test_retained_source_inventory(self):
        root=HERE.parents[4]
        exceptions={
            'pkg/pgjobdb/goals.go',
            'pkg/pgjobdb/runtime/internal/runtimeadapter/goals.go',
            'pkg/pgjobdb/runtime/integration/native_goal_attachment_compatibility_test.go',
            'pkg/pgjobdb/runtime/integration/native_mutation_probe_test.go',
            'pkg/pgjobdb/runtime/integration/goals_storage_test.go',
            'pkg/pgjobdb/runtime/integration/compact_lists_storage_test.go',
            'pkg/pgjobdb/installer/lease_events_test.go',
        }
        for directory in ('cmd','pkg'):
            for path in (root/directory).rglob('*.go'):
                relative=path.relative_to(root).as_posix(); source=path.read_text()
                self.assertIsNone(re.search(r'\b(?:remote|remoteruntime)\.NewServer(?:WithOptions)?\(',source),relative)
                if relative not in exceptions:
                    self.assertIsNone(re.search(r'(?:func\s+[^\n]*\bAddGoalCandidate|\.AddGoalCandidate\s*\(|\bAddGoalCandidateRequest\b)',source),relative)
                if relative!='pkg/pgjobdb/runtime/runtime.go' and relative not in exceptions and not path.name.endswith('_test.go'):
                    self.assertIsNone(re.search(r'jobdb\.(?:WorkflowRuntime|GoalRuntime)\b',source),relative)


def generate_loader_fixtures(dest):
    """Runtime-backed cell:// loading from the actual candidate text, commands mocked only."""
    dest = Path(dest); dest.mkdir(parents=True, exist_ok=True)
    hook = (HERE.parent / 'verify.yaml').read_text()
    cases = []
    for variant in ('absent', 'null', 'value', 'report-pass', 'report-fail', 'report-missing', 'report-malformed'):
        settings = {'null': '    settings: null\n', 'value': '    settings: {kind: value, format: json, value: {variables: {sample: true}}}\n'}.get(variant, '')
        caller = '''id: bounded-hook-caller
sequence:
- id: invoke
  include: cell://.c2/recipes/hooks/build/verify.yaml
  inputs:
    api_version: c2.build-hook/v1
    request: '$(touch /tmp/PGHOOK_INJECTION)'
    target_directory: '`touch /tmp/PGHOOK_INJECTION`'
    candidate: candidate-fixture
    base: base-fixture
    documents: {}
'''+settings+'''  expect_outputs:
    type: object
    additionalProperties: false
    required: [api_version, status, summary, artifact_refs]
    properties:
      api_version: {type: string, enum: [c2.build-hook/v1]}
      status: {type: string, enum: [passed, failed, skipped]}
      summary: {type: string, minLength: 1, maxLength: 8192}
      artifact_refs: {type: object, maxProperties: 64, additionalProperties: {type: object}}
  catch:
  - when: failure.kind != 'cancellation'
    continue:
      outputs:
        api_version: c2.build-hook/v1
        status: failed
        summary: ${{ failure.message }}
        artifact_refs: {}
outputs:
  result: ${{ sequence.invoke.outputs }}
'''
        (dest / (variant + '.yaml')).write_text(caller)
        artifacts = {b+'.'+ext: ('{}' if ext=='json' else 'fixture') for b in verify.BEHAVIORS for ext in ('json','log')}
        artifacts.update({'verification.md': 'fixture', 'environment.json': '{}'})
        case = {'id': 'settings-' + variant, 'type': 'integration_case', 'runtime': {'cells': {'root': {'files': {'.c2/recipes/hooks/build/verify.yaml': hook, 'untracked-sentinel': 'preserve'}}}},
                'mocks': {'ops': [{'match': {'op': 'command_execution'}, 'repeat': True, 'behavior': {'mode': 'return', 'outputs': {'stdout': 'passed', 'success': True}, 'artifacts': artifacts}}]},
                'assertions': [{'type': 'output_equals', 'path': 'result.status', 'value': 'passed'}, {'type': 'output_equals', 'path': 'result.api_version', 'value': 'c2.build-hook/v1'}]}
        if variant.startswith('report-'):
            files = case['runtime']['cells']['root']['files']
            files['.c2/recipes/hooks/build/verify.py'] = RUNNER.read_text()
            for b in verify.BEHAVIORS:
                artifacts[b + '.json'] = json.dumps({'behavior': b, 'status': 'failed' if variant == 'report-fail' and b == 'installer' else 'passed'})
            if variant == 'report-missing': del artifacts['installer.log']
            if variant == 'report-malformed':
                case['mocks']['ops'].insert(0, {'match': {'node_path': 'bounded-hook-caller/invoke/pgjobdb-native-verify/report'}, 'behavior': {'mode': 'return', 'outputs': {'stdout': 'broken-status', 'success': True}, 'artifacts': artifacts}})
            elif variant != 'report-missing':
                case['mocks']['ops'].insert(0, {'match': {'node_path': 'bounded-hook-caller/invoke/pgjobdb-native-verify/report'}, 'behavior': {'mode': 'passthrough'}})
            case['assertions'][0]['value'] = 'passed' if variant == 'report-pass' else 'failed'
            if variant not in ('report-missing', 'report-malformed'):
                case['assertions'].append({'type': 'cel_true', 'expr': 'size(outputs.result.artifact_refs) == 10'})
                case['assertions'].append({'type': 'cel_true', 'expr': 'size(calls.filter(c, c.op == "command_execution")) == 5'})
        (dest / (variant + '.test.json')).write_text(json.dumps({'recipe': variant + '.yaml', 'cases': [case]}, indent=2))

if __name__ == '__main__':
    if len(sys.argv) == 3 and sys.argv[1] == '--fixtures': generate_loader_fixtures(sys.argv[2])
    else: unittest.main()
