#!/usr/bin/env python3
# Copyright 2026 PingCAP, Inc.
"""Keep outage observations and follower-lag premises independently verifiable."""

import contextlib
import io
import json
import os
from pathlib import Path
import secrets
import subprocess
import tempfile
import unittest
from unittest import mock
from urllib.error import HTTPError

import test_harness as fixtures

state_value = fixtures.state_value


class RecoveryObservationTests(unittest.TestCase):
    def experiment(self, directory):
        return fixtures.RuntimeTests().setup_exp(directory)

    def test_empty_json_get_retries_without_repeating_a_mutation(self):
        with tempfile.TemporaryDirectory() as raw:
            e = self.experiment(Path(raw))
            with mock.patch.object(e, 'remote', side_effect=['', '  ', '{"ok":true}']) as remote, \
                    mock.patch.object(e, 'record'), mock.patch('run.time.sleep'):
                self.assertEqual(e.http('http://owned/status'), {'ok': True})
            self.assertEqual(remote.call_count, 3)
            for method in ('POST', 'DELETE'):
                with mock.patch.object(e, 'remote', return_value='') as remote, \
                        self.assertRaises(json.JSONDecodeError):
                    e.http('http://owned/config', method)
                remote.assert_called_once()

    def test_empty_json_get_exhausts_a_finite_retry_budget(self):
        with tempfile.TemporaryDirectory() as raw:
            e = self.experiment(Path(raw))
            with mock.patch.object(e, 'remote', return_value='') as remote, \
                    mock.patch.object(e, 'record'), mock.patch('run.time.sleep'), \
                    self.assertRaisesRegex(RuntimeError, 'after retries'):
                e.http('http://owned/status')
            self.assertEqual(remote.call_count, 3)
            with mock.patch.object(e, 'remote', return_value='not-json') as remote, \
                    self.assertRaises(json.JSONDecodeError):
                e.http('http://owned/status')
            remote.assert_called_once()

    def test_raw_http_empty_body_is_not_an_observation_retry(self):
        with tempfile.TemporaryDirectory() as raw:
            e = self.experiment(Path(raw))
            with mock.patch.object(e, 'remote', return_value='') as remote:
                self.assertEqual(e.http('http://owned/metrics', json_response=False), '')
            remote.assert_called_once()

    def test_http_error_is_retained_privately_without_replaying_the_request(self):
        for method in ('GET', 'POST', 'DELETE'):
            with self.subTest(method=method), tempfile.TemporaryDirectory() as raw:
                e = self.experiment(Path(raw))
                response = fixtures.run.HTTP_ERROR_PREFIX + json.dumps({
                    'status': 500, 'body': 'operator rejected test-secret', 'truncated': False})
                with mock.patch.object(e, 'remote', return_value=response) as remote, \
                        mock.patch.dict(os.environ, {'WITNESS_SQL_PASSWORD': 'test-secret'}), \
                        self.assertRaisesRegex(RuntimeError, f'HTTP 500 {method} /operators; response saved') as error:
                    e.http('http://owned/operators?token=private-query', method, {'password': 'private-request'})
                remote.assert_called_once()
                artifacts = list((e.directory / 'artifacts/http-errors').glob('*.json'))
                self.assertEqual(len(artifacts), 1)
                artifact = artifacts[0]
                self.assertEqual(artifact.stat().st_mode & 0o777, 0o600)
                proof = json.loads(artifact.read_text())
                self.assertEqual(proof['status'], 500)
                self.assertEqual(proof['path'], '/operators')
                self.assertEqual(proof['body'], 'operator rejected [redacted]')
                for secret in ('test-secret', 'private-query', 'private-request'):
                    self.assertNotIn(secret, artifact.read_text())
                    self.assertNotIn(secret, str(error.exception))

    def test_remote_http_error_capture_is_bounded_and_reports_truncation(self):
        payload = {'url': 'http://owned/operators', 'method': 'POST', 'body': {},
                   'timeout': 10, 'error_prefix': fixtures.run.HTTP_ERROR_PREFIX}
        failure = HTTPError(payload['url'], 500, 'rejected', {}, io.BytesIO(b'x' * 9000))
        output = io.StringIO()
        with mock.patch('sys.stdin', io.StringIO(json.dumps(payload))), \
                contextlib.redirect_stdout(output), \
                mock.patch('urllib.request.urlopen', side_effect=failure) as request:
            exec(compile(fixtures.run.HTTP_SCRIPT, '<HTTP_SCRIPT>', 'exec'), {})
        request.assert_called_once()
        text = output.getvalue()
        self.assertTrue(text.startswith(fixtures.run.HTTP_ERROR_PREFIX))
        proof = json.loads(text[len(fixtures.run.HTTP_ERROR_PREFIX):])
        self.assertEqual(proof, {'status': 500, 'body': 'x' * 8192, 'truncated': True})

    def test_sql_rto_signals_execute_the_actual_shell_payload(self):
        with tempfile.TemporaryDirectory() as raw:
            e = self.experiment(Path(raw))
            e.state['client_pod'] = 'owned-client'
            token = secrets.token_hex(12)
            paths = [Path('/tmp') / f'witness-rto-{token}-{name}' for name in ('trigger', 'stop', 'cancel')]
            self.assertFalse(any(path.exists() for path in paths))

            def local_shell(arguments):
                self.assertEqual(arguments[:5], ['exec', e.state['client_pod'], '-c', 'benchtoolset', '--'])
                return subprocess.check_output(arguments[5:], text=True, stderr=subprocess.STDOUT)

            try:
                with mock.patch.object(e, 'kubectl', side_effect=local_shell):
                    for name, path in zip(('trigger', 'stop', 'cancel'), paths):
                        e.rto_signal(token, name)
                        self.assertTrue(path.is_file())
            finally:
                for path in paths:
                    path.unlink(missing_ok=True)
            for invalid_token, name in ((token + ';exit', 'trigger'), (token, 'unknown')):
                with mock.patch.object(e, 'kubectl') as kubectl, self.assertRaises(ValueError):
                    e.rto_signal(invalid_token, name)
                kubectl.assert_not_called()

    def test_failed_diagnostic_collection_preserves_the_original_failure(self):
        with tempfile.TemporaryDirectory() as raw:
            e = self.experiment(Path(raw))
            e.phase_name = 'log-recovery'
            with mock.patch.object(e, 'kubectl', side_effect=RuntimeError('transport unavailable')):
                e.capture_recovery_failure(2, 100, RuntimeError('original failure'))
            proof = json.loads((e.directory / 'log-recovery-failure.json').read_text())
            self.assertEqual(proof['error'], 'original failure')
            self.assertIn('transport unavailable', proof['capture_error'])
            with mock.patch.object(e, 'kubectl', side_effect=RuntimeError('transport unavailable')), \
                    mock.patch.object(e, 'save', side_effect=OSError('disk full')):
                e.capture_recovery_failure(2, 100, RuntimeError('original failure'))

    def test_process_lag_keeps_transports_but_cannot_prove_a_snapshot_gap(self):
        for snapshot, truncated, deferred in ((False, 10, False), (False, 10, True),
                                              (True, 60, False), (True, 53, False)):
            with self.subTest(snapshot=snapshot, truncated=truncated, deferred=deferred), \
                    tempfile.TemporaryDirectory() as raw:
                e = self.experiment(Path(raw))
                e.state['stores'].update({'1': {'pod': 'tc-tikv-0', 'status_address': 'full:20180'},
                                         '3': {'pod': 'tc-tikv-1'}})
                e.state.update(pd_pods=['tc-pd-0'], keyspace_id=1)
                region = {'id': 100, 'epoch': {'version': 1, 'conf_ver': 1}, 'leader': {'id': 11, 'store_id': 1},
                          'peers': [{'id': 11, 'store_id': 1}, {'id': 22, 'store_id': 2, 'is_witness': True},
                                    {'id': 33, 'store_id': 3}]}
                flags = {'frozen': False, 'pd': False, 'leader': False, 'inserted': False,
                         'prepared': False, 'flushed': False, 'recovered': False}
                events = []
                entry = {'pod': 'tc-tikv-1', 'pid': '17'}
                native = mock.Mock()
                native.prepare.side_effect = lambda **kwargs: flags.__setitem__('prepared', True)
                def commit(**kwargs):
                    self.assertTrue(flags['pd'] and flags['leader'] and flags['recovered'])
                    self.assertIn('transfer', events)
                    return {'pd_down': True, 'prewrite_timing': 'after-verified-fault' if deferred else 'before-fault'}
                native.commit_and_read.side_effect = commit
                def cleanup():
                    self.assertFalse(flags['pd'])
                    flags['prepared'] = False
                native.cleanup.side_effect = cleanup
                def suspend(pod, *args):
                    if pod == 'tc-tikv-1':
                        flags['frozen'] = True
                        return entry
                    flags['pd' if pod == 'tc-pd-0' else 'leader'] = True
                def verify(actual):
                    self.assertEqual(actual, entry)
                    self.assertTrue(flags['frozen'])
                def resume(actual):
                    verify(actual)
                    self.assertTrue(flags['pd'] and flags['leader'])
                    flags.update(frozen=False, recovered=True)
                    events.append('resumed-follower')
                    return 'resumed'
                def restore():
                    flags.update(frozen=False, pd=False, leader=False)
                    events.append('faults-restored')
                def local(store_id, region_id):
                    if store_id == 3:
                        self.assertFalse(flags['frozen'], 'never query HTTP inside a stopped follower')
                        return state_value(False, store_id=3, peer_id=33, last_index=120 if flags['recovered'] else 50,
                                           applied_index=120 if flags['recovered'] else 50,
                                           term=6 if flags['recovered'] else 5,
                                           raft_role='Leader' if flags['recovered'] else 'Follower')
                    if store_id == 1:
                        index = 110 if flags['prepared'] else 100 if flags['inserted'] else 55
                        return state_value(False, store_id=1, peer_id=11, last_index=index, commit_index=index)
                    return state_value(control_applied_index=120, truncated_index=truncated if flags['flushed'] else 10)
                checksum = [{'n': 5, 'checksum': 1000}]
                def sql(text):
                    self.assertFalse(flags['pd'])
                    if text.startswith('SELECT COUNT'):
                        self.assertFalse(flags['prepared'])
                        return checksum
                    if text.startswith('SELECT TIDB_TABLE_ID'):
                        return [{'TIDB_TABLE_ID': 7}]
                    flags['inserted'] = True
                    return []
                def wait(callback, message, timeout=120):
                    for _ in range(4):
                        result = callback()
                        if result:
                            return result
                    raise RuntimeError(message)
                with contextlib.ExitStack() as stack:
                    options = {'fault_preflight': mock.Mock(), 'table_regions': mock.Mock(return_value=[100]),
                               'region': mock.Mock(return_value=region), 'compatible': mock.Mock(return_value=True),
                               'local': mock.Mock(side_effect=local), 'wait': mock.Mock(side_effect=wait),
                               'log_cursor': mock.Mock(return_value={}), 'capture_metrics': mock.Mock(),
                               'native_write_probe': mock.Mock(return_value=native), 'sql': mock.Mock(side_effect=sql),
                               'suspend': mock.Mock(side_effect=suspend), 'verify_suspended': mock.Mock(side_effect=verify),
                               'resume': mock.Mock(side_effect=resume), 'restore_faults': mock.Mock(side_effect=restore),
                               'freeze_steady_scheduling': mock.Mock(), 'restore_steady_scheduling': mock.Mock(),
                               'isolate': mock.Mock(return_value='leader-policy'), 'unisolate': mock.Mock(),
                               'http': mock.Mock(side_effect=lambda *args, **kwargs: flags.__setitem__('flushed', True)),
                               'pd': mock.Mock(side_effect=RuntimeError('PD unavailable')), 'record': mock.Mock(),
                               'capture_recovery_failure': mock.Mock(),
                               'recovery_logs': mock.Mock(side_effect=lambda *args: events.append('transfer'))}
                    for name, value in options.items():
                        stack.enter_context(mock.patch.object(e, name, value))
                    if snapshot:
                        with self.assertRaisesRegex(ValueError, 'discarded buffered traffic'):
                            e.recovery(snapshot=True, pd_down=True, follower_process_pause=True)
                        options['isolate'].assert_not_called()
                        options['suspend'].assert_not_called()
                        native.commit_and_read.assert_not_called()
                        native.cleanup.assert_not_called()
                    else:
                        e.recovery(snapshot=snapshot, pd_down=True, follower_process_pause=True,
                                   post_recovery_prewrite=deferred)
                        self.assertEqual(native.prepare.call_args.kwargs['defer_prewrite'], deferred)
                        self.assertEqual(e.phase_name, 'log-recovery-new-write' if deferred else 'log-recovery')
                        options['isolate'].assert_called_once_with(1)
                        options['unisolate'].assert_not_called()
                        boundary = next(call for call in options['record'].call_args_list
                                        if call.args[0] == 'recovery-boundary')
                        self.assertEqual(boundary.kwargs['follower_last_index'], 50)
                        self.assertIsNone(boundary.kwargs['follower_last_index_upper_bound'])
                        self.assertEqual(boundary.kwargs['follower_pre_pause_log_index_bound'], 55)
                        native.cleanup.assert_called_once()
                    self.assertFalse(flags['frozen'] or flags['pd'] or flags['leader'])

    def test_post_recovery_prewrite_rejects_live_pd_before_cluster_access(self):
        with tempfile.TemporaryDirectory() as raw:
            e = self.experiment(Path(raw))
            with mock.patch.object(e, 'fault_preflight') as preflight, \
                    self.assertRaisesRegex(ValueError, 'PD-down recovery'):
                e.recovery(snapshot=False, pd_down=False, post_recovery_prewrite=True)
            preflight.assert_not_called()


if __name__ == '__main__':
    unittest.main()
