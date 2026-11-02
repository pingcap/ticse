#!/usr/bin/env python3
# Copyright 2026 PingCAP, Inc.
"""Check process-fault instrumentation lifecycle without allocating a testbed."""

import copy
import json
import os
from pathlib import Path
import signal
import subprocess
import tempfile
import time
import unittest
from unittest import mock

import fault_runtime
from test_harness import initial, run


class MemoryRuntime(fault_runtime.FaultRuntime):
    def __init__(self, experiment, resources, events):
        self.resources = resources
        self.events = events
        super().__init__(experiment)

    def get(self, kind, name):
        return copy.deepcopy(self.resources[kind, name])

    def patch(self, kind, name, current, operations):
        self.e.verify_owner()
        value = self.resources[kind, name]
        if value['metadata']['uid'] != current['metadata']['uid']:
            raise RuntimeError('replaced resource')
        for operation in operations:
            path = operation['path'].strip('/').split('/')
            parent = value
            for key in path[:-1]:
                parent = parent[int(key)] if isinstance(parent, list) else parent[key]
            key = int(path[-1]) if isinstance(parent, list) else path[-1]
            if operation['op'] == 'test':
                if parent[key] != operation['value']:
                    raise RuntimeError('changed resource')
            elif operation['op'] == 'remove':
                del parent[key]
            else:
                parent[key] = copy.deepcopy(operation['value'])
        self.events.append(('patch', kind, name))

    def wait_runtime(self, item, *, wrapped):
        self.events.append(('ready', item['cluster'], wrapped))
        return [{'pod': pod, 'pid': '17' if wrapped else '1'} for pod in item['pods']]


class FaultRuntimeTests(unittest.TestCase):
    def fixture(self, directory):
        output, _, _ = initial(directory)
        experiment = run.Experiment(output)
        experiment.state.update(run_id=experiment.identity['run_id'], namespace='owned-ns',
                                owner_uid='owner', tikv_sha='a' * 40, pd_sha='b' * 40,
                                stores={'1': {'pod': 'tc-tikv-0'}}, pd_pods=['tc-pd-0'])
        experiment.verify_owner = mock.Mock()
        resources = {('tidbcluster', 'tc'): {'metadata': {'uid': 'tc-uid'}, 'spec': {}}}
        for component in ('pd', 'tikv'):
            name = 'tc-' + component
            script = '/usr/local/bin/' + component + '_start_script.sh'
            resources['statefulset', name] = {
                'metadata': {'uid': name + '-uid', 'ownerReferences': [
                    {'kind': 'TidbCluster', 'name': 'tc', 'uid': 'tc-uid'}]},
                'spec': {'template': {'metadata': {'annotations': {'keep': 'original'}},
                                     'spec': {'containers': [{'name': component, 'command': ['/bin/sh', script],
                                                             'image': 'source@sha256:unchanged',
                                                             'resources': {'requests': {'cpu': '4'}}}]}},
                         'updateStrategy': {'type': 'RollingUpdate', 'rollingUpdate': {'partition': 1}}}}
            resources['pod', name + '-0'] = {
                'metadata': {'ownerReferences': [{'kind': 'StatefulSet', 'name': name, 'uid': name + '-uid'}]}}
        return experiment, resources, []

    def test_prepare_restore_preserves_commands_resources_and_operator_state(self):
        with tempfile.TemporaryDirectory() as raw:
            experiment, resources, events = self.fixture(Path(raw))
            original = copy.deepcopy(resources)
            runtime = MemoryRuntime(experiment, resources, events)
            self.assertEqual(runtime.prepare()['phase'], 'prepared')
            self.assertTrue(resources['tidbcluster', 'tc']['spec']['paused'])
            for component in ('pd', 'tikv'):
                stateful = resources['statefulset', 'tc-' + component]
                container = stateful['spec']['template']['spec']['containers'][0]
                self.assertEqual(container['command'][-2:], original['statefulset', 'tc-' + component]['spec']['template']['spec']['containers'][0]['command'])
                self.assertEqual(stateful['spec']['updateStrategy']['rollingUpdate']['partition'], 0)
            self.assertEqual(runtime.restore()['phase'], 'restored')
            self.assertEqual(resources, original)
            self.assertEqual(events[-1], ('patch', 'tidbcluster', 'tc'))

    def test_prepare_is_resumable_without_patching_a_second_command(self):
        with tempfile.TemporaryDirectory() as raw:
            experiment, resources, events = self.fixture(Path(raw))
            runtime = MemoryRuntime(experiment, resources, events)
            runtime.prepare()
            patches = len([event for event in events if event[0] == 'patch'])
            resumed = MemoryRuntime(experiment, resources, events)
            resumed.prepare()
            self.assertEqual(len([event for event in events if event[0] == 'patch']), patches)

    def test_partial_preparation_can_restore_and_never_unpauses_early(self):
        with tempfile.TemporaryDirectory() as raw:
            experiment, resources, events = self.fixture(Path(raw))
            original = copy.deepcopy(resources)
            runtime = MemoryRuntime(experiment, resources, events)
            with mock.patch.object(runtime, 'wait_runtime', side_effect=RuntimeError('rollout interrupted')):
                with self.assertRaisesRegex(RuntimeError, 'interrupted'):
                    runtime.prepare()
            self.assertTrue(resources['tidbcluster', 'tc']['spec']['paused'])
            MemoryRuntime(experiment, resources, events).restore()
            self.assertEqual(resources, original)

    def test_restore_leaves_a_never_paused_cluster_untouched(self):
        with tempfile.TemporaryDirectory() as raw:
            experiment, resources, events = self.fixture(Path(raw))
            runtime = MemoryRuntime(experiment, resources, events)
            clusters, statefulsets = runtime.inventory()
            runtime.journal = {'identity': runtime.identity, 'wrapper_sha256': runtime.wrapper_sha,
                               'phase': 'preparing', 'clusters': clusters, 'statefulsets': statefulsets}
            runtime.save()
            runtime.restore()
            self.assertEqual(events, [])

    def test_high_density_refuses_cluster_mutation(self):
        with tempfile.TemporaryDirectory() as raw:
            experiment, resources, events = self.fixture(Path(raw))
            experiment.identity['density_mode'] = 'high'
            with self.assertRaises(RuntimeError):
                MemoryRuntime(experiment, resources, events)
            self.assertEqual(events, [])

    def test_changed_owner_cannot_adopt_an_instrumentation_journal(self):
        with tempfile.TemporaryDirectory() as raw:
            experiment, resources, events = self.fixture(Path(raw))
            MemoryRuntime(experiment, resources, events).prepare()
            experiment.state['owner_uid'] = 'another-owner'
            count = len(events)
            with self.assertRaisesRegex(RuntimeError, 'identity differs'):
                MemoryRuntime(experiment, resources, events)
            self.assertEqual(len(events), count)

    def test_restore_preserves_an_external_strategy_change(self):
        with tempfile.TemporaryDirectory() as raw:
            experiment, resources, events = self.fixture(Path(raw))
            runtime = MemoryRuntime(experiment, resources, events)
            runtime.prepare()
            resources['statefulset', 'tc-pd']['spec']['updateStrategy']['rollingUpdate']['partition'] = 7
            with self.assertRaisesRegex(RuntimeError, 'strategy changed'):
                runtime.restore()
            self.assertEqual(resources['statefulset', 'tc-pd']['spec']['updateStrategy']['rollingUpdate']['partition'], 7)
            self.assertTrue(resources['tidbcluster', 'tc']['spec']['paused'])

    def test_changed_statefulset_uid_refuses_roll_and_retains_journal(self):
        with tempfile.TemporaryDirectory() as raw:
            experiment, resources, events = self.fixture(Path(raw))
            runtime = MemoryRuntime(experiment, resources, events)
            runtime.prepare()
            resources['statefulset', 'tc-tikv']['metadata']['uid'] = 'replacement'
            with self.assertRaisesRegex(RuntimeError, 'replaced'):
                runtime.restore()
            self.assertTrue(resources['tidbcluster', 'tc']['spec']['paused'])

    def test_init_preserves_exit_code(self):
        result = subprocess.run(['/bin/sh', str(fault_runtime.ROOT / 'test-init.sh'), '/bin/sh', '-c', 'exit 7'])
        self.assertEqual(result.returncode, 7)

    def test_init_updates_a_private_copy_and_preserves_read_only_operator_config(self):
        with tempfile.TemporaryDirectory() as raw:
            directory=Path(raw);config=directory/'operator.toml';startup=directory/'start.sh'
            observed=directory/'observed.toml'
            config.write_text('watermark=90\n');config.chmod(0o444)
            startup.write_text('ARGS="--keep-flag \\\n--config='+str(config)+'\n"\n'
                'for arg in $ARGS; do\ncase "$arg" in --config=*) config=${arg#--config=};; esac\ndone\n'
                'printf "%s\\n" "$config"\nprintf "watermark=1\\n" >> "$config"\n'
                'cp "$config" "'+str(observed)+'"\nexit 7\n')
            result=subprocess.run(['/bin/sh',str(fault_runtime.ROOT/'test-init.sh'),
                '--writable-tikv-config',str(config),'/bin/sh',str(startup)],capture_output=True,text=True)
            self.assertEqual(result.returncode,7,result.stderr)
            actual=Path(result.stdout.strip())
            self.assertTrue(str(actual).startswith('/tmp/witness-e2e-config.'))
            self.assertFalse(actual.exists(),'private configuration must be removed after service exit')
            self.assertEqual(config.read_text(),'watermark=90\n')
            self.assertEqual(config.stat().st_mode & 0o777,0o444)
            self.assertEqual(observed.read_text(),'watermark=90\nwatermark=1\n')

    def test_init_rejects_ambiguous_config_paths_before_starting_service(self):
        for references in (0,2):
            with self.subTest(references=references), tempfile.TemporaryDirectory() as raw:
                directory=Path(raw);config=directory/'operator.toml';startup=directory/'start.sh'
                marker=directory/'service-started';config.write_text('watermark=90\n')
                startup.write_text(('# --config='+str(config)+'\n')*references+'touch "'+str(marker)+'"\n')
                result=subprocess.run(['/bin/sh',str(fault_runtime.ROOT/'test-init.sh'),
                    '--writable-tikv-config',str(config),'/bin/sh',str(startup)],capture_output=True,text=True)
                self.assertNotEqual(result.returncode,0)
                self.assertFalse(marker.exists())

    def test_ready_pod_waits_for_the_service_startup_script(self):
        with tempfile.TemporaryDirectory() as raw:
            experiment, resources, events = self.fixture(Path(raw))
            runtime = MemoryRuntime(experiment, resources, events)
            _, targets = runtime.inventory()
            item = targets['tc-pd']
            pod = {'metadata': {'uid': 'new-pod'},
                   'spec': {'containers': [{'name': 'pd', 'image': item['image'],
                                            'command': fault_runtime.wrapped_command(item['command'])}]},
                   'status': {'conditions': [{'type': 'Ready', 'status': 'True'}]}}
            pids = iter(['', '17\n'])
            def kube(args, **kwargs):
                if args[:2] == ['get', 'pod']:
                    return json.dumps(pod)
                if args[-1] == '--version':
                    return 'Git Commit Hash: ' + item['source'] + '\n'
                self.assertIn('pidof', str(args))
                return next(pids)
            with mock.patch.object(experiment, 'kubectl', side_effect=kube), \
                    mock.patch('fault_runtime.time.sleep') as sleep:
                actual = fault_runtime.FaultRuntime.wait_runtime(runtime, item, wrapped=True)
            self.assertEqual(actual, [{'pod': 'tc-pd-0', 'pod_uid': 'new-pod', 'pid': '17'}])
            sleep.assert_called_once_with(3)

    def test_init_forwards_termination_to_its_service(self):
        with tempfile.TemporaryDirectory() as raw:
            path = Path(raw) / 'pid'
            process = subprocess.Popen(['/bin/sh', str(fault_runtime.ROOT / 'test-init.sh'), '/bin/sh', '-c',
                                        'echo $$ > "$1"; exec sleep 30', 'sh', str(path)],
                                       start_new_session=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
            try:
                deadline = time.monotonic() + 3
                while not path.exists():
                    if time.monotonic() >= deadline:
                        self.fail('service did not start')
                    time.sleep(.01)
                process.terminate()
                process.communicate(timeout=3)
                self.assertEqual(process.returncode, 143)
                with self.assertRaises(ProcessLookupError):
                    os.kill(int(path.read_text()), 0)
            finally:
                try:
                    os.killpg(process.pid, signal.SIGKILL)
                except ProcessLookupError:
                    pass
                process.communicate(timeout=3)


if __name__ == '__main__':
    unittest.main()
