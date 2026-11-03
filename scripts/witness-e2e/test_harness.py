#!/usr/bin/env python3
# Copyright 2026 PingCAP, Inc.
"""Offline protocol/deployment contract checks: every external side effect is mocked."""
import argparse
import contextlib
import copy
import hashlib
import importlib.util
import io
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile
import textwrap
import tomllib
import types
import unittest
from unittest import mock
from urllib.error import HTTPError

sys.dont_write_bytecode = True
SOURCE = Path(__file__).resolve().parent
sys.path.insert(0, str(SOURCE))

def module(name, file):
    spec = importlib.util.spec_from_file_location(name, SOURCE / file)
    value = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(value)
    return value

render = module('witness_render', 'render.py')
run = module('witness_run', 'run.py')
compare = module('witness_compare', 'compare.py')
calibrate = module('witness_calibrate', 'calibrate.py')
pd_source = module('witness_pd_source', 'verify_pd_source.py')
tidb_source = module('witness_tidb_source', 'verify_tidb_source.py')
image_absence = module('witness_image_absence', 'check_companion_image_absent.py')
SHA = 'a' * 40
PD_SHA = 'b' * 40
TIDB_SHA = 'a5d81bc883742c66a38ab33a99bfd4bff17b36ef'
IMAGE = 'hub.pingcap.net/example/tikv:' + SHA + '-amd64'
DIGEST = 'hub.pingcap.net/example/base@sha256:' + 'c' * 64


def component_config(spec, name):
    value = spec[name]['config']
    return tomllib.loads(value) if isinstance(value, str) else value


def write_slo_policy(directory):
    path=directory/'high-density-slo.json'
    path.write_text(json.dumps({
        'schema_version':1,'name':'offline-high-density-fixture',
        'min_steady_seconds':60,'min_samples':4,
        'min_throughput_ops_per_second':90,
        'max_read_p99_microseconds':500,'max_write_p99_microseconds':500,
        'max_full_store_average_cpu_cores':.8,
        'max_full_store_peak_rss_bytes':2000,
        'max_witness_pressure_write_rejections_delta':0,
        'max_witness_pressure_flush_requests_delta':0,
        'require_failure_bracket':True,
    },sort_keys=True))
    return path


def write_calibration(directory,args,shape_name,limit=10):
    policy_path=write_slo_policy(directory)
    policy=json.loads(policy_path.read_text())
    policy_sha=hashlib.sha256(policy_path.read_bytes()).hexdigest()
    images={key:getattr(args,key+'_image') for key in
            ('tikv','pd','tidb','worker','client','minio')}
    monitors=json.loads(args.monitor_images.read_text())
    evidence={
        'schema_version':1,'generated_at':'2026-10-27T00:00:00+00:00',
        'policy':policy,'policy_sha256':policy_sha,
        'source_identity':{'shape':shape_name,'tikv_sha':args.tikv_sha,'pd_sha':args.pd_sha,
                           'images':images,'monitor_images':monitors,
                           'pool':'ksyun-benchbot','pool_id':240005,
                           'harness_sha256':render.harness_sha256(),
                           'workload_profile':getattr(args,'workload_profile','light'),
                           'store_resources':render.validate_store_resources({
                               'full':{'cpu':getattr(args,'full_tikv_cpu',render.FULL_TIKV_CPU),
                                       'memory':getattr(args,'full_tikv_memory',render.FULL_TIKV_MEMORY)},
                               'witness':{'cpu':getattr(args,'witness_tikv_cpu',render.WITNESS_TIKV_CPU),
                                          'memory':getattr(args,'witness_tikv_memory',render.WITNESS_TIKV_MEMORY)}}),
                           'node_selection':{
                               'full':render.parse_node_selector(getattr(args,'full_node_selector',None)),
                               'witness':render.parse_node_selector(getattr(args,'witness_node_selector',None))},
                           'slo_policy_sha256':policy_sha},
        'shape':shape_name,'runtime_tikv_image':'docker-pullable://tikv@sha256:'+'e'*64,
        'status':'bracketed','sustainable_full_peer_count_lower_bound':limit,
        'first_failing_full_peer_count':limit+1,'calibrated_full_region_limit':limit,
        'stages':[{'full_peer_count_max':limit,'passed':True},
                  {'full_peer_count_max':limit+1,'passed':False}],
        'interpretation':'offline fixture',
    }
    path=directory/(shape_name.replace(':','-')+'-calibration.json')
    path.write_text(json.dumps(evidence,sort_keys=True))
    return path


def config(directory):
    pins = directory / 'monitor-images.json'
    pins.write_text(json.dumps({k: DIGEST for k in ['prometheus', 'grafana', 'initializer', 'reloader']}))
    return argparse.Namespace(run_id='offline-20261027', tikv_sha=SHA, pd_sha=PD_SHA,
        tikv_image=IMAGE, worker_image=IMAGE, pd_image='hub.pingcap.net/example/pd:' + PD_SHA,
        tidb_image=IMAGE, client_image=DIGEST, minio_image=DIGEST, monitor_images=pins,
        state_url='/debug/witness-e2e/regions/{region_id}', output=directory / 'run')


def initial(directory):
    args = config(directory)
    with mock.patch.dict(os.environ, {'WITNESS_S3_KEY_ID': 'fixture-key-id', 'WITNESS_S3_SECRET_KEY': 'fixture-secret'}):
        manifest, identity = render.render(args)
    args.output.mkdir(mode=0o700)
    (args.output / 'identity.json').write_text(json.dumps(identity))
    (args.output / 'testbed.json').write_text(json.dumps(manifest))
    return args.output, manifest, identity


def state_value(witness=True, **overrides):
    value = dict(schema_version=1, store_id=2, peer_id=22, region_id=100,
        is_witness=witness, raft_role='Follower', peer_role='Voter', term=5, leader_id=11,
        last_index=100, persisted_index=100, commit_index=100,
        applied_index=None if witness else 100, control_applied_index=100 if witness else None,
        data_persisted_log_index=80, truncated_index=80, truncated_term=3, has_data_shard=not witness,
        initialized=True, applying_snapshot=False, pending_merge=False, pending_conf_index=0,
        region_epoch={'version':1,'conf_ver':3}, preprocessed_region_epoch={'version':1,'conf_ver':3})
    value.update(overrides)
    return value


class ManifestTests(unittest.TestCase):
    def test_render_capabilities_volumes_monitors_cpu(self):
        with tempfile.TemporaryDirectory() as raw:
            directory = Path(raw); args = config(directory)
            with mock.patch.dict(os.environ, {'WITNESS_S3_KEY_ID':'fixture-key-id','WITNESS_S3_SECRET_KEY':'fixture-secret'}):
                manifest, identity = render.render(args)
            items = {i['name']: i for i in manifest['items']}
            self.assertEqual(manifest['resourcePool'], 'ksyun-benchbot')
            self.assertEqual(identity['pool_id'], 240005)
            self.assertEqual(manifest['reclaimPolicy']['lease'], '4h')
            self.assertEqual(manifest['creationWaitTimeout'], '60m')
            self.assertEqual(identity['allocation_wait_seconds'], 3600)
            self.assertEqual(manifest['creationRetryCnt'], 0)
            full = items['tc']['spec']; logs = items['logs']['spec']
            system = items['system']['spec']
            self.assertEqual(logs['cluster']['name'], 'tc')
            self.assertNotIn('pd', logs); self.assertNotIn('tidb', logs)
            self.assertEqual(system['cluster']['name'], 'tc')
            self.assertNotIn('pd', system); self.assertNotIn('tikv', system)
            self.assertEqual(component_config(system, 'tidb')['keyspace-name'], 'SYSTEM')
            self.assertEqual(full['tikv']['replicas'], 3); self.assertEqual(logs['tikv']['replicas'], 2)
            self.assertEqual(full['tikv']['requests']['memory'], '16Gi')
            self.assertEqual(logs['tikv']['requests']['memory'], '16Gi')
            self.assertEqual(full['tikv']['requests']['cpu'], '4')
            self.assertEqual(logs['tikv']['requests']['cpu'], '4')
            full_config = component_config(full, 'tikv')
            log_config = component_config(logs, 'tikv')
            self.assertEqual(full_config['raftstore']['store-capability'], 'full')
            self.assertEqual(log_config['raftstore']['store-capability'], 'log-only')
            self.assertEqual(full_config['raftstore']['max-peer-down-duration'], '1s')
            self.assertEqual(log_config['raftstore']['max-peer-down-duration'], '1s')
            self.assertEqual(full_config['server']['labels']['store-class'], 'full')
            self.assertEqual(log_config['server']['labels']['store-class'], 'log')
            self.assertIsInstance(log_config['storage']['api-version'], int)
            self.assertIsInstance(log_config['log']['file']['max-size'], int)
            self.assertIsInstance(log_config['log']['file']['max-backups'], int)
            self.assertIsInstance(component_config(full, 'pd')['schedule']['max-merge-region-size'], int)
            self.assertEqual(component_config(full, 'pd')['schedule']['low-space-ratio'], 1.0)
            self.assertEqual(component_config(full, 'pd')['schedule']['high-space-ratio'], 0.99)
            self.assertEqual(full['tikv']['storageClassName'], 'fast-disks')
            self.assertEqual(logs['tikv']['storageClassName'], 'local-path')
            for spec in [full, logs]:
                self.assertEqual(spec['monitor']['replicas'], 0)
                self.assertFalse(spec['monitor']['persistent'])
                for name in ['prometheus','grafana','initializer','reloader']:
                    monitor=spec['monitor'][name]
                    self.assertEqual(monitor['baseImage'] + ':' + monitor['version'], DIGEST)
                    self.assertEqual(monitor['requests'], {'cpu':'0','memory':'0'})
                    self.assertEqual(monitor['limits'], monitor['requests'])
                self.assertEqual(spec['tikv']['storageVolumes'][0]['mountPath'], '/var/lib/raft')
                parsed_config = component_config(spec, 'tikv')
                self.assertTrue(parsed_config['dfs']['immutable-gc'])
                self.assertEqual(parsed_config['dfs']['s3-bucket'], identity['dfs_bucket'])
            self.assertEqual(full['tikv']['storageVolumes'][0]['storageClassName'],'local-path')
            self.assertEqual(full['tikv']['storageVolumes'][0]['storageSize'],'5Gi')
            self.assertEqual(logs['tikv']['storageVolumes'][0]['storageClassName'],'fast-disks')
            self.assertEqual(logs['tikv']['storageVolumes'][0]['storageSize'],'20Gi')
            def cpu(v): return float(v[:-1])/1000 if str(v).endswith('m') else float(v)
            total=0
            for item in manifest['items']:
                spec=item['spec']
                if item['type']=='TIDB_CLUSTER':
                    total += sum(c['replicas']*cpu(c['requests']['cpu']) for name,c in spec.items() if name in ['tikv','pd','tidb'])
                else:
                    self.assertIn('resources',spec['container'])
                    total += cpu(spec['container']['resources']['requests']['cpu'])
            self.assertEqual(total, 25.25)
            self.assertEqual(total+identity['sdk_cpu_budget'],25.75)
            self.assertEqual({component_config(spec, 'tikv')['dfs']['s3-endpoint'] for spec in [full,logs]}, {'http://minio-peer:9000'})
            self.assertEqual(full_config['dfs']['remote-compactor-addr'],
                             'http://tikv-worker-peer:19000/compact')
            self.assertEqual(full_config['kvengine']['remote-worker-addr'],
                             'http://tikv-worker-peer:19000/coprocessor')
            worker=items['tikv-worker']['spec']['container']
            self.assertEqual(worker['image'],identity['images']['worker'])
            self.assertEqual(worker['resources']['requests']['cpu'],'1')
            self.assertEqual(worker['env']['DFS_IMMUTABLE_GC'],'true')
            self.assertIsInstance(worker['env']['DFS_IMMUTABLE_GC'],str)
            for env,key in [('DFS_BACKEND','backend'),('DFS_PREFIX','prefix'),('DFS_S3_BUCKET','s3-bucket'),
                            ('DFS_S3_ENDPOINT','s3-endpoint'),('DFS_S3_REGION','s3-region')]:
                self.assertEqual(worker['env'][env],full_config['dfs'][key])
            router=items['router']['spec']['container']
            self.assertEqual(router['image'],identity['images']['pd'])
            self.assertEqual(router['resources']['requests'],{'cpu':'500m','memory':'1Gi'})
            self.assertEqual(router['ports'],[{'name':'grpc','port':3379}])
            self.assertEqual(router['command'][:3],['/pd-server','services','router'])
            self.assertIn('--backend-endpoints=http://tc-pd:2379',router['command'])
            self.assertIn('--advertise-listen-addr=http://router-peer:3379',router['command'])

    def test_immutable_domestic_references_round_trip_without_losing_digest(self):
        examples=[
            'hub-zot.pingcap.net/mirrors/tidbx/tidb:release-nextgen-202603@sha256:'+'d'*64,
            'registry-mirror.pingcap.net/prom/prometheus@sha256:'+'d'*64,
            'hub.pingcap.net/example/pd:pd-logonly-'+PD_SHA+'-amd64',
        ]
        examples.extend(json.loads((SOURCE/'monitor-images.json').read_text()).values())
        examples.extend(json.loads((SOURCE/'dependency-images.json').read_text()).values())
        for reference in examples:
            with self.subTest(reference=reference):
                base,version=render.image(reference)
                self.assertEqual(base+':'+version,reference)
        for reference in ['registry-mirror.pingcap.net.evil/image@sha256:'+'d'*64,
                          'hub.pingcap.net/x:tag@sha256:bad', 'hub.pingcap.net/x:latest']:
            with self.assertRaises(ValueError):render.image(reference)

    def test_mutable_images_and_missing_secrets_rejected(self):
        for image in ['hub.pingcap.net/example/image:latest','385595570414.dkr.ecr.us-west-2.amazonaws.com/x:'+SHA]:
            with self.assertRaises(ValueError): render.image(image)
        with tempfile.TemporaryDirectory() as raw:
            args=config(Path(raw))
            with mock.patch.dict(os.environ, {}, clear=True), self.assertRaisesRegex(ValueError,'WITNESS_S3'):
                render.render(args)

    def test_tagged_digest_keeps_repository_free_of_tag_for_tcms(self):
        for reference in [
            'hub.pingcap.net/example/tikv:'+SHA+'-amd64@sha256:'+'d'*64,
            'hub.pingcap.net/example/pd:pd-logonly-'+PD_SHA+'-amd64@sha256:'+'d'*64,
            'hub-zot.pingcap.net/mirrors/tidbx/tidb:release-nextgen-202603@sha256:'+'d'*64,
        ]:
            base,version=render.image(reference)
            self.assertNotIn(':',base,'TCMS baseImage must contain only the repository')
            self.assertNotIn('@',base)
            self.assertIn('@sha256:',version)
            self.assertEqual(base+':'+version,reference)

    def test_renderer_cli_private_artifacts(self):
        with tempfile.TemporaryDirectory() as raw:
            args=config(Path(raw))
            argv=[sys.executable,str(SOURCE/'render.py')]
            for name,value in vars(args).items():
                argv += ['--'+name.replace('_','-'), str(value)]
            env=dict(os.environ, WITNESS_S3_KEY_ID='fixture-key-id',WITNESS_S3_SECRET_KEY='fixture-secret',PYTHONDONTWRITEBYTECODE='1')
            p=subprocess.run(argv,capture_output=True,text=True,env=env,check=True)
            self.assertNotIn('fixture-secret',p.stdout+p.stderr)
            self.assertEqual(args.output.stat().st_mode & 0o777,0o700)
            for name in ['identity.json','testbed.json']:
                self.assertEqual((args.output/name).stat().st_mode & 0o777,0o600)


class GroupedProfileTests(unittest.TestCase):
    def render_profile(self, directory, name, mode='low'):
        args=config(directory);args.shape=name;args.density_mode=mode;args.full_region_limit=None
        if mode=='high':
            args.slo_policy=write_slo_policy(directory)
        else:
            args.full_region_calibration=write_calibration(directory,args,name)
        with mock.patch.dict(os.environ, {'WITNESS_S3_KEY_ID':'fixture-key','WITNESS_S3_SECRET_KEY':'fixture-secret'}):
            manifest,identity=render.render(args)
        args.output.mkdir(mode=0o700)
        for file,value in [('testbed.json',manifest),('identity.json',identity)]:
            (args.output/file).write_text(json.dumps(value))
        return run.Experiment(args.output),manifest,identity

    def grouped(self, directory, mode='low'):
        exp,_,_=self.render_profile(directory,'2:2:1',mode)
        exp.state['stores']={str(i):{'capability':'log-only-v1' if i==5 else 'full-v1',
            'group':'W' if i==5 else ('A' if i<=2 else 'B'), 'status_address':f'store-{i}:20180',
            'pod':f'pod-{i}'} for i in range(1,6)}
        regions=[{'id':rid,'epoch':{'version':1,'conf_ver':3},'leader':{'id':rid*10+1,'store_id':1},
                  'peers':[{'id':rid*10+i,'store_id':i,'is_witness':i==5} for i in [1,3,5]]} for rid in [100,101]]
        return exp,regions

    def batch(self, payload):
        return json.dumps([{'request':q,'state':state_value(witness=q['is_witness'],region_id=q['region_id'],
            store_id=q['store_id'],peer_id=q['peer_id'],raft_role='Leader' if q['store_id']==3 else 'Follower')}
            for q in payload['requests']])

    def inventory(self, regions, count=None):
        raw=json.dumps({'count':len(regions) if count is None else count,'regions':regions},
                       separators=(',',':')).encode()
        return run.gzip.compress(raw).hex()

    def census_remote(self, regions, script, payload, **_):
        if script is run.REGION_INVENTORY_SCRIPT:
            return self.inventory(regions)
        return self.batch(payload)

    def census_sequence(self, inventories):
        values=iter(inventories)
        def remote(script,payload,**kwargs):
            return self.census_remote(next(values),script,payload,**kwargs) \
                if script is run.REGION_INVENTORY_SCRIPT else self.batch(payload)
        return remote

    def balanced_density_census(self):
        regions=[{'id':rid,'peers':[{'id':rid*10+i,'store_id':i,'is_witness':i==5}
                  for i in ((1,3,5) if rid%2==0 else (2,4,5))]}
                 for rid in range(100,106)]
        return {'region_count':6,'peer_counts':{'1':3,'2':3,'3':3,'4':3,'5':6},
                'membership_sha256':'membership','regions':regions}

    def test_four_shapes_preserve_group_density_and_distinct_data_raft_volumes(self):
        matrix={'2:2:1':(4,1,25.75,29.5,97268,5),'2:2:2':(6,0,29.75,33.5,113652,6),
                '3:3:1':(6,1,33.75,37.5,130036,7),'3:3:3':(9,0,41.75,45.5,162804,9)}
        for name,(full,witness,actual,cpu,memory,disks) in matrix.items():
            with self.subTest(shape=name),tempfile.TemporaryDirectory() as raw:
                _,manifest,identity=self.render_profile(Path(raw),name)
                clusters=[i for i in manifest['items'] if i['type']=='TIDB_CLUSTER']
                self.assertEqual(len(clusters),4)
                envelope=identity['resource_envelope']
                self.assertEqual(envelope['actual']['cpu'],actual)
                self.assertEqual(envelope['scheduler'],{'cpu':cpu,'memory':memory*1024**2,'fastDisk':disks})
                minio=next(item for item in manifest['items'] if item['name']=='minio')
                self.assertEqual(minio['spec']['container']['resources'],
                                 {'requests':{'cpu':'1','memory':'2Gi','storage':'10Gi'},
                                  'limits':{'cpu':'1','memory':'2Gi'}})
                full_count=log_count=0
                for item in clusters:
                    if 'tikv' not in item['spec']:
                        self.assertEqual(item['name'],'system')
                        continue
                    value=item['spec']['tikv'];config=component_config(item['spec'], 'tikv')
                    if config['raftstore']['store-capability']=='log-only':
                        log_count+=value['replicas']
                        self.assertEqual(value['requests']['storage'],'5Gi')
                        self.assertEqual(value['storageVolumes'][0]['storageSize'],'20Gi')
                        self.assertEqual(value['storageVolumes'][0]['storageClassName'],'fast-disks')
                    else:full_count+=value['replicas']
                    self.assertEqual(config['raftstore']['raftdb-path'],'/var/lib/raft/data')
                    self.assertEqual(value['storageVolumes'][0]['mountPath'],'/var/lib/raft')
                    self.assertEqual(config['log']['file'],{'filename':'/var/lib/tikv/log/tikv.log','max-size':100,'max-backups':3})
                    anti=value['affinity']['podAntiAffinity']['requiredDuringSchedulingIgnoredDuringExecution'][0]
                    self.assertEqual(anti['labelSelector']['matchLabels'],
                                     {'app.kubernetes.io/name':'tidb-cluster',
                                      'app.kubernetes.io/component':'tikv'})
                    self.assertNotIn('podLabels',value)
                self.assertEqual((full_count,log_count),(full,witness))

    def test_high_density_render_requires_and_freezes_exact_slo_policy(self):
        with tempfile.TemporaryDirectory() as raw:
            directory=Path(raw);args=config(directory)
            args.shape='2:2:1';args.density_mode='high';args.full_region_limit=None
            with mock.patch.dict(os.environ,{'WITNESS_S3_KEY_ID':'fixture-key',
                                              'WITNESS_S3_SECRET_KEY':'fixture-secret'}), \
                    self.assertRaisesRegex(ValueError,'slo-policy'):
                render.render(args)
            args.slo_policy=write_slo_policy(directory)
            with mock.patch.dict(os.environ,{'WITNESS_S3_KEY_ID':'fixture-key',
                                              'WITNESS_S3_SECRET_KEY':'fixture-secret'}):
                manifest,identity=render.render(args)
            self.assertEqual(identity['slo_policy_sha256'],hashlib.sha256(
                args.slo_policy.read_bytes()).hexdigest())
            self.assertEqual(identity['harness_sha256'],render.harness_sha256())
            for item in manifest['items']:
                if item['type']=='TIDB_CLUSTER' and 'tikv' in item['spec']:
                    config_value=component_config(item['spec'],'tikv')
                    self.assertEqual(config_value['raftstore']['max-peer-down-duration'],'10s')

    def test_low_density_requires_source_bound_calibration_and_rejects_manual_limit(self):
        with tempfile.TemporaryDirectory() as raw:
            directory=Path(raw);args=config(directory)
            args.shape='2:2:1';args.density_mode='low';args.full_region_limit=None
            environment={'WITNESS_S3_KEY_ID':'fixture-key',
                         'WITNESS_S3_SECRET_KEY':'fixture-secret'}
            with mock.patch.dict(os.environ,environment), \
                    self.assertRaisesRegex(ValueError,'full-region-calibration'):
                render.render(args)
            args.full_region_calibration=write_calibration(directory,args,args.shape)
            args.full_region_limit=10
            with mock.patch.dict(os.environ,environment), \
                    self.assertRaisesRegex(ValueError,'hand-set'):
                render.render(args)
            args.full_region_limit=None
            evidence=json.loads(args.full_region_calibration.read_text())
            evidence['source_identity']['tikv_sha']='f'*40
            args.full_region_calibration.write_text(json.dumps(evidence))
            with mock.patch.dict(os.environ,environment), \
                    self.assertRaisesRegex(ValueError,'source differs'):
                render.render(args)
            args.full_region_calibration=write_calibration(directory,args,args.shape)
            evidence=json.loads(args.full_region_calibration.read_text())
            evidence['stages'].reverse()
            args.full_region_calibration.write_text(json.dumps(evidence))
            with mock.patch.dict(os.environ,environment), \
                    self.assertRaisesRegex(ValueError,'strictly increasing'):
                render.render(args)

    def test_grouped_node_selectors_are_role_specific_and_frozen(self):
        with tempfile.TemporaryDirectory() as raw:
            directory=Path(raw);args=config(directory)
            args.shape='2:2:1';args.density_mode='high';args.full_region_limit=None
            args.slo_policy=write_slo_policy(directory)
            args.full_node_selector=['node.kubernetes.io/instance-type=full.large']
            args.witness_node_selector=['node.kubernetes.io/instance-type=log.small']
            environment={'WITNESS_S3_KEY_ID':'fixture-key',
                         'WITNESS_S3_SECRET_KEY':'fixture-secret'}
            with mock.patch.dict(os.environ,environment):
                manifest,identity=render.render(args)
            clusters={item['name']:item for item in manifest['items']
                      if item['type']=='TIDB_CLUSTER'}
            self.assertEqual(clusters['tc']['spec']['tikv']['nodeSelector'],
                             {'node.kubernetes.io/instance-type':'full.large'})
            self.assertEqual(clusters['full-b']['spec']['tikv']['nodeSelector'],
                             {'node.kubernetes.io/instance-type':'full.large'})
            self.assertEqual(clusters['logs']['spec']['tikv']['nodeSelector'],
                             {'node.kubernetes.io/instance-type':'log.small'})
            self.assertEqual(identity['node_selection'],{
                'full':{'node.kubernetes.io/instance-type':'full.large'},
                'witness':{'node.kubernetes.io/instance-type':'log.small'}})
            args.witness_node_selector=[]
            with mock.patch.dict(os.environ,environment),self.assertRaisesRegex(
                    ValueError,'both Full and W'):
                render.render(args)
            args.witness_node_selector=['bad assignment']
            with mock.patch.dict(os.environ,environment),self.assertRaisesRegex(
                    ValueError,'KEY=VALUE'):
                render.render(args)
            args.shape='2:2:2';args.witness_node_selector=[]
            with mock.patch.dict(os.environ,environment):
                control,_=render.render(args)
            self.assertTrue(all(item['spec']['tikv']['nodeSelector'] ==
                                {'node.kubernetes.io/instance-type':'full.large'}
                                for item in control['items']
                                if item['type']=='TIDB_CLUSTER' and 'tikv' in item['spec']))
            args.witness_node_selector=['node.kubernetes.io/instance-type=log.small']
            with mock.patch.dict(os.environ,environment),self.assertRaisesRegex(
                    ValueError,'all-Full'):
                render.render(args)

    def test_grouped_placement_requires_one_peer_from_each_exact_group(self):
        for name in ['2:2:1','2:2:2']:
            with self.subTest(shape=name),tempfile.TemporaryDirectory() as raw:
                exp,_,_=self.render_profile(Path(raw),name)
                with mock.patch.object(exp,'pd') as api:exp.placement()
                rules=api.call_args.args[2][0]['rules']
                self.assertEqual([r['id'] for r in rules],['A','B','W' if name.endswith(':1') else 'C'])
                self.assertTrue(all(r['count']==1 for r in rules))
                self.assertEqual(sum(r['is_witness'] for r in rules),int(name.endswith(':1')))
                self.assertTrue(all(len(r['label_constraints'])==2 for r in rules))

    def test_all_region_census_includes_zero_peer_stores_and_rejects_missing_or_mixed_evidence(self):
        with tempfile.TemporaryDirectory() as raw:
            exp,regions=self.grouped(Path(raw))
            with mock.patch.object(exp,'remote',side_effect=self.census_sequence([regions,regions])), \
                    mock.patch.object(exp,'record'):
                result=exp.census()
            self.assertEqual(result['region_count'],2)
            self.assertEqual(result['peer_counts'],{'1':2,'2':0,'3':2,'4':0,'5':2})
            lines=(exp.directory/result['peer_samples']).read_text().splitlines()
            self.assertEqual(len(lines),6)
            flapping=copy.deepcopy(regions)
            flapping[0]['down_peers']=[{'peer':flapping[0]['peers'][0],'down_seconds':1}]
            with mock.patch.object(exp,'remote',side_effect=self.census_sequence(
                    [flapping,regions,regions])), \
                    mock.patch.object(exp,'record'):
                recovered=exp.census()
            self.assertEqual(recovered['membership_sha256'],result['membership_sha256'])
            with mock.patch.object(exp,'remote',return_value=self.inventory(regions,count=3)), \
                    self.assertRaisesRegex(RuntimeError,'complete'):
                exp.census()
            changed=copy.deepcopy(regions);changed[0]['epoch']['version']=2
            with mock.patch.object(exp,'remote',side_effect=self.census_sequence([regions,changed])), \
                    self.assertRaisesRegex(RuntimeError,'membership changed'):
                exp.census()
            with mock.patch.object(exp,'remote',return_value='[]'),self.assertRaisesRegex(RuntimeError,'omitted'):
                exp.peer_batch([(100,regions[0]['peers'][0])])
            with mock.patch.object(exp,'pd') as pd,self.assertRaises(ValueError):
                exp.census(0)
            pd.assert_not_called()

    def test_prepare_density_freezes_data_regions_and_proves_w_multiplier(self):
        with tempfile.TemporaryDirectory() as raw:
            exp,_=self.grouped(Path(raw),'high')
            regions=[{'id':rid,'peers':[{'id':rid*10+1,'store_id':1},
                                        {'id':rid*10+3,'store_id':3},
                                        {'id':rid*10+5,'store_id':5,'is_witness':True}]}
                     for rid in range(100,104)]
            data={'n':16,'payload_bytes':128,'checksum':1234,'versions':0,'min_id':0,'max_id':15}
            census=self.balanced_density_census()
            with mock.patch.object(exp,'sql',return_value=[]) as sql, \
                    mock.patch.object(exp,'load_density_rows',return_value=data) as load, \
                    mock.patch.object(exp,'_density_table_regions',return_value=[100,101,102,103]), \
                    mock.patch.object(exp,'region_inventory',return_value=regions), \
                    mock.patch.object(exp,'compatible',return_value=True), \
                    mock.patch.object(exp,'balance_full_peer_density',return_value=census) as balance, \
                    mock.patch.object(exp,'record'):
                result=exp.prepare_density(4,16,8)
            statements=[call.args[0] for call in sql.call_args_list]
            self.assertIn('DROP TABLE IF EXISTS',statements[1])
            self.assertEqual(statements[-1].split(' BY ',1)[1],'(4), (8), (12)')
            load.assert_called_once_with(16,8)
            balance.assert_called_once_with('default',[100,101,102,103])
            self.assertEqual(result['actual_table_regions'],4)
            self.assertEqual(result['total_region_count'],6)
            self.assertEqual(result['witness_to_mean_full_peer_multiplier'],2)
            self.assertEqual(result['group_summary']['W']['total'],6)
            self.assertEqual(result['table_peer_counts'],{'1':2,'2':2,'3':2,'4':2,'5':4})
            self.assertEqual(json.loads((exp.directory/'density-intent.json').read_text())['seed'],
                             run.DENSITY_SEED)
            self.assertEqual(json.loads((exp.directory/'density.json').read_text())['data'],data)
            with mock.patch.object(exp,'sql') as no_sql,self.assertRaisesRegex(RuntimeError,'already frozen'):
                exp.prepare_density(4,16,8)
            no_sql.assert_not_called()

    def test_full_peer_balance_plans_only_same_group_moves_across_all_regions(self):
        with tempfile.TemporaryDirectory() as raw:
            exp,_=self.grouped(Path(raw),'high')
            regions=[{'id':rid,'epoch':{'version':1,'conf_ver':3},
                      'peers':[{'id':rid*10+1,'store_id':1},
                               {'id':rid*10+3,'store_id':3},
                               {'id':rid*10+5,'store_id':5,'is_witness':True}]}
                     for rid in range(100,106)]
            moves=exp._full_peer_balance_plan(regions)
            self.assertEqual(len(moves),6)
            self.assertEqual(len({move['region_id'] for move in moves}),6)
            self.assertEqual({(move['group'],move['from_store_id'],move['to_store_id'])
                              for move in moves},{('A',1,2),('B',3,4)})
            self.assertFalse(any(5 in (move['from_store_id'],move['to_store_id']) for move in moves))
            for move in moves:
                peer=next(p for p in regions[move['region_id']-100]['peers']
                          if p['store_id']==move['from_store_id'])
                peer['store_id']=move['to_store_id']
            self.assertEqual(exp._full_peer_balance_plan(regions),[])

    def test_full_peer_balance_replans_all_full_control_across_batches(self):
        with tempfile.TemporaryDirectory() as raw:
            exp,_,_=self.render_profile(Path(raw),'2:2:2','high')
            exp.state['stores']={str(i):{'capability':'full-v1',
                'group':'A' if i<=2 else 'B' if i<=4 else 'C'} for i in range(1,7)}
            regions=[{'id':rid,'epoch':{'version':1,'conf_ver':3},
                      'peers':[{'id':rid*10+i,'store_id':i} for i in (1,3,5)]}
                     for rid in range(100,106)]
            batches=[]
            while moves:=exp._full_peer_balance_plan(regions):
                batches.append(moves)
                self.assertEqual(len({move['region_id'] for move in moves}),len(moves))
                for move in moves:
                    region=next(r for r in regions if r['id']==move['region_id'])
                    peer=next(p for p in region['peers']
                              if p['store_id']==move['from_store_id'])
                    peer['store_id']=move['to_store_id']
            self.assertEqual(len(batches),2)
            self.assertEqual(sum(map(len,batches)),9)
            self.assertEqual({i:sum(any(p['store_id']==i for p in r['peers']) for r in regions)
                              for i in range(1,7)},{i:3 for i in range(1,7)})

    def test_full_peer_balance_separates_active_table_from_other_regions(self):
        for size,active,other in ((2,4,4),(3,6,12),(2,3,5)):
            with self.subTest(size=size,active=active,other=other),tempfile.TemporaryDirectory() as raw:
                exp,_,_=self.render_profile(Path(raw),f'{size}:{size}:1','high')
                witness=2*size+1
                exp.state['stores']={str(i):{'capability':'log-only-v1' if i==witness else 'full-v1',
                    'group':'W' if i==witness else 'A' if i<=size else 'B'}
                    for i in range(1,witness+1)}
                regions=[]
                for offset in range(active+other):
                    member=1 if offset>=other else 2+(offset//(2*size))%(size-1)
                    rid=100+offset
                    regions.append({'id':rid,'peers':[{'id':rid*10+i,'store_id':i,
                        'is_witness':i==witness} for i in (member,member+size,witness)]})
                table_ids={region['id'] for region in regions[other:]}
                if active==2*size:
                    self.assertEqual(exp._full_peer_balance_plan(regions),[])
                self.assertTrue(exp._full_peer_density_moves(regions,table_ids))
                for _ in range(20):
                    moves=exp._full_peer_density_moves(regions,table_ids)
                    if not moves:break
                    for move in moves:
                        region=next(r for r in regions if r['id']==move['region_id'])
                        peer=next(p for p in region['peers'] if p['store_id']==move['from_store_id'])
                        peer['store_id']=move['to_store_id']
                else:self.fail('partition balancing did not converge')
                for partition in ([r for r in regions if r['id'] in table_ids],
                                  [r for r in regions if r['id'] not in table_ids],regions):
                    self.assertEqual(exp._full_peer_balance_plan(partition),[])

    def test_full_peer_balance_replans_after_uncertain_accepted_operator(self):
        with tempfile.TemporaryDirectory() as raw:
            exp,_=self.grouped(Path(raw),'high')
            regions=[{'id':rid,'epoch':{'version':1,'conf_ver':3},
                      'peers':[{'id':rid*10+1,'store_id':1},
                               {'id':rid*10+3,'store_id':3},
                               {'id':rid*10+5,'store_id':5,'is_witness':True}]}
                     for rid in range(100,106)]
            accepted=[]
            pending=[]
            observed_pending=[]

            def pd(path,method='GET',body=None):
                self.assertEqual(path,'/pd/api/v1/operators')
                if method=='GET':
                    if pending:
                        body=pending.pop(0)
                        region=next(r for r in regions if r['id']==body['region_id'])
                        peer=next(p for p in region['peers'] if p['store_id']==body['from_store_id'])
                        peer['store_id']=body['to_store_id']
                        observed_pending.append(body)
                        return [{'region_id':accepted[-1]['region_id']}]
                    return []
                self.assertEqual(method,'POST')
                self.assertEqual(body['name'],'transfer-peer')
                self.assertEqual(set(body),{'name','region_id','from_store_id','to_store_id'})
                accepted.append(body)
                pending.append(body)
                if len(accepted)==1:
                    raise RuntimeError('response lost after PD accepted operator')
                return None

            def census(*,layout_timeout):
                self.assertEqual(layout_timeout,run.DENSITY_BALANCE_TIMEOUT)
                counts={str(i):0 for i in range(1,6)}
                for region in regions:
                    for peer in region['peers']:
                        counts[str(peer['store_id'])]+=1
                return {'regions':copy.deepcopy(regions),'region_count':len(regions),
                        'peer_counts':counts,'membership_sha256':'balanced'}

            with mock.patch.object(exp,'freeze_steady_scheduling') as freeze, \
                    mock.patch.object(exp,'restore_steady_scheduling') as restore, \
                    mock.patch.object(exp,'region_inventory',side_effect=lambda:copy.deepcopy(regions)), \
                    mock.patch.object(exp,'pd',side_effect=pd), \
                    mock.patch.object(exp,'census',side_effect=census), \
                    mock.patch.object(exp,'record'), mock.patch.object(run.time,'sleep'):
                with self.assertRaisesRegex(RuntimeError,'response lost'):
                    exp.balance_full_peer_density('balanced',range(100,106))
                result=exp.balance_full_peer_density('balanced',range(100,106))
            self.assertEqual(result['peer_counts'],{'1':3,'2':3,'3':3,'4':3,'5':6})
            self.assertEqual(len(accepted),6)
            self.assertEqual(len(observed_pending),6)
            self.assertEqual(len({(body['region_id'],body['from_store_id'])
                                  for body in accepted}),6)
            self.assertEqual(accepted.count(accepted[0]),1)
            self.assertEqual(freeze.call_count,2)
            self.assertEqual(restore.call_count,2)
            self.assertFalse((exp.directory/'density.json').exists())

    def test_prepare_density_rejects_unbounded_or_changed_work_before_sql(self):
        with tempfile.TemporaryDirectory() as raw:
            exp,_=self.grouped(Path(raw),'high')
            invalid=[(0,16,8),(17,16,8),(run.DENSITY_MAX_REGIONS+1,20000,8),
                     (2,2,32769),(2,32769,32768)]
            for values in invalid:
                with self.subTest(values=values),mock.patch.object(exp,'sql') as sql,self.assertRaises(ValueError):
                    exp.prepare_density(*values)
                sql.assert_not_called()
            exp.save('density-intent.json',{'different':'workload'})
            with mock.patch.object(exp,'sql') as sql,self.assertRaisesRegex(RuntimeError,'immutable'):
                exp.prepare_density(4,16,8)
            sql.assert_not_called()
            for label in ('../escape','UPPER','', 'a'*33):
                with self.subTest(label=label),mock.patch.object(exp,'sql') as sql,self.assertRaises(ValueError):
                    exp.prepare_density(4,16,8,density_label=label)
                sql.assert_not_called()

    def test_prepare_density_freezes_intent_only_after_table_creation(self):
        with tempfile.TemporaryDirectory() as raw:
            exp,_=self.grouped(Path(raw),'high')
            with mock.patch.object(exp,'sql',side_effect=[[],RuntimeError('drop failed')]), \
                    self.assertRaisesRegex(RuntimeError,'drop failed'):
                exp.prepare_density(4,16,8)
            self.assertFalse((exp.directory/'density-intent.json').exists())

            split_failures=[RuntimeError('split failed')]*run.DENSITY_SPLIT_RETRIES
            with mock.patch.object(exp,'sql',side_effect=[[],[],[],*split_failures]), \
                    self.assertRaisesRegex(RuntimeError,'split failed'):
                exp.prepare_density(4,16,8)
            intent=json.loads((exp.directory/'density-intent.json').read_text())
            self.assertEqual(intent['target_regions'],4)
            self.assertEqual(intent['rows'],16)

    def test_density_split_retries_the_idempotent_batch_after_transport_failure(self):
        with tempfile.TemporaryDirectory() as raw:
            exp,_=self.grouped(Path(raw),'high')
            statement='SPLIT TABLE `db`.`density_probe` BY (4), (8)'
            with mock.patch.object(exp,'sql',side_effect=[RuntimeError('connection reset'),[]]) as sql, \
                    mock.patch.object(exp,'record') as record, \
                    mock.patch.object(run.time,'sleep') as sleep:
                self.assertEqual(exp._split_density_batch(statement,256),[])
            self.assertEqual(sql.call_args_list,[mock.call(statement),mock.call(statement)])
            record.assert_called_once_with('density-split-retry',boundary_offset=256,
                                           attempt=1,reason='connection reset')
            sleep.assert_called_once_with(1)

    def test_prepare_density_resumes_only_an_exact_prepared_table(self):
        with tempfile.TemporaryDirectory() as raw:
            exp,_=self.grouped(Path(raw),'high')
            intent={'schema_version':1,'table':run.DENSITY_TABLE,'seed':run.DENSITY_SEED,
                    'target_regions':4,'rows':16,'value_bytes':8,'payload_bytes':128,
                    'key_range':[0,16],'density_label':'resume'}
            exp.save('density-intent-resume.json',intent)
            data={'n':16,'payload_bytes':128,'checksum':1234,'versions':0,
                  'min_id':0,'max_id':15}
            regions=[{'id':rid,'peers':[]} for rid in range(100,104)]
            census=self.balanced_density_census()
            with mock.patch.object(exp,'_density_table_regions',return_value=[100,101,102,103]) as layout, \
                    mock.patch.object(exp,'load_density_rows',return_value=data) as load, \
                    mock.patch.object(exp,'region_inventory',return_value=regions), \
                    mock.patch.object(exp,'compatible',return_value=True), \
                    mock.patch.object(exp,'balance_full_peer_density',return_value=census), \
                    mock.patch.object(exp,'sql') as sql, mock.patch.object(exp,'record'):
                result=exp.prepare_density(4,16,8,density_label='resume')
            sql.assert_not_called()
            load.assert_called_once_with(16,8)
            self.assertEqual(layout.call_args_list,[mock.call(4,16),
                                                    mock.call(4,16,incomplete_ok=True)])
            self.assertEqual(result['actual_table_regions'],4)

    def test_region_inventory_retries_a_truncated_transport_response(self):
        with tempfile.TemporaryDirectory() as raw:
            exp,regions=self.grouped(Path(raw),'high')
            with mock.patch.object(exp,'remote',side_effect=['truncated',self.inventory(regions)]), \
                    mock.patch.object(exp,'record') as record, \
                    mock.patch.object(run.time,'sleep') as sleep:
                self.assertEqual([region['id'] for region in exp.region_inventory()],
                                 sorted(region['id'] for region in regions))
            record.assert_called_once()
            sleep.assert_called_once_with(1)

    def test_region_inventory_script_compacts_and_compresses_pd_output(self):
        payload={'count':1,'regions':[{'id':100,'epoch':{'version':1,'conf_ver':3},
                 'leader':{'id':1001,'store_id':1},'approximate_size':999,
                 'peers':[{'id':1001,'store_id':1,'role_name':'Voter','extra':'drop'}],
                 'pending_peers':[],'down_peers':[]}]}
        request={'url':'http://tc-pd:2379/pd/api/v1/regions'}
        output=io.StringIO()
        response=io.BytesIO(json.dumps(payload).encode())
        with mock.patch('urllib.request.urlopen',return_value=response), \
                mock.patch('sys.stdin',io.StringIO(json.dumps(request))), \
                contextlib.redirect_stdout(output):
            exec(compile(run.REGION_INVENTORY_SCRIPT,'region-inventory.py','exec'),{})
        compact=json.loads(run.gzip.decompress(bytes.fromhex(output.getvalue().strip())))
        self.assertEqual(compact['count'],1)
        self.assertNotIn('leader',compact['regions'][0])
        self.assertNotIn('approximate_size',compact['regions'][0])
        self.assertEqual(compact['regions'][0]['peers'],
                         [{'id':1001,'role_name':'Voter','store_id':1}])

    def test_named_density_stage_preserves_default_evidence(self):
        with tempfile.TemporaryDirectory() as raw:
            exp,_=self.grouped(Path(raw),'high')
            regions=[{'id':rid,'peers':[{'id':rid*10+1,'store_id':1},
                                        {'id':rid*10+3,'store_id':3},
                                        {'id':rid*10+5,'store_id':5,'is_witness':True}]}
                     for rid in range(100,104)]
            data={'n':16,'payload_bytes':128,'checksum':1234,'versions':0,'min_id':0,'max_id':15}
            census=self.balanced_density_census()
            exp.save('density.json',{'immutable':'default'})
            with mock.patch.object(exp,'sql',return_value=[]), \
                    mock.patch.object(exp,'load_density_rows',return_value=data), \
                    mock.patch.object(exp,'_density_table_regions',return_value=[100,101,102,103]), \
                    mock.patch.object(exp,'region_inventory',return_value=regions), \
                    mock.patch.object(exp,'compatible',return_value=True), \
                    mock.patch.object(exp,'balance_full_peer_density',return_value=census), \
                    mock.patch.object(exp,'record'):
                result=exp.prepare_density(4,16,8,density_label='regions-4')
            self.assertEqual(json.loads((exp.directory/'density.json').read_text()),{'immutable':'default'})
            self.assertEqual(result['density_label'],'regions-4')
            self.assertEqual(json.loads((exp.directory/'density-regions-4.json').read_text())['data'],data)

    def test_fault_probe_rows_bind_every_affected_region_to_a_real_split_range(self):
        with tempfile.TemporaryDirectory() as raw:
            exp,_=self.grouped(Path(raw))
            exp.save('density.json',{'target_regions':2,'rows':16,
                                     'table_region_ids':[100,101]})
            with mock.patch.object(exp,'_density_table_regions',return_value=[100,101]):
                self.assertEqual(exp.fault_probe_rows({101}),{101:8})
                self.assertEqual(exp.fault_probe_rows({100,101}),{100:0,101:8})
            with mock.patch.object(exp,'_density_table_regions',return_value=[100,101]), \
                    self.assertRaisesRegex(RuntimeError,'no density-table Region'):
                exp.fault_probe_rows({999})

    def test_density_loader_requires_exact_summary_and_keeps_credentials_off_argv(self):
        with tempfile.TemporaryDirectory() as raw:
            exp,_=self.grouped(Path(raw),'high')
            summary='[{"n":"4","payload_bytes":"32","checksum":"99","versions":"0","min_id":"0","max_id":"3"}]'
            with mock.patch.dict(os.environ,{'WITNESS_SQL_PASSWORD':'private-password'}), \
                    mock.patch.object(exp,'remote',return_value=summary) as remote:
                self.assertEqual(exp.load_density_rows(4,8)['checksum'],99)
            self.assertIs(remote.call_args.args[0],run.DENSITY_LOAD_SCRIPT)
            self.assertEqual(remote.call_args.args[1]['host'],run.SQL_HOST)
            self.assertEqual(remote.call_args.args[1]['password'],'private-password')
            with mock.patch.dict(os.environ,{'WITNESS_SQL_PASSWORD':''}), \
                    mock.patch.object(exp,'remote',side_effect=['',summary]), \
                    mock.patch.object(exp,'record') as record, \
                    mock.patch.object(run.time,'sleep') as sleep:
                self.assertEqual(exp.load_density_rows(4,8)['checksum'],99)
            record.assert_called_once()
            sleep.assert_called_once_with(1)
            for bad in ('[]','[{"n":4}]','[{"n":3,"payload_bytes":24,"checksum":1,"versions":0,"min_id":0,"max_id":2}]',
                        '[{"n":4,"payload_bytes":32,"checksum":1,"versions":1,"min_id":0,"max_id":3}]'):
                with self.subTest(bad=bad),mock.patch.dict(os.environ,{'WITNESS_SQL_PASSWORD':''}), \
                        mock.patch.object(exp,'remote',return_value=bad),self.assertRaises(RuntimeError):
                    exp.load_density_rows(4,8)

    def test_sql_uses_the_single_tidb_headless_endpoint(self):
        with tempfile.TemporaryDirectory() as raw:
            exp,_=self.grouped(Path(raw),'high')
            with mock.patch.dict(os.environ,{'WITNESS_SQL_PASSWORD':''}), \
                    mock.patch.object(exp,'remote',return_value='[]') as remote:
                self.assertEqual(exp.sql('SELECT 1'),[])
            self.assertIs(remote.call_args.args[0],run.SQL_SCRIPT)
            self.assertEqual(remote.call_args.args[1]['host'],run.SQL_HOST)

    def test_density_layout_is_verified_remotely_and_returned_compactly(self):
        class Cursor:
            def __init__(self,rows):
                self.rows=rows

            def __enter__(self):
                return self

            def __exit__(self,*_):
                return False

            def execute(self,statement):
                self.statement=statement

            def fetchall(self):
                return self.rows

        class Connection:
            def __init__(self,rows):
                self.rows=rows

            def __enter__(self):
                return self

            def __exit__(self,*_):
                return False

            def cursor(self,*_):
                return Cursor(self.rows)

        rows=[{'REGION_ID':100,'START_KEY':'t_42_r','END_KEY':'t_42_r_8'},
              {'REGION_ID':101,'START_KEY':'t_42_r_8','END_KEY':'t_43_'}]
        pymysql=types.ModuleType('pymysql')
        pymysql.cursors=types.SimpleNamespace(DictCursor=object())
        request={'host':run.SQL_HOST,'user':'root','password':'',
                 'database':'witness_e2e_test','target':2,'rows':16,
                 'incomplete_ok':False}

        def execute(values):
            pymysql.connect=lambda **_:Connection(values)
            output=io.StringIO()
            with mock.patch.dict(sys.modules,{'pymysql':pymysql}), \
                    mock.patch('sys.stdin',io.StringIO(json.dumps(request))), \
                    contextlib.redirect_stdout(output):
                exec(compile(run.DENSITY_LAYOUT_SCRIPT,'density-layout.py','exec'),{})
            return output.getvalue()

        self.assertEqual(json.loads(execute(rows)),[100,101])
        changed=copy.deepcopy(rows);changed[1]['START_KEY']='t_42_r_9'
        with self.assertRaisesRegex(RuntimeError,'split boundaries'):
            execute(changed)

    def test_density_layout_read_retries_an_empty_transport_response(self):
        with tempfile.TemporaryDirectory() as raw:
            exp,_=self.grouped(Path(raw),'high')
            with mock.patch.dict(os.environ,{'WITNESS_SQL_PASSWORD':''}), \
                    mock.patch.object(exp,'remote',side_effect=['','[100,101]']) as remote, \
                    mock.patch.object(exp,'record') as record, \
                    mock.patch.object(run.time,'sleep') as sleep:
                self.assertEqual(exp._density_table_regions(2,16),[100,101])
            self.assertIs(remote.call_args.args[0],run.DENSITY_LAYOUT_SCRIPT)
            record.assert_called_once()
            sleep.assert_called_once_with(1)

    def workload_result(self,**overrides):
        value={'schema_version':1,'seed':run.STEADY_WORKLOAD_SEED,'rows':16,'seconds':1,
               'concurrency':2,'write_percent':20,'elapsed_seconds':1.01,'operations':10,
               'reads':8,'writes':2,'throughput_ops_per_second':9.9,
               'latency_microseconds':{
                   'read':{'count':8,'mean':100,'min':50,'max':200,'p50_upper':101,'p95_upper':202,'p99_upper':202},
                   'write':{'count':2,'mean':300,'min':250,'max':350,'p50_upper':303,'p95_upper':353,'p99_upper':353}},
               'histogram':'logarithmic upper bounds with 1% bucket spacing'}
        value.update(overrides)
        return value

    def scheduler_journal(self):
        original={"leader-schedule-limit":4,"region-schedule-limit":2048,
                  "hot-region-schedule-limit":4}
        return {"state":"restored","original":original,
                "frozen":{key:0 for key in original},
                "frozen_at":"2026-10-28T00:00:00+00:00",
                "restored_at":"2026-10-28T00:01:00+00:00"}

    def metric_snapshot(self, exp, ordinal=0):
        values={}
        for store_id,store in exp.state['stores'].items():
            witness=store['capability']=='log-only-v1'
            metrics={name:0.0 for name in run.STEADY_RUNTIME_METRICS}
            metrics.update(process_start_time_seconds=100.0,
                           process_cpu_seconds_total=float(ordinal),
                           process_resident_memory_bytes=float((2 if witness else 4)*1024**3),
                           rfstore_witness_peer_count=2.0 if witness else 0.0,
                           rfstore_witness_log_only_applied_entries_total=float(ordinal*10 if witness else 0))
            values[store_id]={'captured_monotonic_ns':(ordinal+1)*1_000_000_000+int(store_id),
                              'metrics':metrics}
        return {'path':f'artifacts/metrics/sample-{ordinal}','stores':values}

    def test_runtime_metrics_are_exact_and_require_one_process_window(self):
        with tempfile.TemporaryDirectory() as raw:
            exp,_=self.grouped(Path(raw),'high')
            text='\n'.join(f'{name} {index}' for index,name in enumerate(run.STEADY_RUNTIME_METRICS,1))
            parsed=run.prometheus_scalars('# help\n'+text+'\nunrelated 9\n')
            self.assertEqual(set(parsed),set(run.STEADY_RUNTIME_METRICS))
            lazy='\n'.join(f'{name} {index}' for index,name in enumerate(run.STEADY_REQUIRED_METRICS,1))
            parsed=run.prometheus_scalars(lazy)
            self.assertEqual(parsed['rfstore_witness_peer_count'],0)
            with self.assertRaisesRegex(RuntimeError,'missing'):
                run.prometheus_scalars('\n'.join(lazy.splitlines()[1:]))
            first=self.metric_snapshot(exp,0);second=self.metric_snapshot(exp,1)
            peer_counts={store_id:(2 if store['capability']=='log-only-v1' else 1)
                         for store_id,store in exp.state['stores'].items()}
            summary=run.summarize_runtime_metrics([first,second],exp.state['stores'],peer_counts)
            self.assertEqual(summary['sample_count'],2)
            self.assertEqual(summary['by_role']['witness']['store_count'],1)
            self.assertEqual(summary['by_role']['witness']['max_witness_peer_count'],2)
            self.assertEqual(summary['by_role']['witness']['counter_deltas'][
                'rfstore_witness_log_only_applied_entries_total'],10)
            self.assertEqual(summary['by_role']['witness']['total_region_peers'],2)
            self.assertAlmostEqual(summary['by_role']['witness'][
                'average_cpu_cores_per_1000_peers'],500)
            restarted=copy.deepcopy(second)
            restarted['stores']['5']['metrics']['process_start_time_seconds']=101
            with self.assertRaisesRegex(RuntimeError,'restarted'):
                run.summarize_runtime_metrics([first,restarted],exp.state['stores'])

    def rto_evidence(self):
        return {'schema_version':1,'token':'a'*24,'rows':[0,8],'complete':True,
                'elapsed_seconds':2.5,'origin':'controller trigger precedes fault',
                'probe_interval_scope':'closed-loop per-row operations',
                'summary':{
                    'read':{'max_rto_upper_bound_seconds':1.5,'max_success_gap_seconds':.2,
                            'rows_with_observed_outage':2},
                    'write':{'max_rto_upper_bound_seconds':2.0,'max_success_gap_seconds':.3,
                             'rows_with_observed_outage':2}},
                'results':{}}

    def test_steady_workload_samples_resources_and_preserves_fixed_data(self):
        with tempfile.TemporaryDirectory() as raw:
            exp,_=self.grouped(Path(raw),'high')
            exp.save('density.json',{'rows':16,'payload_bytes':128,
                                     'membership_sha256':'a'*64})
            census={'membership_sha256':'a'*64,'region_count':6,'peer_counts':{}}
            sample={'stores':{}}
            for store_id,store in exp.state['stores'].items():
                witness=store['capability']=='log-only-v1'
                data_capacity=(8 if witness else 20)*1024**3
                raft_capacity=(20 if witness else 5)*1024**3
                sample['stores'][store_id]={
                    'data_file_bytes':10,'data_allocated_bytes':20,'tikv_log_bytes':30,
                    'mounts':{
                        '/var/lib/tikv':{'capacity_bytes':data_capacity,
                            'available_bytes':data_capacity-100,'device_id':int(store_id)*2,
                            'fsid':'data-'+store_id,'fs_type':'xfs'},
                        '/var/lib/raft':{'capacity_bytes':raft_capacity,
                            'available_bytes':raft_capacity-200,'device_id':int(store_id)*2+1,
                            'fsid':'raft-'+store_id,'fs_type':'xfs'}}}
            workload=self.workload_result()
            metric_sample=self.metric_snapshot(exp)
            with mock.patch.object(exp,'census',side_effect=[census,census]) as census_call, \
                    mock.patch.object(exp,'freeze_steady_scheduling') as freeze, \
                    mock.patch.object(exp,'restore_steady_scheduling',return_value=self.scheduler_journal()) as restore, \
                    mock.patch.object(exp,'capture_volumes') as volumes, \
                    mock.patch.object(exp,'capture_pod_runtime',return_value={}), \
                    mock.patch.object(exp,'capture_metrics',return_value=metric_sample) as metrics, \
                    mock.patch.object(exp,'capture_storage',return_value=sample) as storage, \
                    mock.patch.object(exp,'run_steady_workload',return_value=workload) as runner, \
                    mock.patch.object(exp,'sql',side_effect=[[{'n':'16','payload_bytes':'128','versions':'0'}],
                                                             [{'n':'16','payload_bytes':'128','versions':'2'}]]), \
                    mock.patch.object(exp,'record'):
                result=exp.steady(1,1,2,20)
            volumes.assert_called_once();metrics.assert_called_once_with('steady-workload')
            freeze.assert_called_once_with('default');restore.assert_called_once_with()
            self.assertEqual(census_call.call_args_list,
                             [mock.call(layout_timeout=600),mock.call(layout_timeout=600)])
            storage.assert_called_once_with('steady-workload');runner.assert_called_once_with(16,1,2,20)
            self.assertEqual(result['samples'],1)
            self.assertEqual(result['runtime_metrics']['sample_count'],1)
            self.assertEqual(result['sampled_file_peaks']['1']['tikv_log_bytes'],30)
            self.assertEqual(result['sampled_mounts']['stores']['5']['mounts']['data'][
                'capacity_bytes'],8*1024**3)
            self.assertEqual(result['sampled_mounts']['stores']['5']['mounts']['raft'][
                'maximum_used_bytes'],200)
            self.assertEqual(result['data_after']['versions'],workload['writes'])
            self.assertEqual(json.loads((exp.directory/'steady.json').read_text())['workload'],workload)

            changed=copy.deepcopy(sample)
            changed['stores']['5']['mounts']['/var/lib/tikv']['capacity_bytes']+=4096
            with self.assertRaisesRegex(RuntimeError,'changed'):
                run.summarize_mount_observations([sample,changed],exp.state['stores'])

    def test_steady_workload_requires_frozen_clean_run_and_stable_membership(self):
        with tempfile.TemporaryDirectory() as raw:
            exp,_=self.grouped(Path(raw),'high')
            with mock.patch.object(exp,'census') as census,self.assertRaisesRegex(RuntimeError,'density'):
                exp.steady(1,1,2,20)
            census.assert_not_called()
            exp.save('density.json',{'rows':16,'payload_bytes':128,
                                     'membership_sha256':'a'*64})
            exp.suspended=[{'owned':'fault'}]
            with mock.patch.object(exp,'census') as census,self.assertRaisesRegex(RuntimeError,'fault journal'):
                exp.steady(1,1,2,20)
            census.assert_not_called();exp.suspended=[]
            stale={'membership_sha256':'c'*64}
            with mock.patch.object(exp,'census',return_value=stale), \
                    mock.patch.object(exp,'freeze_steady_scheduling'), \
                    mock.patch.object(exp,'restore_steady_scheduling',return_value=self.scheduler_journal()), \
                    mock.patch.object(exp,'capture_volumes') as volumes, \
                    mock.patch.object(exp,'sql',return_value=[{'n':16,'payload_bytes':128,'versions':0}]), \
                    self.assertRaisesRegex(RuntimeError,'selected density stage'):
                exp.steady(1,1,2,20)
            volumes.assert_not_called()
            first={'membership_sha256':'a'*64};after={'membership_sha256':'b'*64}
            with mock.patch.object(exp,'census',side_effect=[first,after]), \
                    mock.patch.object(exp,'freeze_steady_scheduling'), \
                    mock.patch.object(exp,'restore_steady_scheduling',return_value=self.scheduler_journal()), \
                    mock.patch.object(exp,'capture_volumes'),mock.patch.object(exp,'capture_metrics'), \
                    mock.patch.object(exp,'capture_pod_runtime',return_value={}), \
                    mock.patch.object(exp,'capture_storage',return_value={'stores':{}}), \
                    mock.patch.object(exp,'run_steady_workload',return_value=self.workload_result()), \
                    mock.patch.object(exp,'sql',return_value=[{'n':16,'payload_bytes':128,'versions':0}]) as sql, \
                    self.assertRaisesRegex(RuntimeError,'layout changed'):
                exp.steady(1,1,2,20)
            sql.assert_called_once()

    def test_named_steady_stage_uses_selected_density_without_overwrite(self):
        with tempfile.TemporaryDirectory() as raw:
            exp,_=self.grouped(Path(raw),'high')
            exp.save('density-regions-4.json',{'rows':16,'payload_bytes':128,
                                               'membership_sha256':'a'*64})
            exp.save('steady.json',{'immutable':'default'})
            census={'membership_sha256':'a'*64,'region_count':6,'peer_counts':{}}
            sample={'stores':{}}
            for store_id in exp.state['stores']:
                sample['stores'][store_id]={'data_file_bytes':10,'data_allocated_bytes':20,
                    'tikv_log_bytes':30,'mounts':{
                        '/var/lib/tikv':{'capacity_bytes':8*1024**3,'available_bytes':8*1024**3-100,
                            'device_id':int(store_id)*2,'fsid':'data-'+store_id,'fs_type':'xfs'},
                        '/var/lib/raft':{'capacity_bytes':20*1024**3,'available_bytes':20*1024**3-200,
                            'device_id':int(store_id)*2+1,'fsid':'raft-'+store_id,'fs_type':'xfs'}}}
            workload=self.workload_result(write_percent=50,reads=5,writes=5)
            workload['latency_microseconds']['read']['count']=5
            workload['latency_microseconds']['write']['count']=5
            with mock.patch.object(exp,'census',side_effect=[census,census]), \
                    mock.patch.object(exp,'freeze_steady_scheduling'), \
                    mock.patch.object(exp,'restore_steady_scheduling',return_value=self.scheduler_journal()), \
                    mock.patch.object(exp,'capture_volumes'), \
                    mock.patch.object(exp,'capture_pod_runtime',return_value={}), \
                    mock.patch.object(exp,'capture_metrics',return_value=self.metric_snapshot(exp)), \
                    mock.patch.object(exp,'capture_storage',return_value=sample), \
                    mock.patch.object(exp,'run_steady_workload',return_value=workload), \
                    mock.patch.object(exp,'sql',side_effect=[[{'n':'16','payload_bytes':'128','versions':'0'}],
                                                             [{'n':'16','payload_bytes':'128','versions':'5'}]]), \
                    mock.patch.object(exp,'record'):
                result=exp.steady(1,1,2,50,density_label='regions-4',steady_label='write50')
            self.assertEqual(json.loads((exp.directory/'steady.json').read_text()),{'immutable':'default'})
            self.assertEqual(result['density_label'],'regions-4')
            self.assertEqual(result['steady_label'],'write50')
            self.assertEqual(json.loads((exp.directory/'steady-write50.json').read_text())['workload'],workload)

    def test_steady_rejects_companion_restart_and_restores_scheduling(self):
        with tempfile.TemporaryDirectory() as raw:
            exp,_=self.grouped(Path(raw),'high')
            exp.save('density.json',{'rows':16,'payload_bytes':128,'membership_sha256':'a'*64})
            census={'membership_sha256':'a'*64}
            with mock.patch.object(exp,'census',return_value=census), \
                    mock.patch.object(exp,'freeze_steady_scheduling'), \
                    mock.patch.object(exp,'restore_steady_scheduling',return_value=self.scheduler_journal()) as restore, \
                    mock.patch.object(exp,'capture_volumes'), \
                    mock.patch.object(exp,'capture_pod_runtime',side_effect=[{'minio':{'restarts':0}},
                                                                           {'minio':{'restarts':1}}]), \
                    mock.patch.object(exp,'capture_metrics'), \
                    mock.patch.object(exp,'capture_storage',return_value={'stores':{}}), \
                    mock.patch.object(exp,'run_steady_workload',return_value=self.workload_result()), \
                    mock.patch.object(exp,'sql',return_value=[{'n':16,'payload_bytes':128,'versions':0}]), \
                    mock.patch.object(exp,'record'),self.assertRaisesRegex(RuntimeError,'Pod restarted'):
                exp.steady(1,1,2,20)
            restore.assert_called_once()
            self.assertFalse((exp.directory/'steady.json').exists())

    def test_pod_runtime_rejects_unhealthy_or_replaced_supporting_service(self):
        with tempfile.TemporaryDirectory() as raw:
            exp,_=self.grouped(Path(raw),'high')
            exp.state['pods']={'minio-0':{'uid':'pod-uid','images':{'minio':'image-digest'}}}
            pod={'metadata':{'name':'minio-0','uid':'pod-uid'},'status':{
                'phase':'Running','conditions':[{'type':'Ready','status':'True'}],
                'containerStatuses':[{'name':'minio','imageID':'image-digest',
                    'containerID':'container-1','restartCount':0,'ready':True,'state':{'running':{}}}]}}
            with mock.patch.object(exp,'kubectl',return_value=json.dumps({'items':[pod]})):
                before=exp.capture_pod_runtime()
            restarted=copy.deepcopy(pod)
            restarted['status']['containerStatuses'][0].update(containerID='container-2',restartCount=1)
            with mock.patch.object(exp,'kubectl',return_value=json.dumps({'items':[restarted]})):
                self.assertNotEqual(before,exp.capture_pod_runtime())
            for change in ('uid','ready','containers'):
                broken=copy.deepcopy(pod)
                if change=='uid':broken['metadata']['uid']='replacement-pod'
                elif change=='ready':broken['status']['conditions'][0]['status']='False'
                else:broken['status']['containerStatuses']=[]
                with self.subTest(change=change), \
                        mock.patch.object(exp,'kubectl',return_value=json.dumps({'items':[broken]})), \
                        self.assertRaises(RuntimeError):
                    exp.capture_pod_runtime()

    def test_command_preserves_terminal_error_after_warning_prefix(self):
        result=subprocess.CompletedProcess([],1,stdout='',stderr='warning\n'*1000+'OperationalError: storage unavailable')
        with mock.patch.object(run.subprocess,'run',return_value=result), \
                self.assertRaisesRegex(RuntimeError,'OperationalError: storage unavailable') as error:
            run.command(['kubectl','private-command-argument'])
        self.assertNotIn('private-command-argument',str(error.exception))
        self.assertLess(len(str(error.exception)),2100)

    def test_steady_scheduler_window_journals_freezes_drains_and_restores(self):
        with tempfile.TemporaryDirectory() as raw:
            exp,_=self.grouped(Path(raw),'high')
            original={"leader-schedule-limit":4,"region-schedule-limit":2048,
                      "hot-region-schedule-limit":4}
            frozen={key:0 for key in original}
            def config(limits):
                return {"schedule":limits}
            replies=[config(original),"The config is updated.",config(frozen),[],
                     "The config is updated.",config(original)]
            with mock.patch.object(exp,'verify_owner'),mock.patch.object(exp,'record'), \
                    mock.patch.object(exp,'pd',side_effect=replies) as pd:
                journal=exp.freeze_steady_scheduling('write50')
                self.assertEqual(journal['state'],'frozen')
                restored=exp.restore_steady_scheduling()
            self.assertEqual(restored['state'],'restored')
            self.assertEqual(restored['original'],original)
            self.assertEqual(json.loads((exp.directory/run.STEADY_SCHEDULER_JOURNAL).read_text())['state'],
                             'restored')
            self.assertEqual(pd.call_args_list,[
                mock.call('/pd/api/v1/config'),
                mock.call('/pd/api/v1/config','POST',frozen),
                mock.call('/pd/api/v1/config'),
                mock.call('/pd/api/v1/operators'),
                mock.call('/pd/api/v1/config','POST',original),
                mock.call('/pd/api/v1/config')])

    def test_recovery_freeze_also_stops_replica_and_merge_checkers(self):
        with tempfile.TemporaryDirectory() as raw:
            exp,_=self.grouped(Path(raw),'low')
            original={key:8 for key in run.RECOVERY_SCHEDULE_LIMITS}
            frozen={key:0 for key in original}
            replies=[{'schedule':original},'The config is updated.',{'schedule':frozen},[],
                     'The config is updated.',{'schedule':original}]
            with mock.patch.object(exp,'verify_owner'),mock.patch.object(exp,'record'), \
                    mock.patch.object(exp,'pd',side_effect=replies) as pd:
                exp.freeze_steady_scheduling('fault-log-recovery',freeze_recovery=True)
                restored=exp.restore_steady_scheduling()
            self.assertEqual(restored['original'],original)
            self.assertEqual(pd.call_args_list[1],mock.call('/pd/api/v1/config','POST',frozen))
            self.assertEqual(frozen['replica-schedule-limit'],0)
            self.assertEqual(frozen['merge-schedule-limit'],0)

    def test_steady_remote_result_is_source_bound_and_fail_closed(self):
        with tempfile.TemporaryDirectory() as raw:
            exp,_=self.grouped(Path(raw),'high')
            compile(run.STEADY_WORKLOAD_SCRIPT,'steady-workload.py','exec')
            result=self.workload_result()
            with mock.patch.dict(os.environ,{'WITNESS_SQL_PASSWORD':'private-password'}), \
                    mock.patch.object(exp,'remote',return_value=json.dumps(result)) as remote:
                self.assertEqual(exp.run_steady_workload(16,1,2,20)['operations'],10)
            self.assertIs(remote.call_args.args[0],run.STEADY_WORKLOAD_SCRIPT)
            self.assertEqual(remote.call_args.args[1]['host'],run.SQL_HOST)
            self.assertEqual(remote.call_args.args[1]['password'],'private-password')
            self.assertEqual(remote.call_args.kwargs['timeout'],120)
            with mock.patch.dict(os.environ,{'WITNESS_SQL_PASSWORD':''}), \
                    mock.patch.object(exp,'remote',return_value=json.dumps({**result,'seconds':300})) as remote:
                exp.run_steady_workload(16,300,2,20)
            self.assertEqual(remote.call_args.kwargs['timeout'],330)
            bad=copy.deepcopy(result);bad['latency_microseconds']['read']['count']=7
            for value in ({**result,'seed':'other'}, {**result,'operations':9}, bad,
                          {**result,'throughput_ops_per_second':float('nan')}):
                with self.subTest(value=value),mock.patch.dict(os.environ,{'WITNESS_SQL_PASSWORD':''}), \
                        mock.patch.object(exp,'remote',return_value=json.dumps(value)),self.assertRaises(RuntimeError):
                    exp.run_steady_workload(16,1,2,20)

    def test_steady_workload_script_emits_latency_summaries(self):
        class Cursor:
            rowcount=1

            def __enter__(self):
                return self

            def __exit__(self,*_):
                return False

            def execute(self,*_):
                self.rowcount=1

            def fetchone(self):
                return (0,1)

        class Connection:
            def cursor(self):
                return Cursor()

            def close(self):
                pass

        pymysql=types.ModuleType('pymysql')
        pymysql.connect=lambda **_:Connection()
        request={'host':'tc-tidb','user':'root','password':'','database':'witness_e2e_test',
                 'seed':run.STEADY_WORKLOAD_SEED,'rows':16,'seconds':1,
                 'concurrency':2,'write_percent':20}
        output=io.StringIO()
        with mock.patch.dict(sys.modules,{'pymysql':pymysql}), \
                mock.patch('sys.stdin',io.StringIO(json.dumps(request))), \
                contextlib.redirect_stdout(output):
            exec(compile(run.STEADY_WORKLOAD_SCRIPT,'steady-workload.py','exec'),{})
        result=json.loads(output.getvalue())
        self.assertEqual(result['latency_microseconds']['read']['count'],result['reads'])
        self.assertEqual(result['latency_microseconds']['write']['count'],result['writes'])
        self.assertGreater(result['latency_microseconds']['read']['p99_upper'],0)
        self.assertGreater(result['latency_microseconds']['write']['p99_upper'],0)

    def test_sql_rto_remote_result_is_target_bound_and_fail_closed(self):
        with tempfile.TemporaryDirectory() as raw:
            exp,_=self.grouped(Path(raw))
            compile(run.SQL_RTO_PROBE_SCRIPT,'sql-rto-probe.py','exec')
            token='a'*24
            operation={'attempts':3,'successes':2,'failures':1,'first_failure_seconds':.2,
                       'last_failure_seconds':.2,'recovered_seconds':1.5,'failure_open':False,
                       'success_after_stop':True,'last_success_seconds':1.5,
                       'max_success_gap_seconds':1.5,'error_types':{'OperationalError':1},
                       'outage_observed':True,'rto_upper_bound_seconds':1.5}
            result={'schema_version':1,'token':token,'rows':[0],'cancelled':False,'complete':True,
                    'elapsed_seconds':2.0,'probe_interval_scope':'closed loop','origin':'before fault',
                    'results':{'0':{'read':copy.deepcopy(operation),'write':copy.deepcopy(operation)}},
                    'summary':{kind:{'max_rto_upper_bound_seconds':1.5,
                                     'max_success_gap_seconds':1.5,
                                     'rows_with_observed_outage':1} for kind in ('read','write')}}
            with mock.patch.dict(os.environ,{'WITNESS_SQL_PASSWORD':'private-password'}), \
                    mock.patch.object(exp,'remote',return_value=json.dumps(result)) as remote:
                self.assertEqual(exp.run_sql_rto_probe([0],10,token)['complete'],True)
            self.assertIs(remote.call_args.args[0],run.SQL_RTO_PROBE_SCRIPT)
            self.assertEqual(remote.call_args.args[1]['host'],run.SQL_HOST)
            self.assertEqual(remote.call_args.kwargs['timeout'],70)
            bad=copy.deepcopy(result);bad['results']['0']['write']['rto_upper_bound_seconds']=2
            for value in ({**result,'token':'b'*24}, {**result,'complete':False}, bad):
                with self.subTest(value=value),mock.patch.dict(os.environ,{'WITNESS_SQL_PASSWORD':''}), \
                        mock.patch.object(exp,'remote',return_value=json.dumps(value)),self.assertRaises(RuntimeError):
                    exp.run_sql_rto_probe([0],10,token)

    def test_high_density_blocks_every_fault_path_before_side_effects(self):
        with tempfile.TemporaryDirectory() as raw:
            exp,_=self.grouped(Path(raw),'high')
            for action in [lambda:exp.isolate(1),lambda:exp.suspend('pod-1','tikv','tikv-server'),
                           lambda:exp.restart_witness(),lambda:exp.recovery(snapshot=False,pd_down=True),
                           lambda:exp.node_fault(1,pd_down=True,timeout=10)]:
                with mock.patch.object(exp,'kubectl') as kubectl,mock.patch.object(exp,'sql') as sql,mock.patch.object(exp,'pd') as pd,self.assertRaisesRegex(RuntimeError,'high-density'):
                    action()
                kubectl.assert_not_called();sql.assert_not_called();pd.assert_not_called()

    def test_low_density_faults_require_calibrated_n_minus_one_capacity(self):
        with tempfile.TemporaryDirectory() as raw:
            exp,_=self.grouped(Path(raw))
            for limit,regions,passes in [(None,1,False),(10,11,False),(10,10,True)]:
                exp.identity['full_region_limit']=limit
                census={'region_count':regions,'peer_counts':{'1':regions,'3':regions,'5':regions}}
                with self.subTest(limit=limit,regions=regions),mock.patch.object(exp,'census',return_value=census):
                    if passes:self.assertEqual(exp.fault_preflight(),census)
                    else:
                        with self.assertRaises(RuntimeError):exp.fault_preflight()
            exp.identity['full_region_limit']=10
            exp.identity['full_region_calibration_sha256']=None
            with mock.patch.object(exp,'census') as census, \
                    self.assertRaisesRegex(RuntimeError,'bound bracketed calibration'):
                exp.fault_preflight()
            census.assert_not_called()

    def test_fault_preflight_rejects_unresolved_journal_before_cluster_access(self):
        for field, value in (("suspended", [{"pod": "owned-but-unrestored"}]),
                             ("policies", ["owned-but-unremoved"])):
            with self.subTest(field=field), tempfile.TemporaryDirectory() as raw:
                exp,_=self.grouped(Path(raw))
                setattr(exp, field, value)
                with mock.patch.object(exp,'census') as census, \
                        mock.patch.object(exp,'sql') as sql, \
                        mock.patch.object(exp,'kubectl') as kubectl, \
                        mock.patch.object(exp,'pd') as pd, \
                        self.assertRaisesRegex(RuntimeError,'unresolved fault journal'):
                    exp.node_fault(1,pd_down=False,timeout=10)
                census.assert_not_called();sql.assert_not_called();kubectl.assert_not_called();pd.assert_not_called()

    def test_fault_preflight_rejects_an_unresolved_steady_workload(self):
        with tempfile.TemporaryDirectory() as raw:
            exp, _ = self.grouped(Path(raw))
            exp.save('steady-intent-active.json', {'schema_version': 1})
            with mock.patch.object(exp, 'census') as census, \
                    self.assertRaisesRegex(RuntimeError, 'unresolved steady window'):
                exp.fault_preflight()
            census.assert_not_called()

    def test_frozen_fault_result_rejects_before_cluster_access(self):
        with tempfile.TemporaryDirectory() as raw:
            exp,_=self.grouped(Path(raw))
            (exp.directory/'node-fault-live-pd.json').write_text('{}')
            with mock.patch.object(exp,'fault_preflight') as preflight, \
                    mock.patch.object(exp,'sql') as sql, \
                    self.assertRaisesRegex(RuntimeError,'already frozen'):
                exp.node_fault(1,pd_down=False,timeout=10)
            preflight.assert_not_called();sql.assert_not_called()

    def test_all_region_node_fault_records_protocol_and_targeted_sql_rto(self):
        with tempfile.TemporaryDirectory() as raw:
            exp,regions=self.grouped(Path(raw))
            # The other Full can serve the applied prefix from its own earlier
            # checkpoint and memtables; it need not flush at this peer's index.
            before={'region_count':2,'membership_sha256':'membership','regions':regions,'watermarks':{rid:[{'commit_index':100,'data_persisted_log_index':99,'is_witness':False}] for rid in [100,101]}}
            handle={'owned':'probe'}
            with mock.patch.object(exp,'fault_preflight',return_value=before),mock.patch.object(exp,'sql',return_value=[{'value':'canary'}]),mock.patch.object(exp,'capture_metrics'),mock.patch.object(exp,'capture_storage'),mock.patch.object(exp,'fault_probe_rows',return_value={100:0,101:8}),mock.patch.object(exp,'start_sql_rto_probe',return_value=handle),mock.patch.object(exp,'trigger_sql_rto_probe') as trigger,mock.patch.object(exp,'finish_sql_rto_probe',return_value=self.rto_evidence()) as finish,mock.patch.object(exp,'cancel_sql_rto_probe') as cancel,mock.patch.object(exp,'isolate'),mock.patch.object(exp,'suspend'),mock.patch.object(exp,'restore_faults') as restore,mock.patch.object(exp,'record'),mock.patch.object(exp,'remote',side_effect=lambda script,value:self.batch(value)),mock.patch.object(exp,'region_inventory',return_value=regions),mock.patch.object(exp,'census'):
                exp.node_fault(1,pd_down=False,timeout=10)
            restore.assert_called_once()
            trigger.assert_called_once_with(handle);finish.assert_called_once_with(handle);cancel.assert_not_called()
            result=json.loads((exp.directory/'node-fault-live-pd.json').read_text())
            self.assertEqual(sorted(result['protocol_full_ready']),['100','101'])
            self.assertEqual(result['not_recovered'],[])
            self.assertEqual(result['read_write_rto']['summary']['write']['max_rto_upper_bound_seconds'],2.0)
            self.assertIsNone(result['read_write_rto_blocker'])
            evidence=json.loads((exp.directory/'sql-rto-live-pd.json').read_text())
            self.assertEqual(evidence['targets'],{'100':0,'101':8})

    def test_live_pd_replacement_accounts_for_every_affected_region(self):
        with tempfile.TemporaryDirectory() as raw:
            exp,regions=self.grouped(Path(raw))
            before={'region_count':2,'membership_sha256':'membership','regions':regions,'watermarks':{rid:[{'commit_index':100,'data_persisted_log_index':99,'is_witness':False}] for rid in [100,101]}}
            replacement=copy.deepcopy(regions)
            for region in replacement:
                region['peers'][0].update(store_id=2,id=region['peers'][0]['id']+100000)
            with mock.patch.object(exp,'fault_preflight',return_value=before),mock.patch.object(exp,'sql',return_value=[]),mock.patch.object(exp,'capture_metrics'),mock.patch.object(exp,'capture_storage'),mock.patch.object(exp,'fault_probe_rows',return_value={100:0,101:8}),mock.patch.object(exp,'start_sql_rto_probe',return_value={'owned':'probe'}),mock.patch.object(exp,'trigger_sql_rto_probe'),mock.patch.object(exp,'finish_sql_rto_probe',return_value=self.rto_evidence()),mock.patch.object(exp,'isolate'),mock.patch.object(exp,'suspend'),mock.patch.object(exp,'restore_faults'),mock.patch.object(exp,'record'),mock.patch.object(exp,'remote',side_effect=lambda script,value:self.batch(value)),mock.patch.object(exp,'region_inventory',return_value=replacement),mock.patch.object(exp,'census'):
                exp.node_fault(1,pd_down=False,timeout=10,replace_full=True)
            proof=json.loads((exp.directory/'node-fault-live-pd.json').read_text())
            self.assertTrue(proof['replacement_requested'])
            self.assertEqual(sorted(proof['replacement_full_ready']),['100','101'])
            self.assertEqual(proof['not_replaced'],[])

    @contextlib.contextmanager
    def native_node_fault_case(self, directory):
        exp, regions = self.grouped(directory)
        exp.state['pd_pods'] = ['tc-pd-0']
        before = {'region_count': 2, 'membership_sha256': 'membership', 'regions': regions,
                  'watermarks': {rid: [{'commit_index': 100, 'data_persisted_log_index': 80,
                                       'is_witness': False}] for rid in [100, 101]}}
        events = []
        stopped = [False]
        probes = {}

        def prepare(region_id, **kwargs):
            self.assertFalse(stopped[0])
            self.assertEqual(kwargs['region']['id'], region_id)
            self.assertEqual(kwargs['table'], run.DENSITY_TABLE)
            self.assertEqual(kwargs['anchor_table'], 'probe')
            self.assertEqual(kwargs['anchor_row'], 1)
            events.append(('prepare', region_id))

        def commit(region_id, **kwargs):
            self.assertTrue(stopped[0], 'native writes must run before restoring Full/PD')
            self.assertEqual(kwargs['failed_store'], 1)
            self.assertGreater(kwargs['timeout'], 0)
            self.assertLessEqual(kwargs['timeout'], 10)
            events.append(('commit-read', region_id))
            return {'region_id': region_id, 'pd_down': True, 'value_sha256': 'c' * 64}

        def cleanup(region_id):
            self.assertFalse(stopped[0], 'restore processes before touching SQL cleanup')
            events.append(('cleanup', region_id))

        for region_id in [100, 101]:
            probe = mock.Mock(spec=run.NativeWriteProbe)
            probe.plan = {'label': 'node-pd-down-r' + str(region_id)}
            probe.journal_name = 'native-write-' + probe.plan['label'] + '-journal.json'
            probe.prepare.side_effect = lambda rid=region_id, **kwargs: prepare(rid, **kwargs)
            probe.commit_and_read.side_effect = lambda rid=region_id, **kwargs: commit(rid, **kwargs)
            probe.cleanup.side_effect = lambda rid=region_id: cleanup(rid)
            probes[region_id] = probe

        def sql(text):
            self.assertFalse(stopped[0], 'no SQL/TSO during PD outage')
            events.append(('sql', text))
            return [{'value': 'canary'}]

        def suspend(pod, *args):
            events.append(('suspend', pod))
            if pod == 'tc-pd-0':
                stopped[0] = True

        def restore():
            events.append(('restore', None))
            stopped[0] = False

        patches = {
            'fault_preflight': {'return_value': before}, 'sql': {'side_effect': sql},
            'fault_probe_rows': {'return_value': {100: 0, 101: 8}},
            'native_write_probe': {'side_effect': lambda label: probes[int(label.removeprefix('node-pd-down-r'))]},
            'freeze_steady_scheduling': {}, 'restore_steady_scheduling': {},
            'capture_metrics': {}, 'capture_storage': {}, 'isolate': {},
            'suspend': {'side_effect': suspend}, 'restore_faults': {'side_effect': restore},
            'pd': {'side_effect': RuntimeError('PD unavailable')}, 'record': {},
            'remote': {'side_effect': lambda script, value: self.batch(value)},
            'region_inventory': {'return_value': regions}, 'census': {},
        }
        with contextlib.ExitStack() as stack:
            handles = {name: stack.enter_context(mock.patch.object(exp, name, **kwargs))
                       for name, kwargs in patches.items()}
            yield exp, before, probes, events, handles
        self.assertFalse(stopped[0])

    def test_pd_down_verifies_native_write_on_every_affected_application_region(self):
        with tempfile.TemporaryDirectory() as raw, self.native_node_fault_case(Path(raw)) as case:
            exp, _, probes, events, handles = case
            exp.node_fault(1, pd_down=True, timeout=10)
            proof = json.loads((exp.directory / 'node-fault-pd-down.json').read_text())
            self.assertIsNone(proof['read_write_rto'])
            self.assertIn('TSO', proof['read_write_rto_blocker'])
            self.assertTrue(proof['fault_started'])
            self.assertTrue(proof['cleanup_verified'])
            self.assertEqual(proof['native_read_write']['not_verified'], [])
            self.assertEqual(sorted(proof['native_read_write']['verified']), ['100', '101'])
            verification = json.loads((exp.directory / proof['post_restore_verification_artifact']).read_text())
            self.assertTrue(verification['verified'])
            handles['freeze_steady_scheduling'].assert_called_once_with('fault-node-pd-down', freeze_recovery=True)
            handles['restore_steady_scheduling'].assert_called_once()
            for rid, probe in probes.items():
                probe.validate_commit_window.assert_called_once_with(10)
                self.assertLess(events.index(('prepare', rid)), events.index(('suspend', 'pod-1')))
                self.assertLess(events.index(('commit-read', rid)), events.index(('restore', None)))
                self.assertLess(events.index(('restore', None)), events.index(('cleanup', rid)))

    def test_pd_down_full_readiness_uses_applied_prefix_with_its_own_checkpoint(self):
        with tempfile.TemporaryDirectory() as raw, self.native_node_fault_case(Path(raw)) as case:
            exp, before, _, _, _ = case
            for values in before['watermarks'].values():
                values[0]['data_persisted_log_index'] = 99
            exp.node_fault(1, pd_down=True, timeout=10)
            proof = json.loads((exp.directory / 'node-fault-pd-down.json').read_text())
            self.assertEqual(proof['not_recovered'], [])
            self.assertEqual(proof['native_read_write']['not_verified'], [])
            self.assertEqual(proof['observed_max_data_persisted_before_fault'], {'100': 99, '101': 99})

    def test_pd_down_waits_for_full_data_and_durable_applied_prefix_before_native_write(self):
        for incomplete in ({'applied_index': 99}, {'applied_index': None}, {'persisted_index': 99},
                           {'initialized': False}, {'applying_snapshot': True}, {'has_data_shard': False}):
            with self.subTest(incomplete=incomplete), tempfile.TemporaryDirectory() as raw, \
                    self.native_node_fault_case(Path(raw)) as case:
                exp, _, _, _, handles = case
                rounds = []

                def sample(script, payload):
                    values = json.loads(self.batch(payload))
                    if not rounds:
                        for value in values:
                            if not value['state']['is_witness']:
                                value['state'].update(incomplete)
                    rounds.append(values)
                    return json.dumps(values)

                handles['remote'].side_effect = sample
                with mock.patch.object(run.time, 'sleep'):
                    exp.node_fault(1, pd_down=True, timeout=10)
                self.assertGreaterEqual(len(rounds), 2)
                proof = json.loads((exp.directory / 'node-fault-pd-down.json').read_text())
                self.assertEqual(proof['native_read_write']['not_verified'], [])

    def test_native_prepare_failure_restores_every_partly_prepared_transaction(self):
        with tempfile.TemporaryDirectory() as raw, self.native_node_fault_case(Path(raw)) as case:
            exp, _, probes, events, handles = case
            probes[101].prepare.side_effect = RuntimeError('uncertain second prewrite')
            with self.assertRaisesRegex(RuntimeError, 'uncertain second prewrite'):
                exp.node_fault(1, pd_down=True, timeout=10)
            handles['isolate'].assert_not_called()
            handles['suspend'].assert_not_called()
            for probe in probes.values():
                probe.cleanup.assert_called_once()
            handles['restore_steady_scheduling'].assert_called_once()
            proof = json.loads((exp.directory / 'node-fault-pd-down.json').read_text())
            self.assertFalse(proof['fault_started'])
            self.assertTrue(proof['cleanup_verified'])

    def test_group_native_commit_failure_restores_faults_and_cleans_all_rows(self):
        with tempfile.TemporaryDirectory() as raw, self.native_node_fault_case(Path(raw)) as case:
            exp, _, probes, events, handles = case
            probes[101].commit_and_read.side_effect = RuntimeError('second Region cannot commit')
            with self.assertRaisesRegex(RuntimeError, 'cannot commit'):
                exp.node_fault(1, pd_down=True, timeout=10)
            for probe in probes.values():
                probe.cleanup.assert_called_once()
            proof = json.loads((exp.directory / 'node-fault-pd-down.json').read_text())
            self.assertEqual(proof['native_read_write']['not_verified'], [101])
            self.assertEqual(sorted(proof['native_read_write']['verified']), ['100'])
            self.assertIn('cannot commit', proof['failure'])
            self.assertTrue(proof['cleanup_verified'])

    def test_native_cleanup_failure_does_not_skip_other_rows_or_schedule_restore(self):
        with tempfile.TemporaryDirectory() as raw, self.native_node_fault_case(Path(raw)) as case:
            exp, _, probes, events, handles = case
            probes[100].cleanup.side_effect = RuntimeError('first row cleanup unavailable')
            with self.assertRaisesRegex(RuntimeError, 'first row cleanup unavailable'):
                exp.node_fault(1, pd_down=True, timeout=10)
            probes[101].cleanup.assert_called_once()
            handles['restore_steady_scheduling'].assert_called_once()
            proof = json.loads((exp.directory / 'node-fault-pd-down.json').read_text())
            self.assertFalse(proof['cleanup_verified'])
            self.assertIn('first row cleanup unavailable', proof['cleanup_failure'])

    def test_pd_down_fault_requires_the_entire_acknowledged_density_checksum_after_cleanup(self):
        with tempfile.TemporaryDirectory() as raw, self.native_node_fault_case(Path(raw)) as case:
            exp, _, probes, events, handles = case
            sql = handles['sql'].side_effect
            checksums = [0]

            def changed_checksum(statement):
                result = sql(statement)
                if 'SUM(CRC32(v))' in statement:
                    checksums[0] += 1
                    return [{'checksum': checksums[0]}]
                return result

            handles['sql'].side_effect = changed_checksum
            with self.assertRaisesRegex(RuntimeError, 'density-table data changed'):
                exp.node_fault(1, pd_down=True, timeout=10)
            self.assertFalse((exp.directory / 'node-fault-pd-down-post-restore.json').exists())
            for probe in probes.values():
                probe.cleanup.assert_called_once()

    def test_native_membership_change_or_expiring_lock_rejects_before_full_fault(self):
        for reason in ['membership', 'lock']:
            with self.subTest(reason=reason), tempfile.TemporaryDirectory() as raw, \
                    self.native_node_fault_case(Path(raw)) as case:
                exp, before, probes, events, handles = case
                if reason == 'membership':
                    changed = {**before, 'membership_sha256': 'changed'}
                    handles['fault_preflight'].side_effect = [before, before, changed]
                else:
                    probes[100].validate_commit_window.side_effect = RuntimeError('insufficient lock lifetime')
                with self.assertRaises(RuntimeError):
                    exp.node_fault(1, pd_down=True, timeout=10)
                handles['isolate'].assert_not_called()
                handles['suspend'].assert_not_called()
                for probe in probes.values():
                    probe.cleanup.assert_called_once()

    def test_native_prewrite_advances_the_required_protocol_commit_boundary(self):
        with tempfile.TemporaryDirectory() as raw, self.native_node_fault_case(Path(raw)) as case:
            exp, before, probes, events, handles = case
            prepared = copy.deepcopy(before)
            for values in prepared['watermarks'].values():
                values[0]['commit_index'] = 110
            handles['fault_preflight'].side_effect = [before, before, prepared]
            samples = [0]

            def remote(script, value):
                samples[0] += 1
                reply = json.loads(self.batch(value))
                if samples[0] > 1:
                    for item in reply:
                        state = item['state']
                        state.update(last_index=110, commit_index=110, persisted_index=110)
                        if state['is_witness']:
                            state['control_applied_index'] = 110
                        else:
                            state['applied_index'] = 110
                return json.dumps(reply)

            handles['remote'].side_effect = remote
            with mock.patch.object(run.time, 'sleep'):
                exp.node_fault(1, pd_down=True, timeout=10)
            self.assertGreaterEqual(samples[0], 2)
            proof = json.loads((exp.directory / 'node-fault-pd-down.json').read_text())
            self.assertEqual(proof['expected_commit_before_fault'], {'100': 110, '101': 110})

    def test_all_native_regions_share_one_fault_deadline(self):
        with tempfile.TemporaryDirectory() as raw, self.native_node_fault_case(Path(raw)) as case:
            exp, _, probes, events, handles = case
            elapsed = [0]

            def commit(region_id, **kwargs):
                self.assertEqual(kwargs['timeout'], 10 if region_id == 100 else 4)
                elapsed[0] += 6
                return {'region_id': region_id, 'pd_down': True}

            for rid, probe in probes.items():
                probe.commit_and_read.side_effect = lambda region_id=rid, **kwargs: commit(region_id, **kwargs)
            with mock.patch.object(run.time, 'monotonic', side_effect=lambda: elapsed[0]), \
                    self.assertRaisesRegex(RuntimeError, 'shared node-fault deadline'):
                exp.node_fault(1, pd_down=True, timeout=10)
            proof = json.loads((exp.directory / 'node-fault-pd-down.json').read_text())
            self.assertEqual(proof['native_read_write']['not_verified'], [101])
            for probe in probes.values():
                probe.cleanup.assert_called_once()

    def test_pd_down_deadline_must_fit_the_prepared_transaction_window(self):
        with tempfile.TemporaryDirectory() as raw:
            exp, _ = self.grouped(Path(raw))
            with mock.patch.object(exp, 'fault_preflight') as preflight, \
                    self.assertRaisesRegex(ValueError, '1..600'):
                exp.node_fault(1, pd_down=True, timeout=601)
            preflight.assert_not_called()

    def test_fault_result_journal_failure_still_restores_exact_owned_faults(self):
        with tempfile.TemporaryDirectory() as raw:
            exp,regions=self.grouped(Path(raw))
            before={'region_count':2,'membership_sha256':'membership','regions':regions,'watermarks':{rid:[{'commit_index':100,'data_persisted_log_index':80,'is_witness':False}] for rid in [100,101]}}
            def save(name,value):
                if name=='node-fault-live-pd.json':raise OSError('controller disk full')
            handle={'owned':'probe'}
            with mock.patch.object(exp,'fault_preflight',return_value=before),mock.patch.object(exp,'sql',return_value=[]),mock.patch.object(exp,'capture_metrics'),mock.patch.object(exp,'capture_storage'),mock.patch.object(exp,'fault_probe_rows',return_value={100:0,101:8}),mock.patch.object(exp,'start_sql_rto_probe',return_value=handle),mock.patch.object(exp,'trigger_sql_rto_probe'),mock.patch.object(exp,'cancel_sql_rto_probe') as cancel,mock.patch.object(exp,'isolate',side_effect=RuntimeError('uncertain isolation')),mock.patch.object(exp,'save',side_effect=save),mock.patch.object(exp,'restore_faults') as restore,self.assertRaises(OSError):
                exp.node_fault(1,pd_down=False,timeout=10)
            restore.assert_called_once()
            cancel.assert_called_once_with(handle)

    def test_shared_w_restarts_once_for_all_regions(self):
        with tempfile.TemporaryDirectory() as raw:
            exp,regions=self.grouped(Path(raw))
            watermarks={rid:[{'store_id':5,'is_witness':True,'control_applied_index':100}] for rid in [100,101]}
            proof={'regions':regions,'watermarks':watermarks}
            with mock.patch.object(exp,'fault_preflight',return_value=proof),mock.patch.object(exp,'census',return_value=proof),mock.patch.object(exp,'kubectl',return_value='') as kubectl,mock.patch.object(exp,'record'):
                exp.restart_witness()
            self.assertEqual(sum(call.args[0][:2]==['delete','pod'] for call in kubectl.call_args_list),1)

    def test_all_full_and_witness_devices_require_proven_separation(self):
        for capability in ['full-v1','log-only-v1']:
            for raft_device,filesystem,expected in [(7,'xfs',False),(8,'overlayfs',None),(None,'xfs',None)]:
                with self.subTest(capability=capability,raft_device=raft_device,filesystem=filesystem),tempfile.TemporaryDirectory() as raw:
                    exp,_=self.grouped(Path(raw));exp.state['stores']={'5':{**exp.state['stores']['5'],'capability':capability}}
                    text=f'DEVICE 7 /var/lib/tikv\nSTATFS block_size=4096 blocks=100 free=90 available=80 fsid=1 fs_type=xfs path=/var/lib/tikv\n'
                    if raft_device is not None:text+=f'DEVICE {raft_device} /var/lib/raft\nSTATFS block_size=4096 blocks=100 free=90 available=80 fsid=2 fs_type={filesystem} path=/var/lib/raft\n'
                    with mock.patch.object(exp,'kubectl',return_value=text),mock.patch.object(exp,'http',return_value={}),self.assertRaisesRegex(RuntimeError,'separation'):
                        exp.capture_storage('discovery')
                    proof=json.loads(next((exp.directory/'artifacts'/'storage').glob('*/identity.json')).read_text())
                    self.assertEqual(proof['file_totals']['5']['separation_verified'],expected)

    def test_data_file_samples_separate_request_capacity_and_log_bytes(self):
        with tempfile.TemporaryDirectory() as raw:
            exp,_=self.grouped(Path(raw));exp.state['stores']={'5':exp.state['stores']['5']}
            files='DEVICE 7 /var/lib/tikv\nSTATFS block_size=4096 blocks=2097152 free=100 available=90 fsid=1 fs_type=xfs path=/var/lib/tikv\nDEVICE 8 /var/lib/raft\nSTATFS block_size=4096 blocks=5242880 free=100 available=90 fsid=2 fs_type=xfs path=/var/lib/raft\n123 /var/lib/tikv\nFILE 7 100 1 /var/lib/tikv/log/tikv.log\nFILE 7 200 2 /var/lib/tikv/meta\n'
            with mock.patch.object(exp,'kubectl',return_value=files) as kubectl,mock.patch.object(exp,'http',return_value={'log':{'file':{'filename':'/var/lib/tikv/log/tikv.log','max-size':100,'max-backups':3}}}):
                result=exp.capture_storage('steady')
            command=kubectl.call_args.args[0]
            self.assertEqual(command[5:7],['bash','-ec'])
            self.assertIn(run.DATA_FILE_INVENTORY_SCRIPT,command[7])
            self.assertNotIn('find ',command[7])
            total=result['stores']['5']
            self.assertEqual(total['data_file_bytes'],300)
            self.assertEqual(total['data_allocated_bytes'],1536)
            self.assertEqual(total['tikv_log_bytes'],100)
            self.assertEqual(total['effective_log_file']['max-backups'],3)
            self.assertEqual(total['mounts']['/var/lib/tikv']['capacity_bytes'],8*1024**3)
            self.assertEqual(total['du_bytes'],123*1024)
            self.assertEqual(total['quota_enforcement'],'unverified')
            self.assertTrue(total['separation_verified'])
            with mock.patch.object(exp,'kubectl',return_value=json.dumps({'items':[{'metadata':{'name':'data-w'},'spec':{'storageClassName':'local-path','resources':{'requests':{'storage':'5Gi'}}},'status':{'capacity':{'storage':'5Gi'}}}]})):
                catalog=exp.capture_volumes()
            self.assertEqual(catalog['pvcs'][0]['requested'],'5Gi')
            self.assertIn('unverified',catalog['capacity_enforcement'])

    def test_data_inventory_survives_file_gc_and_preserves_real_errors(self):
        with tempfile.TemporaryDirectory() as raw:
            root=Path(raw);stable=root/'stable';victim=root/'racing.tmp'
            stable.write_bytes(b'kept');victim.write_bytes(b'removed')
            lstat=os.lstat;removed=[]

            def stat_after_gc(path):
                if path==str(victim):
                    victim.unlink();removed.append(path)
                return lstat(path)

            output=io.StringIO()
            with mock.patch.object(sys,'argv',['inventory',str(root)]), \
                    mock.patch.object(os,'lstat',side_effect=stat_after_gc), \
                    contextlib.redirect_stdout(output):
                exec(run.DATA_FILE_INVENTORY_SCRIPT,{})
            self.assertEqual(removed,[str(victim)])
            files=[line for line in output.getvalue().splitlines() if line.startswith('FILE ')]
            self.assertEqual(len(files),1)
            self.assertTrue(files[0].endswith(str(stable)))

            def denied(path):
                if path==str(stable):raise PermissionError('unreadable data file')
                return lstat(path)

            with mock.patch.object(sys,'argv',['inventory',str(root)]), \
                    mock.patch.object(os,'lstat',side_effect=denied), \
                    self.assertRaises(PermissionError),contextlib.redirect_stdout(io.StringIO()):
                exec(run.DATA_FILE_INVENTORY_SCRIPT,{})
            with mock.patch.object(sys,'argv',['inventory',str(root/'missing')]), \
                    self.assertRaises(FileNotFoundError):
                exec(run.DATA_FILE_INVENTORY_SCRIPT,{})

    def test_data_inventory_counts_hardlinks_once_without_following_symlinks(self):
        with tempfile.TemporaryDirectory() as raw:
            root=Path(raw)/'data';root.mkdir()
            original=root/'original';original.write_bytes(b'payload')
            os.link(original,root/'alias')
            outside=Path(raw)/'outside';outside.write_bytes(b'outside'*1024)
            (root/'link').symlink_to(outside)
            output=io.StringIO()
            with mock.patch.object(sys,'argv',['inventory',str(root)]), \
                    contextlib.redirect_stdout(output):
                exec(run.DATA_FILE_INVENTORY_SCRIPT,{})
            lines=output.getvalue().splitlines()
            files=[line for line in lines if line.startswith('FILE ')]
            self.assertEqual(len(files),1)
            self.assertEqual(int(files[0].split(' ',4)[2]),len(b'payload'))
            blocks=sum(os.lstat(path).st_blocks for path in (root,original,root/'link'))
            self.assertEqual(lines[-1],f'{(blocks*512+1023)//1024} {root}')

    def test_node_hardware_binds_store_roles_and_degrades_without_node_rbac(self):
        with tempfile.TemporaryDirectory() as raw:
            exp,_=self.grouped(Path(raw))
            exp.state['pods']={store['pod']:{'node':'node-'+store_id}
                               for store_id,store in exp.state['stores'].items()}

            def node_result(arguments):
                name=arguments[2]
                witness=name=='node-5'
                instance_type='log.small' if witness else 'full.large'
                cpu='4' if witness else '8';memory='8Gi' if witness else '16Gi'
                return json.dumps({'metadata':{'uid':'uid-'+name,'labels':{
                    'node.kubernetes.io/instance-type':instance_type,
                    'witness-e2e-size':'log' if witness else 'full',
                    'topology.kubernetes.io/region':'cn-test-1'}},
                    'spec':{'providerID':'ksyun://'+name},
                    'status':{'capacity':{'cpu':cpu,'memory':memory,'pods':'110'},
                              'allocatable':{'cpu':cpu,'memory':memory,'pods':'100'}}})

            with mock.patch.object(exp,'kubectl',side_effect=node_result):
                result=exp.capture_node_hardware()
            self.assertEqual(result['status'],'complete')
            self.assertEqual(result['instance_type_status'],'available')
            self.assertEqual(result['selector_status'],'not-requested')
            self.assertEqual(result['bindings']['node-5']['roles'],['witness'])
            self.assertEqual(result['nodes']['node-5']['capacity']['memory'],'8Gi')
            self.assertRegex(result['nodes']['node-5']['provider_id_sha256'],r'^[0-9a-f]{64}$')

            with mock.patch.object(exp,'kubectl',side_effect=RuntimeError('forbidden')):
                unavailable=exp.capture_node_hardware()
            self.assertEqual(unavailable['status'],'incomplete')
            self.assertEqual(unavailable['instance_type_status'],'unavailable')
            self.assertEqual(unavailable['selector_status'],'not-requested')

            exp.identity['node_selection']={
                'full':{'witness-e2e-size':'full'},
                'witness':{'witness-e2e-size':'log'}}
            with mock.patch.object(exp,'kubectl',side_effect=node_result):
                selected=exp.capture_node_hardware()
            self.assertEqual(selected['selector_status'],'verified')
            self.assertTrue(all(node['selector_match'] for node in selected['nodes'].values()))

            def wrong_node_result(arguments):
                value=json.loads(node_result(arguments))
                value['metadata']['labels']['witness-e2e-size']='full'
                return json.dumps(value)

            with mock.patch.object(exp,'kubectl',side_effect=wrong_node_result), \
                    self.assertRaisesRegex(RuntimeError,'frozen node selectors'):
                exp.capture_node_hardware()


class ComparisonTests(unittest.TestCase):
    def create_arm(self, root, run_id, shape_name):
        directory = root / run_id
        args = config(root)
        args.run_id = run_id
        args.shape = shape_name
        args.density_mode = 'high'
        args.full_region_limit = None
        args.slo_policy = write_slo_policy(root)
        args.full_node_selector=['node.kubernetes.io/instance-type=full.large']
        args.witness_node_selector=(['node.kubernetes.io/instance-type=log.small']
                                    if run.shape(shape_name)['witness'] else [])
        args.output = directory
        with mock.patch.dict(os.environ, {'WITNESS_S3_KEY_ID':'fixture-key',
                                          'WITNESS_S3_SECRET_KEY':'fixture-secret'}):
            manifest,identity=render.render(args)
        directory.mkdir()
        for name,value in [('identity.json',identity),('testbed.json',manifest)]:
            (directory/name).write_text(json.dumps(value))

        profile=run.shape(shape_name)
        groups=[]
        for group,count,capability in [('A',profile['group_size'],'full-v1'),
                                       ('B',profile['group_size'],'full-v1'),
                                       ('W' if profile['witness'] else 'C',
                                        1 if profile['witness'] else profile['group_size'],
                                        'log-only-v1' if profile['witness'] else 'full-v1')]:
            groups.extend((group,capability) for _ in range(count))
        stores={}
        pods={}
        peer_counts={}
        peaks={}
        storage_stores={}
        mounts={}
        pvcs=[]
        by_group={}
        node_hardware={'schema_version':1,'at':'2026-10-27T00:00:00+00:00',
                       'status':'complete','instance_type_status':'available',
                       'selector_status':'verified',
                       'requested_selectors':identity['node_selection'],
                       'nodes':{},'bindings':{},
                       'scope':'Kubernetes node labels/capacity and provider identity; not a price or tenancy guarantee'}
        for index,(group,capability) in enumerate(groups,1):
            store_id=str(index);pod='tikv-'+store_id;node_name='node-'+store_id
            role='witness' if capability=='log-only-v1' else 'full'
            request=identity['store_resources'][role]
            stores[store_id]={'pod':pod,'capability':capability,'group':group,
                              'resources':{'requests':dict(request),'limits':dict(request)}}
            pods[pod]={'node':node_name,
                       'images':{'tikv':'docker-pullable://tikv@sha256:'+'e'*64}}
            instance_type='log.small' if role=='witness' else 'full.large'
            cpu='4' if role=='witness' else '8'
            memory='8Gi' if role=='witness' else '16Gi'
            node_hardware['bindings'][node_name]={'store_ids':[store_id],
                                                  'roles':[role],'groups':[group]}
            node_hardware['nodes'][node_name]={
                'uid':'uid-'+node_name,'instance_type':instance_type,
                'instance_type_labels':{'node.kubernetes.io/instance-type':instance_type},
                'topology':{'topology.kubernetes.io/region':'cn-test-1'},
                'capacity':{'cpu':cpu,'memory':memory,'ephemeral-storage':'100Gi','pods':'110'},
                'allocatable':{'cpu':cpu,'memory':memory,'ephemeral-storage':'90Gi','pods':'100'},
                'provider_scheme':'ksyun',
                'provider_id_sha256':hashlib.sha256(node_name.encode()).hexdigest(),
                'requested_selector':identity['node_selection'][role],
                'selected_labels':{'node.kubernetes.io/instance-type':instance_type},
                'selector_match':True}
            count=6 if capability=='log-only-v1' else 3
            peer_counts[store_id]=count
            by_group.setdefault(group,[]).append(count)
            peaks[store_id]={'data_file_bytes':10 if capability=='log-only-v1' else 100,
                              'data_allocated_bytes':20 if capability=='log-only-v1' else 200,
                              'tikv_log_bytes':5}
            data_capacity=(8 if capability=='log-only-v1' else 20)*1024**3
            raft_capacity=(20 if capability=='log-only-v1' else 5)*1024**3
            storage_stores[store_id]={'mounts':{
                '/var/lib/tikv':{'capacity_bytes':data_capacity,
                    'available_bytes':data_capacity-100,'device_id':index*2,
                    'fsid':'data-'+store_id,'fs_type':'xfs'},
                '/var/lib/raft':{'capacity_bytes':raft_capacity,
                    'available_bytes':raft_capacity-200,'device_id':index*2+1,
                    'fsid':'raft-'+store_id,'fs_type':'xfs'}}}
            data_claim='data-'+store_id;raft_claim='raft-'+store_id
            mounts[store_id]={'pod':pod,'claims':{'/var/lib/tikv':data_claim,
                                                  '/var/lib/raft':raft_claim}}
            data_size='5Gi' if capability=='log-only-v1' else '20Gi'
            raft_size='20Gi' if capability=='log-only-v1' else '5Gi'
            for name,size in [(data_claim,data_size),(raft_claim,raft_size)]:
                pvcs.append({'name':name,'requested':size,'reported':size})
        workload_pods={}
        for role,container in (('client','benchtoolset'),('tidb','tidb')):
            pod='workload-'+role
            request=render.workload_profile_resources(identity['workload_profile'])[role]
            pods[pod]={'uid':'uid-'+pod,'node':'node-control',
                       'images':{container:'docker-pullable://workload@sha256:'+'a'*64}}
            workload_pods[role]={'pod':pod,'uid':'uid-'+pod,'container':container,
                                 'resources':{'requests':dict(request),'limits':dict(request)}}
        environment={'run_id':run_id,'tikv_sha':identity['tikv_sha'],'pd_sha':identity['pd_sha'],
                     'stores':stores,'pods':pods,'actual_requested_cpu':identity['resource_envelope']['actual']['cpu'],
                     'node_hardware':node_hardware,'workload_pods':workload_pods,'suspended':[],'policies':[]}
        (directory/'environment.json').write_text(json.dumps(environment))

        density_intent={'schema_version':1,'table':run.DENSITY_TABLE,'seed':run.DENSITY_SEED,
                        'target_regions':4,'rows':16,'value_bytes':8,'payload_bytes':128,
                        'key_range':[0,16]}
        group_summary={group:{'stores':len(counts),'min':min(counts),'mean':sum(counts)/len(counts),
                              'max':max(counts),'total':sum(counts)}
                       for group,counts in by_group.items()}
        density={**density_intent,'data':{'n':16,'payload_bytes':128,'checksum':1234,
                                          'versions':0,'min_id':0,'max_id':15},
                 'actual_table_regions':4,'total_region_count':6,'peer_counts':peer_counts,
                 'group_summary':group_summary,
                 'witness_to_mean_full_peer_multiplier':profile['group_size'] if profile['witness'] else None,
                 'membership_sha256':'a'*64}
        steady_intent={'schema_version':1,'seed':run.STEADY_WORKLOAD_SEED,'rows':16,
                       'payload_bytes':128,'seconds':60,'interval':15,'concurrency':4,
                       'write_percent':10}
        workload={'schema_version':1,'seed':run.STEADY_WORKLOAD_SEED,'rows':16,'seconds':60,
                  'concurrency':4,'write_percent':10,'operations':100,'reads':90,'writes':10,
                  'throughput_ops_per_second':100.0,
                  'latency_microseconds':{
                      'read':{'count':90,'mean':100,'min':50,'max':200,'p50_upper':100,
                              'p95_upper':180,'p99_upper':200},
                      'write':{'count':10,'mean':150,'min':100,'max':250,'p50_upper':150,
                               'p95_upper':240,'p99_upper':250}}}
        steady={'density_membership_sha256':'a'*64,'samples':4,'sample_interval_seconds':15,
                'sampled_file_peaks':peaks,'workload':workload,
                'sampled_mounts':run.summarize_mount_observations(
                    [{'stores':storage_stores} for _ in range(4)],stores),
                'data_before':{'n':16,'payload_bytes':128,'versions':0},
                'data_after':{'n':16,'payload_bytes':128,'versions':10}}
        metric_samples=[]
        for sample_index in range(4):
            values={}
            for store_index,(store_id,store) in enumerate(stores.items(),1):
                witness=store['capability']=='log-only-v1'
                cpu_rate=.05 if witness else .1
                counters={name:0.0 for name in run.STEADY_COUNTER_METRICS}
                counters['rfstore_witness_log_only_applied_entries_total']=(
                    float(sample_index*10) if witness else 0.0)
                metrics={
                    'process_start_time_seconds':100.0,
                    'process_cpu_seconds_total':sample_index*15*cpu_rate,
                    'process_resident_memory_bytes':float(500 if witness else 1000),
                    'rfstore_witness_peer_count':float(peer_counts[store_id] if witness else 0),
                    **counters,
                }
                values[store_id]={'captured_monotonic_ns':
                                  (sample_index*15+1)*1_000_000_000+store_index,
                                  'metrics':metrics}
            metric_samples.append({'stores':values})
        steady['runtime_metrics']=run.summarize_runtime_metrics(metric_samples,stores)
        for name,value in [('density-intent.json',density_intent),('density.json',density),
                           ('steady-intent.json',steady_intent),('steady.json',steady)]:
            (directory/name).write_text(json.dumps(value))
        artifacts=directory/'artifacts';artifacts.mkdir()
        (artifacts/'volume-catalog.json').write_text(json.dumps({
            'pvcs':pvcs,'store_mounts':mounts,
            'capacity_enforcement':'unverified: requests/status alone are not filesystem quota proof'}))
        return directory

    def paired(self, root):
        return (self.create_arm(root,'witness-arm','2:2:1'),
                self.create_arm(root,'control-arm','2:2:2'))

    def calibration_stage(self, root, run_id, target_regions, throughput):
        directory=self.create_arm(root,run_id,'2:2:1')
        total=target_regions+2
        density_intent=json.loads((directory/'density-intent.json').read_text())
        density_intent['target_regions']=target_regions
        density=json.loads((directory/'density.json').read_text())
        density.update(target_regions=target_regions,actual_table_regions=target_regions,
                       total_region_count=total,membership_sha256=f'membership{target_regions}')
        density['peer_counts']={str(index):total//2 for index in range(1,5)}|{'5':total}
        density['group_summary']={
            'A':{'stores':2,'min':total//2,'mean':total/2,'max':total//2,'total':total},
            'B':{'stores':2,'min':total//2,'mean':total/2,'max':total//2,'total':total},
            'W':{'stores':1,'min':total,'mean':total,'max':total,'total':total},
        }
        steady=json.loads((directory/'steady.json').read_text())
        steady['density_membership_sha256']=density['membership_sha256']
        steady['workload']['throughput_ops_per_second']=throughput
        witness=steady['runtime_metrics']['stores']['5']
        witness['witness_peer_count_min']=witness['witness_peer_count_max']=total
        steady['runtime_metrics']['by_role']['witness']['max_witness_peer_count']=total
        (directory/'density-intent.json').write_text(json.dumps(density_intent))
        (directory/'density.json').write_text(json.dumps(density))
        (directory/'steady.json').write_text(json.dumps(steady))
        return directory

    def test_high_density_calibration_emits_only_a_bracketed_limit(self):
        with tempfile.TemporaryDirectory() as raw:
            root=Path(raw);policy=write_slo_policy(root)
            low=self.calibration_stage(root,'density-low',4,100)
            middle=self.calibration_stage(root,'density-middle',8,100)
            high=self.calibration_stage(root,'density-high',12,50)
            result=calibrate.calibrate([high,low,middle],policy)
            self.assertEqual(result['status'],'bracketed')
            self.assertEqual(result['sustainable_full_peer_count_lower_bound'],5)
            self.assertEqual(result['first_failing_full_peer_count'],7)
            self.assertEqual(result['calibrated_full_region_limit'],5)
            self.assertEqual([stage['passed'] for stage in result['stages']],[True,True,False])
            self.assertIn('throughput below policy',result['stages'][-1]['violations'])
            self.assertEqual(result['source_identity']['shape'],'2:2:1')
            self.assertEqual(result['source_identity']['harness_sha256'],
                             render.harness_sha256())
            self.assertEqual(result['source_identity']['slo_policy_sha256'],
                             result['policy_sha256'])
            self.assertEqual(result['stages'][0]['mounted_filesystems_by_role']['witness'][
                'data']['capacity_bytes'],8*1024**3)

    def test_calibration_refuses_observation_quality_failures_as_capacity_evidence(self):
        for field, value, error in (('min_samples', 100, 'too few metric samples'),
                                    ('min_steady_seconds', 120, 'shorter than the frozen policy')):
            with self.subTest(field=field), tempfile.TemporaryDirectory() as raw:
                root = Path(raw)
                low = self.calibration_stage(root, 'density-low', 4, 100)
                high = self.calibration_stage(root, 'density-high', 12, 50)
                policy_path = root / 'high-density-slo.json'
                policy = json.loads(policy_path.read_text())
                policy[field] = value
                policy_path.write_text(json.dumps(policy, sort_keys=True))
                policy_sha = hashlib.sha256(policy_path.read_bytes()).hexdigest()
                for directory in (low, high):
                    path = directory / 'identity.json'
                    identity = json.loads(path.read_text())
                    identity['slo_policy_sha256'] = policy_sha
                    path.write_text(json.dumps(identity))
                with self.assertRaisesRegex(RuntimeError, error):
                    calibrate.calibrate([low, high], policy_path)

    def reused_calibration_stages(self, root):
        low=self.calibration_stage(root,'density-reused',4,100)
        high=self.calibration_stage(root,'density-high',12,50)
        environment=json.loads((low/'environment.json').read_text())
        owner={'namespace':'witness-e2e-density-reused-tps-123-1-x','owner_uid':'owner-uid'}
        environment.update(owner)
        (low/'environment.json').write_text(json.dumps(environment))
        pods={name:{'uid':'uid-'+name,'containers':{
            component:{'id':'container-'+name+'-'+component,'restarts':0,'image':image}
            for component,image in pod['images'].items()}}
              for name,pod in environment['pods'].items()}
        stages=[]
        for index,(source,label) in enumerate(((low,'regions-4'),(high,'regions-12'))):
            for prefix in ('density-intent','density','steady-intent','steady'):
                value=json.loads((source/(prefix+'.json')).read_text())
                value['density_label']=label
                if index and prefix in ('density-intent','density'):
                    value['density_reuse']={'label':'regions-4',
                        **{name+'_sha256':hashlib.sha256(
                            (low/(name+'-regions-4.json')).read_bytes()).hexdigest()
                           for name in ('density-intent','density')}}
                if prefix.startswith('steady'):
                    value['steady_label']=label
                if prefix=='steady':
                    value['workload'].update(started_unix=1000+index*120,elapsed_seconds=60)
                    value['testbed_identity']=owner
                    value['pod_runtime']={'before':pods,'after':pods}
                (low/(prefix+'-'+label+'.json')).write_text(json.dumps(value))
            stages.append((low,label,label))
        return stages

    def test_high_density_calibration_reuses_one_testbed_with_distinct_frozen_stages(self):
        with tempfile.TemporaryDirectory() as raw:
            root=Path(raw);policy=write_slo_policy(root)
            inputs=self.reused_calibration_stages(root)
            result=calibrate.calibrate_stages(list(reversed(inputs)),policy)
            self.assertEqual(result['status'],'bracketed')
            self.assertEqual(result['calibrated_full_region_limit'],3)
            self.assertEqual(result['first_failing_full_peer_count'],7)
            self.assertEqual({stage['run_id'] for stage in result['stages']},{'density-reused'})
            self.assertEqual([stage['density_label'] for stage in result['stages']],
                             ['regions-4','regions-12'])
            self.assertIn('correlated',result['interpretation'])
            artifact=root/'calibration.json';artifact.write_text(json.dumps(result))
            loaded,_=render.load_calibration(artifact)
            self.assertEqual(loaded['calibrated_full_region_limit'],3)

    def test_reused_calibration_rejects_missing_or_changed_runtime_and_overlapping_windows(self):
        cases=('missing-owner','changed-owner','missing-pods','changed-pods',
               'changed-process','overlap','short-window','missing-time')
        for case in cases:
            with self.subTest(case=case),tempfile.TemporaryDirectory() as raw:
                root=Path(raw);policy=write_slo_policy(root)
                inputs=self.reused_calibration_stages(root)
                directory,label,_=inputs[-1]
                path=directory/('steady-'+label+'.json')
                value=json.loads(path.read_text())
                if case=='missing-owner':
                    del value['testbed_identity']
                elif case=='changed-owner':
                    value['testbed_identity']['owner_uid']='replacement'
                elif case=='missing-pods':
                    del value['pod_runtime']
                elif case=='changed-pods':
                    value['pod_runtime']['before']['tikv-1']['uid']='replaced'
                    value['pod_runtime']['after']['tikv-1']['uid']='replaced'
                elif case=='changed-process':
                    value['runtime_metrics']['stores']['1']['process_start_time_seconds']+=1
                elif case=='overlap':
                    value['workload']['started_unix']=1030
                elif case=='short-window':
                    value['workload']['elapsed_seconds']=30
                elif case=='missing-time':
                    del value['workload']['started_unix']
                path.write_text(json.dumps(value))
                with self.assertRaisesRegex(RuntimeError,'reused'):
                    calibrate.calibrate_stages(inputs,policy)

    def test_reused_calibration_rejects_duplicate_selection_and_changed_dataset(self):
        with tempfile.TemporaryDirectory() as raw:
            root=Path(raw);policy=write_slo_policy(root)
            inputs=self.reused_calibration_stages(root)
            with self.assertRaisesRegex(RuntimeError,'same frozen stage'):
                calibrate.calibrate_stages([inputs[0],inputs[0]],policy)
            with self.assertRaisesRegex(ValueError,'stage label'):
                calibrate.calibrate_stages([inputs[0],(inputs[0][0],'../escape','regions-12')],policy)
            path=inputs[-1][0]/'density-regions-12.json'
            value=json.loads(path.read_text());value['data']['checksum']+=1
            path.write_text(json.dumps(value))
            with self.assertRaisesRegex(RuntimeError,'calibration data'):
                calibrate.calibrate_stages(inputs,policy)

    def test_reused_calibration_cli_selects_explicit_stage_triples(self):
        with tempfile.TemporaryDirectory() as raw:
            root=Path(raw);policy=write_slo_policy(root)
            inputs=self.reused_calibration_stages(root);output=root/'cli-calibration.json'
            arguments=['calibrate.py','--policy',str(policy),'--output',str(output)]
            for directory,density_label,steady_label in inputs:
                arguments+=['--stage',str(directory),density_label,steady_label]
            with mock.patch.object(sys,'argv',arguments),contextlib.redirect_stdout(io.StringIO()):
                calibrate.main()
            self.assertEqual(json.loads(output.read_text())['status'],'bracketed')

    def test_high_density_calibration_rejects_post_failure_pass_and_fault_artifacts(self):
        with tempfile.TemporaryDirectory() as raw:
            root=Path(raw);policy=write_slo_policy(root)
            low=self.calibration_stage(root,'density-low',4,100)
            middle=self.calibration_stage(root,'density-middle',8,50)
            high=self.calibration_stage(root,'density-high',12,100)
            with self.assertRaisesRegex(RuntimeError,'non-monotonic'):
                calibrate.calibrate([low,middle,high],policy)
            (low/'node-fault-live-pd.json').write_text('{}')
            with self.assertRaisesRegex(RuntimeError,'fault evidence'):
                calibrate.calibrate([low,middle],policy)

    def test_high_density_calibration_selects_matching_named_stages(self):
        with tempfile.TemporaryDirectory() as raw:
            root=Path(raw);policy=write_slo_policy(root)
            low=self.calibration_stage(root,'density-low',4,100)
            high=self.calibration_stage(root,'density-high',12,50)
            for directory in (low,high):
                for prefix,label in (('density-intent','postbalance'),
                                     ('density','postbalance'),
                                     ('steady-intent','paired-write50'),
                                     ('steady','paired-write50')):
                    (directory/(prefix+'.json')).rename(
                        directory/(prefix+'-'+label+'.json'))
            result=calibrate.calibrate(
                [high,low],policy,density_label='postbalance',
                steady_label='paired-write50')
            self.assertEqual(result['status'],'bracketed')
            self.assertEqual(result['calibrated_full_region_limit'],3)
            self.assertEqual({stage['density_label'] for stage in result['stages']},
                             {'postbalance'})
            self.assertEqual({stage['steady_label'] for stage in result['stages']},
                             {'paired-write50'})
            with self.assertRaisesRegex(ValueError,'stage label'):
                calibrate.calibrate([low,high],policy,density_label='../escape')

    def test_high_density_calibration_checks_pressure_on_full_leaders(self):
        with tempfile.TemporaryDirectory() as raw:
            root=Path(raw);policy=write_slo_policy(root)
            low=self.calibration_stage(root,'density-low',4,100)
            high=self.calibration_stage(root,'density-high',12,100)
            steady=json.loads((high/'steady.json').read_text())
            counter='rfstore_witness_pressure_write_rejections_total'
            steady['runtime_metrics']['stores']['1']['counter_deltas'][counter]=1
            steady['runtime_metrics']['by_role']['full']['counter_deltas'][counter]=1
            (high/'steady.json').write_text(json.dumps(steady))
            result=calibrate.calibrate([low,high],policy)
            self.assertEqual(result['status'],'bracketed')
            self.assertIn(counter+' above policy',result['stages'][-1]['violations'])

    def add_fault(self,directory,mode,region_ids,protocol_bounds,sql_bounds=None):
        density=json.loads((directory/'density.json').read_text())
        ready={str(region_id):{'store_id':2,'term':6,'observed_upper_bound_seconds':bound}
               for region_id,bound in zip(region_ids,protocol_bounds)}
        compact=None;blocker='PD is unavailable; SQL/TiDB requires TSO'
        if mode=='live-pd':
            rows=[0,8];targets={str(region_id):row for region_id,row in zip(region_ids,rows)}
            results={}
            for row,bound in zip(rows,sql_bounds):
                state={'attempts':3,'successes':2,'failures':1,'success_after_stop':True,
                       'failure_open':False,'rto_upper_bound_seconds':bound}
                results[str(row)]={'read':copy.deepcopy(state),'write':copy.deepcopy(state)}
            summary={kind:{'max_rto_upper_bound_seconds':max(sql_bounds),
                           'max_success_gap_seconds':max(sql_bounds),
                           'rows_with_observed_outage':len(rows)} for kind in ('read','write')}
            evidence={'schema_version':1,'token':'a'*24,'rows':rows,'cancelled':False,
                      'complete':True,'targets':targets,'results':results,'summary':summary}
            (directory/'sql-rto-live-pd.json').write_text(json.dumps(evidence))
            compact={'artifact':'sql-rto-live-pd.json','target_region_count':len(rows),
                     'summary':summary,'elapsed_seconds':3,'origin':'before fault',
                     'probe_interval_scope':'closed loop'}
            blocker=None
        result={'schema_version':1,'pd_down':mode=='pd-down','fault_store':1,
                'before_membership_sha256':density['membership_sha256'],
                'affected_region_ids':region_ids,'protocol_full_ready':ready,'not_recovered':[],
                'failure':None,'witness_leader_observed_region_ids':[],
                'replacement_requested':False,'replacement_full_ready':{},'not_replaced':None,
                'read_write_rto':compact,'read_write_rto_blocker':blocker}
        (directory/('node-fault-'+mode+'.json')).write_text(json.dumps(result))

    def test_comparison_requires_matched_evidence_and_keeps_cost_unmeasured(self):
        with tempfile.TemporaryDirectory() as raw:
            witness,control=self.paired(Path(raw))
            result=compare.compare_runs(witness,control)
            self.assertEqual(result['cost']['status'],'unmeasured')
            self.assertEqual(result['fault_recovery']['live-pd']['status'],'not-run')
            self.assertEqual(result['matched_evidence']['total_region_count'],6)
            self.assertEqual(result['resource_requests']['actual']['cpu']['witness'],25.75)
            self.assertEqual(result['resource_requests']['actual']['cpu']['control'],29.75)
            self.assertEqual(result['volume_capacity']['comparison']['data']['requested_bytes']['delta'],
                             -35*1024**3)
            self.assertEqual(result['volume_capacity']['comparison']['raft']['requested_bytes']['delta'],
                             10*1024**3)
            self.assertEqual(result['volume_capacity']['mounted_observations']['comparison'][
                'data']['capacity_bytes']['delta'],-32*1024**3)
            self.assertEqual(result['volume_capacity']['mounted_observations']['comparison'][
                'raft']['capacity_bytes']['delta'],10*1024**3)
            self.assertEqual(result['sampled_main_data_peaks']['comparison']['data_file_bytes']['witness'],410)
            self.assertIn('not continuous',result['sampled_main_data_peaks']['scope'])
            self.assertEqual(result['runtime_process_usage']['witness_by_role']['witness'][
                'max_witness_peer_count'],6)
            self.assertEqual(result['node_hardware']['witness']['witness_host_comparison'],{
                'status':'verified','smaller_than_every_full':True,
                'instance_type_distinct':True})
            self.assertEqual(result['node_hardware']['control']['witness_host_comparison'][
                'status'],'not-applicable')
            self.assertEqual(result['node_hardware']['witness']['selector_status'],'verified')
            self.assertEqual(result['matched_evidence']['node_selection']['witness']['witness'],
                             {'node.kubernetes.io/instance-type':'log.small'})
            self.assertAlmostEqual(result['runtime_process_usage']['comparison'][
                'total_average_cpu_cores']['witness'],.45)
            self.assertAlmostEqual(result['runtime_process_usage']['comparison'][
                'total_average_cpu_cores']['control'],.6)

    def test_smaller_host_requires_more_than_node_memory_reservation_noise(self):
        for full_type, witness_type in [(None, None), ('large', 'small'), ('same', 'same')]:
            with self.subTest(types=(full_type, witness_type)), tempfile.TemporaryDirectory() as raw:
                witness = self.create_arm(Path(raw), 'witness-arm', '2:2:1')
                identity = compare.load(witness, 'identity.json')
                environment = compare.load(witness, 'environment.json')
                identity['node_selection'] = {'full': {}, 'witness': {}}
                hardware = environment['node_hardware']
                hardware.update(requested_selectors=identity['node_selection'],
                                selector_status='not-requested')
                for store_id, store in environment['stores'].items():
                    node = hardware['nodes'][environment['pods'][store['pod']]['node']]
                    is_witness = store['capability'] == 'log-only-v1'
                    node['instance_type'] = witness_type if is_witness else full_type
                    node['capacity'] = {'cpu': '72', 'memory': str(
                        403755778048 if is_witness else 403782107136)}
                result = compare.summarize_node_hardware(identity, environment, environment['stores'])
                self.assertEqual(result['witness_host_comparison']['status'], 'not-demonstrated')
                self.assertFalse(result['witness_host_comparison']['smaller_than_every_full'])

    def test_smaller_host_requires_distinct_capacity_and_rejects_same_instance_type(self):
        cases = [
            ('log.small', '4', '16Gi', True),
            ('log.small', '8', '8Gi', True),
            ('log.small', '8', '16Gi', False),
            ('log.small', '8', '17Gi', False),
            ('full.large', '4', '8Gi', False),
        ]
        for instance_type, cpu, memory, expected in cases:
            with self.subTest(cpu=cpu, memory=memory, instance_type=instance_type), \
                    tempfile.TemporaryDirectory() as raw:
                witness = self.create_arm(Path(raw), 'witness-arm', '2:2:1')
                identity = compare.load(witness, 'identity.json')
                environment = compare.load(witness, 'environment.json')
                for store in environment['stores'].values():
                    if store['capability'] == 'log-only-v1':
                        node = environment['node_hardware']['nodes'][
                            environment['pods'][store['pod']]['node']]
                        node.update(instance_type=instance_type,
                                    capacity={'cpu': cpu, 'memory': memory})
                result = compare.summarize_node_hardware(identity, environment, environment['stores'])
                self.assertEqual(result['witness_host_comparison']['smaller_than_every_full'], expected)

    def test_fault_comparison_rejects_failed_cleanup_even_after_protocol_recovery(self):
        for mutation in [{'cleanup_verified': False}, {'cleanup_failure': 'unresolved transaction'},
                         {'fault_started': False}]:
            with self.subTest(mutation=mutation), tempfile.TemporaryDirectory() as raw:
                witness, _ = self.paired(Path(raw))
                self.add_fault(witness, 'pd-down', [100, 101], [2.0, 3.0])
                path = witness / 'node-fault-pd-down.json'
                result = {**json.loads(path.read_text()), **mutation}
                path.write_text(json.dumps(result))
                density = json.loads((witness / 'density.json').read_text())
                with self.assertRaisesRegex(RuntimeError, 'cleanup failed'):
                    compare.validate_fault(witness, density, 'pd-down')

    def test_fault_comparison_requires_the_referenced_post_restore_verification(self):
        with tempfile.TemporaryDirectory() as raw:
            witness, _ = self.paired(Path(raw))
            self.add_fault(witness, 'pd-down', [100, 101], [2.0, 3.0])
            path = witness / 'node-fault-pd-down.json'
            result = json.loads(path.read_text())
            artifact = 'node-fault-pd-down-post-restore.json'
            result['post_restore_verification_artifact'] = artifact
            path.write_text(json.dumps(result))
            density = json.loads((witness / 'density.json').read_text())
            with self.assertRaisesRegex(RuntimeError, 'cannot read valid'):
                compare.validate_fault(witness, density, 'pd-down')
            for verified, fault_store in [(False, 1), (True, 999)]:
                (witness / artifact).write_text(json.dumps({'verified': verified, 'fault_store': fault_store}))
                with self.assertRaisesRegex(RuntimeError, 'verification failed'):
                    compare.validate_fault(witness, density, 'pd-down')
            (witness / artifact).write_text(json.dumps({'verified': True, 'fault_store': 1}))
            self.assertEqual(compare.validate_fault(witness, density, 'pd-down')['affected_region_count'], 2)

    def test_comparison_selects_matching_named_density_and_steady_stages(self):
        with tempfile.TemporaryDirectory() as raw:
            witness,control=self.paired(Path(raw))
            for directory in (witness,control):
                density_intent=json.loads((directory/'density-intent.json').read_text())
                density={**json.loads((directory/'density.json').read_text()),
                         'density_label':'postbalance'}
                steady_intent={**json.loads((directory/'steady-intent.json').read_text()),
                               'density_label':'postbalance','steady_label':'paired-write50'}
                steady={**json.loads((directory/'steady.json').read_text()),
                        'density_label':'postbalance','steady_label':'paired-write50'}
                (directory/'density-intent-postbalance.json').write_text(json.dumps(
                    {**density_intent,'density_label':'postbalance'}))
                (directory/'density-postbalance.json').write_text(json.dumps(density))
                (directory/'steady-intent-paired-write50.json').write_text(json.dumps(steady_intent))
                (directory/'steady-paired-write50.json').write_text(json.dumps(steady))
                (directory/'density.json').write_text('{}')
                (directory/'steady.json').write_text('{}')
            result=compare.compare_runs(
                witness,control,density_label='postbalance',steady_label='paired-write50')
            self.assertEqual(result['matched_evidence']['density_label'],'postbalance')
            self.assertEqual(result['matched_evidence']['steady_label'],'paired-write50')
            self.assertRegex(result['comparison_tool_sha256'],r'^[0-9a-f]{64}$')
            with self.assertRaises(ValueError):
                compare.compare_runs(witness,control,density_label='../escape')

    def test_comparison_includes_matched_live_pd_and_pd_down_rto(self):
        with tempfile.TemporaryDirectory() as raw:
            witness,control=self.paired(Path(raw))
            for directory in (witness,control):
                identity=json.loads((directory/'identity.json').read_text())
                identity.update(density_mode='low',full_region_limit=10,
                                slo_policy_sha256=None,
                                full_region_calibration_sha256=hashlib.sha256(
                                    directory.name.encode()).hexdigest(),
                                full_region_calibration_policy_sha256='d'*64,
                                full_region_calibration_runtime_tikv_image=
                                    'docker-pullable://tikv@sha256:'+'e'*64)
                (directory/'identity.json').write_text(json.dumps(identity))
            self.add_fault(witness,'live-pd',[100,101],[1.5,2.0],[1.5,2.0])
            self.add_fault(control,'live-pd',[200,201],[.5,1.0],[.5,1.0])
            self.add_fault(witness,'pd-down',[100,101],[2.0,3.0])
            self.add_fault(control,'pd-down',[200,201],[1.0,1.5])
            result=compare.compare_runs(witness,control)
            live=result['fault_recovery']['live-pd']
            self.assertEqual(live['status'],'compared')
            self.assertEqual(live['comparison']['protocol']['max']['ratio'],2)
            self.assertEqual(live['comparison']['sql']['write']['max']['ratio'],2)
            down=result['fault_recovery']['pd-down']
            self.assertEqual(down['status'],'compared')
            self.assertIsNone(down['comparison']['sql'])

    def test_comparison_rejects_fault_evidence_in_only_one_arm(self):
        with tempfile.TemporaryDirectory() as raw:
            witness,control=self.paired(Path(raw))
            self.add_fault(witness,'pd-down',[100,101],[2.0,3.0])
            with self.assertRaisesRegex(RuntimeError,'only one comparison arm'):
                compare.compare_runs(witness,control)

    def test_comparison_rejects_unfair_or_incomplete_arms(self):
        mutations=[
            ('identity.json',lambda value:value.update(tikv_sha='f'*40),'frozen identity'),
            ('identity.json',lambda value:value['node_selection']['full'].update(
                {'node.kubernetes.io/instance-type':'different.large'}),'Full node selector'),
            ('density.json',lambda value:value.update(total_region_count=7),'Region'),
            ('steady-intent.json',lambda value:value.update(concurrency=8),'steady workload'),
            ('steady.json',lambda value:value.pop('sampled_mounts'),'mounted-filesystem'),
            ('environment.json',lambda value:value.pop('node_hardware'),'node hardware'),
            ('environment.json',lambda value:value['stores']['1']['resources']['requests'].update(cpu='8'),
             'runtime Store Pod resources'),
            ('environment.json',lambda value:value['node_hardware']['nodes']['node-1'][
                'selected_labels'].update({'node.kubernetes.io/instance-type':'wrong'}),
             'does not prove'),
            ('environment.json',lambda value:value.update(suspended=[{'pod':'owned'}]),'fault state'),
        ]
        for file,mutate,message in mutations:
            with self.subTest(file=file),tempfile.TemporaryDirectory() as raw:
                witness,control=self.paired(Path(raw))
                path=control/file;value=json.loads(path.read_text());mutate(value);path.write_text(json.dumps(value))
                with self.assertRaisesRegex(RuntimeError,message):
                    compare.compare_runs(witness,control)

    def test_provenance_pricing_is_audited_before_savings_are_computed(self):
        with tempfile.TemporaryDirectory() as raw:
            root=Path(raw);witness,control=self.paired(root)
            pricing={'schema_version':1,'currency':'CNY','region':'cn-test-1',
                     'billing_mode':'on-demand','period':'hour','observed_at':'2026-10-27T12:00:00Z',
                     'source':'owned invoice export','source_sha256':'b'*64,
                     'scope':'total-owned-testbed','includes':['compute','storage','shared services'],
                     'exclusions':[],
                     'arms':{
                         'witness-arm':{'shape':'2:2:1','total':80,'line_items':[
                             {'name':'owned testbed','sku':'witness-total','quantity':1,
                              'unit_price':80,'amount':80}]},
                         'control-arm':{'shape':'2:2:2','total':100,'line_items':[
                             {'name':'owned testbed','sku':'control-total','quantity':1,
                              'unit_price':100,'amount':100}]}}}
            path=root/'pricing.json';path.write_text(json.dumps(pricing))
            result=compare.compare_runs(witness,control,path)
            self.assertEqual(result['cost']['status'],'measured')
            self.assertEqual(result['cost']['absolute_savings'],20)
            self.assertEqual(result['cost']['savings_percent'],20)
            pricing['arms']['witness-arm']['line_items'][0]['amount']=79
            path.write_text(json.dumps(pricing))
            with self.assertRaisesRegex(RuntimeError,'quantity'):
                compare.compare_runs(witness,control,path)


class RuntimeTests(unittest.TestCase):
    def setup_exp(self,directory):
        output,manifest,identity=initial(directory);exp=run.Experiment(output)
        exp.state={**{k:identity[k] for k in ['run_id','tikv_sha','pd_sha']}, 'namespace':'witness-e2e-offline-20261027-tps-123-1-x',
            'execution_id':123,'assignment_verified':True,'stores':{'2':{'status_address':'log:20180','pod':'logs-tikv-0','capability':'log-only-v1'}}}
        exp.save('environment.json',exp.state)
        return exp

    def test_local_diagnostic_null_apply_and_identity_guard(self):
        with tempfile.TemporaryDirectory() as raw:
            exp=self.setup_exp(Path(raw))
            with mock.patch.object(exp,'http',return_value=state_value()), mock.patch.object(exp,'record'):
                self.assertIsNone(exp.local(2,100)['applied_index'])
            for bad in [state_value(store_id=3),state_value(has_data_shard=True),state_value(schema_version=2)]:
                with mock.patch.object(exp,'http',return_value=bad),mock.patch.object(exp,'record'),self.assertRaises(RuntimeError):
                    exp.local(2,100)
            rust=(SOURCE.parents[1]/'components/rfstore/src/store/msg.rs').read_text()
            fields=set(re.findall(r'pub (\w+):',rust[rust.index('pub struct WitnessE2eRegionState'):]))
            self.assertTrue(set(run.STATE_FIELDS).issubset(fields))

    def test_pool_capacity_subtracts_all_occupations_with_get_json(self):
        with tempfile.TemporaryDirectory() as raw:
            output,_,_=initial(Path(raw));exp=run.Experiment(output)
            def resource(cpu, memory=0, disks=0):
                return {'cpu':{'core':cpu},'memory':{'byte':memory},'fastDisk':{'count':disks}}
            status={'totalResource':resource(100,256*1024**3,10),'nonTestbedOccupation':resource(1.5,1024**3,1)}
            occupations={'testbedsOccupation':{'other-a':resource(10,1024**3,2),'other-b':resource(7,1024**3,2)}}
            with mock.patch.object(exp,'rms',side_effect=[status,occupations]) as api:
                result=exp.pool_capacity()
            self.assertEqual(result['free'],{'cpu':81.5,'memory':253*1024**3,'fastDisk':5})
            self.assertEqual(result['testbed_count'],2)
            self.assertEqual(api.call_args_list,[mock.call('GET','/api/v1/resource-pool/status',{'resourcePool':'ksyun-benchbot'}),mock.call('GET','/api/v1/resource-pool/testbeds-resource',{'resourcePool':'ksyun-benchbot'})])
            self.assertNotIn('other-a',(output/'capacity-before.json').read_text())

    def test_priority_preflight_fails_closed_before_submission(self):
        with tempfile.TemporaryDirectory() as raw:
            output,_,identity=initial(Path(raw));exp=run.Experiment(output)
            self.assertEqual(identity['priority'],50)
            clear={'total':1,'data':[{'id':11,'priority':50,'status':'PENDING',
                'resourcepoolID':identity['pool_id'],'plan':{'name':'same-priority'}}]}
            with mock.patch.object(exp,'tcms',return_value=clear):
                evidence=exp.priority_preflight()
            self.assertEqual(evidence['higher_priority'],[])
            blocked={'total':2,'data':clear['data']+[{'id':12,'priority':100,'status':'PENDING',
                'resourcepoolID':identity['pool_id'],'plan':{'name':'priority-work'}}]}
            with mock.patch.object(exp,'pool_capacity',return_value={}),mock.patch.object(exp,'tcms',return_value=blocked),mock.patch.object(run.subprocess,'Popen') as popen,self.assertRaisesRegex(RuntimeError,'12'):
                exp.create('https://github.com/tidbcloud/cloud-storage-engine/pull/6381')
            popen.assert_not_called();self.assertFalse((output/'allocation.json').exists())
            saved=json.loads((output/'priority-before.json').read_text())
            self.assertEqual(saved['higher_priority'],[{'id':12,'priority':100,'plan':'priority-work'}])
            for invalid in ({}, {'total':2,'data':clear['data']},
                            {'total':1,'data':[{'id':True,'priority':100,'status':'PENDING','resourcepoolID':identity['pool_id']}]}):
                with self.subTest(invalid=invalid),mock.patch.object(exp,'tcms',return_value=invalid),self.assertRaises(RuntimeError):
                    exp.priority_preflight()

    def test_native_scheduling_preflight_preserves_manifest_without_raw_pod_secrets(self):
        with tempfile.TemporaryDirectory() as raw:
            output,_,_=initial(Path(raw));exp=run.Experiment(output)
            before=(output/'testbed.json').read_bytes()
            app='witness-e2e-'+exp.identity['run_id']
            pod={'name':app+'/tc-tikv-0','nodeName':'available-host',
                 'rawPod':'private simulator credential'}
            with mock.patch.object(exp,'api',return_value={'result':'Success','scheduledPods':{app:[pod]}}) as api:
                evidence=exp.scheduling_preflight()
            self.assertFalse(evidence['allocated'])
            self.assertEqual(evidence['scheduled'],[{'name':pod['name'],'nodeName':pod['nodeName']}])
            self.assertNotIn('private simulator credential',(output/'scheduling-before.json').read_text())
            self.assertEqual((output/'testbed.json').read_bytes(),before)
            base,method,path,body=api.call_args.args
            self.assertEqual((base,method,path),('http://10.2.12.58:30017','POST',
                '/resourcepools/ksyun-benchbot/simulate?failfast=false'))
            self.assertEqual(body['apps'][0]['name'],app)
            self.assertEqual(body['apps'][0]['testbed']['name'],app)
            self.assertNotIn('generateName',body['apps'][0]['testbed'])
            self.assertNotIn('scheduleHints',body['apps'][0]['testbed'])

    def test_native_scheduling_failure_stops_create_before_allocating(self):
        with tempfile.TemporaryDirectory() as raw:
            output,_,_=initial(Path(raw));exp=run.Experiment(output)
            app='witness-e2e-'+exp.identity['run_id']
            result={'result':'HasUnscheduledPods','unscheduledPods':{app:[
                {'name':app+'/tc-tikv-1','reason':'Insufficient cpu; Insufficient fast-disks'}]}}
            with mock.patch.object(exp,'pool_capacity',return_value={}), \
                    mock.patch.object(exp,'priority_preflight',return_value={}), \
                    mock.patch.object(exp,'api',return_value=result) as api, \
                    self.assertRaisesRegex(RuntimeError,'cannot be scheduled'):
                exp.create('https://github.com/tidbcloud/cloud-storage-engine/pull/6381')
            self.assertEqual(api.call_count,1)
            self.assertIn('/simulate?',api.call_args.args[2])
            self.assertFalse((output/'allocation.json').exists())
            self.assertEqual(json.loads((output/'scheduling-before.json').read_text())['unscheduled'],
                             result['unscheduledPods'][app])

    def test_native_scheduling_preflight_rejects_missing_duplicate_and_foreign_pods(self):
        with tempfile.TemporaryDirectory() as raw:
            output,_,_=initial(Path(raw));exp=run.Experiment(output)
            app='witness-e2e-'+exp.identity['run_id']
            pod={'name':app+'/tc-tikv-0','nodeName':'host'}
            for response in ({}, {'result':'Success'},
                             {'result':'unknown','scheduledPods':{app:[pod]}},
                             {'result':'Success','scheduledPods':{app:[pod,pod]}},
                             {'result':'Success','scheduledPods':{'other':[pod]}},
                             {'result':'Success','scheduledPods':{app:[{'name':'other/pod','nodeName':'host'}]}},
                             {'result':'Success','scheduledPods':{app:[{'name':pod['name']}]}},
                             {'result':'Success','scheduledPods':{app:None}}):
                with self.subTest(response=response),mock.patch.object(exp,'api',return_value=response), \
                        self.assertRaises(RuntimeError):
                    exp.scheduling_preflight()

    def test_native_scheduling_success_requires_every_grouped_store_on_a_distinct_host(self):
        with tempfile.TemporaryDirectory() as raw:
            output,manifest,_=initial(Path(raw));exp=run.Experiment(output)
            exp.identity['shape']='2:2:2'
            full=manifest['items'][0]
            full['spec']['tikv']['replicas']=2
            second=copy.deepcopy(full);second['name']='full-b'
            third=copy.deepcopy(full);third['name']='full-c'
            manifest['items']=[full,second,third]
            (output/'testbed.json').write_text(json.dumps(manifest))
            app='witness-e2e-'+exp.identity['run_id']
            pods=[]
            for cluster in ('tc','full-b','full-c'):
                for index in range(2):
                    pods.append({'name':app+'/'+cluster+'-tikv-'+str(index),
                                 'nodeName':'host-'+str(len(pods))})
            for pod in pods:
                pod['rawPod']=json.dumps({'metadata':{'name':pod['name'].split('/')[1],'namespace':app},
                                          'spec':{'nodeName':pod['nodeName']}})
            for condition in ('distinct','colocated','missing'):
                (output/'scheduling-before.json').unlink(missing_ok=True)
                observed=copy.deepcopy(pods)
                if condition=='colocated':observed[-1]['nodeName']=observed[0]['nodeName']
                if condition=='missing':observed.pop()
                response={'result':'Success','scheduledPods':{app:observed}}
                with self.subTest(condition=condition),mock.patch.object(exp,'api',return_value=response):
                    if condition=='distinct':
                        self.assertTrue(exp.scheduling_preflight()['distinct_tikv_hosts'])
                    else:
                        with self.assertRaisesRegex(RuntimeError,'distinct TiKV hosts|omitted frozen TiKV Pods'):
                            exp.scheduling_preflight()
                        if (output/'scheduling-before.json').exists():
                            self.assertFalse(json.loads((output/'scheduling-before.json').read_text())['distinct_tikv_hosts'])

    def test_raw_pod_projection_restores_constraints_without_hostname_hints_or_secret_evidence(self):
        with tempfile.TemporaryDirectory() as raw:
            output,manifest,_=initial(Path(raw));exp=run.Experiment(output)
            exp.identity['shape']='2:2:2'
            full=manifest['items'][0];full['spec']['tikv']['replicas']=2
            full['spec']['tikv']['nodeSelector']={'pool-class':'full'}
            manifest['items']=[dict(copy.deepcopy(full),name=name) for name in ('tc','full-b','full-c')]
            (output/'testbed.json').write_text(json.dumps(manifest))
            original=(output/'testbed.json').read_bytes()
            app='witness-e2e-'+exp.identity['run_id'];pods=[]
            for cluster in ('tc','full-b','full-c'):
                for index in range(2):
                    name=cluster+'-tikv-'+str(index)
                    pod={'metadata':{'name':name,'namespace':app},
                         'spec':{'nodeName':'first-simulation-host','private':'private simulator credential'}}
                    pods.append({'name':app+'/'+name,'nodeName':'host-'+str(len(pods)),
                                 'rawPod':json.dumps(pod)})
            response={'result':'Success','scheduledPods':{app:pods}}
            with mock.patch.object(exp,'api',return_value=response) as api:
                self.assertTrue(exp.scheduling_preflight()['distinct_tikv_hosts'])
            self.assertEqual(api.call_count,2)
            documents=api.call_args_list[1].args[3]['apps'][0]['yaml'].split('\n---\n')
            self.assertEqual(len(documents),6)
            for document in documents:
                pod=json.loads(document)
                self.assertNotIn('nodeName',pod['spec'])
                self.assertEqual(pod['spec']['nodeSelector'],{'pool-class':'full'})
                self.assertEqual(pod['spec']['affinity'],full['spec']['tikv']['affinity'])
                self.assertEqual(pod['metadata']['labels']['app.kubernetes.io/component'],'tikv')
            self.assertNotIn('private simulator credential',(output/'scheduling-before.json').read_text())
            self.assertEqual((output/'testbed.json').read_bytes(),original)

    def test_create_rejects_insufficient_or_invalid_accounting_without_submission(self):
        def resource(cpu=0,memory=0,disks=0):
            return {'cpu':{'core':cpu},'memory':{'byte':memory},'fastDisk':{'count':disks}}
        status={'totalResource':resource(30,32*1024**3,8),'nonTestbedOccupation':resource()}
        for occupation in [resource(19),resource(disks=6),resource(memory=10*1024**3),{},resource(float('nan')),resource(-1),resource(True)]:
            with self.subTest(occupation=occupation),tempfile.TemporaryDirectory() as raw:
                output,_,_=initial(Path(raw));exp=run.Experiment(output)
                with mock.patch.object(exp,'rms',side_effect=[status,{'testbedsOccupation':{'other':occupation}}]),mock.patch.object(run.subprocess,'Popen') as popen,self.assertRaises(RuntimeError):
                    exp.create('https://github.com/tidbcloud/cloud-storage-engine/pull/6381')
                popen.assert_not_called();self.assertFalse((output/'allocation.json').exists())
        for replies in [[{},{}],[status,{}],[status,{'testbedsOccupation':None}],[status,RuntimeError('RMS unavailable')]]:
            with self.subTest(replies=replies),tempfile.TemporaryDirectory() as raw:
                output,_,_=initial(Path(raw));exp=run.Experiment(output)
                with mock.patch.object(exp,'rms',side_effect=replies),mock.patch.object(run.subprocess,'Popen') as popen,self.assertRaises(RuntimeError):
                    exp.create('https://github.com/tidbcloud/cloud-storage-engine/pull/6381')
                popen.assert_not_called();self.assertFalse((output/'allocation.json').exists())

    def test_adopt_rejects_foreign_assignment_before_kubectl(self):
        with tempfile.TemporaryDirectory() as raw:
            exp=self.setup_exp(Path(raw));exp.state={}
            exp.save('allocation.json',{'run_id':exp.identity['run_id'],'execution_id':123,'manifest_sha256':hashlib.sha256((exp.directory/'testbed.json').read_bytes()).hexdigest()})
            foreign={'name':'other-run-tps-123','status':'READY','resourcePool':{'id':240005,'name':'ksyun-benchbot'}}
            with mock.patch.object(exp,'tcms',return_value={'data':[foreign]}),mock.patch.object(exp,'kubectl') as kube,self.assertRaisesRegex(RuntimeError,'differs'):
                exp.adopt()
            kube.assert_not_called()

    def test_adopt_generates_scoped_credentials_and_journals_owner(self):
        with tempfile.TemporaryDirectory() as raw:
            exp=self.setup_exp(Path(raw));exp.state={}
            exp.save('allocation.json',{'run_id':exp.identity['run_id'],'manifest_sha256':hashlib.sha256((exp.directory/'testbed.json').read_bytes()).hexdigest()})
            (exp.directory/'create.log').write_text('Hey, your testbed has submitted to TCMS: https://tcms.pingcap.net/dashboard/executions/plan/123')
            namespace='witness-e2e-offline-20261027-tps-123-1-x'
            assigned={'name':namespace,'status':'READY','resourcePool':{'id':240005,'name':'ksyun-benchbot'}}
            def cmd(args,**kwargs):
                if args[:3]==['tcctl','testbed','get']:
                    self.assertIn('-p',args);self.assertIn('123',args)
                    self.assertEqual(kwargs['cwd'],exp.directory)
                    exp.kubeconfig.write_text('private fixture credential')
                    return 'scoped credentials generated'
                if args[0]=='kubectl':
                    return json.dumps({'current-context':'fixture','contexts':[{'name':'fixture','context':{'namespace':namespace}}]})
                raise AssertionError('unexpected command')
            def kube(args,**kwargs):
                if args[:2]==['create','-f']:
                    return ''
                if args[:2]==['get','configmap']:
                    return json.dumps({'metadata':{'uid':'owner-uid'},'data':{k:exp.state[k] for k in run.IDENTITY_FIELDS}})
                raise AssertionError('unexpected kubectl operation')
            history={'name':namespace+'-old','status':'ERROR',
                     'resourcePool':{'id':240005,'name':'ksyun-benchbot'}}
            with mock.patch.object(exp,'tcms',return_value={'total':2,'data':[assigned,history]}),mock.patch.object(exp,'rms',return_value={'name':namespace,'resourcepool':'ksyun-benchbot'}),mock.patch.object(exp,'kubectl',side_effect=kube),mock.patch.object(run,'command',side_effect=cmd):
                exp.adopt()
            journal=json.loads((exp.directory/'allocation.json').read_text())
            self.assertEqual(journal['execution_id'],123)
            self.assertEqual(journal['phase'],'owned')
            self.assertEqual(exp.state['owner_uid'],'owner-uid')
            self.assertEqual(exp.kubeconfig.stat().st_mode & 0o777,0o600)

    def test_adopt_propagates_unauthorized_instead_of_empty_inventory(self):
        with tempfile.TemporaryDirectory() as raw:
            exp=self.setup_exp(Path(raw));exp.state={}
            exp.save('allocation.json',{'run_id':exp.identity['run_id'],'execution_id':123,'manifest_sha256':hashlib.sha256((exp.directory/'testbed.json').read_bytes()).hexdigest()})
            with mock.patch.object(exp,'tcms',side_effect=HTTPError('tcms',401,'Unauthorized',None,None)),mock.patch.object(run,'command') as cmd,self.assertRaises(HTTPError):
                exp.adopt()
            cmd.assert_not_called()

    def test_adopt_fails_closed_on_ambiguous_execution(self):
        with tempfile.TemporaryDirectory() as raw:
            exp=self.setup_exp(Path(raw));exp.state={}
            exp.save('allocation.json',{'run_id':exp.identity['run_id'],'manifest_sha256':hashlib.sha256((exp.directory/'testbed.json').read_bytes()).hexdigest()})
            (exp.directory/'create.log').write_text('no execution URL returned')
            with self.assertRaisesRegex(RuntimeError,'exactly one'):exp.adopt()

    def test_adopt_rejects_multiple_non_error_assignments(self):
        with tempfile.TemporaryDirectory() as raw:
            exp=self.setup_exp(Path(raw));exp.state={}
            exp.save('allocation.json',{'run_id':exp.identity['run_id'],'execution_id':123,
                'manifest_sha256':hashlib.sha256((exp.directory/'testbed.json').read_bytes()).hexdigest()})
            assigned={'name':'witness-e2e-offline-20261027-tps-123-1-a','status':'READY',
                      'resourcePool':{'id':240005,'name':'ksyun-benchbot'}}
            initiating={**assigned,'name':'witness-e2e-offline-20261027-tps-123-1-b',
                        'status':'INITIATING'}
            with mock.patch.object(exp,'tcms',return_value={'total':2,'data':[assigned,initiating]}), \
                    mock.patch.object(run,'command') as command,self.assertRaisesRegex(RuntimeError,'multiple'):
                exp.adopt()
            command.assert_not_called()
            for invalid in ({}, {'data':{}}, {'total':2,'data':[assigned]}, {'data':[1]}):
                with self.subTest(invalid=invalid),self.assertRaises(RuntimeError):
                    run.Experiment.active_assignments(invalid)

    def test_cleanup_checks_assignment_and_waits_for_absence(self):
        with tempfile.TemporaryDirectory() as raw:
            exp=self.setup_exp(Path(raw))
            good={'name':exp.state['namespace'],'resourcePool':{'id':240005,'name':'ksyun-benchbot'}}
            def rms(method,path):
                if method=='DELETE':return {}
                raise HTTPError(path,404,'Not Found',None,None)
            with mock.patch.object(exp,'tcms',return_value={'data':[good]}),mock.patch.object(exp,'rms',side_effect=rms) as api,mock.patch.object(exp,'record') as record:
                exp.cleanup()
            self.assertEqual(api.call_args_list[0].args[0], 'DELETE')
            self.assertIn(exp.state['namespace'],api.call_args_list[0].args[1])
            record.assert_called_once_with('testbed-deleted')
            allocation=json.loads((exp.directory/'allocation.json').read_text())
            self.assertEqual(allocation['phase'],'released')
            self.assertEqual(allocation['execution_id'],exp.state['execution_id'])
            self.assertEqual(allocation['namespace'],exp.state['namespace'])
            self.assertIn('released_at',allocation)

    def test_cleanup_deletes_owned_testbed_even_when_disk_evidence_fails(self):
        with tempfile.TemporaryDirectory() as raw:
            exp=self.setup_exp(Path(raw));exp.state['owner_uid']='owned'
            assigned={'name':exp.state['namespace'],'resourcePool':{'id':240005,'name':'ksyun-benchbot'}}
            def rms(method,path):
                if method=='DELETE':return {}
                raise HTTPError(path,404,'Not Found',None,None)
            with mock.patch.object(exp,'tcms',return_value={'data':[assigned]}),mock.patch.object(exp,'verify_owner'),mock.patch.object(exp,'restore_faults') as restore,mock.patch.object(exp,'collect',side_effect=RuntimeError('unproven device separation')),mock.patch.object(exp,'rms',side_effect=rms) as api,mock.patch.object(exp,'record'),self.assertRaisesRegex(RuntimeError,'owned testbed deleted; artifact'):
                exp.cleanup()
            restore.assert_called_once()
            self.assertEqual(api.call_args_list[0].args[0],'DELETE')
            self.assertEqual(json.loads((exp.directory/'allocation.json').read_text())['phase'],'released')

    def test_cleanup_refuses_foreign_pool_and_http_errors(self):
        with tempfile.TemporaryDirectory() as raw:
            exp=self.setup_exp(Path(raw))
            bad={'name':exp.state['namespace'],'resourcePool':{'id':999,'name':'other'}}
            with mock.patch.object(exp,'tcms',return_value={'data':[bad]}),mock.patch.object(exp,'rms') as api,self.assertRaisesRegex(RuntimeError,'pool mismatch'):
                exp.cleanup()
            api.assert_not_called()
            good={'name':exp.state['namespace'],'resourcePool':{'id':240005,'name':'ksyun-benchbot'}}
            with mock.patch.object(exp,'tcms',return_value={'data':[good]}),mock.patch.object(exp,'rms',side_effect=HTTPError('rms',401,'Unauthorized',None,None)),mock.patch.object(exp,'record') as record,self.assertRaises(HTTPError):
                exp.cleanup()
            record.assert_not_called()

    def test_cleanup_rejects_mismatched_allocation_journal_before_delete(self):
        with tempfile.TemporaryDirectory() as raw:
            exp=self.setup_exp(Path(raw))
            exp.save('allocation.json',{'run_id':exp.identity['run_id'],
                'execution_id':exp.state['execution_id'],'namespace':'foreign-testbed'})
            assigned={'name':exp.state['namespace'],
                      'resourcePool':{'id':240005,'name':'ksyun-benchbot'}}
            with mock.patch.object(exp,'tcms',return_value={'data':[assigned]}), \
                    mock.patch.object(exp,'rms') as api, \
                    self.assertRaisesRegex(RuntimeError,'journal identity'):
                exp.cleanup()
            api.assert_not_called()

    def test_cleanup_rejects_replaced_owner_uid_before_delete(self):
        with tempfile.TemporaryDirectory() as raw:
            exp=self.setup_exp(Path(raw));exp.state['owner_uid']='original'
            assigned={'name':exp.state['namespace'],'resourcePool':{'id':240005,'name':'ksyun-benchbot'}}
            marker={'metadata':{'uid':'replacement'},'data':{k:exp.state[k] for k in run.IDENTITY_FIELDS}}
            with mock.patch.object(exp,'tcms',return_value={'data':[assigned]}),mock.patch.object(exp,'rms',return_value={'name':exp.state['namespace'],'resourcepool':'ksyun-benchbot'}) as api,mock.patch.object(exp,'kubectl',return_value=json.dumps(marker)),self.assertRaisesRegex(RuntimeError,'UID mismatch'):
                exp.cleanup()
            self.assertTrue(all(call.args[0]!='DELETE' for call in api.call_args_list))

    def test_metric_artifacts_bind_store_source_and_redact_credentials(self):
        with tempfile.TemporaryDirectory() as raw:
            exp=self.setup_exp(Path(raw))
            metrics='\n'.join(f'{name} {123 if name=="process_resident_memory_bytes" else 0}'
                              for name in run.STEADY_RUNTIME_METRICS)+'\nfixture-secret'
            with mock.patch.dict(os.environ, {'WITNESS_S3_SECRET_KEY':'fixture-secret'}), mock.patch.object(exp,'http',return_value=metrics), mock.patch.object(exp,'record') as record:
                exp.capture_metrics('before-log-recovery')
            folder=next((exp.directory/'artifacts'/'metrics').iterdir())
            self.assertNotIn('fixture-secret',(folder/'2.prom').read_text())
            self.assertIn('process_resident_memory_bytes 123',(folder/'2.prom').read_text())
            proof=json.loads((folder/'identity.json').read_text())
            self.assertEqual(proof['source_sha'],exp.identity['tikv_sha'])
            self.assertEqual(proof['stores']['2']['pod'],'logs-tikv-0')
            self.assertEqual(record.call_args.args[0],'metrics-snapshot')
            with self.assertRaisesRegex(ValueError,'unsafe'):
                exp.capture_metrics('../foreign')

    def process_fixture(self, directory):
        exp=self.setup_exp(directory)
        exp.state['pods']={'tc-tikv-0':{'uid':'pod-uid'}}
        pod={'metadata':{'uid':'pod-uid'},'status':{'containerStatuses':[{
            'name':'tikv','containerID':'containerd://original','state':{'running':{'startedAt':'2026-10-27T00:00:00Z'}}}]}}
        entry={'pod':'tc-tikv-0','container':'tikv','binary':'tikv-server','pid':'17','start_ticks':'12345',
               'pod_uid':'pod-uid','container_id':'containerd://original'}
        return exp,pod,entry

    def test_fault_journal_pins_process_before_uncertain_stop_and_survives_restart(self):
        with tempfile.TemporaryDirectory() as raw:
            exp,pod,entry=self.process_fixture(Path(raw))
            def kube(args,**kwargs):
                if args[:2]==['get','pod']:return json.dumps(pod)
                if 'pidof' in args[7]:return '17\n12345\n'
                self.assertEqual(args[-3:],['17','12345','tikv-server'])
                self.assertIn('kill -STOP "$1"',args[7])
                journal=json.loads((exp.directory/'environment.json').read_text())
                self.assertEqual(journal['suspended'],[entry])
                raise RuntimeError('uncertain exec response after SIGSTOP')
            with mock.patch.object(exp,'kubectl',side_effect=kube),mock.patch.object(exp,'record'):
                with self.assertRaisesRegex(RuntimeError,'uncertain'):
                    exp.suspend('tc-tikv-0','tikv','tikv-server')
            restored=run.Experiment(exp.directory)
            self.assertEqual(restored.suspended,[entry])
            def resume(args,**kwargs):
                if args[:2]==['get','pod']:return json.dumps(pod)
                self.assertEqual(args[-3:],['17','12345','tikv-server'])
                self.assertNotIn('pidof',args[7])
                self.assertLess(args[7].index('awk'),args[7].index('kill -CONT'))
                return 'resumed\n'
            with mock.patch.object(restored,'kubectl',side_effect=resume),mock.patch.object(restored,'record'):
                restored.restore_faults()
            self.assertEqual(restored.suspended,[])
            self.assertEqual(json.loads((exp.directory/'environment.json').read_text())['suspended'],[])

    def test_fault_cleanup_never_signals_a_replaced_container_or_reused_pid(self):
        for replaced_container in [True,False]:
            with self.subTest(replaced_container=replaced_container),tempfile.TemporaryDirectory() as raw:
                exp,pod,entry=self.process_fixture(Path(raw));exp.suspended=[entry]
                if replaced_container:
                    pod['status']['containerStatuses'][0]['containerID']='containerd://replacement'
                def kube(args,**kwargs):
                    if args[:2]==['get','pod']:return json.dumps(pod)
                    self.assertFalse(replaced_container,'replacement container must not receive exec')
                    self.assertIn('echo pid-replaced; exit 0',args[7])
                    self.assertLess(args[7].index('echo pid-replaced; exit 0'),args[7].index('kill -CONT'))
                    self.assertNotIn('pidof',args[7])
                    return 'pid-replaced\n'
                with mock.patch.object(exp,'kubectl',side_effect=kube),mock.patch.object(exp,'record') as record:
                    exp.restore_faults()
                self.assertEqual(exp.suspended,[])
                self.assertEqual(record.call_args.kwargs['outcome'],'container-replaced' if replaced_container else 'pid-replaced')

    def test_fault_injection_rejects_pid_one_before_recording_or_signaling(self):
        with tempfile.TemporaryDirectory() as raw:
            exp,pod,_=self.process_fixture(Path(raw))
            def kube(args,**kwargs):
                return json.dumps(pod) if args[:2]==['get','pod'] else '1\n12345\n'
            with mock.patch.object(exp,'kubectl',side_effect=kube) as request, \
                    self.assertRaisesRegex(RuntimeError,'PID 1'):
                exp.suspend('tc-tikv-0','tikv','tikv-server')
            self.assertEqual(exp.suspended,[])
            self.assertFalse(any('kill -STOP' in str(call) for call in request.call_args_list))

    def test_fault_injection_requires_observed_kernel_stop_state(self):
        for response in ('stopped\n','running\n'):
            with self.subTest(response=response),tempfile.TemporaryDirectory() as raw:
                exp,pod,entry=self.process_fixture(Path(raw))
                def kube(args,**kwargs):
                    if args[:2]==['get','pod']:return json.dumps(pod)
                    if 'pidof' in args[7]:return '17\n12345\n'
                    self.assertIn('T|t)',args[7])
                    return response
                with mock.patch.object(exp,'kubectl',side_effect=kube),mock.patch.object(exp,'record'):
                    if response=='stopped\n':exp.suspend('tc-tikv-0','tikv','tikv-server')
                    else:
                        with self.assertRaisesRegex(RuntimeError,'stopped process'):
                            exp.suspend('tc-tikv-0','tikv','tikv-server')
                self.assertEqual(exp.suspended,[entry])

    def test_fault_injection_rejects_multiple_pids_and_unpinned_journals(self):
        with tempfile.TemporaryDirectory() as raw:
            exp,pod,entry=self.process_fixture(Path(raw))
            def kube(args,**kwargs):
                return json.dumps(pod) if args[:2]==['get','pod'] else '17 18\n12345\n'
            with mock.patch.object(exp,'kubectl',side_effect=kube),mock.patch.object(exp,'record'):
                with self.assertRaisesRegex(RuntimeError,'one exact'):
                    exp.suspend('tc-tikv-0','tikv','tikv-server')
            self.assertEqual(exp.suspended,[])
            for invalid in [{**entry,'pid':'17; unsafe'},['tc-tikv-0','tikv','tikv-server']]:
                exp.suspended=[invalid]
                with mock.patch.object(exp,'kubectl') as request,self.assertRaisesRegex(RuntimeError,'fault cleanup failed'):
                    exp.restore_faults()
                request.assert_not_called()
                self.assertEqual(exp.suspended,[invalid])

    def test_pod_evidence_redacts_both_minio_root_credentials(self):
        pod={'spec':{'containers':[{'env':[
            {'name':'MINIO_ROOT_USER','value':'fixture-minio-key'},
            {'name':'MINIO_ROOT_PASSWORD','value':'fixture-minio-password'},
            {'name':'DFS_S3_KEY_ID','value':'fixture-dfs-key'},
            {'name':'DFS_IMMUTABLE_GC','value':'true'}]}]}}
        redacted=run.Experiment.redacted(pod)
        text=json.dumps(redacted)
        for private in ['fixture-minio-key','fixture-minio-password','fixture-dfs-key']:
            self.assertNotIn(private,text)
        self.assertEqual(redacted['spec']['containers'][0]['env'][-1]['value'],'true')

    def test_full_snapshot_missing_data_is_not_ready_not_typeerror(self):
        with tempfile.TemporaryDirectory() as raw:
            exp=self.setup_exp(Path(raw))
            exp.state['stores'].update({'1':{'pod':'tc-tikv-0'},'3':{'pod':'tc-tikv-1'}})
            exp.state['pd_pods']=['tc-pd-0']
            region={'leader':{'id':11,'store_id':1},'peers':[{'id':11,'store_id':1},{'id':22,'store_id':2,'is_witness':True},{'id':33,'store_id':3}]}
            f_calls=[]
            def local(store_id,region_id):
                if store_id==2:return state_value(truncated_index=10)
                if store_id==1:return state_value(False,store_id=1,peer_id=11)
                f_calls.append(None)
                if len(f_calls)<=3:return state_value(False,store_id=3,peer_id=33,last_index=50,applied_index=50,truncated_index=10,data_persisted_log_index=40)
                if len(f_calls)==4:return state_value(False,store_id=3,peer_id=33,raft_role='Leader',term=6,applied_index=None,has_data_shard=False)
                if len(f_calls)==5:return state_value(False,store_id=3,peer_id=33,raft_role='Leader',term=6,applied_index=99)
                if len(f_calls)==6:return state_value(False,store_id=3,peer_id=33,raft_role='Leader',term=5)
                return state_value(False,store_id=3,peer_id=33,raft_role='Leader',term=6)
            def wait(callback,message,timeout=120):
                for _ in range(4):
                    result=callback()
                    if result:return result
                raise AssertionError(message)
            checksum=[{'n':4,'checksum':'1000'}]
            with mock.patch.object(exp,'table_regions',return_value=[100]), mock.patch.object(exp,'region',return_value=region), mock.patch.object(exp,'compatible',return_value=True), mock.patch.object(exp,'local',side_effect=local), mock.patch.object(exp,'wait',side_effect=wait), mock.patch.object(exp,'log_cursor',return_value={}), mock.patch.object(exp,'isolate',side_effect=['f-policy','l-policy']), mock.patch.object(exp,'unisolate'), mock.patch.object(exp,'suspend'), mock.patch.object(exp,'restore_faults'), mock.patch.object(exp,'freeze_steady_scheduling'), mock.patch.object(exp,'restore_steady_scheduling'), mock.patch.object(exp,'sql',side_effect=[[],checksum,checksum,[]]), mock.patch.object(exp,'record'), mock.patch.object(exp,'capture_metrics'), mock.patch.object(exp,'recovery_logs'):
                exp.recovery(snapshot=False,pd_down=False)
            self.assertGreaterEqual(len(f_calls),7)

    def test_pd_down_recovery_commits_after_transfer_and_always_restores_fixture(self):
        for snapshot in (False,True):
            for failure in ('none','commit','caught-up','restart'):
                with self.subTest(snapshot=snapshot,failure=failure), tempfile.TemporaryDirectory() as raw:
                    exp=self.setup_exp(Path(raw))
                    exp.state['stores'].update({'1':{'pod':'tc-tikv-0','status_address':'full-0:20180'},
                                                '3':{'pod':'tc-tikv-1','status_address':'full-1:20180'}})
                    exp.state['pd_pods']=['tc-pd-0']
                    exp.state['keyspace_id']=1
                    region={'id':100,'epoch':{'version':1,'conf_ver':1},'leader':{'id':11,'store_id':1},
                            'peers':[{'id':11,'store_id':1},{'id':22,'store_id':2,'is_witness':True},{'id':33,'store_id':3}]}
                    flags={'pd_stopped':False,'prepared':False,'recovered':False,'flushed':False}
                    follower_samples=[]
                    events=[]
                    checksum=[{'n':5,'checksum':1000}]
                    native=mock.Mock()
                    def prepare(**kwargs):
                        self.assertFalse(flags['pd_stopped'])
                        self.assertEqual(kwargs['anchor_row'],101)
                        flags['prepared']=True;events.append('prewritten')
                    native.prepare.side_effect=prepare
                    def commit(**kwargs):
                        self.assertTrue(flags['pd_stopped'])
                        self.assertTrue(flags['recovered'])
                        self.assertIn('transfer-proved',events)
                        self.assertEqual(kwargs['failed_store'],1)
                        events.append('native-commit')
                        if failure=='commit':raise RuntimeError('native commit failed')
                        return {'region_id':100,'row':1,'pd_down':True,'value_sha256':'a'*64}
                    native.commit_and_read.side_effect=commit
                    def native_cleanup():
                        self.assertFalse(flags['pd_stopped'])
                        flags['prepared']=False;events.append('native-cleaned')
                    native.cleanup.side_effect=native_cleanup
                    def sql(text):
                        self.assertFalse(flags['pd_stopped'],'no SQL/TSO during PD outage')
                        if text.startswith('SELECT COUNT'):
                            self.assertFalse(flags['prepared'],'SQL must not scan the prewritten row')
                            return checksum
                        if text.startswith('SELECT TIDB_TABLE_ID'):return [{'TIDB_TABLE_ID':7}]
                        return []
                    def local(store_id,region_id):
                        if store_id==2:return state_value(control_applied_index=120,truncated_index=60 if flags['flushed'] else 10)
                        if store_id==1:return state_value(False,store_id=1,peer_id=11,commit_index=110 if flags['prepared'] else 100)
                        follower_samples.append(None)
                        last=110 if failure=='caught-up' and len(follower_samples)>=(4 if snapshot else 3) else 50
                        return state_value(False,store_id=3,peer_id=33,last_index=120 if flags['recovered'] else last,
                                           applied_index=120 if flags['recovered'] else 50,
                                           raft_role='Leader' if flags['recovered'] else 'Follower',term=6 if flags['recovered'] else 5)
                    def wait(callback,message,timeout=120):
                        for _ in range(4):
                            value=callback()
                            if value:return value
                        raise AssertionError(message)
                    def suspend(pod,*args):
                        if pod=='tc-pd-0':flags['pd_stopped']=True
                    def restore():
                        flags['pd_stopped']=False;events.append('faults-restored')
                    def flush(*args,**kwargs):flags['flushed']=True
                    def snapshot_gap(*args):
                        self.assertTrue(flags['prepared'])
                        self.assertTrue(flags['flushed'])
                        self.assertFalse(flags['pd_stopped'])
                        events.append('gc-policy-restored')
                        return local(2,100)
                    with contextlib.ExitStack() as stack:
                        patches={'table_regions':mock.Mock(return_value=[100]),'region':mock.Mock(return_value=region),
                                 'compatible':mock.Mock(return_value=True),'local':mock.Mock(side_effect=local),
                                 'wait':mock.Mock(side_effect=wait),'log_cursor':mock.Mock(return_value={}),
                                 'native_write_probe':mock.Mock(return_value=native),
                                 'freeze_steady_scheduling':mock.Mock(),
                                 'restore_steady_scheduling':mock.Mock(side_effect=lambda:events.append('scheduling-restored')),
                                 'isolate':mock.Mock(side_effect=['f-policy','l-policy']),
                                 'restart_isolated_follower':mock.Mock(side_effect=(RuntimeError('restart failed') if failure=='restart'
                                     else lambda peer,rid:local(peer['store_id'],rid))),
                                 'unisolate':mock.Mock(side_effect=lambda policy:flags.__setitem__('recovered',True)),
                                 'suspend':mock.Mock(side_effect=suspend),'restore_faults':mock.Mock(side_effect=restore),
                                 'sql':mock.Mock(side_effect=sql),'http':mock.Mock(side_effect=flush),
                                 'prepare_snapshot_log_gap':mock.Mock(side_effect=snapshot_gap),
                                 'pd':mock.Mock(side_effect=RuntimeError('PD unavailable')),'record':mock.Mock(),
                                 'capture_metrics':mock.Mock(),'capture_recovery_failure':mock.Mock(),
                                 'recovery_logs':mock.Mock(side_effect=lambda *args:events.append('transfer-proved')),
                                 'capture_recovery_failure':mock.Mock()}
                        for name,value in patches.items():stack.enter_context(mock.patch.object(exp,name,value))
                        if failure!='none':
                            error={'commit':'native commit failed','caught-up':'F caught up before fault',
                                   'restart':'restart failed'}[failure]
                            with self.assertRaisesRegex(RuntimeError,error):
                                exp.recovery(snapshot=snapshot,pd_down=True,
                                             follower_restart_isolated=failure=='restart')
                        else:
                            exp.recovery(snapshot=snapshot,pd_down=True)
                            phase='snapshot-recovery' if snapshot else 'log-recovery'
                            proof=json.loads((exp.directory/(phase+'-native-pd-down.json')).read_text())
                            self.assertTrue(proof['pd_down'])
                            self.assertEqual(proof['snapshot_required'],snapshot)
                            self.assertEqual(proof['expected_commit_before_fault'],110)
                    self.assertEqual(events[-3:],['faults-restored','native-cleaned','scheduling-restored'])
                    patches['freeze_steady_scheduling'].assert_called_once_with(
                        'fault-'+('snapshot-recovery' if snapshot else 'log-recovery'),freeze_recovery=True)
                    native.cleanup.assert_called_once()
                    if failure=='caught-up':
                        native.commit_and_read.assert_not_called()
                        patches['suspend'].assert_not_called()
                    if snapshot and failure=='none':
                        patches['prepare_snapshot_log_gap'].assert_called_once_with(2,100,50)
                        self.assertLess(events.index('prewritten'),events.index('gc-policy-restored'))
                        self.assertLess(events.index('gc-policy-restored'),events.index('native-commit'))

    def test_snapshot_gc_restores_policy_before_outage_and_after_preparation_failures(self):
        for failure in ('none','checkpoint','parent','dependents','owner','gc','lost-reply','restore','not-normal'):
            with self.subTest(failure=failure), tempfile.TemporaryDirectory() as raw:
                exp=self.setup_exp(Path(raw));exp.state['owner_uid']='owned-marker'
                exp.save('environment.json',exp.state)
                flags={'watermark':90,'lowered':False,'normal_polls':0}
                writes=[]
                def http(url,method='GET',body=None,**kwargs):
                    self.assertEqual(url,'http://log:20180/config')
                    if method=='POST':
                        value=body['raftstore.witness-raft-disk-gc-high-watermark']
                        writes.append(value)
                        if value==90 and failure=='restore':raise RuntimeError('restore failed')
                        flags['watermark']=value
                        flags['lowered'] |= value==1
                        if value==1 and failure=='lost-reply':raise RuntimeError('lost update reply')
                        return ''
                    return {'raftstore':{'store-capability':'log-only',
                            'witness-raft-disk-gc-high-watermark':flags['watermark'],
                            'witness-raft-disk-pressure-high-watermark':90}}
                def local(*args):
                    normal=flags['watermark']==90
                    if normal and flags['lowered']:
                        flags['normal_polls']+=1
                        normal=flags['normal_polls']>=2 and failure!='not-normal'
                    gc={'safe_max_index':None if failure=='checkpoint' else 80,
                        'resources_normal':normal,'requested_by_disk_pressure':flags['watermark']==1,
                        'parent_region_id':1 if failure=='parent' else None,
                        'has_dependents':failure=='dependents','store_owner_active':failure=='owner'}
                    return state_value(truncated_index=60 if flags['lowered'] and failure!='gc' else 10,
                                       witness_gc=gc)
                def wait(callback,message,timeout):
                    for _ in range(3):
                        value=callback()
                        if value:return value
                    raise RuntimeError(message)
                with mock.patch.object(exp,'verify_owner'), mock.patch.object(exp,'http',side_effect=http), \
                        mock.patch.object(exp,'local',side_effect=local), mock.patch.object(exp,'wait',side_effect=wait):
                    if failure=='none':
                        state=exp.prepare_snapshot_log_gap(2,100,50)
                        self.assertGreater(state['truncated_index'],50)
                        self.assertTrue(state['witness_gc']['resources_normal'])
                        self.assertGreaterEqual(flags['normal_polls'],2)
                    else:
                        with self.assertRaises(RuntimeError):exp.prepare_snapshot_log_gap(2,100,50)
                if failure in ('checkpoint','parent','dependents','owner'):
                    self.assertEqual(writes,[])
                    self.assertFalse((exp.directory/run.WITNESS_GC_JOURNAL).exists())
                    continue
                self.assertEqual(writes,[1,90])
                journal=json.loads((exp.directory/run.WITNESS_GC_JOURNAL).read_text())
                self.assertEqual(journal['original'],90)
                self.assertEqual(journal['state'],'restoring' if failure=='restore' else 'restored')
                self.assertEqual(flags['watermark'],1 if failure=='restore' else 90)
                if failure=='restore':
                    # A new controller must reject another fault, then recover
                    # the exact original policy from the durable intent.
                    restarted=run.Experiment(exp.directory)
                    with mock.patch.object(restarted,'census') as census, \
                            self.assertRaisesRegex(RuntimeError,'restore-gc-policy'):
                        restarted.fault_preflight()
                    census.assert_not_called()
                    failure='none'
                    with mock.patch.object(restarted,'verify_owner'), \
                            mock.patch.object(restarted,'http',side_effect=http):
                        restarted.restore_witness_gc_policy()
                    self.assertEqual(flags['watermark'],90)
                if failure=='none':
                    # Restoring a completed journal must not replay any update.
                    with mock.patch.object(exp,'http') as remote:
                        exp.restore_witness_gc_policy()
                    remote.assert_not_called()

    def test_witness_gc_policy_rejects_invalid_config_and_changed_owner(self):
        with tempfile.TemporaryDirectory() as raw:
            exp=self.setup_exp(Path(raw));exp.state['owner_uid']='owned-marker'
            for mode,value,pressure in (('full',90,90),('log-only',True,90),('log-only',0,90),
                    ('log-only',100,90),('log-only','90',90),('log-only',90,None),
                    ('log-only',90,89),('log-only',90,True)):
                with self.subTest(mode=mode,value=value,pressure=pressure), \
                        mock.patch.object(exp,'http',return_value={'raftstore':{
                            'store-capability':mode,'witness-raft-disk-gc-high-watermark':value,
                            'witness-raft-disk-pressure-high-watermark':pressure}}), \
                        self.assertRaisesRegex(RuntimeError,'invalid live'):
                    exp.witness_gc_watermark(2)
            for value in (0,100,True,'90'):
                with mock.patch.object(exp,'http') as remote, self.assertRaises(ValueError):
                    exp.update_witness_gc_watermark(2,value)
                remote.assert_not_called()
            journal={**{key:exp.state[key] for key in (*run.IDENTITY_FIELDS,'owner_uid')},
                     'schema_version':1,'state':'lowering','store_id':2,'original':90}
            journal['owner_uid']='replacement-marker'
            exp.save(run.WITNESS_GC_JOURNAL,journal)
            with mock.patch.object(exp,'http') as remote, \
                    self.assertRaisesRegex(RuntimeError,'journal identity'):
                exp.restore_witness_gc_policy()
            remote.assert_not_called()

    def test_snapshot_recovery_rejects_process_pause_before_any_fault(self):
        with tempfile.TemporaryDirectory() as raw:
            exp=self.setup_exp(Path(raw))
            with mock.patch.object(exp,'fault_preflight') as preflight, \
                    mock.patch.object(exp,'isolate') as isolate, \
                    self.assertRaisesRegex(ValueError,'discarded buffered traffic'):
                exp.recovery(snapshot=True,pd_down=True,follower_process_pause=True)
            preflight.assert_not_called();isolate.assert_not_called()

    def test_restarted_follower_policy_allows_only_namespace_bootstrap_besides_dns(self):
        with tempfile.TemporaryDirectory() as raw:
            exp=self.setup_exp(Path(raw))
            exp.state['stores']['1']={'capability':'full-v1','pod':'tc-tikv-0'}
            with mock.patch.object(exp,'kubectl') as kubectl, mock.patch.object(exp,'record'):
                exp.isolate(1,allow_bootstrap=True)
            policy=json.loads(kubectl.call_args.kwargs['input_data'])['spec']
            self.assertEqual(policy['podSelector']['matchLabels'],{'statefulset.kubernetes.io/pod-name':'tc-tikv-0'})
            self.assertEqual(policy['ingress'],[{'ports':[{'protocol':'TCP','port':20180}]}])
            self.assertEqual(policy['egress'][1],{'to':[{'podSelector':{}}],
                'ports':[{'protocol':'TCP','port':2379},{'protocol':'TCP','port':9000}]})
            self.assertNotIn(20160,[port['port'] for rule in policy['egress'] for port in rule['ports']])
            self.assertEqual(len(exp.policies),1)

    def test_isolated_follower_restart_requires_new_identity_source_and_denied_connection(self):
        for case in ('ready','same-pod','wrong-peer','wrong-source','reachable','unrecorded-policy'):
            with self.subTest(case=case),tempfile.TemporaryDirectory() as raw:
                exp=self.setup_exp(Path(raw))
                exp.state['stores']['1']={'capability':'full-v1','pod':'tc-tikv-0','address':'full-0:20160'}
                policy='witness-e2e-'+exp.identity['run_id']+'-1'
                exp.policies=[] if case=='unrecorded-policy' else [policy]
                previous={'pod_uid':'old','container_id':'old-container'}
                current={'pod_uid':'new','container_id':'new-container'}
                pod={'metadata':{'uid':'old' if case=='same-pod' else 'new'},
                     'status':{'conditions':[{'type':'Ready','status':'True'}]}}
                state=state_value(False,store_id=1,peer_id=99 if case=='wrong-peer' else 11,last_index=50)
                actions=[]
                def kubectl(args,**kwargs):
                    actions.append(args)
                    if args[0]=='delete':return 'deleted'
                    if args[0]=='get':return json.dumps(pod)
                    return 'Git Commit Hash: '+('c'*40 if case=='wrong-source' else SHA)+'\n'
                def wait(callback,message,**kwargs):
                    result=callback()
                    if not result:raise RuntimeError(message)
                    return result
                with mock.patch.object(exp,'verify_owner'),mock.patch.object(exp,'container_identity',side_effect=[previous,current]), \
                        mock.patch.object(exp,'kubectl',side_effect=kubectl),mock.patch.object(exp,'local',return_value=state), \
                        mock.patch.object(exp,'wait',side_effect=wait),mock.patch.object(exp,'record'), \
                        mock.patch.object(exp,'remote',return_value=json.dumps({'connected':case=='reachable'})) as remote:
                    if case=='ready':
                        self.assertEqual(exp.restart_isolated_follower({'store_id':1,'id':11},100),state)
                        self.assertIn('socket.create_connection',remote.call_args.args[0])
                        self.assertEqual(remote.call_args.args[1],{'address':'full-0:20160'})
                    else:
                        with self.assertRaises(RuntimeError):exp.restart_isolated_follower({'store_id':1,'id':11},100)
                if case=='unrecorded-policy':self.assertFalse(actions)
                else:self.assertEqual(actions[0],['delete','pod','tc-tikv-0','--wait=true'])

    def test_pd_down_recovery_requires_installed_probe_before_any_fault(self):
        with tempfile.TemporaryDirectory() as raw:
            exp=self.setup_exp(Path(raw))
            region={'leader':{'id':11,'store_id':1},'peers':[{'id':11,'store_id':1},
                    {'id':22,'store_id':2,'is_witness':True},{'id':33,'store_id':3}]}
            with mock.patch.object(exp,'table_regions',return_value=[100]), \
                    mock.patch.object(exp,'region',return_value=region), \
                    mock.patch.object(exp,'compatible',return_value=True), \
                    mock.patch.object(exp,'capture_metrics'),mock.patch.object(exp,'log_cursor'), \
                    mock.patch.object(exp,'local',return_value=state_value(False)), \
                    mock.patch.object(exp,'freeze_steady_scheduling') as freeze, \
                    mock.patch.object(exp,'isolate') as isolate,mock.patch.object(exp,'suspend') as suspend, \
                    mock.patch.object(exp,'sql') as sql, \
                    self.assertRaisesRegex(RuntimeError,'install-native-probe'):
                exp.recovery(snapshot=False,pd_down=True)
            freeze.assert_not_called();isolate.assert_not_called();suspend.assert_not_called();sql.assert_not_called()

    def test_snapshot_proof_requires_an_ordered_send_from_w_to_the_exact_full(self):
        sends=[None,(2,100,33,80,60),(1,100,33,80,60),(2,999,33,80,60),
               (2,100,44,80,60),(2,100,33,59,60),(2,100,33,80,59)]
        cases=[(send,'between') for send in sends]+[((2,100,33,80,60),position) for position in ('before','after')]
        for send,position in cases:
            with self.subTest(send=send,position=position),tempfile.TemporaryDirectory() as raw:
                exp=self.setup_exp(Path(raw));exp.phase_name='snapshot-recovery'
                exp.record('recovery-boundary',witness_truncated_index=60,follower_last_index=50)
                lines=[{'message':'witness becomes temporary raft leader','tag':'[2:100:1]'},
                       {'message':'witness transfers leadership to recovered full voter','tag':'[2:100:1]','target':33}]
                if send is not None:
                    store,region,target,index,truncated=send
                    lines.insert({'before':0,'between':1,'after':2}[position],
                                 {'message':f'[{store}:{region}:1] send snapshot idx {index} to_peer {target}, truncated_idx {truncated}, truncated term 5, progress snapshot'})
                text='\n'.join(json.dumps(line) for line in lines)
                cursor={'inode':'7:8','offset':0}
                with mock.patch.object(exp,'log_cursor',return_value={'inode':'7:8','offset':len(text)}), \
                        mock.patch.object(exp,'kubectl',return_value=text), \
                        mock.patch.object(exp,'_follower_store',return_value=3), \
                        mock.patch.object(exp,'local',return_value={'truncated_index':80}):
                    if send==(2,100,33,80,60) and position=='between':
                        exp.recovery_logs(2,100,33,True,cursor)
                    else:
                        with self.assertRaisesRegex(RuntimeError,'W snapshot send'):
                            exp.recovery_logs(2,100,33,True,cursor)


class PdImageSourceTests(unittest.TestCase):
    def pull(self):
        return {'number':11370,'state':'open','draft':True,'base':{'ref':'master'},
                'head':{'sha':PD_SHA,'repo':{'full_name':'jiadebin/pd','private':False}}}

    def test_only_exact_dedicated_push_branch_derives_sha(self):
        self.assertEqual(pd_source.resolve_sha('push','refs/heads/codex/witness-pd-image-'+PD_SHA,''),PD_SHA)
        self.assertEqual(pd_source.resolve_sha('workflow_dispatch','refs/heads/codex/log-peer-foundation',PD_SHA),PD_SHA)
        for event,ref,override in [
            ('push','refs/heads/cloud-engine',''),
            ('push','refs/heads/codex/witness-pd-image-'+PD_SHA+'-extra',''),
            ('push','refs/heads/codex/witness-pd-image-'+PD_SHA,SHA),
            ('pull_request','refs/pull/6381/merge',PD_SHA),
        ]:
            with self.assertRaises(ValueError):pd_source.resolve_sha(event,ref,override)

    def test_public_draft_head_and_ancestor_are_accepted(self):
        api=mock.Mock(return_value=self.pull())
        value=pd_source.verify(PD_SHA,api)
        self.assertEqual(value['image'],'hub.pingcap.net/sunxiaoguang/serverless/pd:pd-logonly-'+PD_SHA+'-amd64-r3')
        api.assert_called_once_with('repos/tikv/pd/pulls/11370')
        api=mock.Mock(side_effect=[self.pull(),{'status':'ahead','merge_base_commit':{'sha':SHA}}])
        self.assertEqual(pd_source.verify(SHA,api)['pr_head_sha'],PD_SHA)
        self.assertEqual(api.call_args.args[0],'repos/jiadebin/pd/compare/'+SHA+'...'+PD_SHA)

    def test_source_verification_rejects_invalid_inputs_before_api(self):
        for sha in ['master','HEAD','a'*39,'A'*40,'a'*40+';echo unsafe']:
            api=mock.Mock()
            with self.assertRaises(ValueError):pd_source.verify(sha,api)
            api.assert_not_called()

    def test_private_closed_non_draft_or_wrong_repository_fails(self):
        examples=[]
        value=self.pull();value['head']['repo']['private']=True;examples.append(value)
        value=self.pull();value['head']['repo']['full_name']='other/pd';examples.append(value)
        value=self.pull();value['state']='closed';examples.append(value)
        value=self.pull();value['draft']=False;examples.append(value)
        value=self.pull();value['base']['ref']='release-nextgen-202603';examples.append(value)
        for value in examples:
            with self.assertRaises(ValueError):pd_source.verify(PD_SHA,lambda _:value)

    def test_unrelated_or_descendant_commit_fails(self):
        for comparison in [{'status':'behind','merge_base_commit':{'sha':PD_SHA}},
                           {'status':'diverged','merge_base_commit':{'sha':'d'*40}},
                           {'status':'ahead','merge_base_commit':{'sha':'d'*40}}]:
            api=mock.Mock(side_effect=[self.pull(),comparison])
            with self.assertRaises(ValueError):pd_source.verify(SHA,api)

    def test_final_image_guard_requires_exact_revision_and_successful_processes(self):
        workflow=(SOURCE.parents[1]/'.github/workflows/witness-pd-image.yml').read_text()
        block=workflow.split('      - name: Verify final image exact binary revision\n',1)[1].split('      - name: Publish',1)[0]
        script=textwrap.dedent(block.split('        run: |\n',1)[1])
        subprocess.run(['bash','-n'],input=script,text=True,check=True,capture_output=True)
        # Execute the published workflow body without starting Docker or using a network.
        docker=r'''docker() {
            if [ "${!#}" = "--version" ]; then
                [ "$WITNESS_FAKE_VERSION_EXIT" = 0 ] || return "$WITNESS_FAKE_VERSION_EXIT"
                printf '%s\n' "$WITNESS_FAKE_VERSION"
            else
                [ "$WITNESS_FAKE_HASH_EXIT" = 0 ] || return "$WITNESS_FAKE_HASH_EXIT"
                printf '%064d  /pd-server\n' 0
            fi
        }
'''
        release='v9.0.0-beta.2.pre'
        exact='Release Version: '+release+'\nKernel Type: Next Generation\nGit Commit Hash: '+PD_SHA
        fixtures=[('exact',exact,0,0,0),('wrong','Release Version: '+release+'\nGit Commit Hash: '+SHA,0,0,1),
                  ('short','Release Version: '+release+'\nGit Commit Hash: '+PD_SHA[:12],0,0,1),
                  ('duplicate',exact+'\nGit Commit Hash: '+PD_SHA,0,0,1),
                  ('classic kernel',exact.replace('Next Generation','Classic'),0,0,1),
                  ('wrong release','Release Version: v0.0.0\nGit Commit Hash: '+PD_SHA,0,0,1),
                  ('missing','Git Commit Hash: '+PD_SHA,0,0,1),
                  ('version process failed',exact,17,0,17),('checksum process failed',exact,0,19,19)]
        for name,version,version_exit,hash_exit,expected in fixtures:
            with self.subTest(name=name):
                environment={**os.environ,'PD_SHA':PD_SHA,'PD_IMAGE':'fixture-local-only',
                             'PD_RELEASE_VERSION':release,
                             'WITNESS_FAKE_VERSION':version,'WITNESS_FAKE_VERSION_EXIT':str(version_exit),
                             'WITNESS_FAKE_HASH_EXIT':str(hash_exit)}
                result=subprocess.run(['bash','-c',docker+script],capture_output=True,text=True,env=environment)
                self.assertEqual(result.returncode,expected,result.stderr)

    def test_workflow_separates_credentials_from_build_and_pins_actions(self):
        workflow=(SOURCE.parents[1]/'.github/workflows/witness-pd-image.yml').read_text()
        self.assertIn("- 'codex/witness-pd-image-*'",workflow)
        self.assertNotIn('pull_request:',workflow)
        self.assertNotIn('schedule:',workflow)
        self.assertIn('repository: jiadebin/pd',workflow)
        self.assertIn('fetch-depth: 1',workflow)
        self.assertIn('PD_RELEASE_VERSION: v9.0.0-beta.2.pre',workflow)
        self.assertNotIn('git -C pd-source describe',workflow)
        uses=re.findall(r'uses:\s+(\S+)',workflow)
        self.assertTrue(uses)
        self.assertTrue(all(re.fullmatch(r'actions/checkout@[0-9a-f]{40}',item) for item in uses))
        build=workflow.split('- name: Build only the companion PD binaries',1)[1].split('- name: Publish',1)[0]
        self.assertNotIn('HARBOR_TOKEN',build)
        self.assertNotIn('GH_TOKEN',build)
        self.assertIn('--password-stdin',workflow)
        runtime=workflow.split('- name: Verify final image exact binary revision',1)[1].split('- name: Publish',1)[0]
        self.assertIn('--pull=never --network none --platform linux/amd64',runtime)
        self.assertIn('"$PD_IMAGE" --version',runtime)
        self.assertIn('test "$actual_sha" = "$PD_SHA"',runtime)
        self.assertIn('test "$actual_release" = "$PD_RELEASE_VERSION"',runtime)
        self.assertIn('test "$actual_kernel" = "Next Generation"',runtime)
        self.assertIn('--entrypoint sha256sum "$PD_IMAGE" /pd-server',runtime)
        self.assertNotIn('HARBOR_TOKEN',runtime)
        self.assertNotIn('GH_TOKEN',runtime)
        self.assertIn('check_companion_image_absent.py',workflow)
        self.assertIn('group: witness-pd-image-publication',workflow)
        dockerfile=(SOURCE/'Dockerfile.pd').read_text()
        self.assertIn('make NEXT_GEN=1 DASHBOARD=0 SWAGGER=0 RELEASE_VERSION="$PD_RELEASE_VERSION" build',dockerfile)
        self.assertIn('ARG PD_RELEASE_VERSION',dockerfile)
        self.assertIn('FROM registry-mirror.pingcap.net/library/golang:1.27.3-alpine@sha256:d200d2dd76b03a99b52651fd1325aff7dcd35422c35c01bac56571b0507f3deb AS builder',dockerfile)
        self.assertNotIn('ARG GITHUB_TOKEN',dockerfile)
        self.assertNotIn('ARG HARBOR',dockerfile)
        for line in dockerfile.splitlines():
            if line.startswith('FROM '):self.assertRegex(line,r'@sha256:[0-9a-f]{64}')


class TidbImageSourceTests(unittest.TestCase):
    def pull(self):
        return {'number':72434,'state':'open','draft':True,
                'base':{'ref':'release-nextgen-202603','repo':{'full_name':'pingcap/tidb'}},
                'head':{'sha':TIDB_SHA,'repo':{'full_name':'jiadebin/tidb','private':False}}}

    def test_only_exact_dedicated_push_branch_derives_sha(self):
        self.assertEqual(tidb_source.resolve_sha('push','refs/heads/codex/witness-tidb-image-'+TIDB_SHA,''),TIDB_SHA)
        self.assertEqual(tidb_source.resolve_sha('workflow_dispatch','refs/heads/codex/log-peer-foundation',TIDB_SHA),TIDB_SHA)
        for event,ref,override in [
            ('push','refs/heads/codex/log-peer-foundation',''),
            ('push','refs/heads/codex/witness-pd-image-'+TIDB_SHA,''),
            ('push','refs/heads/codex/witness-tidb-image-'+TIDB_SHA+'-extra',''),
            ('push','refs/heads/codex/witness-tidb-image-'+TIDB_SHA,SHA),
            ('pull_request','refs/pull/6381/merge',TIDB_SHA),
        ]:
            with self.assertRaises(ValueError):tidb_source.resolve_sha(event,ref,override)

    def test_reviewed_public_head_records_compiled_client_pin(self):
        api=mock.Mock(return_value=self.pull())
        value=tidb_source.verify(TIDB_SHA,api)
        self.assertEqual(value['tidb_sha'],TIDB_SHA)
        self.assertEqual(value['image'],'hub.pingcap.net/sunxiaoguang/serverless/tidb:tidb-logonly-'+TIDB_SHA+'-amd64-r2')
        self.assertEqual(value['client_go_sha'],'04e7c80322f31101702b8c431c0a7241a0ae5ff3')
        self.assertEqual(value['client_go_version'],'v2.0.8-0.20261027055253-04e7c80322f3')
        api.assert_called_once_with('repos/pingcap/tidb/pulls/72434')

    def test_reviewed_pin_can_remain_a_proven_ancestor(self):
        pull=self.pull();pull['head']['sha']='d'*40
        api=mock.Mock(side_effect=[pull,{'status':'ahead','merge_base_commit':{'sha':TIDB_SHA}}])
        self.assertEqual(tidb_source.verify(TIDB_SHA,api)['pr_head_sha'],'d'*40)
        self.assertEqual(api.call_args.args[0],'repos/jiadebin/tidb/compare/'+TIDB_SHA+'...'+'d'*40)

    def test_older_draft_or_invalid_sha_rejected_before_api(self):
        for sha in ['master','HEAD','a'*39,'A'*40,'a'*40+';echo unsafe',SHA,
                    'cbcf5c5bd0e2ebfe289dd907dc24f9c669c64ac6']:
            api=mock.Mock()
            with self.assertRaises(ValueError):tidb_source.verify(sha,api)
            api.assert_not_called()

    def test_public_draft_identity_and_ancestry_are_required(self):
        examples=[]
        for field,value in [('private',True),('full_name','other/tidb')]:
            pull=self.pull();pull['head']['repo'][field]=value;examples.append(pull)
        for field,value in [('state','closed'),('draft',False),('number',72435)]:
            pull=self.pull();pull[field]=value;examples.append(pull)
        pull=self.pull();pull['base']['ref']='master';examples.append(pull)
        pull=self.pull();pull['base']['repo']['full_name']='other/tidb';examples.append(pull)
        pull=self.pull();pull['head']['repo']=None;examples.append(pull)
        pull=self.pull();pull['head']['sha']='not-a-sha';examples.append(pull)
        for pull in examples:
            with self.assertRaises(ValueError):tidb_source.verify(TIDB_SHA,lambda _:pull)
        for comparison in [{'status':'behind','merge_base_commit':{'sha':TIDB_SHA}},
                           {'status':'diverged','merge_base_commit':{'sha':'d'*40}},
                           {'status':'ahead','merge_base_commit':{'sha':'d'*40}},
                           {'status':'identical','merge_base_commit':{'sha':TIDB_SHA}}]:
            pull=self.pull();pull['head']['sha']='d'*40
            api=mock.Mock(side_effect=[pull,comparison])
            with self.assertRaises(ValueError):tidb_source.verify(TIDB_SHA,api)

    def test_workflow_public_source_pins_actions_and_isolates_credentials(self):
        workflow=(SOURCE.parents[1]/'.github/workflows/witness-tidb-image.yml').read_text()
        self.assertIn("- 'codex/witness-tidb-image-*'",workflow)
        self.assertNotIn('pull_request:',workflow)
        self.assertNotIn('schedule:',workflow)
        self.assertIn('repository: jiadebin/tidb',workflow)
        self.assertIn('verify_tidb_source.py',workflow)
        self.assertNotIn('verify_pd_source.py',workflow)
        uses=re.findall(r'uses:\s+(\S+)',workflow)
        self.assertTrue(uses)
        self.assertTrue(all(re.fullmatch(r'actions/checkout@[0-9a-f]{40}',item) for item in uses))
        build=workflow.split('- name: Build the NextGen companion TiDB binary',1)[1].split('- name: Publish',1)[0]
        self.assertNotIn('HARBOR_TOKEN',build)
        self.assertNotIn('GH_TOKEN',build)
        self.assertIn('EXPECTED_CLIENT_VERSION',build)
        self.assertIn("DOCKER_BUILDKIT: '1'",build)
        self.assertIn('--password-stdin',workflow)
        self.assertIn('check_companion_image_absent.py',workflow)
        self.assertIn('group: witness-tidb-image-publication',workflow)
        self.assertNotIn('daily',workflow)
        before_publish=workflow.split('- name: Publish',1)[0]
        self.assertNotIn('secrets.HARBOR',before_publish)

    def test_dockerfile_uses_pinned_nextgen_cgo_and_checks_real_binary(self):
        dockerfile=(SOURCE/'Dockerfile.tidb').read_text()
        self.assertIn('golang:1.25.12-bookworm@sha256:',dockerfile)
        self.assertIn('ENV GOTOOLCHAIN=local',dockerfile)
        self.assertIn('command -v gcc',dockerfile)
        self.assertIn('NEXT_GEN=1 CGO_ENABLED=1 GOFLAGS=-mod=readonly make server',dockerfile)
        self.assertIn('go version -m bin/tidb-server',dockerfile)
        self.assertIn('vcs.revision=$EXPECTED_TIDB_SHA',dockerfile)
        self.assertIn('vcs.modified=false',dockerfile)
        self.assertIn('github.com/jiadebin/client-go/v2',dockerfile)
        self.assertIn('ln -sf bash /bin/sh',dockerfile)
        self.assertIn("/bin/sh -c 'set -o pipefail'",dockerfile)
        self.assertIn('&& /tidb-server -V',dockerfile)
        rules=(SOURCE/'Dockerfile.tidb.dockerignore').read_text().splitlines()
        self.assertFalse([line for line in rules if line.strip() and not line.lstrip().startswith('#')],
                         'the exact public tracked tree must stay available for the VCS stamp')
        self.assertNotIn('ARG GITHUB_TOKEN',dockerfile)
        self.assertNotIn('ARG HARBOR',dockerfile)
        for line in dockerfile.splitlines():
            if line.startswith('FROM '):
                self.assertTrue(line.startswith('FROM registry-mirror.pingcap.net/'))
                self.assertRegex(line,r'@sha256:[0-9a-f]{64}')


class CompanionImageAbsenceTests(unittest.TestCase):
    def image(self,component='tidb'):
        return 'hub.pingcap.net/sunxiaoguang/serverless/'+component+':'+component+'-logonly-'+SHA+'-amd64-r2'

    def test_only_exact_harbor_or_docker_missing_response_is_accepted(self):
        for component in ['pd','tidb']:
            image=self.image(component)
            for error in ['unknown: artifact '+image.split('/',1)[1]+' not found', 'no such manifest: '+image]:
                runner=mock.Mock(return_value=subprocess.CompletedProcess([],1,stdout='',stderr=error+'\n'))
                image_absence.check_absent(image,runner)
                runner.assert_called_once_with(['docker','manifest','inspect',image],capture_output=True,text=True,check=False)

    def test_existing_tag_always_refuses_overwrite(self):
        runner=mock.Mock(return_value=subprocess.CompletedProcess([],0,stdout='{}',stderr=''))
        with self.assertRaisesRegex(RuntimeError,'refusing to overwrite'):
            image_absence.check_absent(self.image(),runner)

    def test_auth_transport_ambiguous_or_wrong_image_errors_fail_closed(self):
        image=self.image()
        missing='unknown: artifact '+image.split('/',1)[1]+' not found'
        errors=['401 Unauthorized','403 Forbidden','denied: requested access to resource is denied',
                'unauthorized: authentication required','connection refused','TLS handshake timeout',
                'x509: certificate signed by unknown authority','no such host','',
                missing+'\nunauthorized: fixture-secret-token',
                'unknown: artifact other/repo:tag not found','no such manifest: '+self.image('pd')]
        for error in errors:
            runner=mock.Mock(return_value=subprocess.CompletedProcess([],1,stdout='',stderr=error))
            with self.assertRaises(RuntimeError) as caught:image_absence.check_absent(image,runner)
            self.assertNotIn('fixture-secret-token',str(caught.exception))
        for code,stdout in [(125,''),(1,'{"schemaVersion":2}')]:
            runner=mock.Mock(return_value=subprocess.CompletedProcess([],code,stdout=stdout,stderr=missing))
            with self.assertRaises(RuntimeError):image_absence.check_absent(image,runner)

    def test_only_scoped_full_sha_tags_can_be_probed(self):
        for image in ['hub.pingcap.net/sunxiaoguang/serverless/tikv:'+SHA,
                      'hub.pingcap.net/sunxiaoguang/serverless/tidb:daily',
                      self.image().replace(SHA,'A'*40),self.image().replace(SHA,'a'*39),
                      self.image().replace('tidb:tidb-','tidb:pd-'),self.image()+';echo unsafe']:
            runner=mock.Mock()
            with self.assertRaises(ValueError):image_absence.check_absent(image,runner)
            runner.assert_not_called()


class DfsReaderEvidenceTests(unittest.TestCase):
    def fixture(self,directory):
        output,manifest,_=initial(directory);exp=run.Experiment(output)
        worker=next(i for i in manifest['items'] if i['name']=='tikv-worker')['spec']['container']
        container={'name':'tikv-worker','image':worker['image'],
                   'env':[{'name':k,'value':v} for k,v in worker['env'].items()]}
        pod={'metadata':{'name':'tikv-worker-owned','uid':'worker-uid'},'spec':{'containers':[container]},
             'status':{'containerStatuses':[{'name':'tikv-worker','containerID':'containerd://worker',
                'imageID':'hub.pingcap.net/example/tikv@sha256:'+'c'*64,
                'state':{'running':{'startedAt':'2026-10-27T00:00:00Z'}}}]}}
        config={'dfs':{'backend':'s3','prefix':exp.identity['dfs_prefix'],'s3-bucket':exp.identity['dfs_bucket'],
                       's3-endpoint':'http://minio-peer:9000','s3-region':'us-east-1','immutable-gc':True,
                       's3-secret-key':'fixture-reader-secret'},'cop-addr':'0.0.0.0:9500'}
        return exp,pod,config

    def kube(self,config,version=SHA,pods=None,config_map=None):
        def request(args,**kwargs):
            if args[:2]==['get','pods']:return json.dumps({'items':pods})
            if args[:3]==['get','configmap','tikv-worker-config']:
                return json.dumps({'data':config_map})
            if args[0]=='exec':return 'Git Commit Hash: '+version
            if args[0]=='logs':
                self.assertIn('--since-time=2026-10-27T00:00:00Z',args)
                return '2026-10-27T00:00:01Z INFO using config, config: '+json.dumps(config)
            raise AssertionError('unexpected kubectl command')
        return request

    def test_effective_config_parser_accepts_real_log_forms_and_rejects_ambiguity(self):
        config={'dfs':{'immutable-gc':True,'s3-secret-key':'fixture-reader-secret'}}
        for text in ['2026-10-27T00:00:01Z INFO using config, config: '+json.dumps(config),
                     'INFO using config, config: '+json.dumps(json.dumps(config)),
                     '2026-10-27T00:00:01Z '+json.dumps({'msg':'using config','config':config}),
                     json.dumps({'msg':'using config','config':json.dumps(config)})]:
            self.assertEqual(run.worker_startup_config(text),config)
        valid='INFO using config, config: '+json.dumps(config)
        for text in ['', 'INFO using config, config: not-json', 'INFO using config, config: {}',valid+'\n'+valid]:
            with self.assertRaises(RuntimeError):run.worker_startup_config(text)

    def test_worker_evidence_is_current_source_matched_and_secret_free(self):
        with tempfile.TemporaryDirectory() as raw:
            exp,pod,config=self.fixture(Path(raw))
            with mock.patch.object(exp,'kubectl',side_effect=self.kube(config)),mock.patch.object(exp,'http',return_value='metrics') as http:
                evidence=exp.worker_reader_evidence(pod)
            self.assertEqual(evidence['binary_sha'],SHA)
            self.assertEqual(evidence['pod_uid'],'worker-uid')
            self.assertTrue(evidence['effective_dfs']['immutable-gc'])
            self.assertEqual(evidence['environment']['DFS_IMMUTABLE_GC'],'true')
            self.assertNotIn('fixture-reader-secret',json.dumps(evidence))
            self.assertNotIn('fixture-secret',json.dumps(evidence))
            self.assertNotIn('DFS_S3_SECRET_KEY',evidence['environment'])
            http.assert_called_once_with('http://tikv-worker-peer:19000/metrics',json_response=False)

    def test_worker_evidence_resolves_rms_config_map_environment(self):
        with tempfile.TemporaryDirectory() as raw:
            exp,pod,config=self.fixture(Path(raw))
            config_map={item['name']:item.pop('value') for item in pod['spec']['containers'][0]['env']}
            for item in pod['spec']['containers'][0]['env']:
                item['valueFrom']={'configMapKeyRef':{'name':'tikv-worker-config','key':item['name']}}
            with mock.patch.object(exp,'kubectl',side_effect=self.kube(config,config_map=config_map)),mock.patch.object(exp,'http',return_value='metrics'):
                evidence=exp.worker_reader_evidence(pod)
            self.assertEqual(evidence['environment']['DFS_IMMUTABLE_GC'],'true')
            self.assertEqual(evidence['environment']['DFS_PREFIX'],exp.identity['dfs_prefix'])

    def test_worker_environment_rejects_unresolved_optional_or_duplicate_refs(self):
        with tempfile.TemporaryDirectory() as raw:
            exp,pod,_=self.fixture(Path(raw))
            expected={'DFS_IMMUTABLE_GC':'true'}
            reference={'name':'DFS_IMMUTABLE_GC','valueFrom':{'configMapKeyRef':{
                'name':'tikv-worker-config','key':'DFS_IMMUTABLE_GC'}}}
            with mock.patch.object(exp,'kubectl',return_value=json.dumps({'data':{}})):
                with self.assertRaisesRegex(RuntimeError,'unresolved'):
                    exp.resolve_declared_environment({'env':[reference]},expected)
            optional=copy.deepcopy(reference)
            optional['valueFrom']['configMapKeyRef']['optional']=True
            with self.assertRaisesRegex(RuntimeError,'unresolved'):
                exp.resolve_declared_environment({'env':[optional]},expected)
            duplicate={'env':[{'name':'DFS_IMMUTABLE_GC','value':'true'},reference]}
            with self.assertRaisesRegex(RuntimeError,'duplicate'):
                exp.resolve_declared_environment(duplicate,expected)

    def test_worker_wrong_source_mode_namespace_environment_or_container_fails(self):
        with tempfile.TemporaryDirectory() as raw:
            exp,pod,config=self.fixture(Path(raw))
            cases=[]
            value=copy.deepcopy(config);value['dfs']['immutable-gc']=False;cases.append((pod,value,SHA))
            value=copy.deepcopy(config);value['dfs']['immutable-gc']='true';cases.append((pod,value,SHA))
            value=copy.deepcopy(config);value['dfs']['prefix']='other-run';cases.append((pod,value,SHA))
            value=copy.deepcopy(pod);value['spec']['containers'][0]['env']=[v for v in value['spec']['containers'][0]['env'] if v['name']!='DFS_IMMUTABLE_GC'];cases.append((value,config,SHA))
            value=copy.deepcopy(pod);value['status']['containerStatuses'][0]['state']={};cases.append((value,config,SHA))
            value=copy.deepcopy(pod);value['status']['containerStatuses'][0]['imageID']='missing-digest';cases.append((value,config,SHA))
            value=copy.deepcopy(pod);value['spec']['containers'][0]['image']=DIGEST;cases.append((value,config,SHA))
            cases.append((pod,config,PD_SHA))
            for candidate,cfg,version in cases:
                with mock.patch.object(exp,'kubectl',side_effect=self.kube(cfg,version)),mock.patch.object(exp,'http') as http:
                    with self.assertRaises(RuntimeError):exp.worker_reader_evidence(candidate)
                http.assert_not_called()

    def test_gc_rechecks_worker_every_store_and_collector_before_saving_evidence(self):
        with tempfile.TemporaryDirectory() as raw:
            exp,pod,config=self.fixture(Path(raw))
            exp.state['stores']={'1':{'pod':'tc-tikv-0','status_address':'store1:20180'},
                                 '2':{'pod':'logs-tikv-0','status_address':'store2:20180'}}
            def response(url,**kwargs):return 'metrics' if url.endswith('/metrics') else config
            with mock.patch.object(exp,'verify_owner'),mock.patch.object(exp,'kubectl',side_effect=self.kube(config,pods=[pod])),mock.patch.object(exp,'http',side_effect=response):
                exp.verify_gc_readers(exp.state['stores']['2'],config)
            evidence=json.loads((exp.directory/'gc-readers.json').read_text())
            self.assertEqual(set(evidence['stores']),{'1','2'})
            self.assertEqual(evidence['collector']['binary_sha'],SHA)
            self.assertNotIn('fixture-reader-secret',json.dumps(evidence))
            bad=copy.deepcopy(config);bad['dfs']['immutable-gc']=False
            def mismatch(url,**kwargs):return bad if 'store2:' in url else response(url,**kwargs)
            with mock.patch.object(exp,'verify_owner'),mock.patch.object(exp,'kubectl',side_effect=self.kube(config,pods=[pod])),mock.patch.object(exp,'http',side_effect=mismatch):
                with self.assertRaises(RuntimeError):exp.verify_gc_readers(exp.state['stores']['2'],config)
            with mock.patch.object(exp,'verify_owner'),mock.patch.object(exp,'kubectl',side_effect=self.kube(config,pods=[pod])),mock.patch.object(exp,'http',side_effect=response):
                with self.assertRaises(RuntimeError):exp.verify_gc_readers(exp.state['stores']['2'],bad)


if __name__=='__main__':
    unittest.main(verbosity=2)
