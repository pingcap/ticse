#!/usr/bin/env python3
# Copyright 2026 PingCAP, Inc.
"""Run isolated pool experiments, requiring evidence for every recovery step."""

from __future__ import annotations

import argparse
import concurrent.futures
import csv
import hashlib
import datetime as dt
import gzip
import json
import math
import os
from pathlib import Path
import re
import secrets
import subprocess
import time
import tomllib
import urllib.error
import urllib.parse
import urllib.request

from compare import validate_density
from native_probe import NativeWriteProbe, cleanup_native_probes, install_probe, require_idle
from witness_profile import (
    fault_mode, resources, shape, validate_store_pod_resources, validate_store_resources,
    validate_workload_pods,
)


ROOT = Path(__file__).resolve().parent
IDENTITY_FIELDS = ("run_id", "namespace", "tikv_sha", "pd_sha")
STATE_FIELDS = ("store_id", "peer_id", "region_id", "is_witness", "raft_role", "term",
                "last_index", "persisted_index", "commit_index", "applied_index",
                "control_applied_index", "data_persisted_log_index", "truncated_index",
                "has_data_shard")
WITNESS_GC_JOURNAL = "witness-gc-policy.json"
NODE_INSTANCE_TYPE_LABELS = ("node.kubernetes.io/instance-type",
                             "beta.kubernetes.io/instance-type")
NODE_TOPOLOGY_LABELS = ("topology.kubernetes.io/region", "topology.kubernetes.io/zone",
                        "failure-domain.beta.kubernetes.io/region",
                        "failure-domain.beta.kubernetes.io/zone")
NODE_RESOURCE_FIELDS = ("cpu", "memory", "ephemeral-storage", "pods")
HTTP_ERROR_PREFIX = "witness-http-error:"
HTTP_SCRIPT = r'''
import json,sys,urllib.error,urllib.request
p=json.load(sys.stdin)
body=p.get('body')
q=urllib.request.Request(p['url'],data=None if body is None else json.dumps(body).encode(),method=p['method'],headers={'Content-Type':'application/json'})
try:
 with urllib.request.urlopen(q,timeout=p['timeout']) as r:
  print(r.read().decode() or 'null')
except urllib.error.HTTPError as error:
 body=error.read(8193)
 print(p['error_prefix']+json.dumps({'status':error.code,'body':body[:8192].decode(errors='replace'),'truncated':len(body)>8192}))
'''
REGION_INVENTORY_SCRIPT = r'''
import gzip,json,sys,urllib.request
p=json.load(sys.stdin)
if p!={'url':'http://tc-pd:2379/pd/api/v1/regions'}:raise ValueError('invalid PD inventory request')
with urllib.request.urlopen(p['url'],timeout=30) as response:payload=json.load(response)
regions=payload.get('regions')
if not isinstance(regions,list) or not regions or payload.get('count')!=len(regions):raise RuntimeError('PD returned an incomplete Region inventory')
def peer(value):
 if not isinstance(value,dict):raise RuntimeError('PD returned an invalid peer')
 return {key:value[key] for key in ('id','store_id','role','role_name','is_witness') if key in value}
compact=[]
for region in regions:
 if not isinstance(region,dict):raise RuntimeError('PD returned an invalid Region')
 item={'id':region.get('id'),'epoch':region.get('epoch'),
       'peers':[peer(value) for value in region.get('peers',[])],
       'pending_peers':[peer(value) for value in region.get('pending_peers',[])]}
 down=[]
 for value in region.get('down_peers',[]):
  if not isinstance(value,dict):raise RuntimeError('PD returned an invalid down peer')
  down.append({'peer':peer(value.get('peer')),'down_seconds':value.get('down_seconds')})
 item['down_peers']=down;compact.append(item)
raw=json.dumps({'count':len(compact),'regions':compact},separators=(',',':'),sort_keys=True).encode()
print(gzip.compress(raw,compresslevel=6).hex())
'''
STATE_BATCH_SCRIPT = r'''
import concurrent.futures,json,sys,time,urllib.request
p=json.load(sys.stdin)
if not isinstance(p['requests'],list) or len(p['requests'])>128:raise ValueError('bounded peer batch required')
def fetch(q):
 started=time.monotonic()
 try:
  with urllib.request.urlopen(q['url'],timeout=5) as r:value=json.load(r)
  return {'request':q,'state':value,'elapsed_seconds':time.monotonic()-started}
 except Exception as e:return {'request':q,'error':str(e),'elapsed_seconds':time.monotonic()-started}
with concurrent.futures.ThreadPoolExecutor(max_workers=4) as pool:
 print(json.dumps(list(pool.map(fetch,p['requests']))))
'''
SQL_SCRIPT = r'''
import json,sys,pymysql
p=json.load(sys.stdin)
c=pymysql.connect(host=p['host'],port=4000,user=p['user'],password=p['password'],autocommit=True,connect_timeout=10,read_timeout=60,write_timeout=60)
with c:
 with c.cursor(pymysql.cursors.DictCursor) as cur:
  cur.execute(p['sql']); print(json.dumps(cur.fetchall(),default=str))
'''
DATA_FILE_INVENTORY_SCRIPT = r'''
import os,stat,sys
root=sys.argv[1]
device=os.lstat(root).st_dev
pending=[root];seen=set();blocks=0
while pending:
 path=pending.pop()
 try:
  item=os.lstat(path)
  if item.st_dev!=device:continue
  identity=(item.st_dev,item.st_ino)
  if identity in seen:continue
  seen.add(identity);blocks+=item.st_blocks
  if stat.S_ISDIR(item.st_mode):
   with os.scandir(path) as entries:pending.extend(entry.path for entry in entries)
  elif stat.S_ISREG(item.st_mode):
   print('FILE {} {} {} {}'.format(item.st_dev,item.st_size,item.st_blocks,path))
 except FileNotFoundError:
  if path==root:raise
  # A concurrent flush/GC may unlink or rename an entry after readdir.
  # Permission, device and other IO errors still invalidate the sample.
  continue
print('{} {}'.format((blocks*512+1023)//1024,root))
'''
DENSITY_LOAD_SCRIPT = r'''
import hashlib,json,re,sys,pymysql
p=json.load(sys.stdin)
if not re.fullmatch(r'witness_e2e_[a-z0-9_]+',p['database']):raise ValueError('unsafe database identifier')
if not isinstance(p['rows'],int) or isinstance(p['rows'],bool) or p['rows']<1:raise ValueError('invalid row count')
if not isinstance(p['value_bytes'],int) or isinstance(p['value_bytes'],bool) or not 1<=p['value_bytes']<=32768:raise ValueError('invalid value size')
c=pymysql.connect(host=p['host'],port=4000,user=p['user'],password=p['password'],autocommit=True,connect_timeout=10,read_timeout=300,write_timeout=300)
statement='INSERT INTO `'+p['database']+'`.`density_probe` (id,v,version) VALUES (%s,%s,0) ON DUPLICATE KEY UPDATE v=VALUES(v),version=0'
batch=max(1,min(500,(8*1024*1024)//p['value_bytes']))
def value(row):
 digest=hashlib.sha256(('witness-density-v1:'+str(row)).encode()).digest()
 return (digest*((p['value_bytes']+len(digest)-1)//len(digest)))[:p['value_bytes']]
with c:
 with c.cursor(pymysql.cursors.DictCursor) as cur:
  for start in range(0,p['rows'],batch):
   cur.executemany(statement,[(row,value(row)) for row in range(start,min(start+batch,p['rows']))])
  cur.execute('SELECT COUNT(*) AS n, COALESCE(SUM(OCTET_LENGTH(v)),0) AS payload_bytes, COALESCE(SUM(CRC32(v)),0) AS checksum, COALESCE(SUM(version),0) AS versions, MIN(id) AS min_id, MAX(id) AS max_id FROM `'+p['database']+'`.`density_probe`')
  print(json.dumps(cur.fetchall(),default=str))
'''
DENSITY_LAYOUT_SCRIPT = r'''
import json,re,sys,pymysql
p=json.load(sys.stdin)
if not re.fullmatch(r'witness_e2e_[a-z0-9_]+',p['database']):raise ValueError('unsafe database identifier')
for key in ('target','rows'):
 if not isinstance(p[key],int) or isinstance(p[key],bool) or p[key]<1:raise ValueError('invalid '+key)
if p['target']>10000 or p['rows']<p['target'] or not isinstance(p['incomplete_ok'],bool):raise ValueError('invalid density layout bounds')
c=pymysql.connect(host=p['host'],port=4000,user=p['user'],password=p['password'],autocommit=True,connect_timeout=10,read_timeout=110,write_timeout=60)
with c:
 with c.cursor(pymysql.cursors.DictCursor) as cur:
  cur.execute('SHOW TABLE `'+p['database']+'`.`density_probe` REGIONS');raw=cur.fetchall()
if p['incomplete_ok'] and len(raw)<p['target']:
 print('null');sys.exit(0)
if len(raw)!=p['target']:raise RuntimeError('SHOW TABLE does not match the frozen density Region count')
regions=[]
for item in raw:
 if not isinstance(item,dict):raise RuntimeError('SHOW TABLE returned an invalid Region row')
 values={str(key).lower():value for key,value in item.items()}
 try:region_id=int(values['region_id']);start=str(values['start_key']);end=str(values['end_key'])
 except (KeyError,TypeError,ValueError) as error:raise RuntimeError('SHOW TABLE omitted Region range fields') from error
 regions.append((region_id,start,end))
ids=[region_id for region_id,_,_ in regions]
if any(region_id<=0 for region_id in ids) or len(set(ids))!=p['target']:raise RuntimeError('SHOW TABLE returned invalid or duplicate Region IDs')
def handle(value):
 match=re.fullmatch(r't_[0-9]+_r(?:_(-?[0-9]+))?',value)
 return None if match is None or match.group(1) is None else int(match.group(1))
boundaries=[(p['rows']*index)//p['target'] for index in range(p['target']+1)]
for index,(_,start,end) in enumerate(regions):
 if index and handle(start)!=boundaries[index]:raise RuntimeError('SHOW TABLE Region order differs from the frozen split boundaries')
 if index+1<p['target'] and handle(end)!=boundaries[index+1]:raise RuntimeError('SHOW TABLE Region end differs from the frozen split boundaries')
print(json.dumps(ids,separators=(',',':')))
'''
STEADY_WORKLOAD_SCRIPT = r'''
import json,math,random,re,sys,threading,time,pymysql
p=json.load(sys.stdin)
if not re.fullmatch(r'witness_e2e_[a-z0-9_]+',p['database']):raise ValueError('unsafe database identifier')
for key in ('rows','seconds','concurrency','write_percent'):
 if not isinstance(p[key],int) or isinstance(p[key],bool):raise ValueError('invalid '+key)
if p['rows']<1 or p['seconds']<1 or not 1<=p['concurrency']<=64 or not 0<=p['write_percent']<=100:raise ValueError('workload bounds exceeded')
gamma=math.log(1.01)
clock={}
outputs=[None]*p['concurrency']
errors=[]
def begin():
 clock['started_monotonic']=time.monotonic();clock['started_unix']=time.time();clock['deadline']=clock['started_monotonic']+p['seconds']
barrier=threading.Barrier(p['concurrency'],action=begin)
def bucket(micros):return 0 if micros<=1 else int(math.log(micros)/gamma)
def worker(worker_id):
 connection=None
 try:
  connection=pymysql.connect(host=p['host'],port=4000,user=p['user'],password=p['password'],autocommit=True,connect_timeout=10,read_timeout=60,write_timeout=60)
  rng=random.Random(p['seed']+':'+str(worker_id));counts={'read':0,'write':0};total_us={'read':0,'write':0};minimum={'read':None,'write':None};maximum={'read':0,'write':0};hist={'read':{},'write':{}}
  barrier.wait(timeout=30)
  with connection.cursor() as cur:
   while time.monotonic()<clock['deadline']:
    kind='write' if rng.randrange(100)<p['write_percent'] else 'read';row=rng.randrange(p['rows']);started=time.perf_counter_ns()
    if kind=='write':
     cur.execute('UPDATE `'+p['database']+'`.`density_probe` SET version=version+1 WHERE id=%s',(row,))
     if cur.rowcount!=1:raise RuntimeError('write missed frozen row')
    else:
     cur.execute('SELECT version,CRC32(v) FROM `'+p['database']+'`.`density_probe` WHERE id=%s',(row,))
     if cur.fetchone() is None:raise RuntimeError('read missed frozen row')
    micros=max(1,(time.perf_counter_ns()-started+999)//1000);counts[kind]+=1;total_us[kind]+=micros;minimum[kind]=micros if minimum[kind] is None else min(minimum[kind],micros);maximum[kind]=max(maximum[kind],micros);key=bucket(micros);hist[kind][key]=hist[kind].get(key,0)+1
  outputs[worker_id]={'counts':counts,'total_us':total_us,'minimum':minimum,'maximum':maximum,'hist':hist}
 except Exception as error:
  errors.append({'worker':worker_id,'error':type(error).__name__+': '+str(error)});barrier.abort()
 finally:
  if connection is not None:connection.close()
threads=[threading.Thread(target=worker,args=(worker_id,),daemon=True) for worker_id in range(p['concurrency'])]
for thread in threads:thread.start()
for thread in threads:thread.join()
if errors:raise RuntimeError(json.dumps(errors))
finished=time.monotonic();merged={kind:{} for kind in ('read','write')};counts={kind:0 for kind in merged};total_us={kind:0 for kind in merged};minimum={kind:None for kind in merged};maximum={kind:0 for kind in merged}
for output in outputs:
 if output is None:raise RuntimeError('worker omitted result')
 for kind in merged:
  counts[kind]+=output['counts'][kind];total_us[kind]+=output['total_us'][kind];maximum[kind]=max(maximum[kind],output['maximum'][kind]);value=output['minimum'][kind];minimum[kind]=value if minimum[kind] is None else minimum[kind] if value is None else min(minimum[kind],value)
  for key,value in output['hist'][kind].items():merged[kind][int(key)]=merged[kind].get(int(key),0)+value
def summary(kind):
 count=counts[kind]
 def quantile(fraction):
  if count==0:return None
  target=math.ceil(count*fraction);seen=0
  for key,value in sorted(merged[kind].items()):
   seen+=value
   if seen>=target:return 1 if key==0 else 1.01**(key+1)
  return maximum[kind]
 return {'count':count,'mean':None if count==0 else total_us[kind]/count,'min':minimum[kind],'max':maximum[kind],
         'p50_upper':quantile(.50),'p95_upper':quantile(.95),'p99_upper':quantile(.99)}
elapsed=finished-clock['started_monotonic'];operations=counts['read']+counts['write']
print(json.dumps({'schema_version':1,'seed':p['seed'],'rows':p['rows'],'seconds':p['seconds'],'concurrency':p['concurrency'],
 'write_percent':p['write_percent'],'started_unix':clock['started_unix'],'elapsed_seconds':elapsed,'operations':operations,
 'reads':counts['read'],'writes':counts['write'],'throughput_ops_per_second':operations/elapsed,
 'latency_microseconds':{'read':summary('read'),'write':summary('write')},
 'histogram':'logarithmic upper bounds with 1% bucket spacing'},sort_keys=True))
'''

SQL_RTO_PROBE_SCRIPT = r'''
import concurrent.futures,json,os,re,sys,time,pymysql
p=json.load(sys.stdin)
if not re.fullmatch(r'witness_e2e_[a-z0-9_]+',p['database']):raise ValueError('unsafe database identifier')
if not re.fullmatch(r'[0-9a-f]{24}',p['token']):raise ValueError('unsafe probe token')
if not isinstance(p['rows'],list) or not p['rows'] or len(p['rows'])>10000:raise ValueError('invalid probe rows')
if any(not isinstance(row,int) or isinstance(row,bool) or row<0 for row in p['rows']) or len(set(p['rows']))!=len(p['rows']):raise ValueError('invalid probe row identity')
if not isinstance(p['timeout'],int) or isinstance(p['timeout'],bool) or not 1<=p['timeout']<=1800:raise ValueError('invalid probe timeout')
prefix='/tmp/witness-rto-'+p['token']
paths={name:prefix+'-'+name for name in ('ready','trigger','stop','cancel')}
statement='`'+p['database']+'`.`density_probe`'
def connection():return pymysql.connect(host=p['host'],port=4000,user=p['user'],password=p['password'],autocommit=True,connect_timeout=2,read_timeout=2,write_timeout=2)
groups=[[] for _ in range(min(16,len(p['rows'])))]
for index,row in enumerate(p['rows']):groups[index%len(groups)].append(row)
def baseline(rows):
 c=connection()
 try:
  with c.cursor() as cur:
   for row in rows:
    cur.execute('SELECT version,CRC32(v) FROM '+statement+' WHERE id=%s',(row,))
    if cur.fetchone() is None:raise RuntimeError('baseline read missed frozen row')
    cur.execute('UPDATE '+statement+' SET version=version+1 WHERE id=%s',(row,))
    if cur.rowcount!=1:raise RuntimeError('baseline write missed frozen row')
 finally:c.close()
with concurrent.futures.ThreadPoolExecutor(max_workers=len(groups)) as pool:
 for result in pool.map(baseline,groups):pass
open(paths['ready'],'x').close()
ready_deadline=time.monotonic()+30
while not os.path.exists(paths['trigger']):
 if os.path.exists(paths['cancel']):
  print(json.dumps({'schema_version':1,'token':p['token'],'rows':p['rows'],'cancelled':True},sort_keys=True));sys.exit(0)
 if time.monotonic()>=ready_deadline:raise RuntimeError('probe trigger was not received')
 time.sleep(.01)
triggered=time.monotonic();deadline=triggered+p['timeout'];states={}
for row in p['rows']:
 states[row]={kind:{'attempts':0,'successes':0,'failures':0,'first_failure_seconds':None,'last_failure_seconds':None,'recovered_seconds':None,'failure_open':False,'success_after_stop':False,'last_success_seconds':0.0,'max_success_gap_seconds':0.0,'error_types':{}} for kind in ('read','write')}
def record(row,kind,ok,error=None):
 now=time.monotonic()-triggered;state=states[row][kind];state['attempts']+=1
 if ok:
  state['successes']+=1;state['max_success_gap_seconds']=max(state['max_success_gap_seconds'],now-state['last_success_seconds']);state['last_success_seconds']=now
  if state['failure_open']:state['recovered_seconds']=now;state['failure_open']=False
  if os.path.exists(paths['stop']):state['success_after_stop']=True
 else:
  state['failures']+=1;state['first_failure_seconds']=now if state['first_failure_seconds'] is None else state['first_failure_seconds'];state['last_failure_seconds']=now;state['recovered_seconds']=None;state['failure_open']=True;state['error_types'][error]=state['error_types'].get(error,0)+1
def worker(rows):
 c=None
 try:
  while True:
   if os.path.exists(paths['cancel']):return
   if time.monotonic()>=deadline:return
   for row in rows:
    for kind in ('read','write'):
     try:
      if c is None:c=connection()
      with c.cursor() as cur:
       if kind=='read':
        cur.execute('SELECT version,CRC32(v) FROM '+statement+' WHERE id=%s',(row,));ok=cur.fetchone() is not None
       else:
        cur.execute('UPDATE '+statement+' SET version=version+1 WHERE id=%s',(row,));ok=cur.rowcount==1
      if not ok:raise RuntimeError(kind+' missed frozen row')
      record(row,kind,True)
     except Exception as error:
      record(row,kind,False,type(error).__name__)
      if c is not None:
       try:c.close()
       except Exception:pass
       c=None
   if os.path.exists(paths['stop']) and all(states[row][kind]['success_after_stop'] and not states[row][kind]['failure_open'] for row in rows for kind in ('read','write')):return
 finally:
  if c is not None:c.close()
with concurrent.futures.ThreadPoolExecutor(max_workers=len(groups)) as pool:
 futures=[pool.submit(worker,rows) for rows in groups]
 for future in futures:future.result()
cancelled=os.path.exists(paths['cancel']);stopped=os.path.exists(paths['stop']);complete=stopped and not cancelled and all(states[row][kind]['success_after_stop'] and not states[row][kind]['failure_open'] for row in p['rows'] for kind in ('read','write'))
output={str(row):{} for row in p['rows']}
for row in p['rows']:
 for kind in ('read','write'):
  state=states[row][kind];state['outage_observed']=state['failures']>0;state['rto_upper_bound_seconds']=state['recovered_seconds'] if state['failures'] else 0.0;output[str(row)][kind]=state
def maximum(kind,field):return max(output[str(row)][kind][field] for row in p['rows'])
print(json.dumps({'schema_version':1,'token':p['token'],'rows':p['rows'],'cancelled':cancelled,'complete':complete,'elapsed_seconds':time.monotonic()-triggered,'probe_interval_scope':'closed-loop per-row operations; max success gap reports observation granularity','origin':'controller trigger precedes network/process fault, so RTO upper bounds include injection time','results':output,'summary':{kind:{'max_rto_upper_bound_seconds':maximum(kind,'rto_upper_bound_seconds'),'max_success_gap_seconds':maximum(kind,'max_success_gap_seconds'),'rows_with_observed_outage':sum(output[str(row)][kind]['outage_observed'] for row in p['rows'])} for kind in ('read','write')}},sort_keys=True))
for path in paths.values():
 try:os.unlink(path)
 except FileNotFoundError:pass
'''

DENSITY_TABLE = "density_probe"
DENSITY_SEED = "witness-density-v1"
STEADY_WORKLOAD_SEED = "witness-steady-v1"
DENSITY_SPLIT_BATCH = 256
DENSITY_SPLIT_RETRIES = 5
DENSITY_LAYOUT_RETRIES = 5
DENSITY_LOAD_RETRIES = 5
PD_INVENTORY_RETRIES = 5
DENSITY_MAX_REGIONS = 10_000
DENSITY_MAX_PAYLOAD_BYTES = 1024**3
DENSITY_BALANCE_BATCH_SIZE = 32
DENSITY_BALANCE_TIMEOUT = 600
SQL_HOST = "tc-tidb-0.tc-tidb-peer"
STEADY_RUNTIME_METRICS = (
    "process_start_time_seconds",
    "process_cpu_seconds_total",
    "process_resident_memory_bytes",
    "rfstore_witness_peer_count",
    "rfstore_witness_log_only_applied_entries_total",
    "rfstore_witness_pressure_write_rejections_total",
    "rfstore_witness_pressure_flush_requests_total",
)
STEADY_REQUIRED_METRICS = (
    "process_start_time_seconds",
    "process_cpu_seconds_total",
    "process_resident_memory_bytes",
)
STEADY_COUNTER_METRICS = (
    "rfstore_witness_log_only_applied_entries_total",
    "rfstore_witness_pressure_write_rejections_total",
    "rfstore_witness_pressure_flush_requests_total",
)
STEADY_SCHEDULE_LIMITS = (
    "leader-schedule-limit",
    "region-schedule-limit",
    "hot-region-schedule-limit",
)
RECOVERY_SCHEDULE_LIMITS = STEADY_SCHEDULE_LIMITS + ("replica-schedule-limit", "merge-schedule-limit")
STEADY_SCHEDULER_JOURNAL = "steady-scheduler-journal.json"
STORE_MOUNTS = {"data": "/var/lib/tikv", "raft": "/var/lib/raft"}


def stage_file(prefix, label):
    """Return one immutable evidence filename for a run-local stage."""
    if not re.fullmatch(r"[a-z0-9][a-z0-9-]{0,31}", label):
        raise ValueError("stage label must be 1-32 lowercase letters, digits or hyphens")
    return prefix + (".json" if label == "default" else "-" + label + ".json")


def utc() -> str:
    return dt.datetime.now(dt.timezone.utc).isoformat()


def prometheus_scalars(text):
    """Read exact scalars, accepting lazy zero-valued witness collectors."""
    values = {}
    expected = set(STEADY_RUNTIME_METRICS)
    for raw in text.splitlines():
        line = raw.strip()
        if not line or line.startswith("#"):
            continue
        fields = line.split()
        name = fields[0]
        if name not in expected:
            continue
        if len(fields) != 2 or name in values:
            raise RuntimeError("runtime metric is duplicated or not a scalar: " + name)
        try:
            value = float(fields[1])
        except ValueError as error:
            raise RuntimeError("runtime metric is not numeric: " + name) from error
        if not math.isfinite(value) or value < 0:
            raise RuntimeError("runtime metric is not finite and non-negative: " + name)
        values[name] = value
    missing = set(STEADY_REQUIRED_METRICS) - set(values)
    if missing:
        raise RuntimeError("runtime metrics are missing: " + ", ".join(sorted(missing)))
    for name in expected:
        values.setdefault(name, 0.0)
    return values


def summarize_runtime_metrics(samples, stores, region_peer_counts=None):
    """Summarize one continuous process window for every discovered Store."""
    if not isinstance(samples, list) or not samples:
        raise RuntimeError("steady workload has no runtime metric samples")
    store_ids = set(stores)
    if region_peer_counts is not None and (not isinstance(region_peer_counts, dict)
            or set(region_peer_counts) != store_ids
            or any(isinstance(value, bool) or not isinstance(value, int) or value < 0
                   for value in region_peer_counts.values())):
        raise RuntimeError("runtime normalization requires exact non-negative peer counts")
    if any(not isinstance(sample, dict) or not isinstance(sample.get("stores"), dict)
           or set(sample["stores"]) != store_ids
           for sample in samples):
        raise RuntimeError("runtime metric samples do not cover the exact Store inventory")
    result = {}
    for store_id in sorted(store_ids, key=int):
        points = [sample["stores"][store_id] for sample in samples]
        if any(not isinstance(point, dict) or set(point) != {"captured_monotonic_ns", "metrics"}
               for point in points):
            raise RuntimeError("runtime metric sample has an invalid Store entry")
        timestamps = [point["captured_monotonic_ns"] for point in points]
        if (any(isinstance(value, bool) or not isinstance(value, int) or value <= 0
                for value in timestamps)
                or any(right <= left for left, right in zip(timestamps, timestamps[1:]))):
            raise RuntimeError("runtime metric sample timestamps are not strictly increasing")
        metrics = [point["metrics"] for point in points]
        if any(not isinstance(value, dict) or set(value) != set(STEADY_RUNTIME_METRICS)
               for value in metrics):
            raise RuntimeError("runtime metric sample has an invalid metric set")
        starts = {value["process_start_time_seconds"] for value in metrics}
        if len(starts) != 1:
            raise RuntimeError("TiKV process restarted during the steady workload")
        monotonic = ("process_cpu_seconds_total", *STEADY_COUNTER_METRICS)
        for name in monotonic:
            values = [value[name] for value in metrics]
            if any(right < left for left, right in zip(values, values[1:])):
                raise RuntimeError("runtime counter decreased during the steady workload: " + name)
        elapsed = (timestamps[-1] - timestamps[0]) / 1_000_000_000
        cpu = None if len(points) == 1 else (
            metrics[-1]["process_cpu_seconds_total"] - metrics[0]["process_cpu_seconds_total"]
        ) / elapsed
        peer_counts = [value["rfstore_witness_peer_count"] for value in metrics]
        if any(not value.is_integer() for value in peer_counts):
            raise RuntimeError("witness peer count is not integral")
        role = "witness" if stores[store_id]["capability"] == "log-only-v1" else "full"
        if role == "full" and any(peer_counts):
            raise RuntimeError("Full Store exported a non-zero witness peer count")
        region_peer_count = None if region_peer_counts is None else region_peer_counts[store_id]
        if role == "witness" and region_peer_count is not None and any(
                int(value) != region_peer_count for value in peer_counts):
            raise RuntimeError("Witness peer metric differs from the all-Region census")
        result[store_id] = {
            "role": role,
            "sample_count": len(points),
            "sample_window_seconds": elapsed,
            "process_start_time_seconds": metrics[0]["process_start_time_seconds"],
            "average_cpu_cores": cpu,
            "peak_rss_bytes": max(value["process_resident_memory_bytes"] for value in metrics),
            "witness_peer_count_min": int(min(peer_counts)),
            "witness_peer_count_max": int(max(peer_counts)),
            "region_peer_count": region_peer_count,
            "average_cpu_cores_per_1000_peers": (
                None if cpu is None or not region_peer_count else cpu * 1000 / region_peer_count),
            "counter_deltas": {name: metrics[-1][name] - metrics[0][name]
                               for name in STEADY_COUNTER_METRICS},
        }
    by_role = {}
    for role in ("full", "witness"):
        values = [value for value in result.values() if value["role"] == role]
        cpu_values = [value["average_cpu_cores"] for value in values]
        total_cpu = None if any(value is None for value in cpu_values) else sum(cpu_values)
        total_rss = sum(value["peak_rss_bytes"] for value in values)
        total_peers = None if region_peer_counts is None else sum(value["region_peer_count"] for value in values)
        by_role[role] = {
            "store_count": len(values),
            "total_average_cpu_cores": total_cpu,
            "mean_average_cpu_cores_per_store": None if total_cpu is None or not values else total_cpu / len(values),
            "sum_per_store_peak_rss_bytes": total_rss,
            "mean_per_store_peak_rss_bytes": None if not values else total_rss / len(values),
            "total_region_peers": total_peers,
            "average_cpu_cores_per_1000_peers": (
                None if total_cpu is None or not total_peers else total_cpu * 1000 / total_peers),
            "max_witness_peer_count": max((value["witness_peer_count_max"] for value in values), default=0),
            "counter_deltas": {name: sum(value["counter_deltas"][name] for value in values)
                               for name in STEADY_COUNTER_METRICS},
        }
    return {"schema_version": 1, "sample_count": len(samples), "stores": result,
            "by_role": by_role,
            "scope": "process metrics over one uninterrupted steady window; RSS is sampled, not a continuous peak"}


def summarize_mount_observations(samples, stores):
    """Prove stable mounted filesystems and retain each Store's tightest headroom."""
    if not isinstance(samples, list) or not samples:
        raise RuntimeError("steady workload has no mounted-filesystem samples")
    store_ids = set(stores)
    if any(not isinstance(sample, dict) or set(sample.get("stores", {})) != store_ids
           for sample in samples):
        raise RuntimeError("mounted-filesystem samples do not cover the exact Store inventory")
    result = {}
    for store_id in sorted(store_ids, key=int):
        role = "witness" if stores[store_id]["capability"] == "log-only-v1" else "full"
        result[store_id] = {"role": role, "mounts": {}}
        for mount, path in STORE_MOUNTS.items():
            points = [sample["stores"][store_id].get("mounts", {}).get(path) for sample in samples]
            if any(not isinstance(point, dict) for point in points):
                raise RuntimeError("mounted-filesystem sample omitted " + path + " for Store " + store_id)
            fixed = []
            available = []
            for point in points:
                capacity = point.get("capacity_bytes")
                free = point.get("available_bytes")
                device = point.get("device_id")
                fsid = point.get("fsid")
                fs_type = point.get("fs_type")
                if (isinstance(capacity, bool) or not isinstance(capacity, int) or capacity <= 0
                        or isinstance(free, bool) or not isinstance(free, int)
                        or free < 0 or free > capacity or isinstance(device, bool)
                        or not isinstance(device, int) or not isinstance(fsid, str) or not fsid
                        or not isinstance(fs_type, str) or not fs_type or "overlay" in fs_type):
                    raise RuntimeError("mounted-filesystem sample is incomplete or unreliable")
                fixed.append((capacity, device, fsid, fs_type))
                available.append(free)
            if len(set(fixed)) != 1:
                raise RuntimeError("mounted filesystem changed during the steady workload")
            capacity, device, fsid, fs_type = fixed[0]
            minimum_available = min(available)
            result[store_id]["mounts"][mount] = {
                "capacity_bytes": capacity,
                "minimum_available_bytes": minimum_available,
                "maximum_used_bytes": capacity - minimum_available,
                "device_id": device,
                "fsid": fsid,
                "fs_type": fs_type,
            }
        if (result[store_id]["mounts"]["data"]["device_id"]
                == result[store_id]["mounts"]["raft"]["device_id"]):
            raise RuntimeError("data and Raft observations use the same mounted device")
    return {"schema_version": 1, "sample_count": len(samples), "stores": result,
            "scope": "statfs capacity and per-Store sampled minimum available bytes; shared filesystems may include other users; not quota, SKU, or a simultaneous aggregate peak"}


def require_requested_fields(expected, observed, path="plan"):
    """Require every submitted JSON field while allowing added server defaults.

    Error paths omit values because a testbed spec contains credentials.
    """
    if isinstance(expected, dict):
        if not isinstance(observed, dict):
            raise RuntimeError("submitted plan changed field " + path)
        for key, value in expected.items():
            if key not in observed:
                raise RuntimeError("submitted plan omitted field " + path + "." + key)
            require_requested_fields(value, observed[key], path + "." + key)
    elif isinstance(expected, list):
        if not isinstance(observed, list) or len(expected) != len(observed):
            raise RuntimeError("submitted plan changed list " + path)
        for index, (value, actual) in enumerate(zip(expected, observed)):
            require_requested_fields(value, actual, path + "[" + str(index) + "]")
    elif type(expected) is not type(observed) or expected != observed:
        raise RuntimeError("submitted plan changed field " + path)


def command(args, *, input_data=None, timeout=120, cwd=None):
    result = subprocess.run(args, input=input_data, capture_output=True, text=True, timeout=timeout, cwd=cwd)
    if result.returncode:
        # Full command lines may contain credentials. Report only executable
        # and a bounded stderr; secrets travel through stdin, never argv.
        raise RuntimeError(f"{args[0]} exited {result.returncode}: {result.stderr[-2000:]}")
    return result.stdout


def reader_dfs_config(dfs, identity):
    """Return only public reader-mode evidence for this run's immutable namespace."""
    expected = {"backend": "s3", "prefix": identity["dfs_prefix"],
                "s3-endpoint": "http://minio-peer:9000", "s3-bucket": identity["dfs_bucket"],
                "s3-region": "us-east-1", "immutable-gc": True}
    if not isinstance(dfs, dict):
        raise RuntimeError("missing effective DFS reader configuration")
    observed = {key: dfs.get(key) for key in expected}
    if observed != expected or observed["immutable-gc"] is not True:
        raise RuntimeError("DFS reader mode or namespace differs from this run's immutable MinIO")
    return observed


def worker_startup_config(logs):
    """Parse the effective post-env config from one current-container startup."""
    records = []
    decoder = json.JSONDecoder()
    for line in logs.splitlines():
        if "using config" not in line:
            continue
        try:
            fragment = line.split("config:", 1)[1].lstrip() if "config:" in line else line[line.index("{"):]
            value, _ = decoder.raw_decode(fragment)
            if isinstance(value, dict) and "config" in value:
                value = value["config"]
            if isinstance(value, str):
                value = json.loads(value)
            if not isinstance(value, dict) or not isinstance(value.get("dfs"), dict):
                raise ValueError("missing DFS config")
            records.append(value)
        except (ValueError, IndexError, TypeError) as error:
            raise RuntimeError("cannot parse current worker's effective startup config") from error
    if len(records) != 1:
        raise RuntimeError("require one current-worker effective startup config record")
    return records[0]


def constrained_simulation_yaml(manifest, app, scheduled):
    """Restore grouped TiKV placement constraints omitted by the native builder."""
    expected = {item["name"] + "-tikv-" + str(index): item["spec"]["tikv"]
                for item in manifest["items"] if item["type"] == "TIDB_CLUSTER"
                for index in range(item["spec"].get("tikv", {}).get("replicas", 0))}
    if not isinstance(scheduled, list) or not scheduled:
        raise RuntimeError("native simulation omitted frozen TiKV Pods")
    documents, names = [], set()
    for row in scheduled:
        if not isinstance(row, dict):
            raise RuntimeError("invalid native Pod projection")
        try:
            pod = json.loads(row["rawPod"])
            metadata, spec = pod["metadata"], pod["spec"]
            name = metadata["name"]
        except (KeyError, TypeError, ValueError) as error:
            raise RuntimeError("native simulation omitted a valid raw Pod") from error
        if (not isinstance(metadata, dict) or not isinstance(spec, dict)
                or not isinstance(name, str) or name in names
                or metadata.get("namespace") != app or row.get("name") != app + "/" + name
                or pod.get("kind", "Pod") != "Pod" or pod.get("apiVersion", "v1") != "v1"):
            raise RuntimeError("native simulation returned an invalid or foreign raw Pod")
        names.add(name)
        pod.update(apiVersion="v1", kind="Pod")
        # Native results contain the first simulation's assigned node. It is
        # not an input constraint or a hostname hint for the second simulation.
        spec.pop("nodeName", None)
        if name in expected:
            frozen = expected[name]
            labels = metadata.setdefault("labels", {})
            if not isinstance(labels, dict):
                raise RuntimeError("native TiKV Pod has invalid labels")
            labels.update({"app.kubernetes.io/name": "tidb-cluster",
                           "app.kubernetes.io/component": "tikv"})
            for field in ("affinity", "nodeSelector"):
                if field in frozen:
                    spec[field] = frozen[field]
                else:
                    spec.pop(field, None)
        documents.append(json.dumps(pod))
    if not set(expected).issubset(names):
        raise RuntimeError("native simulation omitted frozen TiKV Pods")
    # JSON is valid YAML; individual documents avoid any YAML dependency or
    # decoder-specific List expansion. This private payload is never persisted.
    return "\n---\n".join(documents)


class Experiment:
    def __init__(self, directory: Path):
        self.directory = directory.resolve()
        self.identity = json.loads((directory / "identity.json").read_text())
        self.kubeconfig = directory / "kubeconfig.yml"
        self.state_file = directory / "environment.json"
        self.state = json.loads(self.state_file.read_text()) if self.state_file.exists() else {}
        self.phase_name = "setup"
        self.suspended = list(self.state.get("suspended", []))
        self.policies = list(self.state.get("policies", []))
        self.database = "witness_e2e_" + self.identity["run_id"].replace("-", "_")
        if not re.fullmatch(r"witness_e2e_[a-z0-9_]+", self.database):
            raise ValueError("unsafe database identifier")
        self.csv_path = directory / "windows.csv"

    def save(self, name, value):
        path = self.directory / name
        path.parent.mkdir(parents=True, exist_ok=True)
        temporary = path.with_name(path.name + ".tmp")
        with temporary.open("w") as output:
            output.write(json.dumps(value, indent=2) + "\n")
            output.flush()
            os.fsync(output.fileno())
        temporary.chmod(0o600)
        temporary.replace(path)

    @staticmethod
    def active_assignments(response):
        """Keep every non-ERROR TCMS assignment; unknown states remain active and ambiguous."""
        if not isinstance(response, dict) or not isinstance(response.get("data"), list):
            raise RuntimeError("TCMS returned an invalid testbed assignment inventory")
        items = response["data"]
        total = response.get("total")
        if (total is not None and (isinstance(total, bool) or not isinstance(total, int)
                                   or total < 0 or total != len(items))):
            raise RuntimeError("TCMS returned an incomplete testbed assignment inventory")
        if any(not isinstance(item, dict) for item in items):
            raise RuntimeError("TCMS returned an invalid testbed assignment record")
        return [item for item in items if item.get("status") != "ERROR"]

    def kubectl(self, args, **kwargs):
        namespace = self.state.get("namespace")
        if not namespace or not namespace.startswith("witness-e2e-" + self.identity["run_id"] + "-"):
            raise RuntimeError("namespace does not belong to this run")
        return command(["kubectl", "--kubeconfig", str(self.kubeconfig), "--request-timeout=30s",
                        "-n", namespace, *args], **kwargs)

    def save_faults(self):
        self.state["suspended"] = self.suspended
        self.state["policies"] = self.policies
        self.save("environment.json", self.state)

    def verify_owner(self):
        payload = self.rms("GET", "/api/v1/testbeds/" + self.state["namespace"])
        name = payload.get("name") or payload.get("testbed", {}).get("name")
        if name != self.state["namespace"]:
            raise RuntimeError("RMS testbed identity mismatch; refusing operation")
        pool = payload.get("resourcepool") or payload.get("resourcePool")
        if isinstance(pool, dict):
            pool = pool.get("name")
        if pool != self.identity["pool"]:
            raise RuntimeError("RMS testbed resource pool mismatch")
        # UID is a namespace-local object we own; it survives script restarts,
        # and rejects a newly allocated namespace with a reused name.
        marker = json.loads(self.kubectl(["get", "configmap", "witness-e2e-owner", "-o", "json"]))
        if marker["metadata"]["uid"] != self.state["owner_uid"]:
            raise RuntimeError("owner marker UID mismatch")
        if marker["data"] != {key: self.state[key] for key in IDENTITY_FIELDS}:
            raise RuntimeError("owner marker provenance mismatch")

    def api(self, base, method, path, body=None):
        config = Path(os.environ.get("TCCTL_CONFIG", str(Path.home() / ".tcctl.yml")))
        match = re.search(r"^token:\s*(\S+)\s*$", config.read_text(), re.MULTILINE)
        if not match:
            raise RuntimeError("missing existing TCMS token in TCCTL_CONFIG")
        token = match.group(1).strip("\"'")
        request = urllib.request.Request(base + path, method=method,
                                         data=None if body is None else json.dumps(body).encode(),
                                         headers={"Authorization": "Bearer " + token, "Content-Type": "application/json"})
        with urllib.request.urlopen(request, timeout=30) as response:
            text = response.read()
            return json.loads(text) if text else None

    def rms(self, method, path, body=None):
        return self.api(self.identity.get("rms_url", "http://10.2.12.58:30007"), method, path, body)

    def pool_capacity(self):
        """Use TPS's live capacity minus non-testbed and every testbed occupation."""
        body = {"resourcePool": self.identity["pool"]}
        status = self.rms("GET", "/api/v1/resource-pool/status", body)
        occupations = self.rms("GET", "/api/v1/resource-pool/testbeds-resource", body)
        fields = {"cpu": "core", "memory": "byte", "fastDisk": "count"}

        def resource(value):
            # Go omits zero scalar fields, but always emits the resource objects.
            if not isinstance(value, dict) or any(not isinstance(value.get(key), dict) for key in fields):
                raise RuntimeError("incomplete RMS resource accounting; refusing allocation")
            result = {key: value[key].get(field, 0) for key, field in fields.items()}
            if any(isinstance(v, bool) or not isinstance(v, (int, float)) or not math.isfinite(v) or v < 0
                   for v in result.values()):
                raise RuntimeError("invalid RMS resource accounting; refusing allocation")
            return result

        if not isinstance(status, dict) or not isinstance(occupations, dict):
            raise RuntimeError("missing RMS resource accounting; refusing allocation")
        total = resource(status.get("totalResource"))
        non_testbed = resource(status.get("nonTestbedOccupation"))
        testbeds = occupations.get("testbedsOccupation")
        if not isinstance(testbeds, dict):
            raise RuntimeError("missing RMS testbed occupations; refusing allocation")
        occupied = {key: 0 for key in fields}
        for value in testbeds.values():
            for key, amount in resource(value).items():
                occupied[key] += amount
        free = {key: total[key] - non_testbed[key] - occupied[key] for key in fields}
        # TCMS rounds each fractional container CPU up, then adds one synthetic
        # monitor per rendered cluster and the SDK. Discovery checks actual Pods
        # against this same manifest's unrounded envelope.
        required = resources(json.loads((self.directory / "testbed.json").read_text()))["scheduler"]
        evidence = {"at": utc(), "total": total, "non_testbed": non_testbed,
                    "testbed_count": len(testbeds), "testbed_occupation": occupied,
                    "free": free, "scheduler_request": required}
        self.save("capacity-before.json", evidence)
        if any(not math.isfinite(free[key]) or free[key] < amount for key, amount in required.items()):
            raise RuntimeError(f"pool lacks the simulated resource request {required}; refusing allocation or preemption")
        return evidence

    def tcms(self, path):
        return self.api(self.identity.get("tcms_url", "https://tcms.pingcap.net"), "GET", path)

    def priority_preflight(self):
        """Reject a new default-priority run while the same pool owes higher-priority work."""
        pool_id = self.identity["pool_id"]
        priority = self.identity.get("priority", 50)
        if (isinstance(pool_id, bool) or not isinstance(pool_id, int) or pool_id <= 0
                or isinstance(priority, bool) or not isinstance(priority, int) or priority < 0):
            raise RuntimeError("invalid run pool/priority identity")
        path = ("/api/v1/plan-executions?status=PENDING&resource_pool_id="
                + str(pool_id) + "&offset=0&count=500")
        payload = self.tcms(path)
        if (not isinstance(payload, dict) or isinstance(payload.get("total"), bool)
                or not isinstance(payload.get("total"), int) or payload["total"] < 0
                or not isinstance(payload.get("data"), list)
                or payload["total"] != len(payload["data"])):
            raise RuntimeError("incomplete pending-priority inventory; refusing allocation")
        blockers = []
        for value in payload["data"]:
            if not isinstance(value, dict):
                raise RuntimeError("invalid pending execution record")
            execution_id = value.get("id")
            candidate = value.get("priority")
            if (value.get("status") != "PENDING" or value.get("resourcepoolID") != pool_id
                    or isinstance(execution_id, bool) or not isinstance(execution_id, int) or execution_id <= 0
                    or isinstance(candidate, bool) or not isinstance(candidate, int) or candidate < 0):
                raise RuntimeError("invalid pending execution identity")
            if candidate > priority:
                blockers.append({"id": execution_id, "priority": candidate,
                                 "plan": value.get("plan", {}).get("name") if isinstance(value.get("plan"), dict) else None})
        evidence = {"at": utc(), "pool_id": pool_id, "priority": priority,
                    "pending_count": payload["total"], "higher_priority": blockers}
        self.save("priority-before.json", evidence)
        if blockers:
            raise RuntimeError("pool has higher-priority pending executions "
                               + ",".join(str(value["id"]) for value in blockers)
                               + "; refusing priority bypass")
        return evidence

    def scheduling_preflight(self):
        """Simulate the exact native Pods; aggregate free resources do not prove placement."""
        manifest = self.plan_request()["testbed"]
        app = "witness-e2e-" + self.identity["run_id"]
        manifest["name"] = app
        manifest.pop("generateName")
        rms_host = urllib.parse.urlsplit(self.identity.get("rms_url", "http://10.2.12.58:30007")).hostname
        if not rms_host:
            raise RuntimeError("RMS has no native scheduling simulator host")
        host = "[" + rms_host + "]" if ":" in rms_host else rms_host
        # Match TPS's native simulator endpoint. This only evaluates its live
        # inventory; it neither creates a namespace nor reserves host hints.
        response = self.api("http://" + host + ":30017", "POST",
                            "/resourcepools/" + urllib.parse.quote(self.identity["pool"], safe="")
                            + "/simulate?failfast=false",
                            {"apps": [{"name": app, "testbed": manifest}]})
        profile = shape(self.identity.get("shape", "legacy"))
        if profile["group_size"] and isinstance(response, dict) and response.get("result") == "Success":
            scheduled = response.get("scheduledPods")
            unscheduled = response.get("unscheduledPods", {})
            if (not isinstance(scheduled, dict) or set(scheduled) != {app}
                    or not isinstance(unscheduled, dict) or set(unscheduled) - {app}
                    or any(not isinstance(rows, list) or rows for rows in unscheduled.values())):
                raise RuntimeError("invalid native scheduling simulation inventory")
            payload = constrained_simulation_yaml(manifest, app, scheduled[app])
            response = self.api("http://" + host + ":30017", "POST",
                                "/resourcepools/" + urllib.parse.quote(self.identity["pool"], safe="")
                                + "/simulate?failfast=false", {"apps": [{"name": app, "yaml": payload}]})
        if not isinstance(response, dict) or response.get("result") not in ("Success", "HasUnscheduledPods"):
            raise RuntimeError("invalid native scheduling simulation result")
        scheduled = response.get("scheduledPods", {})
        unscheduled = response.get("unscheduledPods", {})
        if (not isinstance(scheduled, dict) or not isinstance(unscheduled, dict)
                or set(scheduled) - {app} or set(unscheduled) - {app}
                or not isinstance(scheduled.get(app, []), list)
                or not isinstance(unscheduled.get(app, []), list)):
            raise RuntimeError("invalid native scheduling simulation inventory")
        placed, blocked = [], []
        for rows, target, field in ((scheduled.get(app, []), placed, "nodeName"),
                                    (unscheduled.get(app, []), blocked, "reason")):
            for pod in rows:
                if (not isinstance(pod, dict) or not isinstance(pod.get("name"), str)
                        or not pod["name"].startswith(app + "/")
                        or not isinstance(pod.get(field), str) or not pod[field]):
                    raise RuntimeError("invalid native scheduling simulation Pod")
                target.append({"name": pod["name"], field: pod[field]})
        names = [pod["name"] for pod in placed + blocked]
        if not names or len(set(names)) != len(names):
            raise RuntimeError("incomplete or duplicate native scheduling simulation Pods")
        evidence = {"at": utc(), "pool": self.identity["pool"], "result": response["result"],
                    "manifest_sha256": hashlib.sha256((self.directory / "testbed.json").read_bytes()).hexdigest(),
                    "scheduled": placed, "unscheduled": blocked, "allocated": False}
        if profile["group_size"]:
            # Success still needs every frozen Store and its distinct host.
            expected = {app + "/" + item["name"] + "-tikv-" + str(index)
                        for item in manifest["items"] if item["type"] == "TIDB_CLUSTER"
                        for index in range(item["spec"].get("tikv", {}).get("replicas", 0))}
            stores = [pod for pod in placed if pod["name"] in expected]
            evidence["distinct_tikv_hosts"] = (
                len(expected) == profile["full"] + profile["witness"] == len(stores)
                and len({pod["nodeName"] for pod in stores}) == len(stores))
        # Raw Pod YAML can carry credentials. Retain only placement/reason fields.
        self.save("scheduling-before.json", evidence)
        if response["result"] != "Success" or blocked:
            raise RuntimeError("native Pods cannot be scheduled; see scheduling-before.json; refusing allocation")
        if evidence.get("distinct_tikv_hosts") is False:
            raise RuntimeError("simulation does not prove distinct TiKV hosts; refusing allocation")
        return evidence

    def preflight(self):
        return {"capacity": self.pool_capacity(), "priority": self.priority_preflight(),
                "scheduling": self.scheduling_preflight()}

    def plan_request(self):
        """Keep the frozen manifest intact instead of round-tripping through tcctl models."""
        manifest = json.loads((self.directory / "testbed.json").read_text())
        if (manifest.get("resourcePool") != self.identity["pool"]
                or manifest.get("generateName") != "witness-e2e-" + self.identity["run_id"] + "-"
                or type(manifest.get("creationRetryCnt")) is not int or manifest["creationRetryCnt"] != 0
                or manifest.get("creationWaitTimeout") != "60m"
                or self.identity.get("allocation_wait_seconds") != 3600
                or type(self.identity.get("priority")) is not int or self.identity["priority"] != 50):
            raise RuntimeError("invalid frozen testbed creation contract")
        return {"name": "witness-e2e-" + self.identity["run_id"], "type": "ONE_SHOT",
                "testbed": manifest, "priority": self.identity["priority"],
                "steps": [{"name": "ready", "caseName": "testbed_ready", "failureRetryCnt": 0}],
                "is_steps": True, "tags": ["request-testbed"], "waitTimeout": 604800}

    def submission_ids(self, response, *, dryrun=False):
        """Accept only the exact TCMS execution URL and a distinct plan ID."""
        if not isinstance(response, dict):
            raise RuntimeError("TCMS submission returned an invalid response")
        plan_id = response.get("id")
        base = self.identity.get("tcms_url", "https://tcms.pingcap.net").rstrip("/")
        match = re.fullmatch(re.escape(base) + r"/dashboard/executions/plan/(0|[1-9][0-9]*)",
                             str(response.get("planExecutionURL", "")))
        if type(plan_id) is not int or not match:
            raise RuntimeError("TCMS submission omitted a valid plan/execution identity")
        execution_id = int(match.group(1))
        if ((dryrun and (plan_id != 0 or execution_id != 0))
                or (not dryrun and (plan_id <= 0 or execution_id <= 0))):
            raise RuntimeError("TCMS submission returned an unexpected dryrun or allocated identity")
        return plan_id, execution_id

    def verify_plan_fields(self, request, response, *, dryrun=False):
        """Check testbed fields and TCMS's canonical one-shot metadata without exposing secrets."""
        expected = {key: request[key] for key in ("type", "testbed", "steps", "is_steps")}
        expected["name"] = request["name"] + "@one_shot"
        # TCMS dryrun builds an unsaved plan whose queue timeout is zero.
        # The actual persisted plan must preserve the requested queue bound.
        expected["waitTimeout"] = 0 if dryrun else request["waitTimeout"]
        require_requested_fields(expected, response)

    def dryrun(self):
        """Validate and retain the normalized server plan without allocating resources."""
        request = self.plan_request()
        response = self.api(self.identity.get("tcms_url", "https://tcms.pingcap.net"),
                            "POST", "/api/v1/plans?dryrun=true", request)
        self.save("submission-dryrun.json", response)
        self.submission_ids(response, dryrun=True)
        self.verify_plan_fields(request, response, dryrun=True)
        return {"verified": True, "allocated": False,
                "creation_wait_timeout": response["testbed"]["creationWaitTimeout"],
                "creation_retry_count": response["testbed"]["creationRetryCnt"]}

    def verify_creation_contract(self, journal):
        """Bind a resumed execution to the exact persisted plan and original priority."""
        request = self.plan_request()
        if json.loads((self.directory / "submission-request.json").read_text()) != request:
            raise RuntimeError("submission request journal changed; refusing takeover")
        plan_id, execution_id = journal.get("plan_id"), journal.get("execution_id")
        if any(type(value) is not int or value <= 0 for value in (plan_id, execution_id)):
            raise RuntimeError("submission journal has no exact plan/execution identity")
        plan = self.tcms(f"/api/v1/plans/{plan_id}")
        execution = self.tcms(f"/api/v1/plan-executions/{execution_id}")
        self.save("submitted-plan.json", plan)
        if (not isinstance(plan, dict) or not isinstance(execution, dict)
                or not isinstance(execution.get("plan"), dict)
                or type(plan.get("id")) is not int or plan["id"] != plan_id
                or type(execution.get("id")) is not int or execution["id"] != execution_id
                or type(execution["plan"].get("id")) is not int or execution["plan"]["id"] != plan_id
                or type(execution.get("resourcepoolID")) is not int
                or execution.get("resourcepoolID") != self.identity["pool_id"]
                or type(execution.get("priority")) is not int
                or execution["priority"] != self.identity["priority"]):
            raise RuntimeError("persisted plan/execution identity, pool or priority changed")
        self.verify_plan_fields(request, plan)
        self.save("submission-contract.json", {"at": utc(), "verified": True,
                  "plan_id": plan_id, "execution_id": execution_id,
                  "manifest_sha256": journal["manifest_sha256"], "priority": execution["priority"],
                  "creation_wait_timeout": plan["testbed"]["creationWaitTimeout"],
                  "creation_retry_count": plan["testbed"]["creationRetryCnt"]})

    def create(self, pr_url):
        allocation = self.directory / "allocation.json"
        if self.state or self.kubeconfig.exists() or allocation.exists():
            raise RuntimeError("run already submitted; use adopt, never create a second allocation")
        if not re.fullmatch(r"https://github.com/[^/]+/[^/]+/pull/[0-9]+", pr_url):
            raise ValueError("pass the draft PR containing this exact harness before creating resources")
        self.preflight()
        self.dryrun()
        self.identity["harness_pr"] = pr_url
        self.save("identity.json", self.identity)
        request = self.plan_request()
        self.save("submission-request.json", request)
        journal = {"phase": "submission-started", "at": utc(), "submission": "tcms-json",
                   "run_id": self.identity["run_id"],
                   "manifest_sha256": hashlib.sha256((self.directory / "testbed.json").read_bytes()).hexdigest()}
        self.save("allocation.json", journal)
        # A lost response may follow successful creation. Never repeat this
        # non-idempotent POST; the durable journal blocks another create.
        response = self.api(self.identity.get("tcms_url", "https://tcms.pingcap.net"),
                            "POST", "/api/v1/plans?dryrun=false", request)
        self.save("submission-response.json", response)
        plan_id, execution_id = self.submission_ids(response)
        journal.update(phase="submitted", plan_id=plan_id, execution_id=execution_id)
        self.save("allocation.json", journal)
        self.adopt()

    def adopt(self):
        journal_path = self.directory / "allocation.json"
        journal = json.loads(journal_path.read_text())
        expected_hash = hashlib.sha256((self.directory / "testbed.json").read_bytes()).hexdigest()
        if journal.get("run_id") != self.identity["run_id"] or journal.get("manifest_sha256") != expected_hash:
            raise RuntimeError("allocation manifest provenance changed")
        execution_id = journal.get("execution_id")
        if execution_id is None:
            if journal.get("submission") == "tcms-json":
                response_path = self.directory / "submission-response.json"
                if not response_path.exists():
                    raise RuntimeError("submission outcome is unknown; inspect TCMS by the unique plan name, never resubmit")
                plan_id, execution_id = self.submission_ids(json.loads(response_path.read_text()))
                journal["plan_id"] = plan_id
            else:
                text = (self.directory / "create.log").read_text()
                ids = set(re.findall(r"https://tcms\.pingcap\.net/dashboard/executions/plan/(\d+)", text))
                if len(ids) != 1:
                    raise RuntimeError("cannot identify exactly one submitted execution; no automatic resubmission")
                execution_id = int(ids.pop())
            journal.update(phase="submitted", execution_id=execution_id)
            self.save("allocation.json", journal)
        if journal.get("submission") == "tcms-json":
            self.verify_creation_contract(journal)
        wait_seconds = self.identity.get("allocation_wait_seconds", 1800)
        if (isinstance(wait_seconds, bool) or not isinstance(wait_seconds, int)
                or not 1800 <= wait_seconds <= 7200):
            raise RuntimeError("invalid allocation wait bound in frozen identity")
        deadline = time.monotonic() + wait_seconds
        if journal.get("submission") == "tcms-json":
            try:
                submitted_at = dt.datetime.fromisoformat(journal["at"])
                if submitted_at.tzinfo is None:
                    raise ValueError("missing timezone")
                elapsed = (dt.datetime.now(dt.timezone.utc) - submitted_at).total_seconds()
                if elapsed < -60:
                    raise ValueError("submission is in the future")
            except (KeyError, TypeError, ValueError) as error:
                raise RuntimeError("submission journal has an invalid observation start time") from error
            # A resumed observation keeps its original deadline. An already
            # READY assignment can still be adopted before the timeout check.
            deadline = time.monotonic() + max(0, wait_seconds - max(0, elapsed))
        while True:
            response = self.tcms(f"/api/v1/testbeds/info?plan_exec_id={execution_id}&count=100")
            items = self.active_assignments(response)
            if len(items) > 1:
                raise RuntimeError("execution allocated multiple testbeds; refusing ambiguous takeover")
            if items:
                assigned = items[0]
                pool = assigned.get("resourcePool", {})
                name = assigned.get("name", "")
                prefix = "witness-e2e-" + self.identity["run_id"] + "-"
                if not name.startswith(prefix) or pool.get("name") != self.identity["pool"] or pool.get("id") != self.identity["pool_id"]:
                    raise RuntimeError("TCMS assignment differs from this isolated run")
                self.state.update({**{key: self.identity[key] for key in ("run_id", "tikv_sha", "pd_sha")},
                                   "namespace": name, "execution_id": execution_id, "assignment_verified": True})
                self.save("environment.json", self.state)
                journal.update(phase="assigned", namespace=name)
                self.save("allocation.json", journal)
                if assigned.get("status") == "READY":
                    break
            execution = self.tcms(f"/api/v1/plan-executions/{execution_id}")
            if execution.get("status") in ("FAILURE", "FAILED", "ERROR", "CANCELLED", "TIMED_OUT"):
                raise RuntimeError("TCMS allocation failed; clean up the exact journaled assignment")
            if time.monotonic() > deadline:
                raise RuntimeError("allocation timed out; journal retained for adopt/cleanup; no resubmission")
            time.sleep(5)
        if not self.kubeconfig.exists():
            # tcctl get writes .env, output and kubeconfig.yml in cwd. Keep all
            # three inside the mode-0700 run directory, never the repository.
            output = command(["tcctl", "testbed", "get", "-p", str(execution_id), "--rms", self.identity["rms"],
                              "--config", os.environ.get("TCCTL_CONFIG", str(Path.home() / ".tcctl.yml"))],
                             cwd=self.directory, timeout=120)
            (self.directory / "takeover.log").write_text(output)
        for path in (self.kubeconfig, self.directory / ".env", self.directory / "output", self.directory / "takeover.log"):
            if path.exists():
                path.chmod(0o600)
        context = json.loads(command(["kubectl", "--kubeconfig", str(self.kubeconfig), "config", "view", "-o", "json"]))
        contexts = {item["name"]: item["context"] for item in context["contexts"]}
        if contexts[context["current-context"]].get("namespace") != self.state["namespace"]:
            raise RuntimeError("scoped kubeconfig namespace differs from verified assignment")
        if "owner_uid" not in self.state:
            marker = {"apiVersion": "v1", "kind": "ConfigMap", "metadata": {"name": "witness-e2e-owner"},
                      "data": {key: self.state[key] for key in IDENTITY_FIELDS}}
            try:
                self.kubectl(["create", "-f", "-"], input_data=json.dumps(marker))
            except RuntimeError:
                # A crash may follow create before journaling the marker UID.
                # Never overwrite it; accept only our exact provenance.
                pass
            marker = json.loads(self.kubectl(["get", "configmap", "witness-e2e-owner", "-o", "json"]))
            if marker["data"] != {key: self.state[key] for key in IDENTITY_FIELDS}:
                raise RuntimeError("existing owner marker differs from this run")
            self.state["owner_uid"] = marker["metadata"]["uid"]
            self.save("environment.json", self.state)
        self.verify_owner()
        journal.update(phase="owned")
        self.save("allocation.json", journal)

    def remote(self, script, value, *, timeout=120):
        return self.kubectl(["exec", "-i", self.state["client_pod"], "-c", "benchtoolset", "--",
                             "python3.8", "-c", script], input_data=json.dumps(value), timeout=timeout)

    def http(self, url, method="GET", body=None, timeout=10, json_response=True):
        # Only an empty successful read transport is retryable here. Replaying
        # a POST/DELETE after losing its reply could repeat a real mutation.
        attempts = 3 if method == "GET" and json_response else 1
        for attempt in range(attempts):
            text = self.remote(HTTP_SCRIPT, {"url": url, "method": method,
                                             "body": body, "timeout": timeout,
                                             "error_prefix": HTTP_ERROR_PREFIX})
            if text.startswith(HTTP_ERROR_PREFIX):
                error = json.loads(text[len(HTTP_ERROR_PREFIX):])
                path = urllib.parse.urlsplit(url).path
                artifact = f"artifacts/http-errors/{time.time_ns()}.json"
                self.save(artifact, {"at": utc(), "method": method, "path": path,
                                     "status": error["status"],
                                     "body": self.redact_text(error["body"]),
                                     "truncated": error["truncated"]})
                raise RuntimeError(f"HTTP {error['status']} {method} {path}; response saved in {artifact}")
            if text.strip() or attempts == 1:
                return json.loads(text) if json_response else text
            if attempt + 1 < attempts:
                self.record("empty-http-read-retry", attempt=attempt + 1,
                            path=urllib.parse.urlsplit(url).path)
                time.sleep(.25)
        raise RuntimeError("empty successful HTTP GET transport response after retries")

    def pd(self, path, method="GET", body=None):
        return self.http("http://tc-pd:2379" + path, method, body)

    def sql(self, text):
        if "WITNESS_SQL_PASSWORD" not in os.environ:
            raise RuntimeError("set WITNESS_SQL_PASSWORD explicitly; an empty password is allowed for this isolated test")
        return json.loads(self.remote(SQL_SCRIPT, {"host": SQL_HOST, "user": os.environ.get("WITNESS_SQL_USER", "root"),
                                                  "password": os.environ["WITNESS_SQL_PASSWORD"], "sql": text}))

    def discover(self):
        self.verify_owner()
        pods = json.loads(self.kubectl(["get", "pods", "-o", "json"]))["items"]
        pods_by_name = {pod["metadata"]["name"]: pod for pod in pods}
        if len(pods_by_name) != len(pods):
            raise RuntimeError("Pod inventory contains duplicate names")
        store_resources = validate_store_resources(self.identity.get("store_resources"))
        clients = [p for p in pods if p["metadata"]["name"].startswith("benchtoolset-") and self.ready(p)]
        if len(clients) != 1:
            raise RuntimeError("require exactly one ready, run-owned benchtoolset")
        cluster_names = self.identity.get("cluster_names", ["tc", "logs"])
        monitors = json.loads(self.kubectl(["get", "tidbmonitors", *cluster_names, "-o", "json"]))["items"]
        if len(monitors) != len(cluster_names) or any(item["spec"].get("replicas") != 0 for item in monitors):
            raise RuntimeError("RMS/operator did not preserve the zero-replica monitor budget")
        def cpu(value):
            value = str(value)
            return float(value[:-1]) / 1000 if value.endswith("m") else float(value)
        cpu_request = 0.0
        for pod in pods:
            if pod.get("status", {}).get("phase") in ("Succeeded", "Failed"):
                continue
            spec = pod["spec"]
            regular = sum(cpu(c.get("resources", {}).get("requests", {}).get("cpu", "0")) for c in spec.get("containers", []))
            init = max((cpu(c.get("resources", {}).get("requests", {}).get("cpu", "0")) for c in spec.get("initContainers", [])), default=0.0)
            cpu_request += max(regular, init) + cpu(spec.get("overhead", {}).get("cpu", "0"))
        budget = resources(json.loads((self.directory / "testbed.json").read_text()))["actual"]["cpu"]
        if cpu_request > budget + 1e-9:
            raise RuntimeError("actual namespace CPU requests exceed the rendered profile budget")
        self.state["actual_requested_cpu"] = cpu_request
        self.state["client_pod"] = clients[0]["metadata"]["name"]
        self.state["pods"] = {p["metadata"]["name"]: {"uid": p["metadata"]["uid"], "node": p["spec"].get("nodeName"),
                             "images": {c["name"]: c.get("imageID") for c in p.get("status", {}).get("containerStatuses", [])}}
                             for p in pods}
        workload_pods = {}
        for role, pod, container in (("client", clients[0], "benchtoolset"),
                                     ("tidb", pods_by_name.get("tc-tidb-0"), "tidb")):
            if pod is None or not self.ready(pod):
                raise RuntimeError("require a ready run-owned workload Pod for " + role)
            containers = [c for c in pod["spec"]["containers"] if c["name"] == container]
            if len(containers) != 1:
                raise RuntimeError("workload Pod lacks its expected container")
            workload_pods[role] = {"pod": pod["metadata"]["name"], "uid": pod["metadata"]["uid"],
                                   "container": container, "resources": containers[0].get("resources")}
        try:
            validate_workload_pods(workload_pods, self.state["pods"], self.identity.get("workload_profile"))
        except ValueError as error:
            raise RuntimeError("workload Pod resources differ from frozen profile") from error
        self.state["workload_pods"] = workload_pods
        stores = self.pd("/pd/api/v1/stores").get("stores", [])
        self.state["stores"] = {}
        for item in stores:
            store = item["store"]
            host = store["address"].removeprefix("http://").split(":")[0].split(".")[0]
            if host not in self.state["pods"]:
                raise RuntimeError("PD store is outside the run-owned pod inventory")
            labels = {i["key"]: i["value"] for i in store.get("labels", [])}
            capability = labels.get("cse-store-capability")
            if capability not in ("full-v1", "log-only-v1"):
                raise RuntimeError("every Store must advertise an explicit immutable capability")
            runtime_config = self.http("http://" + store["status_address"].removeprefix("http://") + "/config")
            expected_mode = "full" if capability == "full-v1" else "log-only"
            if runtime_config.get("raftstore", {}).get("store-capability") != expected_mode:
                raise RuntimeError("PD declaration differs from the local immutable Store mode")
            if (self.identity.get("shape", "legacy") != "legacy"
                    and runtime_config.get("server", {}).get("labels", {}).get("witness-e2e-group") != labels.get("witness-e2e-group")):
                raise RuntimeError("PD replica-group label differs from the frozen local configuration")
            reader_dfs_config(runtime_config.get("dfs"), self.identity)
            pod = pods_by_name[host]
            if not self.ready(pod):
                raise RuntimeError("Store pod is not ready")
            containers = [container for container in pod["spec"].get("containers", [])
                          if container.get("name") == "tikv"]
            if len(containers) != 1:
                raise RuntimeError("Store pod must contain exactly one TiKV container")
            role = "full" if capability == "full-v1" else "witness"
            try:
                observed_resources = validate_store_pod_resources(
                    containers[0].get("resources"), store_resources[role])
            except ValueError as error:
                raise RuntimeError("Store Pod request/limit differs from its frozen role") from error
            if not any("sha256:" in str(value) for value in self.state["pods"][host]["images"].values()):
                raise RuntimeError("Store runtime image digest is unavailable")
            self.state["stores"][str(store["id"])] = {"pod": host, "capability": capability,
                                                        "status_address": store["status_address"], "address": store["address"],
                                                        "group": labels.get("witness-e2e-group"),
                                                        "resources": observed_resources}
            version = self.kubectl(["exec", host, "-c", "tikv", "--", "/tikv-server", "--version"])
            if self.identity["tikv_sha"] not in version:
                raise RuntimeError("TiKV binary does not match the frozen source SHA")
        profile = shape(self.identity.get("shape", "legacy"))
        roles = [s["capability"] for s in self.state["stores"].values()]
        if roles.count("full-v1") != profile["full"] or roles.count("log-only-v1") != profile["witness"]:
            raise RuntimeError("Store capability counts differ from the rendered shape")
        runtime_tikv_images = {
            self.state["pods"][store["pod"]]["images"].get("tikv")
            for store in self.state["stores"].values()
        }
        if len(runtime_tikv_images) != 1 or None in runtime_tikv_images:
            raise RuntimeError("Stores do not run one exact TiKV image digest")
        runtime_tikv_image = runtime_tikv_images.pop()
        declared_tikv_image = self.identity["images"]["tikv"]
        if ("@sha256:" in declared_tikv_image
                and not runtime_tikv_image.endswith(declared_tikv_image.rsplit("@", 1)[1])):
            raise RuntimeError("Store runtime TiKV image differs from the frozen digest")
        if (profile["group_size"] and self.identity.get("density_mode") == "low"
                and runtime_tikv_image
                != self.identity.get("full_region_calibration_runtime_tikv_image")):
            raise RuntimeError("low-density TiKV image differs from its calibration runtime")
        if profile["group_size"]:
            expected = {"A": profile["group_size"], "B": profile["group_size"],
                        "W" if profile["witness"] else "C": 1 if profile["witness"] else profile["group_size"]}
            counts = {}
            hosts = []
            for store in self.state["stores"].values():
                counts[store["group"]] = counts.get(store["group"], 0) + 1
                if (store["group"] == "W") != (store["capability"] == "log-only-v1"):
                    raise RuntimeError("Store capability differs from its replica-group role")
                hosts.append(self.state["pods"][store["pod"]]["node"])
            if counts != expected or None in hosts or len(set(hosts)) != len(hosts):
                raise RuntimeError("replica groups require the exact shape on distinct physical hosts")
        full_hosts = [self.state["pods"][s["pod"]]["node"] for s in self.state["stores"].values() if s["capability"] == "full-v1"]
        if len(set(full_hosts)) != profile["full"]:
            raise RuntimeError("Full data replicas must occupy different hosts")
        pd_pods = [p["metadata"]["name"] for p in pods if p["metadata"]["name"].startswith("tc-pd-")]
        if len(pd_pods) != 1:
            raise RuntimeError("this bounded test profile requires exactly one PD")
        for pod in pd_pods:
            version = self.kubectl(["exec", pod, "-c", "pd", "--", "/pd-server", "--version"])
            if self.identity["pd_sha"] not in version:
                raise RuntimeError("PD binary does not match the frozen source SHA")
        workers = [p["metadata"]["name"] for p in pods if p["metadata"]["name"].startswith("tikv-worker-")]
        if len(workers) != 1:
            raise RuntimeError("require exactly one matching TiKV remote worker")
        worker = next(p for p in pods if p["metadata"]["name"] == workers[0])
        self.state["worker_reader"] = self.worker_reader_evidence(worker)
        self.state["pd_pods"] = pd_pods
        self.state["keyspace_id"] = self.pd("/pd/api/v2/keyspaces/witness_e2e")["id"]
        self.state["node_hardware"] = self.capture_node_hardware()
        self.save("environment.json", self.state)
        self.save("discovery.json", {**self.state, "at": utc()})
        if profile["group_size"]:
            self.capture_volumes()
            self.capture_storage("discovery")

    def worker_reader_evidence(self, pod):
        """Verify the real worker process used by copr, compaction and native BR."""
        name = pod["metadata"]["name"]
        container = next(c for c in pod["spec"]["containers"] if c["name"] == "tikv-worker")
        if container.get("image") != self.identity["images"]["worker"]:
            raise RuntimeError("worker pod image differs from the frozen run image")
        expected_env = {"DFS_BACKEND": "s3", "DFS_PREFIX": self.identity["dfs_prefix"],
                        "DFS_S3_BUCKET": self.identity["dfs_bucket"], "DFS_S3_ENDPOINT": "http://minio-peer:9000",
                        "DFS_S3_REGION": "us-east-1", "DFS_IMMUTABLE_GC": "true"}
        environment = self.resolve_declared_environment(container, expected_env)
        if environment != expected_env:
            raise RuntimeError("worker pod lacks the exact immutable-reader environment")
        status = next(c for c in pod["status"]["containerStatuses"] if c["name"] == "tikv-worker")
        started = status.get("state", {}).get("running", {}).get("startedAt")
        image_id = status.get("imageID", "")
        if not started or not status.get("containerID") or "sha256:" not in image_id:
            raise RuntimeError("worker lacks current-container identity or runtime image digest")
        declared_image = self.identity["images"]["worker"]
        if "@sha256:" in declared_image and not image_id.endswith(declared_image.rsplit("@", 1)[1]):
            raise RuntimeError("worker runtime digest differs from the frozen digest")
        version = self.kubectl(["exec", name, "-c", "tikv-worker", "--", "/tikv-worker", "--version"])
        if self.identity["tikv_sha"] not in version:
            raise RuntimeError("remote worker binary does not match the TiKV source SHA")
        logs = self.kubectl(["logs", name, "-c", "tikv-worker", "--timestamps=true", "--since-time=" + started])
        config = worker_startup_config(logs)
        effective = reader_dfs_config(config.get("dfs"), self.identity)
        self.http("http://tikv-worker-peer:19000/metrics", json_response=False)
        return {"at": utc(), "pod": name, "pod_uid": pod["metadata"]["uid"],
                "container_id": status["containerID"], "container_started_at": started,
                "image": declared_image, "image_id": image_id, "binary_sha": self.identity["tikv_sha"],
                "environment": environment, "effective_dfs": effective,
                "evidence_source": "current-container startup config after environment override",
                "http_ready": True,
                "consumer_config_contract": "shared worker DFS and native BR backup/restore config clones"}

    def resolve_declared_environment(self, container, expected):
        """Resolve exact, non-secret Pod env declarations after RMS normalization."""
        environment = {}
        config_maps = {}
        for item in container.get("env", []):
            name = item.get("name")
            if name not in expected:
                continue
            if name in environment:
                raise RuntimeError("worker pod has duplicate immutable-reader environment")
            if "value" in item:
                environment[name] = item["value"]
                continue
            reference = item.get("valueFrom", {}).get("configMapKeyRef", {})
            config_map = reference.get("name")
            key = reference.get("key")
            if not config_map or not key or reference.get("optional") is True:
                raise RuntimeError("worker pod has unresolved immutable-reader environment")
            if config_map not in config_maps:
                raw = self.kubectl(["get", "configmap", config_map, "-o", "json"])
                config_maps[config_map] = json.loads(raw).get("data", {})
            if key not in config_maps[config_map]:
                raise RuntimeError("worker pod has unresolved immutable-reader environment")
            environment[name] = config_maps[config_map][key]
        return environment

    def verify_gc_readers(self, collector, collector_config):
        """Recheck every deployed reader immediately before concurrent GC starts."""
        self.verify_owner()
        pods = json.loads(self.kubectl(["get", "pods", "-o", "json"]))["items"]
        workers = [pod for pod in pods if pod["metadata"]["name"].startswith("tikv-worker-")]
        if len(workers) != 1:
            raise RuntimeError("require exactly one current remote worker before GC")
        evidence = {"at": utc(), "worker": self.worker_reader_evidence(workers[0]), "stores": {}}
        for store_id, store in self.state["stores"].items():
            config = self.http("http://" + store["status_address"].removeprefix("http://") + "/config")
            dfs = reader_dfs_config(config.get("dfs"), self.identity)
            version = self.kubectl(["exec", store["pod"], "-c", "tikv", "--", "/tikv-server", "--version"])
            if self.identity["tikv_sha"] not in version:
                raise RuntimeError("a GC namespace Store no longer matches the frozen CSE source")
            evidence["stores"][store_id] = {"pod": store["pod"], "binary_sha": self.identity["tikv_sha"], "dfs": dfs}
        version = self.kubectl(["exec", collector["pod"], "-c", "tikv", "--", "/cse-ctl", "--version"])
        if self.identity["tikv_sha"] not in version:
            raise RuntimeError("GC collector binary differs from the namespace reader source")
        evidence["collector"] = {"pod": collector["pod"], "binary_sha": self.identity["tikv_sha"],
                                 "dfs": reader_dfs_config(collector_config.get("dfs"), self.identity)}
        self.save("gc-readers.json", evidence)

    @staticmethod
    def ready(pod):
        return any(c.get("type") == "Ready" and c.get("status") == "True" for c in pod.get("status", {}).get("conditions", []))

    def capture_node_hardware(self):
        """Bind every Store role to its scheduled node and observable hardware class."""
        bindings = {}
        for store_id, store in self.state["stores"].items():
            pod = self.state["pods"].get(store["pod"], {})
            node_name = pod.get("node")
            if not node_name:
                raise RuntimeError("a Store has no scheduled node identity")
            binding = bindings.setdefault(node_name, {"store_ids": [], "roles": [], "groups": []})
            binding["store_ids"].append(store_id)
            binding["roles"].append("witness" if store["capability"] == "log-only-v1" else "full")
            binding["groups"].append(store.get("group"))

        selectors = self.identity.get("node_selection", {"full": {}, "witness": {}})
        if (not isinstance(selectors, dict) or set(selectors) != {"full", "witness"}
                or any(not isinstance(value, dict) for value in selectors.values())):
            raise RuntimeError("run identity has invalid node selectors")
        evidence = {"schema_version": 1, "at": utc(), "status": "complete", "nodes": {},
                    "bindings": bindings,
                    "requested_selectors": selectors,
                    "scope": "Kubernetes node labels/capacity and provider identity; not a price or tenancy guarantee"}
        for node_name in sorted(bindings):
            try:
                node = json.loads(self.kubectl(["get", "node", node_name, "-o", "json"]))
                labels = node.get("metadata", {}).get("labels", {})
                types = {key: labels[key] for key in NODE_INSTANCE_TYPE_LABELS if labels.get(key)}
                instance_types = set(types.values())
                provider_id = node.get("spec", {}).get("providerID")
                if len(instance_types) > 1:
                    raise RuntimeError("node instance-type labels disagree")
                capacity = node.get("status", {}).get("capacity", {})
                allocatable = node.get("status", {}).get("allocatable", {})
                requested = {}
                conflict = False
                for role in bindings[node_name]["roles"]:
                    for key, value in selectors[role].items():
                        conflict = conflict or (key in requested and requested[key] != value)
                        requested[key] = value
                selector_match = not conflict and all(labels.get(key) == value
                                                      for key, value in requested.items())
                evidence["nodes"][node_name] = {
                    "uid": node.get("metadata", {}).get("uid"),
                    "instance_type": next(iter(instance_types), None),
                    "instance_type_labels": types,
                    "topology": {key: labels[key] for key in NODE_TOPOLOGY_LABELS if labels.get(key)},
                    "capacity": {key: capacity.get(key) for key in NODE_RESOURCE_FIELDS},
                    "allocatable": {key: allocatable.get(key) for key in NODE_RESOURCE_FIELDS},
                    "provider_scheme": (provider_id.split("://", 1)[0]
                                        if isinstance(provider_id, str) and "://" in provider_id else None),
                    "provider_id_sha256": (hashlib.sha256(provider_id.encode()).hexdigest()
                                            if isinstance(provider_id, str) and provider_id else None),
                    "requested_selector": requested,
                    "selected_labels": {key: labels.get(key) for key in requested},
                    "selector_match": selector_match,
                }
                if not selector_match:
                    evidence["status"] = "incomplete"
            except (RuntimeError, json.JSONDecodeError) as error:
                evidence["status"] = "incomplete"
                evidence["nodes"][node_name] = {"read_error": self.redact_text(str(error))}
        evidence["instance_type_status"] = (
            "available" if evidence["status"] == "complete"
            and all(node.get("instance_type") for node in evidence["nodes"].values())
            else "unavailable")
        selection_requested = any(selectors.values())
        evidence["selector_status"] = (
            "verified" if selection_requested and evidence["status"] == "complete"
            else "unverified" if selection_requested else "not-requested")
        self.save("artifacts/node-hardware.json", evidence)
        if selection_requested and evidence["selector_status"] != "verified":
            raise RuntimeError("scheduled Store nodes do not prove the frozen node selectors")
        return evidence

    def placement(self):
        rules = []
        profile = shape(self.identity.get("shape", "legacy"))
        roles = [("full", 2, False, "full-v1"), ("log", 1, True, "log-only-v1")]
        if profile["group_size"]:
            roles = [("A", 1, False, "full-v1"), ("B", 1, False, "full-v1"),
                     ("W", 1, True, "log-only-v1") if profile["witness"] else ("C", 1, False, "full-v1")]
        for name, count, witness, capability in roles:
            constraints = [{"key": "cse-store-capability", "op": "in", "values": [capability]}]
            if profile["group_size"]:
                constraints.append({"key": "witness-e2e-group", "op": "in", "values": [name]})
            rules.append({"group_id": "witness-e2e", "id": name, "role": "voter", "count": count,
                          "is_witness": witness, "label_constraints": constraints})
        self.pd("/pd/api/v1/config/placement-rule?partial", "POST", [{"group_id": "witness-e2e", "group_index": 100,
                                                                   "group_override": True, "rules": rules}])

    def table_regions(self, table="probe"):
        if table not in ("probe", DENSITY_TABLE):
            raise ValueError("unsupported experiment table")
        rows = self.sql(f"SHOW TABLE `{self.database}`.`{table}` REGIONS")
        region_ids = [int({k.lower(): v for k, v in row.items()}["region_id"]) for row in rows]
        if any(region_id <= 0 for region_id in region_ids) or len(set(region_ids)) != len(region_ids):
            raise RuntimeError("SHOW TABLE returned invalid or duplicate Region IDs")
        return region_ids

    def _density_table_regions(self, target, row_count, *, incomplete_ok=False):
        """Return Region IDs only after proving every deterministic split boundary."""
        request = {"host": SQL_HOST, "user": os.environ.get("WITNESS_SQL_USER", "root"),
                   "password": os.environ["WITNESS_SQL_PASSWORD"], "database": self.database,
                   "target": target, "rows": row_count, "incomplete_ok": incomplete_ok}
        for attempt in range(1, DENSITY_LAYOUT_RETRIES + 1):
            try:
                ids = json.loads(self.remote(DENSITY_LAYOUT_SCRIPT, request))
                break
            except (json.JSONDecodeError, RuntimeError) as error:
                if attempt == DENSITY_LAYOUT_RETRIES:
                    raise RuntimeError("density layout transport failed after retries") from error
                self.record("density-layout-read-retry", attempt=attempt, reason=str(error)[:500])
                time.sleep(min(2**(attempt - 1), 5))
        if ids is None and incomplete_ok:
            return None
        if (not isinstance(ids, list) or len(ids) != target
                or any(isinstance(region_id, bool) or not isinstance(region_id, int) or region_id <= 0
                       for region_id in ids) or len(set(ids)) != target):
            raise RuntimeError("density layout script returned invalid Region IDs")
        return ids

    def fault_probe_rows(self, affected_region_ids):
        """Choose one existing row from every affected density-table Region."""
        density_path = self.directory / "density.json"
        if not density_path.exists():
            raise RuntimeError("PD-online RTO measurement requires a frozen density result")
        density = json.loads(density_path.read_text())
        target = density.get("target_regions")
        row_count = density.get("rows")
        frozen_ids = density.get("table_region_ids")
        if (isinstance(target, bool) or not isinstance(target, int) or target <= 0
                or isinstance(row_count, bool) or not isinstance(row_count, int) or row_count < target
                or not isinstance(frozen_ids, list) or len(frozen_ids) != target
                or any(isinstance(value, bool) or not isinstance(value, int) or value <= 0
                       for value in frozen_ids) or len(set(frozen_ids)) != target):
            raise RuntimeError("density result has no exact application Region layout")
        ids = self._density_table_regions(target, row_count)
        if set(ids) != set(frozen_ids):
            raise RuntimeError("application Region identity changed after density preparation")
        boundaries = [(row_count * index) // target for index in range(target + 1)]
        representatives = {region_id: boundaries[index]
                           for index, region_id in enumerate(ids)}
        selected = {region_id: representatives[region_id]
                    for region_id in ids if region_id in affected_region_ids}
        if not selected:
            raise RuntimeError("selected Full Store has no density-table Region for SQL RTO measurement")
        return selected

    def rto_signal(self, token, name):
        if not re.fullmatch(r"[0-9a-f]{24}", token) or name not in ("trigger", "stop", "cancel"):
            raise ValueError("invalid SQL RTO probe signal")
        script = """set -eu
case "$1" in *[!0-9a-f]*|'') exit 2;; esac
case "$2" in trigger|stop|cancel) ;; *) exit 2;; esac
: > "/tmp/witness-rto-$1-$2"
"""
        self.kubectl(["exec", self.state["client_pod"], "-c", "benchtoolset", "--",
                      "sh", "-ec", script, "sh", token, name])

    def rto_ready(self, token):
        if not re.fullmatch(r"[0-9a-f]{24}", token):
            raise ValueError("invalid SQL RTO probe token")
        script = """case "$1" in *[!0-9a-f]*|'') exit 2;; esac
if test -f "/tmp/witness-rto-$1-ready"; then echo ready; else echo waiting; fi"""
        result = self.kubectl(["exec", self.state["client_pod"], "-c", "benchtoolset", "--",
                               "sh", "-ec", script, "sh", token]).strip()
        if result not in ("ready", "waiting"):
            raise RuntimeError("SQL RTO readiness probe returned an invalid response")
        return result == "ready"

    def run_sql_rto_probe(self, rows, timeout, token):
        result = json.loads(self.remote(SQL_RTO_PROBE_SCRIPT, {
            "host": SQL_HOST, "user": os.environ.get("WITNESS_SQL_USER", "root"),
            "password": os.environ["WITNESS_SQL_PASSWORD"], "database": self.database,
            "rows": rows, "timeout": timeout, "token": token,
        }, timeout=timeout + 60))
        if not isinstance(result, dict) or result.get("schema_version") != 1:
            raise RuntimeError("SQL RTO probe returned an invalid result")
        if result.get("token") != token or result.get("rows") != rows:
            raise RuntimeError("SQL RTO probe returned mismatched identity")
        if result.get("cancelled"):
            return result
        if result.get("complete") is not True or not isinstance(result.get("results"), dict):
            raise RuntimeError("SQL RTO probe did not confirm post-recovery reads and writes")
        if set(result["results"]) != {str(row) for row in rows}:
            raise RuntimeError("SQL RTO probe omitted a targeted application Region")
        maxima = {kind: {"rto": 0.0, "gap": 0.0, "outages": 0} for kind in ("read", "write")}
        for row in rows:
            values = result["results"][str(row)]
            if not isinstance(values, dict) or set(values) != {"read", "write"}:
                raise RuntimeError("SQL RTO probe omitted an operation kind")
            for kind in ("read", "write"):
                state = values[kind]
                if (not isinstance(state, dict) or state.get("success_after_stop") is not True
                        or state.get("failure_open") is not False):
                    raise RuntimeError("SQL RTO probe ended before an operation recovered")
                for field in ("attempts", "successes", "failures"):
                    value = state.get(field)
                    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
                        raise RuntimeError("SQL RTO probe returned invalid operation counts")
                if state["attempts"] <= 0 or state["successes"] <= 0 or state["attempts"] != state["successes"] + state["failures"]:
                    raise RuntimeError("SQL RTO probe returned inconsistent operation counts")
                rto = state.get("rto_upper_bound_seconds")
                if (isinstance(rto, bool) or not isinstance(rto, (int, float))
                        or not math.isfinite(rto) or rto < 0
                        or (state["failures"] == 0) != (rto == 0)):
                    raise RuntimeError("SQL RTO probe returned an invalid recovery bound")
                gap = state.get("max_success_gap_seconds")
                if (isinstance(gap, bool) or not isinstance(gap, (int, float))
                        or not math.isfinite(gap) or gap < 0
                        or state.get("outage_observed") is not (state["failures"] > 0)):
                    raise RuntimeError("SQL RTO probe returned invalid observation evidence")
                maxima[kind]["rto"] = max(maxima[kind]["rto"], rto)
                maxima[kind]["gap"] = max(maxima[kind]["gap"], gap)
                maxima[kind]["outages"] += int(state["failures"] > 0)
        summary = result.get("summary")
        if (not isinstance(summary, dict) or any(not isinstance(summary.get(kind), dict)
                or not math.isclose(summary[kind].get("max_rto_upper_bound_seconds", -1), maxima[kind]["rto"], rel_tol=0, abs_tol=1e-9)
                or not math.isclose(summary[kind].get("max_success_gap_seconds", -1), maxima[kind]["gap"], rel_tol=0, abs_tol=1e-9)
                or summary[kind].get("rows_with_observed_outage") != maxima[kind]["outages"]
                for kind in ("read", "write"))):
            raise RuntimeError("SQL RTO probe summary differs from its per-row evidence")
        return result

    def start_sql_rto_probe(self, rows, timeout):
        if "WITNESS_SQL_PASSWORD" not in os.environ:
            raise RuntimeError("set WITNESS_SQL_PASSWORD explicitly before SQL RTO measurement")
        token = secrets.token_hex(12)
        executor = concurrent.futures.ThreadPoolExecutor(max_workers=1)
        future = executor.submit(self.run_sql_rto_probe, rows, timeout, token)
        handle = {"token": token, "rows": rows, "timeout": timeout,
                  "executor": executor, "future": future, "closed": False}

        def ready():
            if future.done():
                future.result()
                raise RuntimeError("SQL RTO probe exited before publishing readiness")
            return self.rto_ready(token)

        try:
            self.wait(ready, "SQL RTO probe did not publish readiness", timeout=120)
        except Exception:
            self.cancel_sql_rto_probe(handle)
            raise
        return handle

    def trigger_sql_rto_probe(self, handle):
        if handle.get("closed"):
            raise RuntimeError("SQL RTO probe is already closed")
        self.rto_signal(handle["token"], "trigger")

    def finish_sql_rto_probe(self, handle):
        if handle.get("closed"):
            raise RuntimeError("SQL RTO probe is already closed")
        self.rto_signal(handle["token"], "stop")
        try:
            result = handle["future"].result(timeout=handle["timeout"] + 15)
            if result.get("cancelled") or result.get("complete") is not True:
                raise RuntimeError("SQL RTO probe did not complete")
            return result
        finally:
            handle["closed"] = True
            handle["executor"].shutdown(wait=True)

    def cancel_sql_rto_probe(self, handle):
        if handle.get("closed"):
            return
        try:
            if not handle["future"].done():
                self.rto_signal(handle["token"], "cancel")
            handle["future"].result(timeout=15)
        except Exception as error:
            self.record("sql-rto-probe-cancel-error", reason=str(error))
        finally:
            handle["closed"] = True
            handle["executor"].shutdown(wait=True)

    def load_density_rows(self, rows, value_bytes):
        if "WITNESS_SQL_PASSWORD" not in os.environ:
            raise RuntimeError("set WITNESS_SQL_PASSWORD explicitly; an empty password is allowed for this isolated test")
        request = {"host": SQL_HOST, "user": os.environ.get("WITNESS_SQL_USER", "root"),
                   "password": os.environ["WITNESS_SQL_PASSWORD"], "database": self.database,
                   "rows": rows, "value_bytes": value_bytes}
        for attempt in range(1, DENSITY_LOAD_RETRIES + 1):
            try:
                # Loading the bounded data set spans many SQL batches; the
                # ordinary 120-second RPC limit is shorter than one SQL timeout.
                result = json.loads(self.remote(DENSITY_LOAD_SCRIPT, request, timeout=900))
                break
            except (json.JSONDecodeError, RuntimeError) as error:
                if attempt == DENSITY_LOAD_RETRIES:
                    raise RuntimeError("density loader transport failed after retries") from error
                self.record("density-load-retry", attempt=attempt, reason=str(error)[:500])
                time.sleep(min(2**(attempt - 1), 5))
        if not isinstance(result, list) or len(result) != 1 or not isinstance(result[0], dict):
            raise RuntimeError("density loader returned an invalid summary")
        summary = {key.lower(): value for key, value in result[0].items()}
        try:
            observed = {key: int(summary[key]) for key in
                        ("n", "payload_bytes", "checksum", "versions", "min_id", "max_id")}
        except (KeyError, TypeError, ValueError) as error:
            raise RuntimeError("density loader omitted its exact data summary") from error
        if (observed["n"] != rows or observed["payload_bytes"] != rows * value_bytes
                or observed["versions"] != 0 or observed["min_id"] != 0
                or observed["max_id"] != rows - 1):
            raise RuntimeError("density loader did not produce the frozen data set")
        return observed

    def _split_density_batch(self, statement, boundary_offset):
        """Retry only the idempotent density split operation after transport failures."""
        for attempt in range(1, DENSITY_SPLIT_RETRIES + 1):
            try:
                return self.sql(statement)
            except RuntimeError as error:
                if attempt == DENSITY_SPLIT_RETRIES:
                    raise
                self.record("density-split-retry", boundary_offset=boundary_offset,
                            attempt=attempt, reason=str(error)[:500])
                time.sleep(min(2**(attempt - 1), 5))
        raise AssertionError("unreachable density split retry state")

    def prepare_density(self, target_regions, rows, value_bytes, *, density_label="default",
                        previous_density_label=None):
        """Create one fixed-size data set and prove its complete Region layout."""
        intent_name = stage_file("density-intent", density_label)
        result_name = stage_file("density", density_label)
        profile = shape(self.identity.get("shape", "legacy"))
        if profile["group_size"] is None:
            raise RuntimeError("prepare-density requires a grouped comparison profile")
        for name, value in (("target-regions", target_regions), ("rows", rows),
                            ("value-bytes", value_bytes)):
            if isinstance(value, bool) or not isinstance(value, int) or value <= 0:
                raise ValueError(name + " must be a positive integer")
        if target_regions > DENSITY_MAX_REGIONS:
            raise ValueError(f"target-regions exceeds the bounded limit {DENSITY_MAX_REGIONS}")
        if rows < target_regions:
            raise ValueError("rows must be at least target-regions so every split boundary is unique")
        if value_bytes > 32768:
            raise ValueError("value-bytes exceeds the table column limit")
        if rows * value_bytes > DENSITY_MAX_PAYLOAD_BYTES:
            raise ValueError("density payload exceeds the bounded 1GiB experiment limit")
        require_idle(self)

        intent = {"schema_version": 1, "table": DENSITY_TABLE, "seed": DENSITY_SEED,
                  "target_regions": target_regions, "rows": rows, "value_bytes": value_bytes,
                  "payload_bytes": rows * value_bytes, "key_range": [0, rows]}
        if density_label != "default":
            intent["density_label"] = density_label
        previous = None
        if previous_density_label is not None:
            if previous_density_label == density_label:
                raise ValueError("reuse requires a distinct previous density label")
            previous_intent, previous = validate_density(self.directory, profile,
                                                         previous_density_label)
            fields = ("schema_version", "table", "seed", "rows", "value_bytes",
                      "payload_bytes", "key_range")
            if any(previous_intent.get(key) != intent[key] for key in fields):
                raise RuntimeError("reused density stage must preserve its data set")
            old_target = previous_intent.get("target_regions")
            if (isinstance(old_target, bool) or not isinstance(old_target, int) or old_target <= 0
                    or target_regions <= old_target or target_regions % old_target):
                raise RuntimeError("reused density target must be a strictly larger multiple")
            old_ids = previous.get("table_region_ids")
            if (not isinstance(old_ids, list) or len(old_ids) != old_target
                    or any(type(value) is not int or value <= 0 for value in old_ids)
                    or len(set(old_ids)) != old_target):
                raise RuntimeError("previous density stage omitted its exact Region identities")
            intent["density_reuse"] = {"label": previous_density_label,
                **{prefix + "_sha256": hashlib.sha256(
                    (self.directory / stage_file(prefix, previous_density_label)).read_bytes()).hexdigest()
                   for prefix in ("density-intent", "density")}}
        intent_path = self.directory / intent_name
        resume = intent_path.exists()
        if resume and json.loads(intent_path.read_text()) != intent:
            raise RuntimeError("density intent is immutable for one run directory")
        if (self.directory / result_name).exists():
            raise RuntimeError("density stage result already frozen; use a new density label")
        self.phase_name = "prepare-density"
        if previous is not None:
            if resume:
                # Splits retain their original Region IDs. A partially split
                # table may resume, but a recreated/merged table may not.
                current_ids = self.table_regions(DENSITY_TABLE)
                if not set(old_ids) <= set(current_ids) or len(current_ids) > target_regions:
                    raise RuntimeError("reused density table lost its previous Region identities")
            else:
                actual_ids = self._density_table_regions(old_target, rows)
                if set(actual_ids) != set(old_ids):
                    raise RuntimeError("reused density table differs from its frozen predecessor")
                self.save(intent_name, intent)
        elif resume:
            # A previous attempt may have completed the expensive deterministic
            # split but failed while transferring the large PD inventory. Never
            # adopt a partial or differently split table.
            self._density_table_regions(target_regions, rows)
        else:
            self.sql(f"CREATE DATABASE IF NOT EXISTS `{self.database}`")
            self.sql(f"DROP TABLE IF EXISTS `{self.database}`.`{DENSITY_TABLE}`")
            self.sql(f"CREATE TABLE `{self.database}`.`{DENSITY_TABLE}` "
                     "(id BIGINT PRIMARY KEY, v VARBINARY(32768), version BIGINT NOT NULL DEFAULT 0)")
            # Freeze the intent only after the table exists. A failure before
            # this point is safely restartable by recreating the empty table;
            # once split starts, the intent must exist to make retries prove
            # the exact pre-existing layout instead of mutating it again.
            self.save(intent_name, intent)
        if not resume or previous is not None:
            # Reissuing these exact boundaries is idempotent after a partial
            # split. Reuse never drops the table or allocates another data set.
            boundaries = [(rows * index) // target_regions for index in range(1, target_regions)]
            if len(boundaries) != len(set(boundaries)) or any(value <= 0 or value >= rows for value in boundaries):
                raise RuntimeError("density split boundaries are not exact and unique")
            for start in range(0, len(boundaries), DENSITY_SPLIT_BATCH):
                values = ", ".join(f"({value})" for value in boundaries[start:start + DENSITY_SPLIT_BATCH])
                self._split_density_batch(
                    f"SPLIT TABLE `{self.database}`.`{DENSITY_TABLE}` BY {values}", start)

        data = self.load_density_rows(rows, value_bytes)
        if previous is not None and data != previous["data"]:
            raise RuntimeError("reused density data differs from its frozen predecessor")

        def complete_table_layout():
            region_ids = self._density_table_regions(target_regions, rows, incomplete_ok=True)
            if region_ids is None:
                return None
            inventory = {region["id"]: region for region in self.region_inventory()}
            if any(region_id not in inventory for region_id in region_ids):
                return None
            return region_ids if all(self.compatible(inventory[region_id]) for region_id in region_ids) else None

        region_ids = self.wait(complete_table_layout,
                               "density table did not converge to its exact replica layout", timeout=600)
        census = self.balance_full_peer_density(density_label, region_ids)
        table_ids = set(region_ids)
        table_peer_counts = {store_id: 0 for store_id in self.state["stores"]}
        for region in census["regions"]:
            if region["id"] in table_ids:
                for peer in region["peers"]:
                    table_peer_counts[str(peer["store_id"])] += 1
        counts_by_group = {}
        for store_id, count in census["peer_counts"].items():
            group = self.state["stores"][store_id]["group"]
            counts_by_group.setdefault(group, []).append(count)
        group_summary = {group: {"stores": len(counts), "min": min(counts),
                                 "mean": sum(counts) / len(counts), "max": max(counts),
                                 "total": sum(counts)}
                         for group, counts in sorted(counts_by_group.items())}
        if any(value["total"] != census["region_count"] for value in group_summary.values()):
            raise RuntimeError("a replica group does not cover every inventoried Region")
        witness_multiplier = None
        if profile["witness"]:
            witness = group_summary.get("W")
            full_counts = [count for group, counts in counts_by_group.items() if group != "W" for count in counts]
            if witness is None or witness["stores"] != 1 or not full_counts:
                raise RuntimeError("heterogeneous density requires one W Store and populated Full groups")
            witness_multiplier = witness["total"] / (sum(full_counts) / len(full_counts))
            if not math.isclose(witness_multiplier, profile["group_size"], rel_tol=0, abs_tol=1e-9):
                raise RuntimeError("W did not carry the expected 2x/3x average peer density")
        result = {"at": utc(), **intent, "data": data, "table_region_ids": sorted(region_ids),
                  "actual_table_regions": len(region_ids), "total_region_count": census["region_count"],
                  "peer_counts": census["peer_counts"], "group_summary": group_summary,
                  "table_peer_counts": table_peer_counts,
                  "witness_to_mean_full_peer_multiplier": witness_multiplier,
                  "membership_sha256": census["membership_sha256"]}
        self.save(result_name, result)
        self.record("density-prepared", target_regions=target_regions,
                    actual_table_regions=len(region_ids), total_region_count=census["region_count"],
                    payload_bytes=rows * value_bytes, checksum=data["checksum"],
                    witness_peer_multiplier=witness_multiplier, density_label=density_label)
        return result

    def _full_peer_balance_plan(self, regions):
        """Plan one bounded batch of Full moves within the existing replica groups."""
        profile = shape(self.identity.get("shape", "legacy"))
        if profile["group_size"] is None or not regions or not all(self.compatible(r) for r in regions):
            raise RuntimeError("Full peer balancing requires complete grouped Region placement")
        groups = {}
        for store_id, store in self.state["stores"].items():
            if store["capability"] == "full-v1":
                groups.setdefault(store["group"], []).append(int(store_id))
        expected = {"A", "B"} if profile["witness"] else {"A", "B", "C"}
        if set(groups) != expected or any(len(stores) != profile["group_size"] for stores in groups.values()):
            raise RuntimeError("Full peer balancing has an incomplete Store group")

        counts = {store_id: 0 for stores in groups.values() for store_id in stores}
        regions_by_store = {store_id: [] for store_id in counts}
        for region in regions:
            for peer in region["peers"]:
                store_id = peer["store_id"]
                if store_id in counts:
                    counts[store_id] += 1
                    regions_by_store[store_id].append(region)
        if any(sum(counts[store_id] for store_id in stores) != len(regions)
               for stores in groups.values()):
            raise RuntimeError("Full peer balancing inventory omits a group peer")

        moves = []
        selected_regions = set()
        for group, stores in sorted(groups.items()):
            while len(moves) < DENSITY_BALANCE_BATCH_SIZE:
                source = max(stores, key=lambda store_id: (counts[store_id], -store_id))
                target = min(stores, key=lambda store_id: (counts[store_id], store_id))
                if counts[source] - counts[target] <= 1:
                    break
                region = next((region for region in regions_by_store[source]
                               if region["id"] not in selected_regions
                               and not any(peer["store_id"] == target for peer in region["peers"])), None)
                if region is None:
                    if not moves:
                        raise RuntimeError("Full peer balancing cannot find a safe same-group move")
                    break
                moves.append({"region_id": region["id"], "from_store_id": source,
                              "to_store_id": target, "group": group})
                selected_regions.add(region["id"])
                counts[source] -= 1
                counts[target] += 1
            if len(moves) == DENSITY_BALANCE_BATCH_SIZE:
                break
        return moves

    def _full_peer_density_moves(self, regions, table_region_ids):
        """Balance active table peers and other peers before reconciling totals.

        Equal totals can hide a hot table concentrated on half the Full Stores.
        Balancing each partition first also leaves only remainder placement to
        the all-Region pass.
        """
        table_ids = set(table_region_ids)
        if not table_ids or not table_ids <= {region["id"] for region in regions}:
            raise RuntimeError("Full peer balancing requires the complete density table")
        partitions = ([region for region in regions if region["id"] in table_ids],
                      [region for region in regions if region["id"] not in table_ids], regions)
        for partition in partitions:
            if partition:
                moves = self._full_peer_balance_plan(partition)
                if moves:
                    return moves
        return []

    def balance_full_peer_density(self, density_label, table_region_ids):
        """Balance every Region before freezing the density stage's membership.

        PD's ordinary balance scheduler skips Regions at or below 1 MiB. Such
        Regions dominate this fixed-payload density test. Each batch is planned
        from live membership, so an accepted operator is not repeated after a
        process crash or an uncertain API response.
        """
        self.freeze_steady_scheduling("density-" + density_label)
        try:
            while True:
                def complete_layout():
                    operators = self.pd("/pd/api/v1/operators")
                    if not isinstance(operators, list):
                        raise RuntimeError("PD returned an invalid operator inventory")
                    # An accepted move can still be absent from membership
                    # after its response was lost. Drain it before replanning.
                    if operators:
                        return None
                    regions = self.region_inventory()
                    return regions if all(self.compatible(region) for region in regions) else None

                regions = self.wait(complete_layout,
                                    "all Regions must converge before Full peer balancing",
                                    timeout=DENSITY_BALANCE_TIMEOUT)
                moves = self._full_peer_density_moves(regions, table_region_ids)
                if not moves:
                    census = self.census(layout_timeout=DENSITY_BALANCE_TIMEOUT)
                    if self._full_peer_density_moves(census["regions"], table_region_ids):
                        raise RuntimeError("Full peer counts changed during balanced census")
                    return census
                for move in moves:
                    self.record("density-full-peer-move-intent", density_label=density_label,
                                **move)
                    self.pd("/pd/api/v1/operators", "POST", {
                        "name": "transfer-peer", "region_id": move["region_id"],
                        "from_store_id": move["from_store_id"],
                        "to_store_id": move["to_store_id"],
                    })
                self.record("density-full-peer-moves-submitted", density_label=density_label,
                            moves=moves)

                def moves_settled():
                    operators = self.pd("/pd/api/v1/operators")
                    if not isinstance(operators, list):
                        raise RuntimeError("PD returned an invalid operator inventory")
                    if operators:
                        return None
                    current = {region["id"]: region for region in self.region_inventory()}
                    for move in moves:
                        region = current.get(move["region_id"])
                        if region is None or not self.compatible(region):
                            return None
                        stores = {peer["store_id"] for peer in region["peers"]}
                        if move["from_store_id"] in stores or move["to_store_id"] not in stores:
                            return None
                    return True

                self.wait(moves_settled, "Full peer balance operators did not settle",
                          timeout=DENSITY_BALANCE_TIMEOUT)
                self.record("density-full-peer-moves-settled", density_label=density_label,
                            count=len(moves))
        finally:
            self.restore_steady_scheduling()

    def run_steady_workload(self, rows, seconds, concurrency, write_percent):
        if "WITNESS_SQL_PASSWORD" not in os.environ:
            raise RuntimeError("set WITNESS_SQL_PASSWORD explicitly; an empty password is allowed for this isolated test")
        result = json.loads(self.remote(STEADY_WORKLOAD_SCRIPT, {
            "host": SQL_HOST, "user": os.environ.get("WITNESS_SQL_USER", "root"),
            "password": os.environ["WITNESS_SQL_PASSWORD"], "database": self.database,
            "seed": STEADY_WORKLOAD_SEED, "rows": rows, "seconds": seconds,
            "concurrency": concurrency, "write_percent": write_percent,
        }, timeout=max(120, seconds + 30)))
        expected = {"schema_version": 1, "seed": STEADY_WORKLOAD_SEED, "rows": rows,
                    "seconds": seconds, "concurrency": concurrency, "write_percent": write_percent}
        if not isinstance(result, dict) or any(result.get(key) != value for key, value in expected.items()):
            raise RuntimeError("steady workload returned mismatched identity")
        for key in ("operations", "reads", "writes"):
            if isinstance(result.get(key), bool) or not isinstance(result.get(key), int) or result[key] < 0:
                raise RuntimeError("steady workload returned invalid operation counts")
        if result["operations"] <= 0 or result["reads"] + result["writes"] != result["operations"]:
            raise RuntimeError("steady workload returned inconsistent operation counts")
        if (isinstance(result.get("throughput_ops_per_second"), bool)
                or not isinstance(result.get("throughput_ops_per_second"), (int, float))
                or not math.isfinite(result["throughput_ops_per_second"])
                or result["throughput_ops_per_second"] <= 0):
            raise RuntimeError("steady workload returned invalid throughput")
        latency = result.get("latency_microseconds")
        if not isinstance(latency, dict) or set(latency) != {"read", "write"}:
            raise RuntimeError("steady workload omitted latency histograms")
        for kind, count in (("read", result["reads"]), ("write", result["writes"])):
            summary = latency[kind]
            if (not isinstance(summary, dict) or isinstance(summary.get("count"), bool)
                    or summary.get("count") != count):
                raise RuntimeError("steady workload returned inconsistent latency counts")
            for key in ("mean", "min", "max", "p50_upper", "p95_upper", "p99_upper"):
                value = summary.get(key)
                if count == 0:
                    if (key == "max" and value != 0) or (key != "max" and value is not None):
                        raise RuntimeError("empty latency histogram contains observations")
                elif (isinstance(value, bool) or not isinstance(value, (int, float))
                      or not math.isfinite(value) or value <= 0):
                    raise RuntimeError("steady workload returned invalid latency values")
        return result

    def schedule_limits(self, keys=STEADY_SCHEDULE_LIMITS):
        """Read the exact PD limits which can move peers or leaders during a sample window."""
        config = self.pd("/pd/api/v1/config")
        schedule = config.get("schedule") if isinstance(config, dict) else None
        if not isinstance(schedule, dict):
            raise RuntimeError("PD config omitted the schedule section")
        limits = {key: schedule.get(key) for key in keys}
        if any(isinstance(value, bool) or not isinstance(value, int) or value < 0
               for value in limits.values()):
            raise RuntimeError("PD config contains invalid steady-workload schedule limits")
        return limits

    def update_schedule_limits(self, limits):
        if (not isinstance(limits, dict) or set(limits) not in (set(STEADY_SCHEDULE_LIMITS), set(RECOVERY_SCHEDULE_LIMITS))
                or any(isinstance(value, bool) or not isinstance(value, int) or value < 0
                       for value in limits.values())):
            raise RuntimeError("invalid steady-workload schedule limit update")
        response = self.pd("/pd/api/v1/config", "POST", limits)
        if response != "The config is updated.":
            raise RuntimeError("PD did not acknowledge the schedule limit update")
        observed = self.schedule_limits(tuple(limits))
        if observed != limits:
            raise RuntimeError("PD schedule limit update did not take effect exactly")
        return observed

    def freeze_steady_scheduling(self, steady_label, *, freeze_recovery=False):
        """Journal and freeze background topology movement for one resource sample window."""
        self.verify_owner()
        journal_path = self.directory / STEADY_SCHEDULER_JOURNAL
        if journal_path.exists():
            previous = json.loads(journal_path.read_text())
            if previous.get("state") != "restored":
                self.restore_steady_scheduling()
        keys = RECOVERY_SCHEDULE_LIMITS if freeze_recovery else STEADY_SCHEDULE_LIMITS
        original = self.schedule_limits(keys)
        frozen = {key: 0 for key in keys}
        journal = {**{key: self.state.get(key, self.identity.get(key)) for key in IDENTITY_FIELDS},
                   "schema_version": 1, "state": "freezing", "at": utc(),
                   "steady_label": steady_label, "original": original, "frozen": frozen}
        self.save(STEADY_SCHEDULER_JOURNAL, journal)
        self.update_schedule_limits(frozen)
        def no_pending_operators():
            operators = self.pd("/pd/api/v1/operators")
            if not isinstance(operators, list):
                raise RuntimeError("PD returned an invalid operator inventory")
            return True if not operators else None
        self.wait(no_pending_operators,
                  "PD operators did not drain after freezing steady-workload scheduling",
                  timeout=60)
        journal.update(state="frozen", frozen_at=utc())
        self.save(STEADY_SCHEDULER_JOURNAL, journal)
        self.record("steady-scheduling-frozen", steady_label=steady_label,
                    original=original, frozen=frozen)
        return journal

    def restore_steady_scheduling(self):
        """Restore an exact journaled PD scheduler configuration after success, failure, or retry."""
        journal_path = self.directory / STEADY_SCHEDULER_JOURNAL
        if not journal_path.exists():
            return None
        journal = json.loads(journal_path.read_text())
        expected_identity = {key: self.state.get(key, self.identity.get(key)) for key in IDENTITY_FIELDS}
        if (journal.get("schema_version") != 1
                or any(journal.get(key) != value for key, value in expected_identity.items())
                or journal.get("state") not in ("freezing", "frozen", "restored")):
            raise RuntimeError("steady scheduler journal identity or state is invalid")
        original = journal.get("original")
        if (not isinstance(original, dict) or set(original) not in (set(STEADY_SCHEDULE_LIMITS), set(RECOVERY_SCHEDULE_LIMITS))
                or any(isinstance(value, bool) or not isinstance(value, int) or value < 0
                       for value in original.values())):
            raise RuntimeError("steady scheduler journal has invalid original limits")
        if journal["state"] == "restored":
            return journal
        self.verify_owner()
        self.update_schedule_limits(original)
        journal.update(state="restored", restored_at=utc())
        self.save(STEADY_SCHEDULER_JOURNAL, journal)
        self.record("steady-scheduling-restored", steady_label=journal.get("steady_label"),
                    restored=original)
        return journal

    def collect_steady_window(self, rows, payload_bytes, expected_membership_sha256,
                              seconds, interval, concurrency, write_percent, verification_sql):
        """Collect one immutable-topology workload and process-resource observation window."""
        layout_timeout = 600 if self.identity.get("density_mode") == "high" else 120
        before = self.census(layout_timeout=layout_timeout)
        if before["membership_sha256"] != expected_membership_sha256:
            raise RuntimeError("Region layout changed since the selected density stage")
        self.capture_volumes()
        pod_runtime_before = self.capture_pod_runtime()
        peaks = {}
        metric_samples = []
        storage_samples = []
        samples = 0
        with concurrent.futures.ThreadPoolExecutor(max_workers=1) as pool:
            workload = pool.submit(self.run_steady_workload, rows, seconds, concurrency, write_percent)
            while True:
                metric_samples.append(self.capture_metrics("steady-workload"))
                sample = self.capture_storage("steady-workload")
                storage_samples.append(sample)
                for store_id, values in sample["stores"].items():
                    peak = peaks.setdefault(store_id, {})
                    for key in ("data_file_bytes", "data_allocated_bytes", "tikv_log_bytes"):
                        peak[key] = max(peak.get(key, 0), values[key])
                samples += 1
                if workload.done():
                    break
                time.sleep(interval)
            workload_result = workload.result()
        pod_runtime_after = self.capture_pod_runtime()
        if pod_runtime_before != pod_runtime_after:
            raise RuntimeError("a run-owned Pod restarted during the steady workload")
        after = self.census(layout_timeout=layout_timeout)
        if before["membership_sha256"] != after["membership_sha256"]:
            raise RuntimeError("Region layout changed during the steady workload")
        summary = self.sql(verification_sql)
        if not isinstance(summary, list) or len(summary) != 1:
            raise RuntimeError("steady workload data verification returned an invalid summary")
        values = {key.lower(): value for key, value in summary[0].items()}
        try:
            data_after = {key: int(values[key]) for key in ("n", "payload_bytes", "versions")}
        except (KeyError, TypeError, ValueError) as error:
            raise RuntimeError("steady workload data verification omitted fields") from error
        if (data_after["n"] != rows or data_after["payload_bytes"] != payload_bytes
                or data_after["versions"] != workload_result["writes"]):
            raise RuntimeError("steady workload did not preserve the frozen data set")
        runtime_metrics = summarize_runtime_metrics(
            metric_samples, self.state["stores"], before.get("peer_counts") or None)
        return {"at": utc(), "density_membership_sha256": before["membership_sha256"],
                "samples": samples, "sample_interval_seconds": interval,
                "sampled_file_peaks": peaks, "workload": workload_result,
                "runtime_metrics": runtime_metrics,
                "testbed_identity": {key: self.state.get(key)
                                     for key in ("namespace", "owner_uid")},
                "pod_runtime": {"before": pod_runtime_before, "after": pod_runtime_after},
                "sampled_mounts": summarize_mount_observations(storage_samples, self.state["stores"]),
                "data_after": data_after,
                "peak_scope": "sampled upper observations only; continuous peaks require external telemetry"}

    def steady(self, seconds, interval, concurrency, write_percent, *,
               density_label="default", steady_label="default"):
        """Run the frozen workload while collecting resource samples."""
        density_name = stage_file("density", density_label)
        intent_name = stage_file("steady-intent", steady_label)
        result_name = stage_file("steady", steady_label)
        for name, value in (("seconds", seconds), ("interval", interval),
                            ("concurrency", concurrency), ("write-percent", write_percent)):
            if isinstance(value, bool) or not isinstance(value, int):
                raise ValueError(name + " must be an integer")
        if seconds <= 0 or interval <= 0 or interval > seconds:
            raise ValueError("positive workload duration >= interval required")
        if not 1 <= concurrency <= 64 or not 0 <= write_percent <= 100:
            raise ValueError("workload concurrency or write percentage is out of bounds")
        if self.suspended or self.policies:
            raise RuntimeError("steady workload refuses an active or unresolved fault journal")
        density_path = self.directory / density_name
        if not density_path.exists():
            raise RuntimeError("steady workload requires the selected frozen density stage")
        if (self.directory / result_name).exists():
            raise RuntimeError("steady workload stage already frozen; use a new steady label")
        density = json.loads(density_path.read_text())
        rows = density.get("rows")
        payload_bytes = density.get("payload_bytes")
        expected_membership_sha256 = density.get("membership_sha256")
        if (isinstance(rows, bool) or not isinstance(rows, int) or rows <= 0
                or isinstance(payload_bytes, bool) or not isinstance(payload_bytes, int)
                or payload_bytes <= 0
                or not isinstance(expected_membership_sha256, str)
                or not re.fullmatch(r"[0-9a-f]{64}", expected_membership_sha256)):
            raise RuntimeError("density result has no valid data or membership identity")
        intent = {"schema_version": 1, "seed": STEADY_WORKLOAD_SEED, "rows": rows,
                  "payload_bytes": payload_bytes, "seconds": seconds,
                  "interval": interval, "concurrency": concurrency,
                  "write_percent": write_percent}
        if density_label != "default" or steady_label != "default":
            intent.update(density_label=density_label, steady_label=steady_label)
        intent_path = self.directory / intent_name
        if intent_path.exists() and json.loads(intent_path.read_text()) != intent:
            raise RuntimeError("steady workload intent is immutable for one run directory")
        if not intent_path.exists():
            self.save(intent_name, intent)

        verification_sql = (f"SELECT COUNT(*) AS n, COALESCE(SUM(OCTET_LENGTH(v)),0) AS payload_bytes, "
                            f"COALESCE(SUM(version),0) AS versions FROM `{self.database}`.`{DENSITY_TABLE}`")
        initial = self.sql(verification_sql)
        if not isinstance(initial, list) or len(initial) != 1:
            raise RuntimeError("steady workload initial data verification returned an invalid summary")
        initial_values = {key.lower(): value for key, value in initial[0].items()}
        try:
            data_before = {key: int(initial_values[key]) for key in ("n", "payload_bytes", "versions")}
        except (KeyError, TypeError, ValueError) as error:
            raise RuntimeError("steady workload initial data verification omitted fields") from error
        if data_before != {"n": rows, "payload_bytes": payload_bytes, "versions": 0}:
            raise RuntimeError("steady workload requires an uncontaminated frozen data set")

        self.phase_name = "steady-workload"
        scheduler = None
        try:
            self.freeze_steady_scheduling(steady_label)
            result = self.collect_steady_window(
                rows, payload_bytes, expected_membership_sha256, seconds, interval,
                concurrency, write_percent, verification_sql)
        finally:
            scheduler = self.restore_steady_scheduling()
        if scheduler is None or scheduler.get("state") != "restored":
            raise RuntimeError("steady workload did not restore PD scheduling")
        result.update(data_before=data_before,
                      scheduler_window={key: scheduler[key] for key in
                                        ("original", "frozen", "frozen_at", "restored_at")})
        if density_label != "default" or steady_label != "default":
            result.update(density_label=density_label, steady_label=steady_label)
        self.save(result_name, result)
        workload_result = result["workload"]
        self.record("steady-workload-complete", operations=workload_result["operations"],
                    throughput_ops_per_second=workload_result["throughput_ops_per_second"],
                    reads=workload_result["reads"], writes=workload_result["writes"],
                    samples=result["samples"], density_label=density_label, steady_label=steady_label)
        return result

    def region(self, region_id):
        return self.pd(f"/pd/api/v1/region/id/{region_id}")

    def local(self, store_id, region_id):
        store = self.state["stores"][str(store_id)]
        path = self.identity["state_url"].format(region_id=region_id)
        state = self.http("http://" + store["status_address"].removeprefix("http://") + path)
        if state.get("schema_version") != 1 or any(k not in state for k in STATE_FIELDS):
            raise RuntimeError("BLOCKED: local diagnostic API lacks the versioned recovery evidence contract")
        if state["region_id"] != region_id or state["store_id"] != store_id:
            raise RuntimeError("local peer diagnostic identity mismatch")
        if state["is_witness"] and state["has_data_shard"]:
            raise RuntimeError("LogOnly peer materialized a user-data shard")
        self.record("peer-state", store_id=store_id, region_id=region_id, **{k: state[k] for k in STATE_FIELDS if k not in ("store_id", "region_id")})
        return state

    def record(self, event, **value):
        entry = {**{key: self.state.get(key, self.identity.get(key)) for key in IDENTITY_FIELDS},
                 "at": utc(), "phase": self.phase_name, "event": event, **value}
        with (self.directory / "events.jsonl").open("a") as output:
            output.write(json.dumps(entry) + "\n")
        columns = [*IDENTITY_FIELDS, "at", "phase", "event", "store_id", "region_id", "raft_role", "last_index", "commit_index", "truncated_index"]
        existed = self.csv_path.exists()
        with self.csv_path.open("a", newline="") as output:
            writer = csv.DictWriter(output, fieldnames=columns, extrasaction="ignore")
            if not existed:
                writer.writeheader()
            writer.writerow(entry)

    def wait(self, callback, message, timeout=120):
        deadline = time.monotonic() + timeout
        while True:
            value = callback()
            if value:
                return value
            if time.monotonic() >= deadline:
                raise RuntimeError(message)
            time.sleep(0.2)

    def compatible(self, region):
        peers = region.get("peers", [])
        profile = shape(self.identity.get("shape", "legacy"))
        if len(peers) != 3 or sum(bool(p.get("is_witness")) for p in peers) != int(profile["witness"] > 0):
            return False
        if profile["group_size"]:
            groups = [self.state["stores"].get(str(p["store_id"]), {}).get("group") for p in peers]
            if set(groups) != {"A", "B", "W" if profile["witness"] else "C"}:
                return False
        for p in peers:
            role = p.get("role_name", "Voter" if p.get("role", 0) == 0 else "Learner")
            expected = "log-only-v1" if p.get("is_witness") else "full-v1"
            if role != "Voter" or self.state["stores"].get(str(p["store_id"]), {}).get("capability") != expected:
                return False
        return not region.get("pending_peers") and not region.get("down_peers")

    def region_inventory(self):
        """Read every Region from this isolated PD, rejecting partial/duplicate lists."""
        for attempt in range(1, PD_INVENTORY_RETRIES + 1):
            try:
                encoded = self.remote(
                    REGION_INVENTORY_SCRIPT,
                    {"url": "http://tc-pd:2379/pd/api/v1/regions"}, timeout=60)
                payload = json.loads(gzip.decompress(bytes.fromhex(encoded.strip())))
                break
            except (ValueError, OSError, RuntimeError) as error:
                if attempt == PD_INVENTORY_RETRIES:
                    raise RuntimeError("PD Region inventory transport failed after retries") from error
                self.record("pd-region-inventory-retry", attempt=attempt, reason=str(error)[:500])
                time.sleep(min(2**(attempt - 1), 5))
        regions = payload.get("regions")
        if not isinstance(regions, list) or not regions or payload.get("count") != len(regions):
            raise RuntimeError("PD did not return a complete nonempty Region inventory")
        ids = [region.get("id") for region in regions]
        if any(not isinstance(value, int) or value <= 0 for value in ids) or len(set(ids)) != len(ids):
            raise RuntimeError("invalid or duplicate Region identity in census")
        return sorted(regions, key=lambda region: region["id"])

    @staticmethod
    def membership(regions):
        return [{"id": region["id"], "epoch": region.get("epoch"),
                 "peers": sorted(region["peers"], key=lambda peer: peer["id"])} for region in regions]

    def peer_batch(self, peers):
        """Bound local status reads without one kubectl process per peer."""
        requests = []
        for region_id, peer in peers:
            store = self.state["stores"].get(str(peer["store_id"]))
            if store is None:
                raise RuntimeError("Region peer is outside the run-owned Store inventory")
            requests.append({"region_id": region_id, "peer_id": peer["id"], "store_id": peer["store_id"],
                             "is_witness": bool(peer.get("is_witness")),
                             "url": "http://" + store["status_address"].removeprefix("http://") +
                                    self.identity["state_url"].format(region_id=region_id)})
        values = json.loads(self.remote(STATE_BATCH_SCRIPT, {"requests": requests}))
        if not isinstance(values, list) or len(values) != len(requests):
            raise RuntimeError("peer batch omitted local evidence")
        for request, value in zip(requests, values):
            if value.get("request") != request:
                raise RuntimeError("local peer batch identity mismatch")
            state = value.get("state", {})
            if (value.get("error") or state.get("schema_version") != 1
                    or any(key not in state for key in STATE_FIELDS)
                    or any(state.get(key) != request[key] for key in ("region_id", "peer_id", "store_id", "is_witness"))
                    or (request["is_witness"] and (state["has_data_shard"] or state["applied_index"] is not None))):
                raise RuntimeError("incomplete or inconsistent local peer evidence: " + str(value.get("error", request)))
        return values

    def census(self, layout_timeout=30):
        """Persist every owned Region/peer, with a stable-membership observation window."""
        if (isinstance(layout_timeout, bool) or not isinstance(layout_timeout, int)
                or layout_timeout <= 0):
            raise ValueError("census layout timeout must be a positive integer")
        started = time.monotonic()
        last_regions = []
        def settled_layout():
            nonlocal last_regions
            last_regions = self.region_inventory()
            return last_regions if all(self.compatible(region) for region in last_regions) else None
        try:
            regions = self.wait(settled_layout,
                                "all Regions must converge to the requested replica groups before census",
                                timeout=layout_timeout)
        except RuntimeError:
            self.save("artifacts/incomplete-region-layout.json", {"at": utc(), "regions": last_regions})
            raise
        relative = Path("artifacts") / ("census-" + str(time.time_ns()) + ".jsonl")
        path = self.directory / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        counts = {store_id: 0 for store_id in self.state["stores"]}
        watermarks = {}
        batch = []
        with path.open("x") as output:
            path.chmod(0o600)
            def consume():
                for value in self.peer_batch(batch):
                    state = value["state"]
                    counts[str(state["store_id"])] += 1
                    watermarks.setdefault(state["region_id"], []).append({key: state.get(key) for key in
                        ("store_id", "peer_id", "commit_index", "data_persisted_log_index", "term", "is_witness", "control_applied_index")})
                    output.write(json.dumps({"at": utc(), **value}) + "\n")
            for region in regions:
                for peer in region["peers"]:
                    batch.append((region["id"], peer))
                    if len(batch) == 64:
                        consume(); batch = []
            if batch:
                consume()
        after = self.region_inventory()
        if self.membership(after) != self.membership(regions):
            raise RuntimeError("Region membership changed during census; reject mixed topology samples")
        if sum(counts.values()) != 3 * len(regions):
            raise RuntimeError("census did not account for every local peer")
        result = {"at": utc(), "region_count": len(regions), "peer_counts": counts,
                  "observation_seconds": time.monotonic() - started, "peer_samples": str(relative),
                  "regions": regions, "watermarks": watermarks,
                  "membership_sha256": hashlib.sha256(json.dumps(self.membership(regions), sort_keys=True).encode()).hexdigest()}
        self.save("census.json", result)
        self.record("all-region-census", region_count=len(regions), peer_counts=counts,
                    observation_seconds=result["observation_seconds"], peer_samples=str(relative))
        return result

    def fault_preflight(self):
        if self.suspended or self.policies:
            raise RuntimeError("fault preflight refuses an active or unresolved fault journal")
        gc_journal = self.directory / WITNESS_GC_JOURNAL
        if gc_journal.exists() and json.loads(gc_journal.read_text()).get("state") != "restored":
            raise RuntimeError("restore-gc-policy before starting another fault fixture")
        fault_mode(self.identity)
        require_idle(self)
        profile = shape(self.identity.get("shape", "legacy"))
        if profile["group_size"] is None:
            return None
        if self.identity.get("density_mode") == "functional-low":
            limit = self.identity["functional_full_peer_limit"]
            census = self.census()
            if census["region_count"] > (profile["group_size"] - 1) * limit:
                raise RuntimeError("Region count exceeds the fixed functional N-1 density bound")
            if any(count > limit for store_id, count in census["peer_counts"].items()
                   if self.state["stores"][store_id]["capability"] == "full-v1"):
                raise RuntimeError("a Full Store exceeds the fixed functional density bound")
            self.save("functional-fault-preflight.json", {
                "at": utc(), "density_mode": "functional-low", "full_peer_limit": limit,
                "census": census, "capacity_calibrated": False,
                "scope": "functional recovery only; not capacity or cost acceptance"})
            return census
        if (not re.fullmatch(r"[0-9a-f]{64}", str(
                self.identity.get("full_region_calibration_sha256", "")))
                or not re.fullmatch(r"[0-9a-f]{64}", str(
                    self.identity.get("full_region_calibration_policy_sha256", "")))):
            raise RuntimeError("low-density faults require bound bracketed calibration evidence")
        limit = self.identity.get("full_region_limit")
        if isinstance(limit, bool) or not isinstance(limit, int) or limit <= 0:
            raise RuntimeError("low-density faults require an independently calibrated full-region-limit")
        census = self.census()
        if census["region_count"] > (profile["group_size"] - 1) * limit:
            raise RuntimeError("Region count exceeds the calibrated N-1 Full group capacity")
        if any(count > limit for store_id, count in census["peer_counts"].items()
               if self.state["stores"][store_id]["capability"] == "full-v1"):
            raise RuntimeError("a Full Store already exceeds its calibrated Region capacity")
        return census

    def capture_storage(self, label):
        """Save both mounted filesystems, all data files and raw per-device counters."""
        if not re.fullmatch(r"[a-z0-9-]+", label):
            raise ValueError("unsafe storage observation label")
        relative = Path("artifacts") / "storage" / (label + "-" + str(time.time_ns()))
        directory = self.directory / relative
        directory.mkdir(parents=True)
        script = """set -eu
for path in /var/lib/tikv /var/lib/raft; do
  printf 'MOUNT %s\n' "$path"
  df -Pk "$path"
  stat -c 'DEVICE %d %n' "$path"
  stat -f -c 'STATFS block_size=%S blocks=%b free=%f available=%a fsid=%i fs_type=%T path=%n' "$path"
done
printf 'DATA_FILES device bytes blocks512 path\n'
python3 - /var/lib/tikv <<'PY'
""" + DATA_FILE_INVENTORY_SCRIPT + """
PY
for path in /proc/diskstats /sys/fs/cgroup/io.stat /sys/fs/cgroup/cpu.stat /sys/fs/cgroup/memory.current; do
  printf 'COUNTER %s\n' "$path"
  if test -r "$path"; then cat "$path"; else echo unavailable; fi
done"""
        totals = {}
        for store_id, store in self.state["stores"].items():
            text = self.kubectl(["exec", store["pod"], "-c", "tikv", "--", "bash", "-ec", script])
            path = directory / (store_id + ".txt")
            path.write_text(self.redact_text(text)); path.chmod(0o600)
            total = {"data_file_bytes": 0, "data_allocated_bytes": 0, "tikv_log_bytes": 0, "files": 0,
                     "mounts": {}, "quota_enforcement": "unverified"}
            for line in text.splitlines():
                if line.startswith("DEVICE "):
                    _, device, mount = line.split(" ", 2)
                    total["mounts"].setdefault(mount, {})["device_id"] = int(device)
                elif line.startswith("STATFS "):
                    fields = dict(field.split("=", 1) for field in line.split()[1:])
                    mount = total["mounts"].setdefault(fields["path"], {})
                    block = int(fields["block_size"])
                    mount.update(capacity_bytes=block * int(fields["blocks"]),
                                 available_bytes=block * int(fields["available"]), fsid=fields["fsid"], fs_type=fields.get("fs_type"))
                elif re.fullmatch(r"[0-9]+\s+/var/lib/tikv", line):
                    total["du_bytes"] = int(line.split()[0]) * 1024
                elif line.startswith("FILE "):
                    fields = line.split(" ", 4)
                    if len(fields) != 5:
                        raise RuntimeError("incomplete data-file inventory")
                    size, blocks = int(fields[2]), int(fields[3])
                    total["data_file_bytes"] += size
                    total["data_allocated_bytes"] += blocks * 512
                    total["files"] += 1
                    if fields[4].startswith("/var/lib/tikv/log/tikv.log"):
                        total["tikv_log_bytes"] += size
            config = self.http("http://" + store["status_address"].removeprefix("http://") + "/config")
            total["effective_log_file"] = {key: config.get("log", {}).get("file", {}).get(key)
                                           for key in ("filename", "max-size", "max-backups", "max-days")}
            mounts = [total["mounts"].get(path, {}) for path in ("/var/lib/tikv", "/var/lib/raft")]
            devices = [mount.get("device_id") for mount in mounts]
            known = all(device is not None for device in devices) and all(mount.get("fs_type") for mount in mounts)
            reliable = known and all("overlay" not in mount["fs_type"] for mount in mounts)
            total["separation_verified"] = devices[0] != devices[1] if reliable else None
            total["separation_scope"] = "distinct mounted filesystem device IDs; backing SKU/hierarchy still needs PV/device evidence"
            totals[store_id] = total
        self.save(str(relative / "identity.json"), {"at": utc(), "label": label, "stores": self.state["stores"],
                  "file_totals": totals,
                  "scope": "data-filesystem inode snapshots, hard links counted once; not continuous peaks; /proc/diskstats may include other tenants"})
        if (self.identity.get("shape", "legacy") != "legacy"
                and any(value["separation_verified"] is not True for value in totals.values())):
            raise RuntimeError("data/Raft device separation is false or unknown; this run cannot support independent-disk cost conclusions")
        return {"path": str(relative), "stores": totals}

    def capture_pod_runtime(self):
        """Bind a valid window to unchanged healthy Stores and supporting services."""
        items = json.loads(self.kubectl(["get", "pods", "-o", "json"]))["items"]
        pods = {pod["metadata"]["name"]: pod for pod in items}
        discovered = self.state["pods"]
        if not discovered or len(pods) != len(items) or set(pods) != set(discovered):
            raise RuntimeError("run-owned Pod inventory changed since discovery")
        result = {}
        for name, pod in pods.items():
            if (pod["metadata"]["uid"] != discovered[name]["uid"]
                    or pod.get("status", {}).get("phase") != "Running" or not self.ready(pod)):
                raise RuntimeError("run-owned Pod is unhealthy or changed since discovery: " + name)
            statuses = pod.get("status", {}).get("containerStatuses", [])
            images = {status["name"]: status.get("imageID") for status in statuses}
            if (not statuses or len(images) != len(statuses) or images != discovered[name]["images"]
                    or any(not status.get("containerID") or not status.get("ready")
                           or "running" not in status.get("state", {}) for status in statuses)):
                raise RuntimeError("run-owned container identity is unavailable: " + name)
            result[name] = {"uid": pod["metadata"]["uid"], "containers": {
                status["name"]: {"id": status["containerID"],
                                 "restarts": status["restartCount"], "image": status["imageID"]}
                for status in statuses}}
        return result

    def capture_volumes(self):
        """Keep owned PVC/PV/StorageClass evidence without inferring an enforced quota."""
        claims = json.loads(self.kubectl(["get", "pvc", "-o", "json"]))["items"]
        pods = json.loads(self.kubectl(["get", "pods", "-o", "json"]))["items"]
        evidence = {"at": utc(), "pvcs": [], "pvs": {}, "storage_classes": {}, "store_mounts": {},
                    "capacity_enforcement": "unverified: requests/status alone are not filesystem quota proof"}
        for claim in claims:
            spec = claim["spec"]
            evidence["pvcs"].append({"name": claim["metadata"]["name"], "storage_class": spec.get("storageClassName"),
                "volume": spec.get("volumeName"), "requested": spec.get("resources", {}).get("requests", {}).get("storage"),
                "reported": claim.get("status", {}).get("capacity", {}).get("storage")})
            for kind, name, field in (("pv", spec.get("volumeName"), "pvs"),
                                      ("storageclass", spec.get("storageClassName"), "storage_classes")):
                if not name or name in evidence[field]:
                    continue
                try:
                    value = json.loads(self.kubectl(["get", kind, name, "-o", "json"]))
                    if kind == "pv":
                        pv = value["spec"]
                        csi = pv.get("csi", {})
                        evidence[field][name] = {"capacity": pv.get("capacity"), "local": pv.get("local"),
                            "hostPath": pv.get("hostPath"), "csi": {key: csi.get(key) for key in ("driver", "volumeHandle", "fsType")}}
                    else:
                        evidence[field][name] = {"provisioner": value.get("provisioner"),
                            "parameters": {key: value.get("parameters", {}).get(key) for key in
                                           ("type", "fstype", "iops", "throughput")}, "mountOptions": value.get("mountOptions")}
                except RuntimeError as error:
                    evidence[field][name] = {"read_error": str(error), "quota_verified": False}
        for store_id, store in self.state["stores"].items():
            pod = next((pod for pod in pods if pod["metadata"]["name"] == store["pod"]), None)
            if pod is None:
                evidence["store_mounts"][store_id] = {"read_error": "current pod not returned"}
                continue
            volumes = {volume["name"]: volume.get("persistentVolumeClaim", {}).get("claimName")
                       for volume in pod["spec"].get("volumes", [])}
            mounts = {mount["mountPath"]: volumes.get(mount["name"])
                      for container in pod["spec"].get("containers", []) if container["name"] == "tikv"
                      for mount in container.get("volumeMounts", [])}
            evidence["store_mounts"][store_id] = {"pod": store["pod"], "pod_uid": pod["metadata"].get("uid"),
                                                   "node": pod["spec"].get("nodeName"), "claims": mounts}
        self.save("artifacts/volume-catalog.json", evidence)
        return evidence

    def observe(self, seconds, interval):
        if seconds <= 0 or interval <= 0 or interval > seconds:
            raise ValueError("positive observation duration >= interval required")
        before = self.census()
        started = time.monotonic()
        samples = 0
        peaks = {}
        self.capture_volumes()
        while True:
            self.capture_metrics("steady")
            sample = self.capture_storage("steady")
            for store_id, values in sample["stores"].items():
                peak = peaks.setdefault(store_id, {})
                for key in ("data_file_bytes", "data_allocated_bytes", "tikv_log_bytes"):
                    peak[key] = max(peak.get(key, 0), values[key])
            samples += 1
            remaining = seconds - (time.monotonic() - started)
            if remaining <= 0:
                break
            time.sleep(min(interval, remaining))
        after = self.census()
        if before["membership_sha256"] != after["membership_sha256"]:
            raise RuntimeError("Region layout changed within the steady-state observation window")
        self.save("observation.json", {"at": utc(), "samples": samples,
                  "seconds": time.monotonic() - started, "region_count": after["region_count"],
                  "density_mode": self.identity.get("density_mode", "low"), "fault_injected": False,
                  "sampled_file_peaks": peaks,
                  "peak_scope": "sampled upper observations only; continuous peaks require external telemetry"})

    def node_fault(self, store_id, *, pd_down, timeout, replace_full=False):
        """Measure all affected Regions and verify cached MVCC writes or live-PD SQL RTO."""
        if shape(self.identity.get("shape", "legacy"))["group_size"] is None:
            raise RuntimeError("node-fault requires a grouped heterogeneous comparison profile")
        if replace_full and pd_down:
            raise ValueError("Full replacement requires live PD")
        store = self.state["stores"].get(str(store_id))
        if store is None or store["capability"] != "full-v1":
            raise RuntimeError("node-fault requires an explicit run-owned Full Store ID")
        if timeout <= 0 or timeout > 1800:
            raise ValueError("fault timeout must be within 1..1800 seconds")
        if pd_down and timeout > 600:
            raise ValueError("PD-down fault timeout must be within 1..600 seconds for the prepared native transactions")
        mode = "pd-down" if pd_down else "live-pd"
        result_name = "node-fault-" + mode + ".json"
        verification_name = "node-fault-" + mode + "-post-restore.json"
        if (self.directory / result_name).exists():
            raise RuntimeError("node-fault result already frozen for " + mode + "; use a new run")
        before = self.fault_preflight()
        # This immutable canary is checked only after restoring PD. No fresh
        # TSO/SQL request is issued during the PD-down protocol observation.
        canary = -time.time_ns()
        marker = "node-fault-" + str(-canary)
        self.sql(f"INSERT INTO `{self.database}`.`probe` VALUES ({canary}, '{marker}')")
        checksum = self.sql(f"SELECT HEX(v) value FROM `{self.database}`.`probe` WHERE id={canary}")
        before = self.fault_preflight()
        affected = {region["id"]: region for region in before["regions"]
                    if any(peer["store_id"] == store_id for peer in region["peers"])}
        if not affected:
            raise RuntimeError("selected Full Store has no inventoried Region peers")
        expected = {region_id: max(value["commit_index"] for value in before["watermarks"][region_id])
                    for region_id in affected}
        observed_data = {region_id: max(value["data_persisted_log_index"] for value in before["watermarks"][region_id]
                                        if not value["is_witness"]) for region_id in affected}
        self.phase_name = "all-region-node-fault"
        self.capture_metrics("before-node-fault")
        self.capture_storage("before-node-fault")
        rto_handle = None
        rto_result = None
        rto_targets = None
        native_probes = {}
        native_results = {}
        density_checksum = None
        density_verification_sql = (f"SELECT COUNT(*) n, SUM(CRC32(v)) checksum, SUM(version) versions "
                                    f"FROM `{self.database}`.`{DENSITY_TABLE}`")
        if not pd_down:
            rto_targets = self.fault_probe_rows(set(affected))
            rto_handle = self.start_sql_rto_probe(list(rto_targets.values()), timeout)
        ready = {}
        replacements = {}
        witnessed = set()
        samples = 0
        started = time.monotonic()
        fault_started = False
        failure = None
        try:
            if pd_down:
                # Reserve one independent transaction for every affected
                # application Region while SQL, routing and TSO are available.
                self.freeze_steady_scheduling("fault-node-pd-down", freeze_recovery=True)
                rto_targets = self.fault_probe_rows(set(affected))
                density_checksum = self.sql(density_verification_sql)
                for region_id in rto_targets:
                    native_probes[region_id] = self.native_write_probe("node-pd-down-r" + str(region_id))
                self.save("node-fault-pd-down-native-plan.json", {
                    "at": utc(), "targets": {str(region_id): {
                        "row": rto_targets[region_id], "label": probe.plan["label"],
                        "journal": probe.journal_name,
                    } for region_id, probe in native_probes.items()},
                })
                for region_id, probe in native_probes.items():
                    probe.prepare(region=affected[region_id], table=DENSITY_TABLE,
                                  row=rto_targets[region_id], anchor_table="probe", anchor_row=1)
                prepared = self.fault_preflight()
                if prepared["membership_sha256"] != before["membership_sha256"]:
                    raise RuntimeError("Region membership changed during native fault preparation")
                before = prepared
                expected = {region_id: max(value["commit_index"] for value in before["watermarks"][region_id])
                            for region_id in affected}
                observed_data = {region_id: max(value["data_persisted_log_index"] for value in before["watermarks"][region_id]
                                                if not value["is_witness"]) for region_id in affected}
                for probe in native_probes.values():
                    probe.validate_commit_window(timeout)
                started = time.monotonic()
            if rto_handle is not None:
                self.trigger_sql_rto_probe(rto_handle)
            fault_started = True
            self.isolate(store_id)
            self.suspend(store["pod"], "tikv", "tikv-server")
            if pd_down:
                for pod in self.state["pd_pods"]:
                    self.suspend(pod, "pd", "pd-server")
                try:
                    self.pd("/pd/api/v1/stores")
                except (RuntimeError, subprocess.TimeoutExpired):
                    self.record("pd-unavailable")
                else:
                    raise RuntimeError("PD outage was not effective")
            while len(ready) != len(affected):
                peers = [(region_id, peer) for region_id, region in affected.items() if region_id not in ready
                         for peer in region["peers"] if peer["store_id"] != store_id]
                for offset in range(0, len(peers), 64):
                    try:
                        batch = self.peer_batch(peers[offset:offset + 64])
                    except RuntimeError as error:
                        self.record("protocol-sample-unavailable", reason=str(error))
                        continue
                    samples += len(batch)
                    for value in batch:
                        state = value["state"]
                        region_id = state["region_id"]
                        if state["is_witness"] and state["raft_role"] == "Leader":
                            witnessed.add(region_id)
                        # Full replicas can have different local checkpoints.
                        # Ordered apply plus the durable Raft prefix covers data
                        # still in this Full's memtables; another peer's flush
                        # or snapshot index is not its recovery requirement.
                        if (not state["is_witness"] and state["raft_role"] == "Leader"
                                and state.get("initialized") and not state.get("applying_snapshot")
                                and state["has_data_shard"] and state["applied_index"] is not None
                                and state["applied_index"] >= expected[region_id]
                                and state["persisted_index"] >= expected[region_id]):
                            ready.setdefault(region_id, {"store_id": state["store_id"], "term": state["term"],
                                "observed_upper_bound_seconds": time.monotonic() - started})
                self.save("node-fault-" + mode + "-progress.json", {"at": utc(), "fault_store": store_id,
                          "affected_region_ids": sorted(affected), "protocol_full_ready": ready,
                          "not_yet_ready": sorted(set(affected) - set(ready)), "local_samples": samples})
                if time.monotonic() - started >= timeout and len(ready) != len(affected):
                    raise RuntimeError("not all affected Regions reached protocol Full readiness before timeout")
                if len(ready) != len(affected):
                    time.sleep(1)
            if rto_handle is not None:
                rto_evidence = self.finish_sql_rto_probe(rto_handle)
                rto_handle = None
                self.save("sql-rto-live-pd.json", {**rto_evidence,
                          "targets": {str(region_id): row for region_id, row in rto_targets.items()}})
                rto_result = {"artifact": "sql-rto-live-pd.json", "target_region_count": len(rto_targets),
                              "summary": rto_evidence["summary"],
                              "elapsed_seconds": rto_evidence["elapsed_seconds"],
                              "origin": rto_evidence["origin"],
                              "probe_interval_scope": rto_evidence["probe_interval_scope"]}
            for region_id, probe in native_probes.items():
                remaining = timeout - (time.monotonic() - started)
                if remaining <= 0:
                    raise RuntimeError("node fault exhausted the shared native commit/read deadline")
                result = probe.commit_and_read(failed_store=store_id, timeout=remaining)
                elapsed = time.monotonic() - started
                if elapsed > timeout:
                    raise RuntimeError("native commit/read completed after the shared node-fault deadline")
                native_results[region_id] = {
                    **result, "outage_to_native_read_upper_bound_seconds": elapsed,
                }
                self.save("node-fault-pd-down-native-progress.json", {
                    "at": utc(), "targets": {str(key): row for key, row in rto_targets.items()},
                    "verified": native_results, "not_verified": sorted(set(native_probes) - set(native_results)),
                    "scope": "completion of prewritten transactions with cached Full routes while Full and PD remain stopped; no fresh SQL TSO",
                })
            while replace_full and len(replacements) != len(affected):
                current = {region["id"]: region for region in self.region_inventory()}
                if set(current) != {region["id"] for region in before["regions"]}:
                    raise RuntimeError("Region set changed during the replacement measurement")
                for region_id in set(affected) - set(replacements):
                    region = current[region_id]
                    if not self.compatible(region) or any(peer["store_id"] == store_id for peer in region["peers"]):
                        continue
                    states = self.peer_batch([(region_id, peer) for peer in region["peers"]])
                    if all(value["state"]["is_witness"] or
                           (value["state"].get("initialized") and not value["state"].get("applying_snapshot")
                            and value["state"]["has_data_shard"] and value["state"]["applied_index"] is not None
                            and value["state"]["applied_index"] >= expected[region_id]
                            and value["state"]["persisted_index"] >= expected[region_id]) for value in states):
                        replacements[region_id] = {"observed_upper_bound_seconds": time.monotonic() - started,
                                                   "peer_ids": [peer["id"] for peer in region["peers"]]}
                self.save("replacement-live-pd-progress.json", {"at": utc(), "replacement_full_ready": replacements,
                          "not_replaced": sorted(set(affected) - set(replacements))})
                if time.monotonic() - started >= timeout and len(replacements) != len(affected):
                    raise RuntimeError("not all affected Regions replaced the failed Full before timeout")
                if len(replacements) != len(affected):
                    time.sleep(1)
        except Exception as error:
            failure = str(error)
            raise
        finally:
            cleanup_failure = None
            try:
                try:
                    if rto_handle is not None:
                        self.cancel_sql_rto_probe(rto_handle)
                finally:
                    try:
                        self.restore_faults()
                    finally:
                        try:
                            cleanup_native_probes(native_probes.values())
                        finally:
                            if pd_down:
                                self.restore_steady_scheduling()
            except Exception as error:
                cleanup_failure = str(error)
                raise
            finally:
                self.save(result_name, {"schema_version": 1, "at": utc(),
                          "pd_down": pd_down, "fault_store": store_id,
                          "fault_started": fault_started, "cleanup_verified": cleanup_failure is None,
                          "cleanup_failure": cleanup_failure,
                          "post_restore_verification_artifact": verification_name,
                          "before_membership_sha256": before.get("membership_sha256"),
                          "expected_commit_before_fault": expected,
                          "observed_max_data_persisted_before_fault": observed_data,
                          "data_checkpoint_scope": "per-peer checkpoint, not a cross-peer Full readiness requirement",
                          "affected_region_ids": sorted(affected), "protocol_full_ready": ready,
                          "not_recovered": sorted(set(affected) - set(ready)), "failure": failure,
                          "witness_leader_observed_region_ids": sorted(witnessed),
                          "automatic_transfer_proof": "requires structured per-Region logs; sampled roles alone are insufficient",
                          "replacement_requested": replace_full, "replacement_full_ready": replacements,
                          "not_replaced": sorted(set(affected) - set(replacements)) if replace_full else None,
                          "read_write_rto": rto_result,
                          "native_read_write": {"artifact": "node-fault-pd-down-native-progress.json",
                              "target_region_ids": sorted(native_probes), "verified": native_results,
                              "not_verified": sorted(set(native_probes) - set(native_results)),
                              "scope": "prewritten transaction completion, not fresh SQL TSO availability"} if pd_down else None,
                          "read_write_rto_blocker": ("PD is unavailable; SQL/TiDB requires TSO, so only protocol RTO is measured"
                                                     if pd_down else None if rto_result is not None
                                                     else "targeted SQL RTO probe did not complete"),
                          "observation_seconds": time.monotonic() - started, "local_samples": samples})
        actual = self.sql(f"SELECT HEX(v) value FROM `{self.database}`.`probe` WHERE id={canary}")
        if actual != checksum:
            raise RuntimeError("post-PD-restore SQL canary changed across the Full node fault")
        if pd_down and self.sql(density_verification_sql) != density_checksum:
            raise RuntimeError("acknowledged density-table data changed across the PD-down Full node fault")
        self.record("post-restore-sql-canary", result=actual, protocol_region_count=len(affected),
                    read_write_rto=rto_result)
        self.wait(lambda: all(self.compatible(region) for region in self.region_inventory()),
                  "Region placement did not recover after restoring faults", timeout=180)
        self.census()
        self.capture_metrics("after-node-fault")
        self.capture_storage("after-node-fault")
        self.save(verification_name, {"at": utc(), "verified": True, "fault_store": store_id,
                  "canary": checksum, "density_checksum": density_checksum})

    def smoke(self):
        self.phase_name = "smoke"
        self.sql(f"CREATE DATABASE IF NOT EXISTS `{self.database}`")
        self.sql(f"CREATE TABLE IF NOT EXISTS `{self.database}`.`probe` (id BIGINT PRIMARY KEY, v VARBINARY(32768))")
        self.sql(f"INSERT INTO `{self.database}`.`probe` VALUES (1, REPEAT('baseline',128)) ON DUPLICATE KEY UPDATE v=VALUES(v)")
        for region_id in self.table_regions():
            self.wait(lambda: self.compatible(self.region(region_id)), "rendered peer placement did not converge")
        result = self.sql(f"SELECT COUNT(*) AS n, SUM(CRC32(v)) AS checksum FROM `{self.database}`.`probe`")
        self.record("sql-checksum", result=result)
        self.save("checksum.json", result)
        for region_id in self.table_regions():
            for peer in self.region(region_id)["peers"]:
                self.local(peer["store_id"], region_id)

    def isolate(self, store_id, *, allow_bootstrap=False):
        fault_mode(self.identity)
        store = self.state["stores"][str(store_id)]
        name = "witness-e2e-" + self.identity["run_id"] + "-" + str(store_id)
        # Keep the local status port reachable; Raft and KV port 20160 is
        # denied in both directions, including stale persistent connections
        # when the network plugin enforces policy for established traffic.
        policy = {"apiVersion": "networking.k8s.io/v1", "kind": "NetworkPolicy",
                  "metadata": {"name": name, "labels": {"witness-e2e-run": self.identity["run_id"]}},
                  "spec": {"podSelector": {"matchLabels": {"statefulset.kubernetes.io/pod-name": store["pod"]}},
                           "policyTypes": ["Ingress", "Egress"],
                           "ingress": [{"ports": [{"protocol": "TCP", "port": 20180}]}],
                           "egress": [{"ports": [{"protocol": "UDP", "port": 53}, {"protocol": "TCP", "port": 53}]}]}}
        if allow_bootstrap:
            # A restarted follower needs this namespace's PD and MinIO to open
            # its existing engines. Raft/KV port 20160 stays blocked both ways.
            policy["spec"]["egress"].append({
                "to": [{"podSelector": {}}],
                "ports": [{"protocol": "TCP", "port": 2379},
                          {"protocol": "TCP", "port": 9000}],
            })
        self.policies.append(name)
        self.save_faults()
        self.kubectl(["create", "-f", "-"], input_data=json.dumps(policy))
        self.record("isolate", store_id=store_id, policy=name)
        return name

    def restart_isolated_follower(self, peer, region_id):
        """Discard buffered Raft traffic and prove fresh connections are denied."""
        fault_mode(self.identity)
        store = self.state["stores"][str(peer["store_id"])]
        if peer.get("is_witness") or store["capability"] != "full-v1":
            raise RuntimeError("isolated follower restart requires a Full peer")
        policy = "witness-e2e-" + self.identity["run_id"] + "-" + str(peer["store_id"])
        if policy not in self.policies:
            raise RuntimeError("Raft isolation must be journaled before restarting F")
        self.verify_owner()
        pod = store["pod"]
        previous = self.container_identity(pod, "tikv")
        self.kubectl(["delete", "pod", pod, "--wait=true"], timeout=120)

        def restarted():
            encoded = self.kubectl(["get", "pod", pod, "--ignore-not-found=true", "-o", "json"])
            if not encoded.strip():
                return None
            current = json.loads(encoded)
            if current["metadata"]["uid"] == previous["pod_uid"] or not self.ready(current):
                return None
            try:
                state = self.local(peer["store_id"], region_id)
            except RuntimeError:
                return None
            if state["peer_id"] != peer["id"] or state["is_witness"]:
                raise RuntimeError("restarted follower identity or capability changed")
            return state if state["initialized"] and not state["applying_snapshot"] and state["has_data_shard"] else None

        state = self.wait(restarted, "isolated Full follower did not reopen", timeout=180)
        version = self.kubectl(["exec", pod, "-c", "tikv", "--", "/tikv-server", "--version"])
        if not re.search(r"^Git Commit Hash:\s*" + re.escape(self.identity["tikv_sha"]) + r"\s*$", version, re.MULTILINE):
            raise RuntimeError("restarted follower binary source changed")
        # A responding local status endpoint means startup has already bound
        # the gRPC server. Check from a different Pod: loopback bypasses CNI.
        denied = json.loads(self.remote('''import json,socket,sys,urllib.parse
p=json.load(sys.stdin)
address=urllib.parse.urlsplit('//'+p['address'])
try:
    connection=socket.create_connection((address.hostname,address.port),timeout=3)
except socket.gaierror:
    raise RuntimeError('cannot resolve restarted follower; isolation unverified')
except OSError:
    print(json.dumps({'connected':False}))
else:
    connection.close()
    print(json.dumps({'connected':True}))
''', {"address": store["address"]}, timeout=10))
        if denied != {"connected": False}:
            raise RuntimeError("new Raft connection reached the isolated follower")
        current = self.container_identity(pod, "tikv")
        if current["pod_uid"] == previous["pod_uid"]:
            raise RuntimeError("follower Pod was not replaced; buffered traffic remains possible")
        self.record("follower-restarted-with-raft-isolation", store_id=peer["store_id"],
                    region_id=region_id, before=previous, after=current,
                    last_index=state["last_index"], new_raft_connection_denied=True)
        return state

    def unisolate(self, name):
        self.kubectl(["delete", "networkpolicy", name, "--wait=true", "--ignore-not-found=true"])
        self.policies.remove(name)
        self.save_faults()
        self.record("unisolate", policy=name)

    def suspend(self, pod, container, binary):
        fault_mode(self.identity)
        if pod not in self.state["pods"] or binary not in ("pd-server", "tikv-server"):
            raise RuntimeError("refusing to suspend a process outside this run")
        identity = self.container_identity(pod, container)
        # Resolve exactly one process, then pin Linux's process start time so
        # a restarted container or reused PID can never receive the signal.
        script = '''p=$(pidof "$1")
case "$p" in ''|*[!0-9]*) exit 1;; esac
printf '%s\\n' "$p"
awk '{print $22}' "/proc/$p/stat"
test "$(cat "/proc/$p/comm")" = "$1"'''
        process = self.kubectl(["exec", pod, "-c", container, "--", "sh", "-ec", script, "sh", binary]).splitlines()
        if len(process) != 2 or any(not re.fullmatch(r"[1-9][0-9]*", value) for value in process):
            raise RuntimeError("cannot identify one exact run-owned process")
        if process[0] == "1":
            raise RuntimeError("namespace-local SIGSTOP cannot stop PID 1; prepare fault_runtime.py first")
        entry = {"pod": pod, "container": container, "binary": binary,
                 "pid": process[0], "start_ticks": process[1], **identity}
        if self.container_identity(pod, container) != identity:
            raise RuntimeError("container changed before process suspension")
        self.suspended.append(entry)
        self.save_faults()
        script = '''test "$(awk '{print $22}' "/proc/$1/stat")" = "$2"
test "$(cat "/proc/$1/comm")" = "$3"
kill -STOP "$1"
i=0
while test "$i" -lt 20; do
    test "$(awk '{print $22}' "/proc/$1/stat")" = "$2"
    case "$(awk '{print $3}' "/proc/$1/stat")" in T|t) echo stopped; exit 0;; esac
    i=$((i + 1))
    sleep 0.05
done
exit 1'''
        observed = self.kubectl(["exec", pod, "-c", container, "--", "sh", "-ec", script, "sh",
                                entry["pid"], entry["start_ticks"], binary]).strip()
        if observed != "stopped":
            raise RuntimeError("fault injection did not observe a stopped process")
        self.record("suspend", **entry)
        return entry

    def verify_suspended(self, entry):
        """Revalidate one journaled kernel stop without querying that service."""
        if entry not in self.suspended:
            raise RuntimeError("process stop is not in this run's fault journal")
        identity = self.container_identity(entry["pod"], entry["container"])
        if identity != {key: entry[key] for key in ("pod_uid", "container_id")}:
            raise RuntimeError("paused process container changed")
        script = '''test "$(awk '{print $22}' "/proc/$1/stat")" = "$2"
test "$(cat "/proc/$1/comm")" = "$3"
case "$(awk '{print $3}' "/proc/$1/stat")" in T|t) echo stopped;; *) exit 1;; esac'''
        observed = self.kubectl(["exec", entry["pod"], "-c", entry["container"], "--", "sh", "-ec",
                                 script, "sh", entry["pid"], entry["start_ticks"], entry["binary"]]).strip()
        if observed != "stopped":
            raise RuntimeError("journaled process is no longer stopped")

    def resume(self, entry):
        """Resume one exact fault while keeping the other outage targets stopped."""
        if entry not in self.suspended:
            raise RuntimeError("process stop is not in this run's fault journal")
        outcome = self.resume_process(entry)
        self.suspended.remove(entry)
        self.save_faults()
        self.record("process-restored", outcome=outcome, **entry)
        return outcome

    def container_identity(self, pod, container):
        """Read the live identity of one inventoried, namespace-owned container."""
        if pod not in self.state["pods"]:
            raise RuntimeError("process pod is outside this run")
        value = json.loads(self.kubectl(["get", "pod", pod, "-o", "json"]))
        status = next((item for item in value.get("status", {}).get("containerStatuses", [])
                       if item["name"] == container), None)
        if not status or not status.get("containerID") or not status.get("state", {}).get("running"):
            raise RuntimeError("cannot identify the live fault-injection container")
        return {"pod_uid": value["metadata"]["uid"], "container_id": status["containerID"]}

    def resume_process(self, entry):
        """Resume only the journaled process, leaving any replacement untouched."""
        if not isinstance(entry, dict) or entry.get("binary") not in ("pd-server", "tikv-server"):
            raise RuntimeError("fault journal lacks an exact process identity")
        if any(not re.fullmatch(r"[1-9][0-9]*", str(entry.get(key, ""))) for key in ("pid", "start_ticks")):
            raise RuntimeError("fault journal has an invalid process identity")
        identity = self.container_identity(entry["pod"], entry["container"])
        if identity != {key: entry[key] for key in ("pod_uid", "container_id")}:
            return "container-replaced"
        script = '''if test ! -e "/proc/$1/stat"; then echo gone; exit 0; fi
if test "$(awk '{print $22}' "/proc/$1/stat")" != "$2"; then echo pid-replaced; exit 0; fi
test "$(cat "/proc/$1/comm")" = "$3"
kill -CONT "$1"
echo resumed'''
        result = self.kubectl(["exec", entry["pod"], "-c", entry["container"], "--", "sh", "-ec",
                               script, "sh", entry["pid"], entry["start_ticks"], entry["binary"]]).strip()
        if result not in ("resumed", "gone", "pid-replaced"):
            raise RuntimeError("process restoration did not return exact identity evidence")
        return result

    def restore_faults(self):
        failures = []
        for entry in reversed(self.suspended[:]):
            try:
                result = self.resume_process(entry)
                self.suspended.remove(entry)
                self.save_faults()
                self.record("process-restored", outcome=result, **entry)
            except Exception as error:
                failures.append(str(error))
        for name in self.policies[:]:
            try:
                self.unisolate(name)
            except Exception as error:
                failures.append(str(error))
        try:
            self.restore_witness_gc_policy()
        except Exception as error:
            failures.append(str(error))
        if failures:
            raise RuntimeError("fault cleanup failed: " + "; ".join(failures))

    def witness_gc_watermark(self, store_id):
        """Read the live retention policy from an explicit LogOnly Store."""
        store = self.state["stores"][str(store_id)]
        if store.get("capability") != "log-only-v1":
            raise RuntimeError("GC policy fixture requires a LogOnly Store")
        url = "http://" + store["status_address"].removeprefix("http://") + "/config"
        config = self.http(url).get("raftstore", {})
        value = config.get("witness-raft-disk-gc-high-watermark")
        pressure = config.get("witness-raft-disk-pressure-high-watermark")
        if (config.get("store-capability") != "log-only" or isinstance(value, bool)
                or not isinstance(value, int) or not 1 <= value < 100
                or isinstance(pressure, bool) or not isinstance(pressure, int)
                or not value <= pressure < 100):
            raise RuntimeError("invalid live LogOnly GC watermark configuration")
        return value

    def update_witness_gc_watermark(self, store_id, value):
        """Change only GC timing; all durable safety and physical IO limits remain active."""
        if isinstance(value, bool) or not isinstance(value, int) or not 1 <= value < 100:
            raise ValueError("GC watermark must be within 1..99")
        self.verify_owner()
        self.witness_gc_watermark(store_id)
        address = self.state["stores"][str(store_id)]["status_address"].removeprefix("http://")
        self.http("http://" + address + "/config", "POST",
                  {"raftstore.witness-raft-disk-gc-high-watermark": value}, json_response=False)
        if self.witness_gc_watermark(store_id) != value:
            raise RuntimeError("online witness GC watermark did not take effect")

    def restore_witness_gc_policy(self):
        """Recover the original policy even after a lost update reply or controller restart."""
        path = self.directory / WITNESS_GC_JOURNAL
        if not path.exists():
            return None
        journal = json.loads(path.read_text())
        identity = {key: self.state[key] for key in (*IDENTITY_FIELDS, "owner_uid")}
        original = journal.get("original")
        if (journal.get("schema_version") != 1
                or any(journal.get(key) != value for key, value in identity.items())
                or journal.get("state") not in ("lowering", "lowered", "restoring", "restored")
                or isinstance(original, bool) or not isinstance(original, int) or not 1 <= original < 100
                or str(journal.get("store_id")) not in self.state["stores"]):
            raise RuntimeError("witness GC policy journal identity or state is invalid")
        if journal["state"] == "restored":
            return journal
        self.verify_owner()
        current = self.witness_gc_watermark(journal["store_id"])
        if current not in (1, original):
            raise RuntimeError("witness GC policy changed outside this fixture; refusing to overwrite it")
        journal.update(state="restoring")
        self.save(WITNESS_GC_JOURNAL, journal)
        if current != original:
            self.update_witness_gc_watermark(journal["store_id"], original)
        journal.update(state="restored", restored_at=utc())
        self.save(WITNESS_GC_JOURNAL, journal)
        self.record("witness-gc-policy-restored", store_id=journal["store_id"], watermark=original)
        return journal

    def prepare_snapshot_log_gap(self, store_id, region_id, follower_last_index):
        """After writes/flush, reclaim a real safe prefix, then restore normal admission."""
        fault_mode(self.identity)
        self.verify_owner()
        if (self.directory / WITNESS_GC_JOURNAL).exists():
            raise RuntimeError("snapshot GC policy already journaled; use a new evidence directory")
        original = self.witness_gc_watermark(store_id)

        def observe():
            state = self.local(store_id, region_id)
            gc = state.get("witness_gc")
            if not state["is_witness"] or not isinstance(gc, dict):
                raise RuntimeError("snapshot fixture requires live witness GC diagnostics")
            self.save("snapshot-gc-last-state.json", state)
            return state

        def checkpoint_ready():
            state = observe()
            gc = state["witness_gc"]
            safe = gc.get("safe_max_index")
            if (not isinstance(safe, bool) and isinstance(safe, int) and safe > follower_last_index
                    and state["raft_role"] == "Follower" and state.get("initialized")
                    and not state.get("applying_snapshot") and not state.get("pending_merge")
                    and gc.get("parent_region_id") is None
                    and gc.get("has_dependents") is False and gc.get("store_owner_active", False) is False
                    and gc.get("resources_normal") is True):
                return state
            return None

        self.wait(checkpoint_ready, "W checkpoint or GC pins did not become ready", timeout=180)
        journal = {**{key: self.state[key] for key in (*IDENTITY_FIELDS, "owner_uid")},
                   "schema_version": 1, "state": "lowering", "at": utc(), "original": original,
                   "store_id": store_id, "region_id": region_id, "follower_last_index": follower_last_index}
        self.save(WITNESS_GC_JOURNAL, journal)
        try:
            # All SQL/prewrite/flush work is complete. Retention timing is
            # independent of admission; restore the original policy before
            # entering the measured recovery window.
            self.update_witness_gc_watermark(store_id, 1)
            journal.update(state="lowered")
            self.save(WITNESS_GC_JOURNAL, journal)
            boundary = self.wait(lambda: (s if (s := observe())["truncated_index"] > follower_last_index else None),
                                 "W did not truncate logs needed by F", timeout=180)
        finally:
            self.restore_witness_gc_policy()
        normal = self.wait(lambda: (s if (s := observe())["witness_gc"].get("resources_normal") is True
                                   and s["witness_gc"].get("store_owner_active", False) is False else None),
                           "W did not return to normal admission after GC policy restoration", timeout=60)
        self.save("snapshot-gc-boundary.json", {"at": utc(), "boundary": boundary, "normal": normal,
                  "original_watermark": original, "follower_last_index": follower_last_index})
        return normal

    def capture_metrics(self, label):
        """Keep raw counter/RSS snapshots tied to this run's Store identities."""
        if not re.fullmatch(r"[a-z0-9-]+", label):
            raise ValueError("unsafe observation label")
        relative = Path("artifacts") / "metrics" / (label + "-" + str(time.time_ns()))
        directory = self.directory / relative
        directory.mkdir(parents=True)
        samples = {}
        for store_id, store in self.state["stores"].items():
            text = self.http("http://" + store["status_address"].removeprefix("http://") + "/metrics",
                             json_response=False)
            samples[store_id] = {"captured_monotonic_ns": time.monotonic_ns(),
                                 "metrics": prometheus_scalars(text)}
            (directory / (store_id + ".prom")).write_text(self.redact_text(text))
        self.save(str(relative / "identity.json"), {"at": utc(), "label": label,
                  "source_sha": self.identity["tikv_sha"], "stores": self.state["stores"],
                  "runtime_metrics": samples})
        self.record("metrics-snapshot", label=label, path=str(relative))
        return {"path": str(relative), "stores": samples}

    def native_write_probe(self, label):
        """Load the installed native client before stopping any process."""
        path = self.directory / "artifacts/cached-kv-probe-install.json"
        if not path.exists():
            raise RuntimeError("PD-down writes require install-native-probe before recovery")
        installation = json.loads(path.read_text())
        probe = NativeWriteProbe(self, installation, label=label)
        actual = self.kubectl(["exec", self.state["client_pod"], "-c", "benchtoolset", "--",
                               "sha256sum", installation["remote_path"]]).split()[0]
        if actual != installation["binary_sha256"]:
            raise RuntimeError("native probe binary changed after installation")
        return probe

    def recovery(self, *, snapshot, pd_down, follower_process_pause=False,
                 follower_restart_isolated=False, post_recovery_prewrite=False):
        if post_recovery_prewrite and not pd_down:
            raise ValueError("post-recovery Prewrite requires the PD-down recovery fixture")
        if follower_process_pause and (snapshot or follower_restart_isolated):
            raise ValueError("process pause is a log-only fixture; snapshot requires discarded buffered traffic")
        follower_restart_isolated = follower_restart_isolated or snapshot
        self.fault_preflight()
        if (self.identity.get("shape", "legacy") != "legacy"
                and self.identity.get("density_mode") != "functional-low"):
            raise RuntimeError("single-Region log/snapshot fixture is not a grouped-profile measurement; use node-fault")
        if not shape(self.identity.get("shape", "legacy"))["witness"]:
            raise RuntimeError("single-Region witness recovery requires a witness topology")
        self.phase_name = "snapshot-recovery" if snapshot else "log-recovery"
        if post_recovery_prewrite:
            self.phase_name += "-new-write"
        write_marker = str(time.time_ns())
        region_ids = self.table_regions()
        if len(region_ids) != 1:
            raise RuntimeError("recovery fixture requires a single probe-table Region before split tests")
        region_id = region_ids[0]
        region = self.region(region_id)
        if not self.compatible(region):
            raise RuntimeError("recovery fixture is not healthy 2F1W")
        self.capture_metrics("before-" + self.phase_name)
        leader = region["leader"]
        witness = next(p for p in region["peers"] if p.get("is_witness"))
        follower = next(p for p in region["peers"] if not p.get("is_witness") and p["id"] != leader["id"])
        f0 = self.local(follower["store_id"], region_id)
        log_cursor = self.log_cursor(witness["store_id"])
        native = self.native_write_probe(self.phase_name + "-pd-down") if pd_down else None
        try:
            # Keep this fixed-membership recovery fixture from replacing the
            # intentionally isolated F while SQL/TSO preparation is still live.
            self.freeze_steady_scheduling("fault-" + self.phase_name, freeze_recovery=True)
            frozen_follower = None
            if follower_process_pause:
                frozen_follower = self.suspend(
                    self.state["stores"][str(follower["store_id"])]["pod"], "tikv", "tikv-server")
                # Include every pre-existing leader entry that could already
                # be queued for F, not just F's last persisted diagnostic.
                before_writes = self.local(leader["store_id"], region_id)
                frozen_upper_bound = max(f0["last_index"], before_writes["last_index"])
            else:
                if follower_restart_isolated:
                    policy = self.isolate(follower["store_id"], allow_bootstrap=True)
                    f0 = self.restart_isolated_follower(follower, region_id)
                else:
                    policy = self.isolate(follower["store_id"])
            # Create acknowledged entries only after the lagging-F fault is
            # effective; the process variant keeps its gRPC transports intact.
            self.sql(f"INSERT INTO `{self.database}`.`probe` SELECT 100 + seq, REPEAT('lagging-{write_marker}',1000) FROM (SELECT 1 seq UNION ALL SELECT 2 UNION ALL SELECT 3 UNION ALL SELECT 4) AS s ON DUPLICATE KEY UPDATE v=CONCAT(VALUES(v), 'x')")
            expected = self.local(leader["store_id"], region_id)["commit_index"]
            w = self.wait(lambda: (s if (s := self.local(witness["store_id"], region_id))["control_applied_index"] >= expected else None), "W did not retain acknowledged writes")
            f = f0 if frozen_follower else self.local(follower["store_id"], region_id)
            upper_bound = frozen_upper_bound if frozen_follower else f["last_index"]
            if upper_bound >= expected:
                raise RuntimeError("follower fault did not hold F behind acknowledged writes")
            expected_checksum = self.sql(f"SELECT COUNT(*) n, SUM(CRC32(v)) checksum FROM `{self.database}`.`probe`")
            if native is not None:
                # Capture SQL checksum before locking row 1. The independent
                # anchor exists in the acknowledged lagging-write fixture.
                native.prepare(region=region, table="probe", row=1,
                               anchor_table="probe", anchor_row=101,
                               defer_prewrite=post_recovery_prewrite)
                expected = self.local(leader["store_id"], region_id)["commit_index"]
                w = self.wait(lambda: (s if (s := self.local(witness["store_id"], region_id))["control_applied_index"] >= expected else None),
                              "W did not retain the native row preparation before the Full fault")
            if snapshot:
                rows = self.sql(f"SELECT TIDB_TABLE_ID FROM information_schema.tables WHERE table_schema='{self.database}' AND table_name='probe'")
                table_id = int(rows[0]["TIDB_TABLE_ID"])
                address = self.state["stores"][str(leader["store_id"])]["status_address"]
                self.http("http://" + address + "/flush?" + urllib.parse.urlencode({"keyspace_id": self.state["keyspace_id"], "table_id": table_id}), "POST", timeout=70, json_response=False)
                w = self.prepare_snapshot_log_gap(witness["store_id"], region_id, upper_bound)
            # Preparation and flush can take long enough for delayed traffic
            # to catch F up. Bind the fault premise to its current state.
            if frozen_follower:
                self.verify_suspended(frozen_follower)
            else:
                f = self.local(follower["store_id"], region_id)
                upper_bound = f["last_index"]
            if f["last_index"] >= expected:
                raise RuntimeError("F caught up before fault injection; isolation did not preserve the recovery gap")
            if snapshot and upper_bound >= w["truncated_index"]:
                raise RuntimeError("F no longer needs the W snapshot boundary")
            if not snapshot and w["truncated_index"] > f["last_index"]:
                raise RuntimeError("log-recovery fixture already requires a snapshot; reject wrong scenario")
            self.record("recovery-boundary", region_id=region_id, leader=leader, witness=witness,
                        follower=follower, follower_last_index=f["last_index"], expected_commit=expected,
                        follower_last_index_upper_bound=None if frozen_follower else upper_bound,
                        follower_pre_pause_log_index_bound=upper_bound if frozen_follower else None,
                        follower_pause_scope=("kernel-stopped process; buffered entries may remain" if frozen_follower
                                              else "restarted under Raft isolation" if follower_restart_isolated
                                              else "network isolation"),
                        witness_truncated_index=w["truncated_index"], expect_snapshot=snapshot)
            outage_started = time.monotonic()
            self.isolate(leader["store_id"])
            # Freezing L makes the original leader completely inert even if
            # the cluster network plugin does not terminate existing streams.
            self.suspend(self.state["stores"][str(leader["store_id"])]["pod"], "tikv", "tikv-server")
            if pd_down:
                for pod in self.state["pd_pods"]:
                    self.suspend(pod, "pd", "pd-server")
                try:
                    self.pd("/pd/api/v1/stores")
                except (RuntimeError, subprocess.TimeoutExpired):
                    self.record("pd-unavailable")
                else:
                    raise RuntimeError("PD outage was not effective")
            if frozen_follower:
                if self.resume(frozen_follower) != "resumed":
                    raise RuntimeError("paused follower changed before recovery; reject the fixture")
            else:
                self.unisolate(policy)
            repair_started = time.monotonic()
            # W may transfer before the polling interval. Require its durable
            # structured logs below even if the temporary role is not sampled.
            def recovered():
                self.local(witness["store_id"], region_id)
                f_state = self.local(follower["store_id"], region_id)
                applied_index = f_state["applied_index"]
                if (f_state["raft_role"] == "Leader"
                        and f_state.get("initialized") and not f_state.get("applying_snapshot")
                        and f_state["has_data_shard"]
                        and applied_index is not None
                        and applied_index >= expected
                        and f_state["term"] > f0["term"]):
                    return f_state
                return None
            recovered_state = self.wait(recovered, "F did not recover and automatically become leader", timeout=120)
            self.record("full-recovered", **recovered_state,
                        outage_to_full_ready_seconds=time.monotonic() - outage_started,
                        repair_after_follower_release_seconds=time.monotonic() - repair_started,
                        repair_after_unisolation_seconds=time.monotonic() - repair_started)
            self.recovery_logs(witness["store_id"], region_id, follower["id"], snapshot, log_cursor)
            if native is not None:
                result = native.commit_and_read(failed_store=leader["store_id"], timeout=120)
                if post_recovery_prewrite and result.get("prewrite_timing") != "after-verified-fault":
                    raise RuntimeError("native Prewrite did not start after the verified Full/PD fault")
                self.save(self.phase_name + "-native-pd-down.json", {
                    **result, "outage_to_native_read_upper_bound_seconds": time.monotonic() - outage_started,
                    "scope": ("prewrite/commit/read after Full recovery using TSOs reserved before the PD outage; no fresh SQL TSO"
                              if post_recovery_prewrite else
                              "commit/read of an ordinary transaction prewritten before the PD outage; no fresh SQL TSO"),
                    "snapshot_required": snapshot, "expected_commit_before_fault": expected,
                })
                self.record("native-write-available-with-pd-down", **result)
        except Exception as error:
            self.capture_recovery_failure(witness["store_id"], region_id, error)
            raise
        finally:
            try:
                self.restore_faults()
            finally:
                try:
                    if native is not None:
                        native.cleanup()
                finally:
                    self.restore_steady_scheduling()
        self.wait(lambda: self.compatible(self.region(region_id)), "Region did not recover after fault cleanup")
        actual = self.sql(f"SELECT COUNT(*) n, SUM(CRC32(v)) checksum FROM `{self.database}`.`probe`")
        if actual != expected_checksum:
            raise RuntimeError("acknowledged SQL data changed across recovery")
        self.sql(f"INSERT INTO `{self.database}`.`probe` VALUES (9000, 'after-recovery') ON DUPLICATE KEY UPDATE v=VALUES(v)")
        self.record("sql-available-after-pd-restore", checksum=actual)
        self.capture_metrics("after-" + self.phase_name)

    def log_cursor(self, store_id):
        pod = self.state["stores"][str(store_id)]["pod"]
        path = self.identity["tikv_log_path"]
        text = self.kubectl(["exec", pod, "-c", "tikv", "--", "sh", "-ec",
                             'stat -c "%d:%i" "$1"; wc -c < "$1"', "sh", path])
        lines = text.splitlines()
        if len(lines) != 2 or not re.fullmatch(r"[0-9]+:[0-9]+", lines[0]):
            raise RuntimeError("cannot capture the real TiKV log file identity")
        return {"pod": pod, "inode": lines[0], "offset": int(lines[1]), "at": utc()}

    def recovery_logs(self, store_id, region_id, target_peer, snapshot, cursor):
        pod = self.state["stores"][str(store_id)]["pod"]
        current = self.log_cursor(store_id)
        if current["inode"] != cursor["inode"] or current["offset"] < cursor["offset"]:
            raise RuntimeError("TiKV recovery log rotated; retain evidence and rerun with a fresh window")
        text = self.kubectl(["exec", pod, "-c", "tikv", "--", "tail", "-c", "+" + str(cursor["offset"] + 1),
                             self.identity["tikv_log_path"]])
        self.save(self.phase_name + "-log-window.json", {**cursor, "end": current, "region_id": region_id,
                                                         "target_peer": target_peer})
        (self.directory / (self.phase_name + "-witness.log")).write_text(self.redact_text(text))
        # Match structured event data, not a cluster-wide counter or the final
        # presence of a Full leader. A missing diagnostic is a failed test.
        events = []
        snapshot_sends = []
        for line_number, line in enumerate(text.splitlines()):
            candidate = line[line.find("{"):]
            try:
                value = json.loads(candidate)
            except ValueError:
                continue
            message = str(value.get("message", value.get("msg", "")))
            sent = re.match(r"^\[(\d+):(\d+):(\d+)\] send snapshot idx (\d+) to_peer (\d+), truncated_idx (\d+),", message)
            if sent and int(sent[1]) == store_id and int(sent[2]) == region_id and int(sent[5]) == target_peer:
                snapshot_sends.append({"line": line_number, "index": int(sent[4]), "truncated_index": int(sent[6])})
            tag = re.fullmatch(r"\[(\d+):(\d+):(\d+)\]", str(value.get("tag", "")))
            exact_region = value.get("region_id") == region_id or (tag is not None and int(tag.group(2)) == region_id)
            if exact_region:
                events.append((line_number, value))
        elected = [line for line, event in events
                   if event.get("message", event.get("msg")) == "witness becomes temporary raft leader"]
        transferred = [line for line, event in events
                       if event.get("message", event.get("msg")) == "witness transfers leadership to recovered full voter"
                       and str(event.get("target")) == str(target_peer)]
        if not any(election < transfer for election in elected for transfer in transferred):
            raise RuntimeError("missing same-Region W election / typed-transfer evidence")
        if snapshot:
            before = next(json.loads(line) for line in reversed((self.directory / "events.jsonl").read_text().splitlines())
                          if json.loads(line).get("event") == "recovery-boundary")
            bound = before.get("follower_last_index_upper_bound", before["follower_last_index"])
            if before["witness_truncated_index"] <= bound:
                raise RuntimeError("snapshot fixture had no real retained-log gap")
            if not any(election < sent["line"] < transfer
                       and sent["index"] >= before["witness_truncated_index"]
                       and sent["truncated_index"] >= before["witness_truncated_index"]
                       for election in elected for transfer in transferred for sent in snapshot_sends):
                raise RuntimeError("missing same-Region W snapshot send to the recovering Full")
            current = self.local(self._follower_store(target_peer, region_id), region_id)
            if current["truncated_index"] < before["witness_truncated_index"]:
                raise RuntimeError("F did not install the snapshot boundary")

    def capture_recovery_failure(self, store_id, region_id, error):
        """Best-effort evidence before finally restores a failed outage fixture."""
        evidence = {"region_id": region_id, "at": utc(), "error": self.redact_text(str(error))[:1000]}
        try:
            pod = self.state["stores"][str(store_id)]["pod"]
            text = self.kubectl(["exec", pod, "-c", "tikv", "--", "tail", "-c", "2097152",
                                 self.identity["tikv_log_path"]], timeout=15)
            path = self.directory / (self.phase_name + "-failed-witness.log")
            text = '\n'.join(line for line in text.splitlines() if 'using config' not in line)
            path.write_text(self.redact_text(text))
            path.chmod(0o600)
            evidence['witness_log'] = path.name
        except Exception as capture_error:
            evidence['capture_error'] = self.redact_text(str(capture_error))[:1000]
        try:
            self.save(self.phase_name + "-failure.json", evidence)
        except OSError:
            # Diagnostic disk failure must not hide the failed recovery or
            # prevent the caller's finally block from restoring live faults.
            pass

    def _follower_store(self, peer_id, region_id):
        # This lookup intentionally uses local state and works while PD is down.
        for store_id, value in self.state["stores"].items():
            if value["capability"] == "full-v1":
                try:
                    if self.local(int(store_id), region_id)["peer_id"] == peer_id:
                        return int(store_id)
                except RuntimeError:
                    continue
        raise RuntimeError("cannot find recovered F in local diagnostic inventory")

    def restart_witness(self):
        fault_mode(self.identity)
        profile = shape(self.identity.get("shape", "legacy"))
        if not profile["witness"]:
            raise RuntimeError("3F baseline has no W to restart")
        self.phase_name = "witness-restart"
        if profile["group_size"]:
            before = self.fault_preflight()
            stores = [int(key) for key, value in self.state["stores"].items() if value["capability"] == "log-only-v1"]
            for store_id in stores:
                pod = self.state["stores"][str(store_id)]["pod"]
                self.kubectl(["delete", "pod", pod, "--wait=true"])
                self.kubectl(["wait", "pod/" + pod, "--for=condition=Ready", "--timeout=180s"], timeout=190)
            after = self.census()
            for region_id, values in before["watermarks"].items():
                previous = next(value for value in values if value["is_witness"])
                current = next((value for value in after["watermarks"].get(region_id, []) if value["is_witness"]), None)
                if (not current or current["store_id"] != previous["store_id"]
                        or current["control_applied_index"] < previous["control_applied_index"]):
                    raise RuntimeError("W restart lost an inventoried Region's durable control watermark")
            self.record("all-region-witness-restart", region_count=len(before["regions"]), store_ids=stores,
                        replacement_tested=False)
            return
        for region_id in self.table_regions():
            witness = next(p for p in self.region(region_id)["peers"] if p.get("is_witness"))
            store_id = witness["store_id"]
            before = self.local(store_id, region_id)
            pod = self.state["stores"][str(store_id)]["pod"]
            self.kubectl(["delete", "pod", pod, "--wait=true"])
            self.kubectl(["wait", "pod/" + pod, "--for=condition=Ready", "--timeout=180s"], timeout=190)
            after = self.local(store_id, region_id)
            if not after["is_witness"] or after["control_applied_index"] < before["control_applied_index"]:
                raise RuntimeError("W restart lost durable control state or capability")
            self.record("witness-restarted", region_id=region_id, store_id=store_id)
        self.smoke()

    def split_merge(self):
        self.phase_name = "split-merge"
        old_ids = self.table_regions()
        self.sql(f"SPLIT TABLE `{self.database}`.`probe` BETWEEN (0) AND (1000000) REGIONS 2")
        children = self.wait(lambda: (ids if len(ids := self.table_regions()) > len(old_ids) else None), "split did not create a child Region")
        for region_id in children:
            self.wait(lambda rid=region_id: self.compatible(self.region(rid)), "split child lost 2F1W roles")
        left, right = [self.region(i) for i in children[:2]]
        if left["end_key"] != right["start_key"]:
            left, right = right, left
        if left["end_key"] != right["start_key"]:
            raise RuntimeError("split children are not adjacent")
        self.pd("/pd/api/v1/operators", "POST", {"name": "merge-region", "source_region_id": left["id"], "target_region_id": right["id"]})
        merged = self.wait(lambda: len(self.table_regions()) == len(old_ids), "merge did not complete", timeout=180)
        self.record("split-merge-complete", old_ids=old_ids, children=children, merged=merged)
        self.smoke()

    def gc(self):
        self.phase_name = "concurrent-dfs-gc"
        region_id = self.table_regions()[0]
        region = self.region(region_id)
        witness = next(p for p in region["peers"] if p.get("is_witness"))
        store = self.state["stores"][str(witness["store_id"])]
        self.local(witness["store_id"], region_id)
        inventory_url = "http://" + store["status_address"] + "/kvengine/gc_file_refs"
        before = self.http(inventory_url)
        self.save("gc-before.json", before)
        # The command uses the existing TiKV config (including this run's
        # MinIO endpoint); production endpoints and shared DFS are forbidden.
        config_path = os.environ.get("WITNESS_TIKV_CONFIG_PATH")
        if not config_path:
            raise RuntimeError("BLOCKED: set WITNESS_TIKV_CONFIG_PATH to the generated TiKV startup config path")
        config = tomllib.loads(self.kubectl(["exec", store["pod"], "-c", "tikv", "--", "cat", config_path]))
        self.verify_gc_readers(store, config)
        def round_gc(round_id):
            workdir = "/tmp/witness-e2e-" + self.identity["run_id"] + "-gc-" + str(round_id)
            output = self.kubectl(["exec", store["pod"], "-c", "tikv", "--", "sh", "-ec",
                                   'mkdir -p "$1"; cd "$1"; exec /cse-ctl dfs-gc --config "$2" --pd=http://tc-pd:2379 --start-time-safe-interval=1s --gc-lifetime=1s',
                                   "sh", workdir, config_path], timeout=120)
            (self.directory / f"gc-round-{round_id}.log").write_text(output)
        with concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool:
            jobs = [pool.submit(round_gc, i) for i in range(2)]
            self.sql(f"INSERT INTO `{self.database}`.`probe` VALUES (9100, REPEAT('concurrent-gc',1000)) ON DUPLICATE KEY UPDATE v=VALUES(v)")
            for job in jobs:
                job.result()
        self.restart_witness()
        after = self.http(inventory_url)
        self.save("gc-after.json", after)
        self.record("concurrent-gc-survived-restart", outcome="functional-only", deterministic_marked_object_race="required separately")
        # This functional check does not pretend to prove the exact stale-GC
        # request / marked-object race; the separate deterministic failpoint
        # tests must supply those cases before the full suite is accepted.

    @staticmethod
    def redacted(value):
        if isinstance(value, list):
            return [Experiment.redacted(item) for item in value]
        if isinstance(value, dict):
            result = {key: Experiment.redacted(item) for key, item in value.items()}
            sensitive = re.compile(r"secret|password|token|access.?key|s3.?key|minio_root_user", re.IGNORECASE)
            for key in result:
                if sensitive.search(key):
                    result[key] = "[redacted]"
            if sensitive.search(str(result.get("name", ""))) and "value" in result:
                result["value"] = "[redacted]"
            return result
        return value

    @staticmethod
    def redact_text(text):
        for key in ("WITNESS_S3_KEY_ID", "WITNESS_S3_SECRET_KEY", "WITNESS_SQL_PASSWORD"):
            value = os.environ.get(key)
            if value:
                text = text.replace(value, "[redacted]")
        return text

    def collect(self):
        self.verify_owner()
        self.capture_storage("collect")
        self.capture_volumes()
        for name in ("pods", "events", "persistentvolumeclaims"):
            self.save("artifacts/" + name + ".json", self.redacted(json.loads(self.kubectl(["get", name, "-o", "json"]))))
        for pod, metadata in self.state.get("pods", {}).items():
            for container in metadata.get("images", {}):
                try:
                    text = self.kubectl(["logs", pod, "-c", container, "--timestamps=true"])
                    (self.directory / "artifacts" / (pod + "-" + container + ".log")).write_text(self.redact_text(text))
                except RuntimeError as error:
                    self.record("artifact-error", pod=pod, reason=str(error))
        self.save("artifacts/provenance.json", {**self.identity, **{key: self.state.get(key) for key in IDENTITY_FIELDS}, "at": utc()})

    def cleanup(self):
        if not self.state.get("assignment_verified") or not self.state.get("execution_id"):
            raise RuntimeError("no verified assignment to delete; adopt the submitted execution first")
        response = self.tcms(f"/api/v1/testbeds/info?plan_exec_id={self.state['execution_id']}&count=100")
        items = self.active_assignments(response)
        if len(items) != 1 or items[0].get("name") != self.state["namespace"]:
            raise RuntimeError("cleanup assignment identity mismatch")
        pool = items[0].get("resourcePool", {})
        if pool.get("id") != self.identity["pool_id"] or pool.get("name") != self.identity["pool"]:
            raise RuntimeError("cleanup resource pool mismatch")
        collection_error = None
        if self.state.get("owner_uid"):
            self.verify_owner()
            self.restore_faults()
            try:
                self.collect()
            except Exception as error:
                # An invalid disk observation must fail the measurement, but
                # it must not strand a verified, run-owned allocation.
                collection_error = str(error)
        elif self.suspended or self.policies:
            raise RuntimeError("unowned assignment unexpectedly has a fault journal")
        allocation_path = self.directory / "allocation.json"
        allocation = json.loads(allocation_path.read_text()) if allocation_path.exists() else {}
        expected = {"run_id": self.identity["run_id"],
                    "execution_id": self.state["execution_id"],
                    "namespace": self.state["namespace"]}
        if any(allocation.get(key, value) != value for key, value in expected.items()):
            raise RuntimeError("cleanup allocation journal identity mismatch")
        # Same exact-name DELETE as tcctl after stronger assignment checks.
        # Its old owner-filtered list may return false success without DELETE.
        self.rms("DELETE", "/api/v1/testbeds/" + self.state["namespace"] + "?onError=false")
        deadline = time.monotonic() + 300
        while True:
            try:
                self.rms("GET", "/api/v1/testbeds/" + self.state["namespace"])
            except urllib.error.HTTPError as error:
                if error.code == 404:
                    break
                raise
            if time.monotonic() > deadline:
                raise RuntimeError("RMS deletion is still pending; journal retained, do not claim cleanup complete")
            time.sleep(5)
        allocation.update(expected, phase="released", released_at=utc())
        self.save("allocation.json", allocation)
        self.record("testbed-deleted")
        if collection_error:
            raise RuntimeError("owned testbed deleted; artifact collection failed: " + collection_error)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=("preflight", "dryrun", "create", "adopt", "discover", "placement", "smoke", "prepare-density", "install-native-probe", "recover-log", "recover-snapshot", "restart", "split-merge", "gc", "restore-gc-policy", "census", "observe", "steady", "node-fault", "collect", "cleanup"))
    parser.add_argument("--directory", required=True, type=Path)
    parser.add_argument("--published-pr")
    parser.add_argument("--pd-down", action="store_true")
    parser.add_argument("--post-recovery-prewrite", action="store_true",
                        help="with PD-down recovery, defer the native Prewrite until Full is ready")
    follower_fault = parser.add_mutually_exclusive_group()
    follower_fault.add_argument("--follower-process-pause", action="store_true",
                                help="for recover-log, hold lagging F with a verified kernel stop")
    follower_fault.add_argument("--follower-restart-isolated", action="store_true",
                                help="restart lagging F behind Raft isolation while allowing PD/DFS startup")
    parser.add_argument("--seconds", type=int, default=60)
    parser.add_argument("--interval", type=int, default=15)
    parser.add_argument("--fault-store", type=int)
    parser.add_argument("--fault-timeout", type=int, default=180)
    parser.add_argument("--target-regions", type=int)
    parser.add_argument("--rows", type=int, default=16384)
    parser.add_argument("--value-bytes", type=int, default=1024)
    parser.add_argument("--concurrency", type=int, default=4)
    parser.add_argument("--write-percent", type=int, default=10)
    parser.add_argument("--density-label", default="default")
    parser.add_argument("--reuse-density-label",
                        help="split the selected completed density stage in place; preserve its data size")
    parser.add_argument("--steady-label", default="default")
    parser.add_argument("--replace-full", action="store_true", help="with live PD, keep the Full fault until every affected Region proves an on-group replacement")
    parser.add_argument("--native-probe-binary", type=Path)
    parser.add_argument("--native-probe-build-proof", type=Path)
    args = parser.parse_args()
    if args.post_recovery_prewrite and (not args.pd_down
            or args.command not in ("recover-log", "recover-snapshot")):
        parser.error("--post-recovery-prewrite requires recover-log/recover-snapshot --pd-down")
    if args.follower_process_pause and args.command != "recover-log":
        parser.error("--follower-process-pause requires recover-log")
    if args.follower_restart_isolated and args.command not in ("recover-log", "recover-snapshot"):
        parser.error("--follower-restart-isolated requires recover-log or recover-snapshot")
    if args.reuse_density_label is not None and args.command != "prepare-density":
        parser.error("--reuse-density-label requires prepare-density")
    experiment = Experiment(args.directory)
    if args.command == "preflight":
        print(json.dumps(experiment.preflight(), sort_keys=True))
        return
    if args.command == "dryrun":
        print(json.dumps(experiment.dryrun(), sort_keys=True))
        return
    if args.command == "create":
        experiment.create(args.published_pr or "")
        return
    if args.command == "adopt":
        experiment.adopt()
        return
    if args.command == "install-native-probe":
        if args.native_probe_binary is None or args.native_probe_build_proof is None:
            parser.error("install-native-probe requires --native-probe-binary and --native-probe-build-proof")
        print(json.dumps(install_probe(experiment, args.native_probe_binary, args.native_probe_build_proof)))
        return
    if args.command == "node-fault":
        experiment.verify_owner()
        experiment.node_fault(args.fault_store, pd_down=args.pd_down, timeout=args.fault_timeout, replace_full=args.replace_full)
        return
    if args.command == "observe":
        experiment.verify_owner()
        experiment.observe(args.seconds, args.interval)
        return
    if args.command == "prepare-density":
        experiment.verify_owner()
        if args.target_regions is None:
            parser.error("prepare-density requires --target-regions")
        experiment.prepare_density(args.target_regions, args.rows, args.value_bytes,
                                   density_label=args.density_label,
                                   previous_density_label=args.reuse_density_label)
        return
    if args.command == "steady":
        experiment.verify_owner()
        experiment.steady(args.seconds, args.interval, args.concurrency, args.write_percent,
                          density_label=args.density_label, steady_label=args.steady_label)
        return
    if args.command != "cleanup":
        experiment.verify_owner()
    actions = {"discover": experiment.discover, "placement": experiment.placement, "smoke": experiment.smoke,
               "restart": experiment.restart_witness, "split-merge": experiment.split_merge,
               "gc": experiment.gc, "restore-gc-policy": experiment.restore_witness_gc_policy,
               "census": experiment.census, "collect": experiment.collect, "cleanup": experiment.cleanup}
    if args.command.startswith("recover-"):
        experiment.recovery(snapshot=args.command == "recover-snapshot", pd_down=args.pd_down,
                            follower_process_pause=args.follower_process_pause,
                            follower_restart_isolated=args.follower_restart_isolated,
                            post_recovery_prewrite=args.post_recovery_prewrite)
    else:
        actions[args.command]()


if __name__ == "__main__":
    main()
