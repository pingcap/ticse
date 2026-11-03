# Isolated witness tests on ksyun-benchbot

This directory contains the deployment and experiment harness for the LogOnly
witness feature. Push code to its draft PR before building images, allocating a
testbed, or running validation. The 2026-10-29 prototype results are summarized
in [the heterogeneous measurement plan](HETEROGENEOUS_PLAN.md); they predate the
latest admission fixes and are not final acceptance evidence.

The bounded profile requests 24.5 application CPUs, leaving approximately 0.5 CPU
for test-infra helpers. RMS creates one TidbMonitor per TidbCluster even when
monitoring is omitted, so this profile explicitly sets all three monitors to zero
replicas, disables their persistence and sets all four monitor containers' CPU
and memory requests/limits to zero. TCMS otherwise estimates its default monitor
resources even though no monitor Pod should run. Three Full Stores and two Log
Stores each use 4 CPU / 16 GiB. This is the pool-capacity fallback from the
preferred 8 CPU / 32 GiB Full and 4 CPU / 16 GiB W shape. W never exceeds Full,
but this fallback does not demonstrate compute savings. It is a functional deployment check, not a hardware or
performance SLO acceptance test. Full replicas use separate fast-disk data PVCs
and 5GiB local-path Raft PVCs. Log Stores use 5GiB local-path data PVCs and
independent 20GiB fast-disk Raft PVCs because one W Store concentrates more
peer logs. The sizes remain test candidates, not production capacity claims.
Do not increase resources automatically when the shared pool is busy.

The optional grouped shapes `2:2:1` / `2:2:2` and `3:3:1` / `3:3:3` have
separate dynamic resource budgets. See [the heterogeneous measurement plan](HETEROGENEOUS_PLAN.md)
for high-density steady-state-only versus low-density N−1 fault modes, all-Region
census, the 5GiB W data request and independently sized Raft disk. A PVC request
is not measured mount capacity, an enforced quota, an instance SKU or cost savings.
Discovery also binds every Store role to its scheduled Kubernetes node and records
the node's instance-type labels, CPU/RAM capacity and a hashed provider identity.
The comparison reports `verified`, `not-demonstrated`, or `unverified` for a
smaller W host; smaller Pod requests alone can never produce `verified`.
Known identical instance types cannot prove heterogeneous hardware. Capacity
evidence must show no larger CPU/RAM and either fewer CPU cores or at least 1%
less RAM on every W host than every Full host. Smaller RAM differences can be
firmware/kernel reservation noise and do not establish a smaller hardware size.

## Verified infrastructure entry points

- RMS alias: `ksyun-ii`; RMS API: `http://10.2.12.58:30007/api/v1`.
- Resource pool: `ksyun-benchbot`, pool ID `240005`.
- Existing CLI configuration: `TCCTL_CONFIG`, default `~/.tcctl.yml`. Never overwrite this shared CLI configuration.
- Submit the rendered manifest through the controller's TCMS JSON API path,
  with a verified dryrun and zero automatic creation retries. Use `tcctl` only
  to retrieve the existing execution's namespace-scoped kubeconfig.
- The resource pool's available CPU, disks and placement change over time.
  Preflight also invokes TPS's native Pod scheduler simulator before submission:
  aggregate free CPU/disks do not prove that affinity and per-node requests fit.
  `scheduling-before.json` retains names/placements or rejection reasons, without
  raw Pod credentials. A successful simulation is a snapshot, not a reservation;
  it never injects fixed hostname hints or bypasses the pending-priority check.
  The native builder can omit component affinity from synthetic Pods. Grouped
  runs therefore resimulate its raw Pods with the frozen TiKV affinity, selectors
  and actual Operator labels restored, clearing the first pass's node assignments.
  Every expected TiKV Pod must then occupy a distinct simulated host.
  Discovery still verifies the actual placement after allocation.
  Before allocation the controller calls `/resource-pool/status` and
  `/resource-pool/testbeds-resource`, both GET requests with JSON body
  `{"resourcePool":"ksyun-benchbot"}`. It follows TPS: total capacity minus
  non-testbed occupation and every testbed's occupation. Missing or invalid
  accounting fails closed. The vcore-usages summary alone can overstate free
  resources. TCMS's persisted pool metadata only stores CPU/memory; its zero
  fastDisk field does not describe live RMS disk capacity.
- The simulated scheduler request is recomputed from the rendered manifest:
  TCMS rounds fractional container CPUs up and accounts for one synthetic
  monitor per cluster plus the SDK. The legacy fixture uses 29 CPU / 94708
  MiB / 5 fast disks; grouped shapes have different envelopes listed in the
  heterogeneous plan. All three resources must be free immediately before
  submission. Discovery compares actual Pod requests with that run's unrounded
  manifest envelope. Passing capacity checks does not bypass higher-priority
  jobs or promise allocation.
  An empty `tcctl testbed list` is not proof that the pool is empty; check HTTP
  errors and owner filtering. Keep the original priority and resource shape.
- Reference conversation: `Raft IO fairness PR - test report`
  (`01a17892-63be-7c71-8229-8a09e5947179`). Its testbed, kubeconfig, credentials,
  data and result journals are not inputs to this experiment. Reuse the
  operational method, not its running resources.

## Freeze and publish the binaries

### Process-fault runtime

Namespace-local `kill -STOP 1` cannot stop a service running as the PID-namespace
init. The controller rejects PID 1 and requires `/proc` to show `T`/`t` after
sending SIGSTOP. Successful `kill` alone is not outage evidence.

For low-density runs, `fault_runtime.py prepare --directory "$OWNED_RUN"`
temporarily sets `spec.paused=true` only on the owned service TiDBClusters and
rolls their existing StatefulSets onto a signal-forwarding shell. PD scheduling
continues; only those TiDBClusters' Operator reconciliation is paused. The shell
runs the service as a child. TiKV uses a private mode-600 copy of the Operator
configuration and a startup-script copy changing only that config path; online
updates must succeed completely, including writing the file. The wrapper
requires exactly one config reference and removes its copies on exit. PD keeps
its original startup command. The operation verifies
the actual binary source and child PID and preserves images, requests, PVCs and
Store identity. It journals original commands, rolling strategies, cluster UIDs
and reconciliation settings before mutation. It does not allocate resources.

Use `fault_runtime.py restore --directory "$OWNED_RUN"` after restoring active
faults. Original commands roll back before Operator reconciliation resumes.
Unknown commands, changed UIDs/strategies, unresolved faults and high-density
mode fail closed. Keep the exact frozen helper and its journal for retries;
an observation timeout is not permission to start another testbed. Rediscover
the resulting Pod identities before another measured window. When upgrading a
previously frozen harness, create a derived evidence directory with explicit
parent directory/hash provenance; do not relabel earlier measurements.

The targeted log-recovery fixture accepts `--follower-process-pause`. It freezes
the lagging F before creating acknowledged writes and releases it only after
the original leader/PD outage is effective. This keeps its Raft connections
intact while proving lag by kernel stop state. No HTTP request is sent to the
stopped F. Its pre-pause index bound covers pre-existing entries, but later
Appends may remain in TCP buffers, so this mode cannot prove a snapshot is needed.

Snapshot recovery always uses the restarted-follower path; the optional
`--follower-restart-isolated` also enables it for log recovery. It installs Raft
isolation, permits namespace-local PD/MinIO bootstrap, and restarts F before
creating the acknowledged gap. A changed Pod UID discards old socket buffers;
the reopened Full identity/source and denial of a fresh port-20160 connection
are verified before writes. F's live last index must stay below W's truncation
boundary. Only then are the original Full and PD stopped and F unisolated.
The existing exact-Region snapshot-send/install-boundary and typed-transfer
proofs, cached transaction commit/read and restoration checks still apply.

Flush advances W's safe checkpoint; normal retention may still keep the old
logs. After all SQL/native-prewrite and Full flush work, the snapshot fixture
waits for an unpinned durable checkpoint and temporarily sets the online
`raftstore.witness-raft-disk-gc-high-watermark` to 1. It waits for real truncation,
restores the exact original watermark, and requires normal resource admission
and no active Store recovery owner before stopping the original Full/PD.
SafeMax, topology pins and physical IO budgets stay active throughout.
The restart-only `witness-raft-disk-pressure-high-watermark` independently
governs admission; GC timing must not exceed it. Lowering retention timing
must not create a critical business-pressure latch. Older images without this
separation fail preparation before any policy change.
The original policy is journaled before the POST; cleanup restores it even
after a lost reply. Following a controller crash, run
`python3 scripts/witness-e2e/run.py restore-gc-policy --directory "$RUN_DIR"`
with the same frozen harness before another fault. An unresolved policy journal
blocks fault preflight. The last GC state and real truncation/normal-admission
boundary are retained in separate artifacts; an older image without these
diagnostics fails preparation.

Only empty successful JSON GET transport replies have bounded observation
retries; mutations are never automatically replayed. A failed recovery captures
a bounded redacted W log tail before restoring faults. Missing diagnostics never
turn a failed recovery into a pass.
Non-success HTTP responses retain their status and a bounded redacted body in
private local artifacts; exception messages contain the artifact path only.
Full peer balancing records each move before submission and drains existing
operators before replanning, including after a lost mutation response.
Use `render.py --workload-profile benchmark` for loaded density measurements:
the driver receives 2C/2Gi and user TiDB 4C/8Gi. The default `light` profile
retains the functional-test requests. Runtime discovery verifies these actual
Pod identities and resources; calibration and matched comparisons reject
different workload profiles. Insufficient samples or duration invalidate an
observation rather than creating a false hardware-capacity failure bracket.
Node-fault readiness requires an initialized Full Shard with the required
committed prefix both durably logged and applied, followed by native transaction
or SQL checks. Per-peer data checkpoints remain diagnostic: a survivor need not
flush at the failed peer's local checkpoint to serve its own applied memtables.

TiKV's existing `.github/workflows/cd.yml` accepts `workflow_dispatch` on the
feature branch and publishes
`hub.pingcap.net/sunxiaoguang/serverless/tikv:<full-source-SHA>-amd64`.
Leave `update_daily_run_image=false`; do not overwrite shared daily tags.
The production Dockerfile pins the matching multi-platform Amazon Linux base
through the domestic mirror, avoiding a Docker Hub dependency in this build.
Record the run URL and build source SHA. The worker must use the same source.

PD's ordinary `PD Docker Image` workflow only builds an image. The scoped
`Witness PD companion image` workflow publishes only
`hub.pingcap.net/sunxiaoguang/serverless/pd:pd-logonly-<full-PD-SHA>-amd64-r3`.
It fixes the source repository to `jiadebin/pd`, verifies the requested commit
against public open draft PR 11370's head/ancestry, and builds only the binaries.
The PD Dockerfile's ordinary default `make` target also runs tests, so this
workflow uses the reviewed `Dockerfile.pd` with explicit `NEXT_GEN=1 make ... build`.
Before publication, a network-isolated container runs the final image binary
and must report the exact full source SHA and the configured semver-compatible
release metadata. The release metadata uses the source commit's validated
ancestor release; source identity remains the independently checked full SHA.
CI also requires `Kernel Type: Next Generation` and records `/pd-server` SHA256 so an
independent digest-based rootfs export can confirm the published binary matches.
The builder uses Go 1.27.3, matching the companion PD source requirement; its
domestic digest is independently checked for linux/amd64 and the declared Go
version before publication. Go and Alpine bases remain pinned by digest. Registry credentials
exist only in the publication step, use password-stdin and a private temporary
Docker config, and never enter build args or artifacts. Existing image tags
are not overwritten. A shared publication guard accepts only an exact Harbor
artifact-not-found response (or Docker's exact-image no-such-manifest response).
Authentication, transport and ambiguous errors fail closed; they are not an
empty registry. All publication jobs share one concurrency key.

Dispatch only after the parent task confirms the companion PD tests passed.
Manual `workflow_dispatch` accepts an exact `pd_sha`. When GitHub does not yet
register a workflow that exists only in a draft branch, the same workflow can
be triggered by deliberately pushing the reviewed harness commit to the exact
branch `codex/witness-pd-image-<40-character-PD-SHA>`. This fallback derives the
SHA only from that branch name and applies the same PR/ancestry checks. Ordinary
feature-branch pushes do not build images. Neither trigger changes daily tags.
No image build is triggered merely by adding this code.

The scoped `Witness TiDB companion image` workflow fixes its public source to
`jiadebin/tidb`, draft [72434](https://github.com/pingcap/tidb/pull/72434), and the
reviewed release commit `a5d81bc883742c66a38ab33a99bfd4bff17b36ef`. It verifies
that this exact commit is still the draft head or a proven ancestor of its
current head. Other ancestors are rejected because they may predate the client
routing fix. The compiled module replacement must be client-go commit
`04e7c80322f31101702b8c431c0a7241a0ae5ff3` from
[release draft 2149](https://github.com/tikv/client-go/pull/2149).

NextGen TiDB resolves its keyspace through PD's independently registered router
service. The manifest therefore runs one lightweight `pd-server services router` workload
against `tc-pd` and advertises it as `http://router-peer:3379`. This is a required
control-plane dependency, not a TiFlash data replica. An empty router registry
causes TiDB to exit before opening its SQL port even when the keyspace itself was
successfully pre-allocated by PD.
The user-keyspace TiDB also waits for the reserved SYSTEM keyspace bootstrap.
The manifest therefore runs one additional 1 CPU / 2 GiB SYSTEM TiDB against
the same PD before the user service becomes ready. It is not TiFlash and adds no
TiKV or Raft replica.

The TiDB builder pins domestic Go 1.25.12 / Debian digests, keeps
`GOTOOLCHAIN=local`, and explicitly runs `NEXT_GEN=1 CGO_ENABLED=1 make server`
with a C compiler. BuildKit uses a Dockerfile-specific empty ignore rule set
to retain the exact public tracked tree, including its Dockerfile and `.git`;
the root ignore file would otherwise dirty the VCS stamp. The ordinary
development Dockerfile does not enable NextGen. Build checks verify the binary's source revision, NextGen tags and
compiled client-go replacement. The image retains public build metadata at
`/usr/share/witness-e2e/tidb-build-info.txt` and runs `tidb-server -V` in the
runtime stage to detect missing shared libraries before publication.

After source and offline tests are pushed to the TiKV draft, manually dispatch
with the exact `tidb_sha`, or push the reviewed harness commit to
`codex/witness-tidb-image-a5d81bc883742c66a38ab33a99bfd4bff17b36ef` when draft-only
workflows are not yet registered. It publishes only
`hub.pingcap.net/sunxiaoguang/serverless/tidb:tidb-logonly-<full-TiDB-SHA>-amd64-r2`
and applies the same password-stdin, private Docker config, immutable-tag and
no-daily-update rules as PD. Record the resulting digest before rendering the
testbed; an earlier unpatched TiDB image is not a fallback acceptance image.

`monitor-images.json` and `dependency-images.json` contain existing domestic
digests verified by anonymous registry metadata reads. The latter deliberately
labels the previous TiDB reference `tidb_baseline_only`; `tidb_witness` pins the
published a5d/04e companion image and its independently verified digest.
Do not use that earlier TiDB image as final compatibility evidence. All component
images may retain an original `tag@sha256:digest` reference without dropping its
digest. Tagged digest references put only the repository in `baseImage` and the
complete `tag@sha256:digest` in `version`, as required by TCMS validation.
Client/MinIO dependencies and the four zero-replica monitors are also
pinned by digest.
The controller needs Python 3.11+; the client runs Python 3.8 with its installed PyMySQL package; component images need `sh` and
`pidof`. The generated run identity freezes these image references. Discovery
requires matching TiKV/PD binary commit hashes and records runtime image digests.

Prefer the domestic Harbor. Earlier runs in this pool experienced overseas ECR
401s and stuck image-pull queues. Never restart a shared node runtime or borrow
another testbed's registry secret to work around image pulls.

## Render a private manifest

Set all credentials in the current environment. Read them from the existing
approved credential workflow; never put them in committed source, command-line
arguments or chat output. This experiment has its own MinIO instance, bucket
and DFS prefix. It does not touch an existing S3 bucket configuration.

```bash
export TCCTL_CONFIG="$HOME/.tcctl.yml"
export WITNESS_S3_KEY_ID='...'
export WITNESS_S3_SECRET_KEY='...'
export WITNESS_SQL_USER=root
export WITNESS_SQL_PASSWORD='' # explicitly empty only for this isolated fixture

python3 scripts/witness-e2e/render.py \
  --run-id witness-20261027-a \
  --tikv-sha "$TIKV_SHA" --pd-sha "$PD_SHA" \
  --tikv-image "$TIKV_IMAGE" --worker-image "$TIKV_IMAGE" \
  --pd-image "$PD_IMAGE" --tidb-image "$TIDB_IMAGE" \
  --client-image "$CLIENT_IMAGE" --minio-image "$MINIO_IMAGE" \
  --monitor-images scripts/witness-e2e/monitor-images.json \
  --state-url '/debug/witness-e2e/regions/{region_id}' \
  --output /private/tmp/witness-20261027-a
```

For a high-density run, also pass `--density-mode high --slo-policy
/private/path/policy.json`. The renderer validates the strict policy schema and
freezes the exact file SHA-256 in `identity.json` before allocation. The policy
fixes minimum steady duration/sample count/throughput, maximum read/write P99,
per-Full CPU/RSS limits, permitted W pressure events, and whether a failure
bracket is required. Do not choose or edit these thresholds after observing a
run.

For the preferred heterogeneous request, add `--full-tikv-cpu 8
--full-tikv-memory 32Gi --witness-tikv-cpu 4 --witness-tikv-memory 16Gi`.
The default remains 4 CPU / 16 GiB for both roles when pool capacity requires
the fallback. Render the all-Full control with the same Full CPU/memory flags.
The exact request profile is frozen in the run identity and calibration source;
low-density fault tests reject a calibration made with a different profile.

The `--monitor-images` input is a JSON map with exactly four keys:
`prometheus`, `grafana`, `initializer`, `reloader`. Pin each to a domestic
domestic full-SHA tag or sha256 digest even though replicas are zero, so the
manifest does not inherit RMS's mutable monitoring defaults. The operator's
`TidbMonitorSpec.Replicas` is a pointer; `getMonitorStatefulSetSkeleton` defaults
only a nil pointer and preserves explicit zero. Sources:
[operator schema](https://github.com/pingcap/tidb-operator/blob/release-1.6/pkg/apis/pingcap/v1alpha1/tidbmonitor_types.go),
[operator controller](https://github.com/pingcap/tidb-operator/blob/release-1.6/pkg/monitor/monitor/util.go).
Discovery verifies zero replicas on the actual CRs and sums actual Pod CPU
requests, including implicit SDK/discovery Pods, rejecting totals above 7.

The renderer creates a mode-0700 directory and mode-0600 manifest containing
runtime DFS credentials. Do not commit or upload that manifest. It creates
nothing remotely. The profile uses two heterogeneous `TIDB_CLUSTER` resources:
`tc` owns PD, TiDB and three Full TiKV Stores; `logs` joins `tc` with two
LogOnly Stores. `store-class` labels are placement hints; immutable
`cse-store-capability` is advertised from TiKV's local configuration.
Component configs are emitted as literal TOML strings because the deployed RMS
generic JSON-config path converts integer values to floats; using the map form
would make PD and TiKV reject integer-only options during startup.
The resource pool's local PVs share an unquotaed host filesystem, so TiKV's
small declared PVC capacity can report zero logical available bytes after host
usage is subtracted. This isolated, payload-capped fixture sets PD
`low-space-ratio=1.0` and `high-space-ratio=0.99` to keep replica scheduling
functional; this test-only override must not be copied to production.
The typed test-infra `TiDBClusterComponentSpec` omits node selectors and extended
volume/affinity fields, but its creation path deliberately merges the raw spec
into an unstructured TiDBCluster and the pinned Operator CRD supports
`nodeSelector`, `affinity` and `storageVolumes`. Grouped runs may repeat
`--full-node-selector KEY=VALUE`; witness shapes must pair it with matching
`--witness-node-selector KEY=VALUE` arguments. These exact selectors are frozen
into high-density calibration and low-density execution identities. Discovery
then verifies the scheduled node labels, actual host separation,
PVC/PV/StorageClass and distinct data/Raft devices. Grouped anti-affinity
matches the TiKV Pod labels actually emitted by the deployed operator
(`app.kubernetes.io/name=tidb-cluster` and
`app.kubernetes.io/component=tikv`) across all replica groups in this isolated
namespace. The operator does not propagate the component's custom `podLabels`,
so selecting a custom run label silently allows Store co-location. The live
pool API does not advertise which instance-size labels are available, so do not
invent selector values: obtain the pool's authoritative label/SKU mapping
before allocation.
The A/B/C/W placement groups are logical PD groups, not evidence of physical
availability zones. The live 2026-10-29 inventory has no zone labels on any of
the eleven pool nodes. These runs can verify distinct-host placement and node
failures; a cross-AZ claim additionally requires authoritative failure-domain
labels and discovery evidence for each group's actual zone.
The test-infra repository's 2026-10-16 node-cost baseline lists all eleven
`ksyun-benchbot` nodes as the same KSYun model (72 logical / 60 allocatable CPU,
CNY 3366 per month). With that pool configuration, run without selectors only
to measure functional and resource-request differences: physical heterogeneity
must remain `not-demonstrated` and monetary savings `unmeasured`. A selector run
requires the pool owner to add or identify a smaller node class and provide its
authoritative label and price.

After the draft PR contains this harness and all required protocol changes:

```bash
python3 scripts/witness-e2e/run.py preflight \
  --directory /private/tmp/witness-20261027-a

python3 scripts/witness-e2e/run.py dryrun \
  --directory /private/tmp/witness-20261027-a

python3 scripts/witness-e2e/run.py create \
  --directory /private/tmp/witness-20261027-a \
  --published-pr https://github.com/tidbcloud/cloud-storage-engine/pull/6381
```

`preflight` performs the same fail-closed live RMS/TPS capacity calculation and
same-pool TCMS pending-priority check as `create`, saves `capacity-before.json`
and `priority-before.json`, and never submits an execution. Run it again
immediately before `create`; a passing sample is evidence for that point in
time, not a reservation.

`dryrun` sends `POST /api/v1/plans?dryrun=true` without allocating a testbed.
It verifies the complete normalized testbed and ready step,
including `creationWaitTimeout=60m` and explicit `creationRetryCnt=0`. Older
`tcctl testbed create` versions drop unknown manifest fields and override the
timeout; do not use that command for this profile.

`create` repeats preflight and dryrun, journals the exact private JSON request,
then sends one non-idempotent `POST /api/v1/plans?dryrun=false`. It records the
returned plan and execution IDs before takeover. `adopt` reads the persisted
plan and execution and checks every requested testbed field, pool, and original
priority before accepting an assignment. Added server defaults are permitted;
changed or missing requested fields fail without printing credential values.
Request, response and complete server plan remain private mode-0600 files.
TCMS appends `@one_shot` to the submitted plan name. Its unsaved dryrun plan
reports a zero queue timeout; the actual persisted plan must retain the
requested queue timeout, which is checked separately during adoption.

The controller then polls its unique testbed
assignment, verifies pool ID/name plus the unique run prefix, and runs
`tcctl testbed get -p <execution-id>` inside the private run directory. Its
`.env`, `output` and `kubeconfig.yml` never land in the source tree.

If submission or allocation is interrupted, resume the existing journal:

```bash
python3 scripts/witness-e2e/run.py adopt --directory "$RUN_DIR"
```

`create` rejects an existing allocation journal; it never silently submits a
second testbed. A known assignment is journaled before waiting for readiness,
so a failed deployment can be reclaimed even without a kubeconfig/owner marker.
The verified persisted plan disables automatic creation retries, so a failed
attempt cannot allocate another testbed outside this journal. A lost POST
response keeps the submission journal and blocks another `create`. If the
response file was saved before a controller crash, `adopt` recovers its IDs
without repeating POST; otherwise investigate TCMS using the exact unique plan
name before deciding whether any submission happened.

New JSON submissions keep their original observation deadline across controller
restarts, using the frozen `allocation_wait_seconds` (currently 60 minutes).
A READY assignment can still be adopted after that observation deadline.
An observation timeout does not cancel TCMS's pending request; the testbed
lease starts only after allocation. Legacy CLI journals keep their existing
URL-based adoption path.
At that deadline, read the exact journaled execution and
`GET /api/v1/plan-executions/<execution-id>/testbeds` (including released
assignments). Only a valid empty inventory plus a still-PENDING execution permits
`PUT /api/v1/plan-executions/cancel?ids=<execution-id>` with that single ID.
Preserve the before/response/after evidence, wait through CANCELLING until
CANCELLED, and re-read all execution testbeds before declaring no resources.
An unknown submission response or missing execution ID requires investigation,
not cancellation by guess or a second allocation. If an assignment raced the
cancellation, use this run's verified `adopt`/`cleanup` path; `cleanup` alone
cannot cancel an unassigned request. Never leave a timed-out execution queued
for a later allocation or increase its priority to bypass other jobs.

Save the resulting namespace, exact kubeconfig, owner ConfigMap UID, both
source SHAs, image digests and run ID. Every operation verifies the RMS pool,
namespace prefix, owner UID and provenance before touching resources. Never
substitute a preexisting namespace when allocation fails.

## Diagnostic evidence contract

`--state-url` is parameterized because the diagnostic endpoint is being added
with the protocol implementation. The HTTP GET runs through the client Pod and
must read local state without contacting PD. A missing endpoint or field fails
the experiment rather than being treated as recovery success.

Expected response schema version 1:

```json
{
  "schema_version": 1,
  "store_id": 10,
  "peer_id": 20,
  "region_id": 30,
  "is_witness": true,
  "raft_role": "Follower",
  "term": 8,
  "last_index": 100,
  "persisted_index": 100,
  "commit_index": 100,
  "applied_index": null,
  "control_applied_index": 100,
  "data_persisted_log_index": 80,
  "truncated_index": 80,
  "has_data_shard": false
}
```

`applied_index` for F is its real ordered data apply cursor. W's `applied_index` is `null`; its control cursor
must be separately identified, not reported as data apply. The read-only
handler must query the current peer FSM for volatile Raft role and term;
reading only durable rfengine state cannot establish temporary leadership.
The operator normally writes TiKV's main log to its log PVC, not container
stdout. The renderer fixes the main log path and the runner records its inode
and byte offset before fault injection; only newly appended structured events
are accepted. Rotation during the window fails rather than falling back to
old events. Capture exact-Region JSON log events `witness becomes temporary raft leader`
and `witness transfers leadership to recovered full voter`, including `tag`
(`store_id:region_id:version`), term and target peer. The script requires these
post-injection events, not just the eventual existence of a Full leader.

## Execute the functional cases

Run each command only after draft submission. Keep the same `--directory` for
this run, and do not reuse an earlier run's journals.

```bash
python3 scripts/witness-e2e/run.py discover --directory "$RUN_DIR"
python3 scripts/witness-e2e/run.py placement --directory "$RUN_DIR"
python3 scripts/witness-e2e/run.py smoke --directory "$RUN_DIR"
# Grouped comparison runs only. Use the same rows/value size/target in both
# 2:2:1 and 2:2:2 (or 3:3:1 and 3:3:3) run directories.
python3 scripts/witness-e2e/run.py prepare-density --directory "$RUN_DIR" \
  --target-regions 256 --rows 65536 --value-bytes 1024
python3 scripts/witness-e2e/run.py steady --directory "$RUN_DIR" \
  --seconds 300 --interval 15 --concurrency 4 --write-percent 50
# Reuse the same owned testbed for an additional immutable density/workload
# stage. Labels preserve prior evidence instead of overwriting it.
python3 scripts/witness-e2e/run.py prepare-density --directory "$RUN_DIR" \
  --density-label regions-1024 --reuse-density-label default \
  --target-regions 1024 --rows 65536 --value-bytes 1024
python3 scripts/witness-e2e/run.py steady --directory "$RUN_DIR" \
  --density-label regions-1024 --steady-label regions-1024-write50 \
  --seconds 300 --interval 15 --concurrency 4 --write-percent 50
# Run after both isolated arms complete the same density and steady workload.
python3 scripts/witness-e2e/compare.py \
  --witness "$WITNESS_RUN_DIR" --control "$CONTROL_RUN_DIR" \
  --output "$PRIVATE_REPORT_DIR/comparison.json"
# Low-density runs only; run the live-PD case after steady-state measurement.
python3 scripts/witness-e2e/run.py node-fault --directory "$RUN_DIR" \
  --fault-store "$FULL_STORE_ID" --fault-timeout 180
# Install the cached-only native client before any PD-down recovery case.
python3 scripts/witness-e2e/run.py install-native-probe --directory "$RUN_DIR" \
  --native-probe-binary "$PROBE_BINARY" --native-probe-build-proof "$PROBE_BUILD_PROOF"
python3 scripts/witness-e2e/run.py node-fault --directory "$RUN_DIR" \
  --fault-store "$FULL_STORE_ID" --fault-timeout 180 --pd-down
python3 scripts/witness-e2e/run.py recover-log --directory "$RUN_DIR" --pd-down
python3 scripts/witness-e2e/run.py recover-snapshot --directory "$RUN_DIR" --pd-down
# A separate low-density case issues Prewrite only after the recovered Full is
# ready; its TSOs and routes are reserved before stopping PD. No SQL/TSO calls
# occur in the fault window, and uncertain Prewrite is journaled for rollback.
python3 scripts/witness-e2e/run.py recover-snapshot --directory "$RUN_DIR" \
  --pd-down --post-recovery-prewrite
python3 scripts/witness-e2e/run.py restart --directory "$RUN_DIR"
python3 scripts/witness-e2e/run.py split-merge --directory "$RUN_DIR"
WITNESS_TIKV_CONFIG_PATH=/path/to/generated/config.toml \
  python3 scripts/witness-e2e/run.py gc --directory "$RUN_DIR"
python3 scripts/witness-e2e/run.py collect --directory "$RUN_DIR"
```

`prepare-density` recreates only the run-owned `density_probe` table, writes a
deterministic data set (seed `witness-density-v1`), and splits its integer key
space at exact boundaries. It permits at most 10,000 table Regions and 1GiB of
logical payload. The command waits for every table Region to reach the frozen
group placement, balances table peers and other peers independently within
each Full group, reconciles their total counts, then runs the all-Region census
and saves `density-intent.json`
and `density.json`. The latter contains the application and total Region counts,
checksum, per-Store/group peer distribution, active `table_peer_counts`, and the measured W-to-mean-Full
peer multiplier. A completed density level is immutable; use a new run directory
or a new `--density-label` for another level. High-density runs use only this
preparation plus steady-state observation—never the fault commands below.

`--density-label` and `--steady-label` allow sequential exploratory stages on
one still-owned testbed. Each lowercase label creates a separate immutable
intent/result file; the default labels retain the legacy `density.json` and
`steady.json` names. For a capacity curve, `--reuse-density-label PREVIOUS`
keeps the same table and adds nested split boundaries; the new Region target
must be a strictly larger multiple of the old one. Rows, value size, seed and
key range must stay fixed. The tool verifies previous Region identities before
splitting, binds both predecessor files by SHA-256, and can resume partial
splits without dropping the table. Active or unresolved steady windows prevent
preparation. It resets row values/versions to the same deterministic baseline
between stages and verifies the same checksum; prior writes still contribute
MVCC/GC history, so this does not establish identical physical disk state.
Finish every workload before starting the next stage. Without reuse, a named
stage recreates the table and is exploratory; `calibrate.py` refuses it as a
same-testbed continuation. Stages from one testbed are correlated capacity-curve
samples, not independent repetitions. `calibrate.py --stage` can use them to
bracket the operating limit without allocating another testbed for each density.

`steady` runs a fixed-seed, closed-loop point workload against the frozen table
while collecting the same Store metrics and data/Raft filesystem samples. Reads
fetch the row version and payload checksum; writes increment a separate fixed-size
version column, so row count and payload bytes remain unchanged. It records total
read/write throughput and P50/P95/P99 latency upper bounds from 1%-spaced
logarithmic buckets. Both comparison arms must use identical duration,
concurrency and write percentage. This is client-observed closed-loop latency,
not an open-loop saturation SLO or a continuous resource-peak guarantee.
Every metrics snapshot must cover all discovered Stores with the exact
unlabelled process start/CPU/RSS and witness peer/applied/pressure counters.
Pressure rejection and flush-request counters are evaluated on Full leaders;
their names describe W-induced pressure, not the process that increments them.
The steady result rejects any run-owned Pod/container replacement or restart,
including MinIO, as well as counter rollback or a missing sample;
it derives per-Store average CPU over the uninterrupted window, sampled peak
RSS and counter deltas, then aggregates them by Full/W role.
Both arms give the isolated MinIO service 1 CPU and 2 GiB of memory so bulk
loading and concurrent flush/copy do not exhaust the former 512 MiB limit.

To keep PD background balancing out of the resource window, `steady` journals
the exact leader, Region and hot-Region schedule limits, sets those three limits
to zero, and waits for the PD operator inventory to drain before the first
census. It restores and verifies the original limits in a `finally` path on
both success and failure. `steady-scheduler-journal.json` remains as crash and
restoration evidence; a retry restores any non-restored journal before it
starts a new window. Replica repair scheduling is not disabled.

After at least two frozen high-density stages of one shape, build the
operating-limit report with the same policy file. Prefer reusing one testbed:

```bash
python3 scripts/witness-e2e/calibrate.py \
  --policy /private/path/policy.json \
  --stage "$DENSITY_RUN" regions-256 write-256 \
  --stage "$DENSITY_RUN" regions-512 write-512 \
  --output "$PRIVATE_REPORT/calibration.json"
```

Reused stages require distinct density/steady labels, unchanged namespace and
owner UID, identical Pod/container and process identities, and non-overlapping
windows in increasing density order. Each workload must complete its frozen
duration. The report labels these measurements as correlated. Older evidence
without per-window ownership/timing cannot authorize this reuse.
Separate independent runs remain supported:

```bash
python3 scripts/witness-e2e/calibrate.py \
  --policy /private/path/policy.json \
  --density-label postbalance --steady-label paired-write50 \
  --run "$DENSITY_1" --run "$DENSITY_2" --run "$DENSITY_3" \
  --output "$PRIVATE_REPORT/calibration.json"
```

The analyzer requires isolated DFS identities between different runs, identical source/runtime
image/data/workload/volume evidence, the same combined SHA-256 of the executable
harness sources, and strictly increasing per-Full peer counts.
`--density-label` and `--steady-label` select the same immutable named stage in
every run; both default to the legacy unnamed stage. A label is evidence
selection only and never falls back to another file.
Every high-density stage also validates and retains the per-role mounted
data/Raft `statfs` capacity and sampled minimum available space.
Data-file sampling uses the image's Python 3 to walk the data filesystem,
count hard-linked inodes once, and tolerate files removed by concurrent GC.
Missing mount roots, permission failures and other IO errors invalidate the
sample. It does not require `find` or follow symlinks into another tree.
It rejects any fault artifact and pass-after-fail sequence. It reports a
`calibrated_full_region_limit` only when one stage passes and a strictly higher
stage fails the pre-bound policy; otherwise it reports only a lower bound or an
incomplete calibration. Render each grouped low-density run with
`--full-region-calibration "$PRIVATE_REPORT/calibration.json"`. The renderer
verifies and freezes the artifact SHA, source/image/pool/harness identity,
runtime TiKV digest and policy SHA, and derives K from the bracket; a hand-written
`--full-region-limit` is rejected. Discovery then rejects a low-density run
whose actual TiKV digest differs from the calibration runtime.

Create the corresponding low-density run from that exact artifact before any
fault command:

```bash
python3 scripts/witness-e2e/render.py ... --shape 2:2:1 --density-mode low \
  --full-region-calibration "$PRIVATE_REPORT/calibration.json" \
  --output "$NEW_PRIVATE_LOW_DENSITY_RUN"
```

For functional recovery checks before capacity calibration is available, render
a separate run with `--density-mode functional-low` and no SLO/calibration input.
This freezes a maximum of 256 peers per Full Store. Before any fault the
controller checks the actual all-Region census, each Full's peer count and the
N−1 group envelope; it also refuses unresolved workload/fault journals. The
limit is a small functional-test bound, not evidence of sustainable capacity.
Use this mode for low-density PD-down log/snapshot recovery and node faults.
High-density runs still reject all fault commands. Functional results cannot
enter `calibrate.py` or `compare.py` capacity/cost acceptance; the calibrated
low-density and paired high-density requirements remain unchanged.

`compare.py` accepts only the exact `2:2:1` / `2:2:2` or `3:3:1` / `3:3:3`
pair. It fails closed unless both arms have distinct DFS namespaces, identical
source and image pins, the same runtime TiKV digest, data checksum, application
and total Region counts, workload parameters, and completed discovery, density,
steady and volume evidence. The report includes manifest and discovered CPU
requests, requested/reported Store volume capacity, sampled main-data file peaks,
measured TiKV process CPU/RSS by role, mounted data/Raft capacity and sampled
minimum headroom by role, and closed-loop throughput/latency deltas.
Requested or reported PVC capacity is
still not quota, physical SKU or billable capacity; `statfs` identifies the
mounted filesystem but does not prove a storage-class quota or billable SKU.
Sampled `/var/lib/tikv` files do not include Raft-volume files or prove
continuous peaks.
If both arms contain the corresponding immutable `node-fault-live-pd.json` or
`node-fault-pd-down.json`, the same report also compares affected-Region
protocol P50/P95/P99/max. The live-PD mode additionally compares raw per-row
read/write RTO distributions; evidence present in only one arm is rejected.

Cost remains `unmeasured` unless `--pricing` names a private JSON input with
`schema_version: 1`, currency, region, billing mode, period, timezone-qualified
`observed_at`, source, SHA-256 of the raw source, `scope: total-owned-testbed`,
included/excluded categories, and one arm keyed by each exact run ID. Every arm
must name its shape and provide positive total plus named/SKU line items whose
`quantity * unit_price == amount` and whose amounts sum to the total. Only then
does the report calculate absolute and percentage savings. Keep invoices and
other private pricing inputs outside the repository and run directories.

In a low-density, live-PD `node-fault` run, the controller intersects the
failed Full Store's complete Region inventory with the frozen density-table
Region IDs. It verifies the current `SHOW TABLE ... REGIONS` order against every
integer split boundary and chooses one existing row per affected application
Region. A background client proves baseline reads and writes, publishes a ready
handshake, and then probes those rows with at most 16 connections. The controller
signals it immediately before network/process fault injection and stops it only
after every affected Region has an initialized Full leader past the frozen
commit/data checkpoint. `sql-rto-live-pd.json` requires a post-stop read and write for
every target row and reports per-row failures, recovery upper bounds, and the
maximum success gap. The bound deliberately includes injection time; a zero
observed outage means no client operation failed and must be read together with
the reported observation gap. Run this mutating probe after the steady workload.
With `--pd-down`, install the [cached-only MVCC probe](kv-probe/README.md)
first. Before stopping processes the controller freezes replica/merge and
leader/Region/hot scheduling, saves the full density-table checksum, and prepares
one independent transaction per affected application Region. An unlocked row
in the separate `probe` table provides real commit/read timestamps after each
prewrite. A fresh census must keep the same membership and cover the prewrites.
All locks must have enough lifetime for the fault window before injection.

The controller verifies Commit/Get through cached Full routes while the failed
Full and every PD process remain stopped. These transactions share one deadline
of at most 600 seconds, including protocol recovery; each result retains the
original outage clock. `native_read_write` and the native progress artifact
record their exact Region coverage. No SQL probe runs during the PD outage;
`read_write_rto` stays null because this does not prove fresh SQL/TSO availability.
The current comparison report still scopes its PD-down RTO distribution to
protocol recovery; native outcomes are retained separately.

Cleanup resumes the exact owned processes before resolving every transaction,
attempts all rows even when one fails, and restores the original scheduling
configuration. Post-restore checksum and health verification has a separate
artifact; a fault result cannot pass comparison without its referenced proof.
After a controller crash, stop the old controller and run:

```bash
python3 scripts/witness-e2e/native_probe.py cleanup-all --directory "$RUN_DIR"
```

This resumes journals only from the same namespace/owner/binary, including a
partly prepared transaction, then restores scheduling. The private native plan
lists the per-Region labels and journal names. High-density profiles continue
to reject fault injection, and unresolved steady windows block fault preflight.
The two modes use separate immutable result/progress files, so they cannot
overwrite one another; rerunning the same mode requires a new run directory.

The recovery sequence deliberately uses real network faults:

1. Establish compatible 2F1W placement and cache Region/peer identities.
2. Isolate the Full follower, leaving status port 20180 reachable.
3. Commit SQL writes through L+W, then prove that W covers the acknowledged
   commit and F's local log is behind. If the network plugin does not actually
   block log delivery, fail the fixture.
4. For snapshot recovery, flush the table, reclaim a safe prefix through the
   journaled online retention policy, and require W's truncated index to exceed
   F's last index. Restore the original policy and normal admission before the
   outage. Do not force progress metadata or remove log files behind raftstore.
5. Isolate and SIGSTOP the original leader; optionally SIGSTOP all PD processes
   and prove the PD API is unavailable. Restore F's network only after L is
   inert. W must win an election to repair F; the script never transfers to W.
6. Require F to become leader in a newer term with ordered apply past the
   acknowledged commit. Require W election and typed-transfer events. Snapshot
   recovery additionally requires F to install the real truncated boundary.
7. Restore faults, then check the exact SQL checksum and a fresh committed
   write. A `finally` block restores the injected faults. The journal also
   records suspended processes and policies for cleanup after script restart.
Process faults freeze the exact Pod UID, container ID, PID and Linux process
start time before SIGSTOP. Cleanup sends SIGCONT only to that same process;
it records a replaced container or reused PID without signaling the replacement.

Stopping all PD processes also stops SQL TSO allocation. Therefore SQL writes
are checked before the outage and after PD returns. During the outage the
experiment proves local Raft election, durable-log/data recovery and handoff;
it does not claim that a SQL client can allocate new timestamps without PD.
A separate direct-Raft client is required to prove user-command read/write
availability during that window.

The split/merge case exercises the real SQL split and PD merge operator, then
verifies every child/merged Region retains compatible 2F1W placement. This
must fail until witness topology semantics are implemented; removing W from
the Region to make the operation succeed is not an acceptable substitute.

Every namespace reader uses `dfs.immutable-gc=true`, including the single
remote worker's HTTP/gRPC coprocessor and compaction paths and its native BR
backup/restore configuration clones. The manifest supplies the exact string
`DFS_IMMUTABLE_GC=true`; `tikv-worker` consumes it before creating those DFS
instances. Runtime discovery verifies the worker's frozen image, actual CSE
binary SHA, current container ID/start time, declared safe DFS environment and
the effective startup configuration emitted after environment overrides. It
also requires the live worker HTTP endpoint. The worker has no GET /config
endpoint, so an old log or environment declaration alone is insufficient.
Only allowlisted namespace/mode fields are saved; credentials and the full
startup configuration are excluded from the evidence.

Immediately before GC, `gc-readers.json` refreshes that worker proof and checks
every Store's effective DFS config/source SHA, plus the `cse-ctl` source SHA
and its actual configuration. Missing, disabled, stale or mismatched reader
proof aborts the experiment before collector processes start. This proves the
deployment configuration contract; the deterministic recovery-copy tests are
still required to prove actual reads after canonical-object expiry. No extra
worker/BR service or resource is added by this check.

The GC case runs two actual DFS GC processes concurrently with committed SQL
writes and restarts W. The collectors have separate run-owned working
directories, so they do not race on the CLI's `dfsgc.progress` file. Its config must resolve to this run's MinIO instance,
bucket and prefix. It is a functional smoke case. It does **not** replace the
required deterministic tests for delayed GC marking/deletion, re-publication
of marked objects and crash at the precise protection/persistence boundary.
Those failpoint/remote integration cases must be reported separately; this
script never labels the complete GC safety matrix as passed from SQL survival
alone.

## Evidence and cleanup

`events.jsonl` and `windows.csv` attach UTC timestamps, source SHAs, namespace,
run ID, scenario, local role and cursor samples to each window. They are
functional observations, not sampled latency histograms. `discovery.json`
records pod UIDs, hosts, runtime digests and Store declarations. Collection
saves logs, PVC metadata and redacted Pod metadata, not Kubernetes Secrets or
unredacted runtime configurations.
Both MinIO root credentials, including its access-key ID, are redacted from Pod
environment evidence.

```bash
python3 scripts/witness-e2e/run.py cleanup --directory "$RUN_DIR"
```

Cleanup restores only faults recorded by this run, collects evidence, and
sends the same exact-name RMS DELETE used by tcctl after assignment/owner
checks, and waits for RMS to acknowledge absence. It does not trust an older
CLI's zero exit code or owner-filtered empty list as deletion proof. Failed
allocations with a verified assignment can also be deleted without running a
test. It never deletes by a
broad label selector, changes other testbeds, changes node scheduling, or
restarts a node's container runtime. A four-hour testbed lease bounds resource
lifetime if the controller is lost. Do not renew it automatically.

## Offline validation after draft submission

```bash
/opt/homebrew/bin/python3.12 scripts/witness-e2e/test_harness.py
```

The standard-library fixture suite renders real private manifests, checks
capability/label/PVC/monitor and total-CPU invariants, exercises mocked
create/adopt/cleanup failures and owner fencing, checks nullable Full data
readiness through the actual recovery method, verifies exact-SHA PD source
selection for PD and the reviewed TiDB/client pin, and checks that CI secrets
stay out of build inputs. It executes the actual PD final-image guard shell body
with Docker mocked, rejecting wrong/short/duplicate/missing binary revisions
and failed version/checksum processes. It creates no remote resources and does
not dispatch a workflow.

Recovery events record two monotonic durations: leader isolation to Full readiness,
and follower-network restoration to Full readiness. The first includes the
deliberate PD-outage setup; the second measures the actual repair/handoff window.
Neither is SQL RTO while PD is stopped. The grouped live-PD node-fault case has
the separately scoped targeted SQL RTO evidence described above. Each recovery also saves pre/post raw
TiKV metrics under `artifacts/metrics/`, with Store/pod/source identities, so RSS,
CPU counters, log retention and recovery counters can be inspected alongside the
frozen Pod resource requests. These functional samples do not establish a
production performance SLO.
