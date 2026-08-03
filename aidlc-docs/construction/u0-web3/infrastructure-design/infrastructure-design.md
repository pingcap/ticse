# U0 Web3 Infrastructure Design

## Environment Roles

| Host | Benchmark role | Persistent paths |
| --- | --- | --- |
| `i4i-test-1` | baseline TiKV 1 or candidate CSE 1 | NVMe application data/cache and separate run evidence |
| `i4i-test-2` | baseline TiKV 2 or candidate CSE 2 | NVMe application data/cache and separate run evidence |
| `i4i-test-3` | baseline TiKV 3 or candidate CSE 3 | NVMe application data/cache and separate run evidence |
| `i4i-test-4` | PD, TiProxy, three baseline TiDB, hbx-web3, control/evidence | source/build, sanitized manifests, client results, profiles, summaries |

Baseline and candidate do not run simultaneously on reused ports/resources.
Each topology has a distinct PD/data root and immutable run root. Switching a
topology stops and verifies the other before startup.

## Matched Topologies

### Baseline

- one PD on the control host;
- one TiProxy client entry;
- three TiDB on the control host with distinct SQL/status ports and CPU limits;
- three TiKV across storage hosts;
- three replicas and matched PD scheduling policy;
- hbx-web3 connects only through TiProxy.

### Candidate

- one PD on the control host;
- one TiProxy client entry;
- three CSE across storage hosts, each with embedded SQL;
- no TiDB or TiKV process;
- three replicas and fragment-aware Table Group routing;
- hbx-web3 connects only through TiProxy.

CPU/memory limits, NVMe class, network path, replica count, query process, seed,
connection limits, warmup, duration, timeout, and collection overhead are
recorded and matched. The architectural difference is the product under test.

## Storage Layout

Recommended root:

```text
/mnt/nvme/table-group-m1-web3/
  source/                 pinned source and reproducible binaries
  dataset/                restored/import staging; never evidence
  baseline/runtime/       PD/TiDB/TiKV/TiProxy application state
  candidate/runtime/      PD/CSE/TiProxy application state
  runs/<run-id>/raw/      append-only protected evidence
  runs/<run-id>/safe/     sanitized canonical summaries
  runs/<run-id>/sealed/   hashes and immutable completion marker
```

Application cleanup may remove only its selected runtime/staging root. It never
recursively targets `runs/`. Run identity includes contract hash, topology,
query, UTC start, and a random collision-resistant suffix; it contains no
customer parameter.

## Dataset Collection and Restore

1. An operator obtains a short-lived AWS session outside source control.
2. A minimal read-only role lists/gets only the exact bucket/prefix over TLS
   through a private S3 endpoint where available.
3. AWS CLI errors are redirected to a protected temporary log and sanitized
   before operator display because verbose errors may contain token material.
4. Listing is transformed to `{key,size,etag_or_checksum}` and passed to the
   offline verifier.
5. Restore/import starts only after exact count/bytes/hash validation.
6. Dataset and import evidence bind the sanitized manifest hash.

U0 never stores the credential file, environment dump, signed URL, request
header, or full AWS error in checked-in or sanitized evidence.

## Build Infrastructure

- Build hbx-web3 Linux/amd64 on the control host with the exact pinned Go
  toolchain/flags and verify SHA-256 before use.
- Build CSE from the exact branch commit; run Cargo commands serially.
- Record binary hashes for hbx-web3, PD, TiProxy, TiDB/TiKV or CSE, and control
  tools.
- Copy identical storage binary bytes to all three storage hosts.
- Store source commit, build command argv, toolchain version, module/dependency
  identity, binary hash, and destination hash in raw evidence.

## Network and Identity

- Security-group self-ingress is limited to PD `2379/2380`, SQL/TiProxy/CSE
  ports, Raft/client `20160`, and status/profile ports needed by the topology.
- No database, PD, Raft, status, or profile port is public.
- Production qualification requires TLS 1.2+ mutual service identity and
  authenticated status/profile access. A private benchmark rule alone is not
  product security evidence.
- Egress is deny-by-default except PD/cluster traffic, private S3, package/build
  sources during build, centralized logs/metrics, and explicitly required
  control access.
- Host/service roles are distinct from the dataset read role and cannot mutate
  the source bucket or delete audit/evidence.

## Metrics and Profiles

- Scrape fixed-cardinality process, SQL/operator, transaction, Table Group,
  Region/peer, cache, and resource metrics before/after each query.
- Capture one CPU profile per measured TiDB/CSE process over a window contained
  in the 600-second measurement.
- Sample RSS/CPU/disk/network/file descriptors/queues throughout warmup and
  measurement at a fixed interval.
- Collect PD store/Region/peer/operator health and TiProxy backend/routing state
  before and after measurement.
- Hash every raw profile/snapshot and retain it in the protected run root.

## Evidence Retention

- Raw evidence is append-only, encrypted, access-controlled, and retained for
  the qualification retention period.
- Security/audit logs are append-only for at least 90 days and cannot be
  deleted by the CSE/application role.
- Checked-in summaries contain only redacted hashes, stable metrics, and
  immutable evidence paths.
- Sealing writes a manifest of all evidence files/hashes and then a completion
  marker. After sealing, validators reject modification.

## Infrastructure Gaps

- Current AWS session is expired, so dataset listing/restore is not admitted.
- Existing EC2/security-group setup is benchmark infrastructure, not production
  IaC.
- Embedded MySQL/status transport and access control do not yet satisfy the
  production TLS/auth requirements.
- General Web3 schema/SQL execution remains pending U4-U6.

These gaps block final U0/U14 qualification but do not block offline contract,
schema, validator, and test implementation.
