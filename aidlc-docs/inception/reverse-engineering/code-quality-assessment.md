# Code Quality Assessment

## Verification Snapshot

- `make format`: passed locally at commit `f24ad0d6ba`.
- `make clippy`: passed on isolated Linux i4i-test-4 worktree for exact commit
  `f24ad0d6ba` in 3 minutes 5 seconds with no clippy warnings.
- Local macOS clippy did not reach project linting because current CMake rejects
  the old Snappy minimum-policy declaration. The Linux gate is authoritative
  for this server target.
- Upstream `cloud-engine` commits through `d7f0d01acf` are merged and pushed.
- No full workspace test run was attempted; repository guidance prohibits it.

## Positive Quality Indicators

- Strong maintainer guides for storage, server, worker, Raft, backup, and
  engine components.
- Object-safe capability boundary prevents embedded SQL from reaching internal
  storage ownership directly.
- Extensive invariant tests and failpoints for locality, apply completion,
  authority transitions, recovery, and undetermined outcomes.
- Bounded resource limits for connections, statements, scans, mutations,
  retained SQL state, leases, and evidence cardinality.
- Redaction tests cover SQL, keys, values, passwords, catalog identities, and
  preserved error sources.
- Checked-in TPCC/Sysbench profiles and machine-readable evidence.

## Technical Debt and Product Blockers

| Severity | Finding | Evidence/impact |
| --- | --- | --- |
| Critical | Prototype lock ownership is not safe for uncoordinated external writers | `TG_M1_PROTOTYPE_LOCAL_LOCK_OWNERSHIP=1` is required by current benchmark path |
| Critical | Cross-fragment/cross-Table-Group transactions are absent | `LocalTransaction` is pinned to one Region and strict one participant |
| Critical | SQL compatibility is fixed-shape, not general TiDB/MySQL | TPCC/Sysbench exact AST families and small fixture planner |
| Critical | Embedded MySQL has no TLS transport configuration | Password auth can be enabled, but SQL listener transport remains plaintext |
| High | Prepared plans are connection-local only | `Session` owns `HashMap<StatementId, PreparedTemplate>`; no CSE instance cache |
| High | Online DDL lacks durable TiDB-compatible job/owner/reorg behavior | Current catalog DDL is bounded and synchronous around Table Group transitions |
| High | Lightning/`IMPORT INTO` product workflow is absent | Storage ingest primitive exists without source planning, sort/checkpoint/conflict/checksum orchestration |
| High | Web3 data is unavailable with current credentials | Authorized AWS session token is expired; no dataset restoration or object manifest verification can run |
| High | No production infrastructure package in repository | Network, IAM, secret, upgrade, backup, and log-retention policy are external/unverified |
| Medium | Some Git dependencies are branch-pinned | Reproducibility and supply-chain integrity need immutable revisions/SBOM |
| Medium | Upstream dependency future incompatibility | Cargo reports `nom v2.2.1` will be rejected by a future Rust version |

## Security Baseline Assessment

| Rule | Current state | Required gate |
| --- | --- | --- |
| SECURITY-01 encryption | Partial | Prove TLS 1.2+ on MySQL, PD, status, Raft, and object paths; prove managed at-rest encryption |
| SECURITY-02 intermediary access logs | Missing evidence | TiProxy/load-balancer access logs with retention and request correlation |
| SECURITY-03 application logging | Partial | Structured centralized logs, request IDs, retention, and redaction audit |
| SECURITY-04 HTTP headers | N/A for current non-HTML APIs | Re-evaluate if an HTML UI is added |
| SECURITY-05 input validation | Partial | General SQL, import manifests, DDL jobs, and admin APIs need explicit bounds and fuzz gates |
| SECURITY-06 least privilege | Missing evidence | IAM and service identities scoped to buckets, prefixes, KMS keys, and PD APIs |
| SECURITY-07 network restriction | Benchmark compliant, product unproven | Private-only service ports, restricted egress, private S3 endpoint, production IaC |
| SECURITY-08 application access control | Non-compliant | Authentication, authorization, tenant/keyspace isolation, and admin-role enforcement |
| SECURITY-09 hardening | Non-compliant | Disable empty-password profile, generic errors, private buckets, supported images, hardening checklist |
| SECURITY-10 supply chain | Partial | vulnerability gate, immutable Git deps, SBOM, signed artifacts, pinned images |
| SECURITY-11 secure design | Partial | rate limits, misuse cases, defense-in-depth design, transaction abuse tests |
| SECURITY-12 credentials | Partial | secrets manager integration, credential rotation, stronger auth/TLS; password files alone are insufficient |
| SECURITY-13 integrity | Partial | signed/checksummed binaries and import files, auditable catalog/import changes |
| SECURITY-14 monitoring | Partial | security alerts, append-only audit logs, at least 90-day retention, production dashboards |
| SECURITY-15 fail-safe errors | Strong local path, incomplete product | Extend fail-closed cleanup and undetermined semantics to distributed txn, DDL, and import |

These are beta-production blockers, not optional follow-ups.

## Test Gaps

- Cross-fragment atomicity under leader transfer, partitions, retry, timeout,
  process crash, PD outage, and client disconnect.
- MySQL protocol/SQL differential suite against a pinned TiDB reference.
- Plan-cache concurrency, eviction, invalidation, privilege isolation, and
  schema-change tests.
- Online DDL state transition, owner failover, checkpoint, cancel, rollback,
  mixed-version, and restore tests.
- Lightning/`IMPORT INTO` local and global sort, resume, duplicate/conflict,
  checksum, cleanup, and object-store fault tests.
- Web3 baseline/candidate correctness and performance evidence with RPC/cache
  counters and CPU profiles.
- Long-running soak, chaos, upgrade/rollback, security, and disaster recovery.
