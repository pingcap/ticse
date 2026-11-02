# Immutable DFS recovery protection for LogOnly peers

This prototype supports concurrent DFS GC in a namespace containing 2F1W
Regions, without S3 bucket versioning or bucket/lifecycle configuration changes.
It trades additional object copies for isolation from delayed GC operations.

## Protocol

A logical `(file_id, file_type)` may have a canonical object and several
immutable recovery copies. A copy stays below the canonical object's existing
directory/lifecycle prefix and ends in the canonical relative file path, so the
existing file-ID parser recognizes it. Each copy has a fresh random key; no
operation overwrites or resurrects that key. Its bytes and logical file ID are
unchanged; IDs must never be reused for different contents. Server-side copy clears deletion tags and restores the default
storage class. Readers discover copies by a deterministic file-ID prefix;
the bounded process-local lookup cache is only an optimization, never durable authority.

The Raft worker first applies each batch to the in-memory RfEngine, making its
log and metadata references visible to the store's v2 GC inventory. Before
acknowledging incoming external-file logs or installing incoming
snapshot/topology metadata, the online IO worker then creates fresh copies and
waits for success. It persists the Raft batch only after those copies exist,
and sends the normal persisted acknowledgements afterward. Failure prevents
acknowledgement and retains the old recovery boundary. Metadata-only
checkpoints reuse the copies established when their source entries were
received. Restart protects ShardMeta and retained log references before peer
activity or witness log truncation resumes.

An outgoing snapshot durably pins its complete ShardMeta before publication.
These roots survive source removal and process failure. Roots with the same
snapshot index but different metadata sequences coexist. A validated,
non-rejected target AppendResponse whose durable index covers the snapshot can
retire the roots. Committed membership preprocessing can also retire an exact
removed target, with its root tombstone in the same Region metadata batch.
Both message construction and the post-persist callback fence removed targets,
including while Raft's configuration-apply callback is still pending.
Snapshot generation also waits for metadata persistence.

For each GC page, the collector:

1. Lists the candidate physical keys.
2. Collects live/pending Full references, Full/W metadata and retained external
   log references, outgoing snapshot roots and blacklists from all stores.
3. Verifies protocol version, cluster/Store identity, immutable-GC mode and
   unchanged Store membership.
4. Marks only listed keys whose logical file IDs are absent from that inventory.
   In-use marked objects are retained through a fresh recovery copy, not by
   clearing a marker on the old key.
5. Drains all tasks before advancing the persistent page cursor. Production
   physical expiry remains delegated to the existing lifecycle rules.

A publisher racing step 2 creates a key that was not a step-1 candidate. If its
key was already listed, its reference was applied to the store's in-memory
RfEngine before the copy and is visible to collection. A crash before Raft
persistence drops the unacknowledged reference; a crash after persistence
restores it from the WAL. Thus an old GC request, including one still executing
after collector failure, can only modify an old physical key. Another collector
or a resumed page obeys the same ordering. Unreachable stores,
failed/inconsistent inventories and unsupported capabilities abort a page; they
never mean an empty reference set.

## Enabling and compatibility

Set `immutable-gc = true` under `[dfs]` (or `DFS_IMMUTABLE_GC=true`) on every TiKV
and on `cse-ctl dfs-gc` sharing the namespace. Upgrade all participants and retire
old collectors before enabling it. The v2 inventory requires matching mode;
legacy inventory endpoints remain blocked after a store uses the feature.
When status HTTP uses TLS and a nonempty `security.cert-allowed-cn`, the
`cse-ctl dfs-gc` client certificate's subject CN must be in that allowlist on
every target TiKV Store. Configure the collector's `--cacert`, `--cert` and
`--key` to trust and authenticate to those status endpoints. A missing or
disallowed CN returns HTTP 403; collection aborts the page without marking
objects. Verify access to `GET /kvengine/gc_file_refs` on every Store before
enabling scheduled GC.
Tag-based S3-compatible storage uses ordinary copy/list/read/tag operations.
GCS and Azure are rejected when this mode is requested; their retention
semantics require separate provider implementations. No
bucket versioning or new lifecycle configuration is installed by this feature.
Recovery copies stay inside existing lifecycle prefixes and use existing
removal markers. The deployment's lifecycle rules still need to cover those
prefixes recursively, as they do ordinary data objects.

Once used, persisted store capability state rejects restarting with key
resolution disabled. Heartbeats retain the namespace reader-protocol floor
through a return to 3F, so PD must still place compatible new data peers.
Old binaries and offline consumers that cannot resolve
recovery copies must not read a namespace whose canonical objects may have
expired. TiFlash/BR/archive/replication rollout compatibility remains a separate
production gate for this prototype.

## Costs and conservative limits

Fresh adoption performs server-side copies before a durable acknowledgement;
this is additional object-store latency and request/storage cost. Concurrent
copies are bounded to 16 per IO batch. All copies of a referenced logical file
are retained; this prototype does not deduplicate them. Startup re-establishes
protection and can copy the referenced baseline again. Measure this cost before
production rollout; this is not a claim of unchanged RTO or steady-state cost.
The collector also recollects complete store inventories per listing page; an
incremental inventory or a disk-backed candidate phase is not implemented.

Outgoing snapshot roots whose target remains a member but never durably
acknowledges stay pinned under the finite generation bound. A committed target
removal supplies a retirement proof; source removal alone and timeouts do not.
Historical orphan roots without a witnessed membership transition still need
a separate recovery proof. This
retains individual referenced objects rather than pausing namespace GC.

Single-object copy has the backend's size limit; multipart copy and production
resource tuning are not included. Full leaders can drive split, merge and
restore for W groups; W replays the ordered metadata and lifecycle results
without materializing user data. A temporary W leader cannot initiate them. Missing objects that have already physically
expired cannot be reconstructed from metadata; protection fails closed instead
of advancing the durable recovery boundary.
