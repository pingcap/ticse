# Config Hot Reload

`PUT /config/reload` applies the startup config file of a running `tikv-server`
or [worker](#workers) without a restart, when every changed setting can take
effect at runtime. It is meant for ConfigMap rollouts: the caller publishes a
file, then asks each Pod to apply exactly that content. Design: [#7055](https://github.com/tidbcloud/cloud-storage-engine/issues/7055).

## Request

```http
PUT /config/reload
Content-Type: application/json

{"expected_sha256": "<64 lowercase hex characters>"}
```

The digest is the SHA-256 of the exact file bytes, including comments,
whitespace, and trailing newlines. The server reads the file at the path given
by `--config` at startup; a server started without `--config` cannot reload. The
route uses the status server's certificate policy, like `POST /config`.

## Responses

| HTTP | `code` | Meaning | What to do |
|---|---|---|---|
| 200 | `reloaded` | Every changed field was applied. | Done when `applied_sha256` matches. |
| 200 | `unchanged` | The file already matches the running config. | Done when `applied_sha256` matches. |
| 400 | `invalid_request` | Malformed request or digest. | Fix the request. |
| 400 | `invalid_config` | Parse error, unknown field, or failed validation. Exception: a misspelled field in the flattened `raftstore` table is ignored, as at a cold start. | Fix the file. Nothing was applied. |
| 409 | `restart_required` | `fields` changed but cannot change at runtime. | Restart the Pod. Nothing was applied. |
| 409 | `runtime_state_uncertain` | An update failed during dispatch, recorded a change without a manager, or left the controller unable to confirm runtime state. | Restart the Pod. |
| 412 | `config_content_mismatch` | The mounted file is not the expected content yet. | Retry later. |
| 500 | `config_read_failed` | The file cannot be read. | Check the mount. |
| 500 | `apply_failed` | A manager failed; other modules may have changed. | Restart the Pod. |

Successful responses list `changed_fields` and `overridden_fields`: file
settings masked by a command-line flag or an environment variable, with the
source kind. Responses never contain config values. `applied_sha256` appears
only on success.

Known gap: lowering a nonzero `kvengine.ia.mem-cap` returns `reloaded`, but the
IA read-memory admission limit only drops after a restart.

## Rollout protocol

1. Publish the file and keep the SHA-256 of its exact bytes. Mount the ConfigMap
   as a volume that updates in place; `subPath` mounts never update.
2. For each Pod, send `PUT /config/reload` with that digest.
3. On `config_content_mismatch`, retry with exponential backoff and jitter
   until a rollout deadline; the kubelet updates mounts asynchronously.
4. Mark the Pod done only when the response is 200 and `applied_sha256`
   matches. Send one request per Pod at a time. If a response is lost, send
   the same request again: a reload of applied content returns `unchanged`.
5. On `restart_required`, `runtime_state_uncertain`, or `apply_failed`, restart
   the Pod, which then starts from the published file.
6. Before retrying, marking a Pod done, or restarting it, check that the digest
   is still the desired one. Cancel attempts superseded by a newer rollout, so
   a late response from an old attempt cannot complete or restart the wrong
   rollout. The digest identifies content; it does not order rollouts.

A file edit under a command-line or environment override has no effect, after a
reload or a restart; change the override instead.

## Interaction with `POST /config`

Use one configuration management method per Pod at a time. Both APIs remain
available. With the legacy `POST /config` API, success can mean a manager
queued an update for a worker. With ConfigMap management, the complete file
defines the desired configuration. To switch to ConfigMap management, stop
sending POST updates, publish the desired complete file, and restart the Pod
once with that file to establish its baseline. Manage subsequent changes
through the file and `PUT /config/reload`.

If the methods are mixed, reload compares the file with the controller's
snapshot, which includes earlier POST updates. Reload can revert a confirmed
runtime update. For a queued POST update, a file with the same value can
return `unchanged` even if the worker has not applied it yet or failed to apply it. Changing
that queued field through reload returns `restart_required`. A POST that
changes a module without a registered manager still records the change. Every
subsequent reload of a valid file with the expected digest then returns
`runtime_state_uncertain` until restart, even if the file matches the snapshot.

A persisting POST rewrites the file and can change its digest. Republish the
desired bytes before reloading them. Avoid POST on a read-only ConfigMap mount
because it can apply a change before the file write fails. A manager failure
during dispatch or a direct engine setting change through `POST /build_columnar`
or `POST /build_fts_index` also disables reload until restart. `PUT /log-level`
uses the config controller, so reload can restore the file's level.

## Workers

`tikv-worker` processes, including the coprocessor worker deployment
(`copr-worker`), serve the same `PUT /config/reload` contract on their HTTP
address (`addr`), with the worker's access policy: when TLS is enabled
(`security.ca-path` is set), a trusted client certificate, and a CN in
`security.cert-allowed-cn` when it is set; without TLS the route is served over
plain HTTP to any client that reaches the address. A worker
started without `--config` returns `config_read_failed`. A worker that is
shutting down answers a reload it has not started with 503 and the plain text
body `worker is draining`, and applies nothing; send the request again once
the Pod has restarted. The file is resolved
as `tikv-worker` startup resolves it: defaults, the file, the command-line
flags, the data directory canonicalization, the `DFS_*`, `CA_PATH`,
`CERT_PATH`, `KEY_PATH` and master-key environment variables, and validation.
Unlike startup, reload rejects a file with unknown fields as `invalid_config`,
so a misspelled setting is never reset to its default; this includes keys of a
`security.encryption` master key table that its `type` does not read. Like
`tikv-server` reload, it also rejects a file with a `nan` or infinite float in
any setting as `invalid_config`; startup rejects a non-finite value only
where the validation below does.
Validation rejects, at startup too, an `addr` or a nonempty `cop-addr` that is
not an IP socket address (a host name is rejected; an empty `cop-addr` disables
the gRPC server), a `dfs.zstd-compression-level` that is not an integer, `ia`
options that the IA manager rejects when IA is enabled, a zero
`native-br.restore-coarse-split-regions-factor`,
`online-snapshot-*-concurrency`, `online-snapshot-attempt-timeout`,
`restore-timeout-restore-snapshot`, `restore-timeout-fetch-wal`,
`restore-timeout-wait-flush`, `restore-timeout-pd-control` or
`restore-rate-limit.store-req-timeout`, and a non-finite
`thread-pool-size-factor`, `native-br.restore-concurrency-per-core` or
`worker-scaler` CPU or memory size, so such a file is `invalid_config` rather
than `restart_required`. WRU reporting is compared by its effective
value, the deprecated top-level `report-wru` if set (by the file or
`--report-wru`), otherwise `[load-data] report-wru`, and reported as
`load-data.report-wru`; a masked edit, or moving the value between the two
fields, is `unchanged`.

An explicit `[schema-manager] dir = ""` now means a new temporary directory,
like an omitted `dir`, because a serialized default config writes it. Before,
it read and wrote the schema files in the working directory; such a deployment
must set `dir = "."` before upgrading.

Settings applied at runtime:

| Setting | Consumer | Typical use |
|---|---|---|
| `black-list.remote-cop`, `black-list.analyze`, `black-list.checksum` | Every new HTTP, batch, and gRPC remote coprocessor request | Stop offload for one keyspace (copr-worker: DAG; tikv-worker: analyze, checksum). |
| `native-br.restore-rate-limit.*` | The global restore rate limiter at once; new restore tasks | Throttle restores (tikv-worker). |
| `native-br.restore-task-ttl` | The next restore task cleanup | |
| `native-br.restore-timeout-*`, `restore-snapshot-concurrency`, `restore-max-retry`, `restore-coarse-split-regions-factor`, `restore-store-concurrency`, `restore-tolerate-err`, `restore-strict-tolerate`, `lower-memory`, `online-snapshot-*` | Restore tasks started afterwards; running tasks keep their settings | |

Every other change returns `restart_required`, because its consumer is built at
startup. Among them: `addr` and `cop-addr` (bound listeners and the compaction
URL registered with stores), `thread-pool-size-factor` (runtime threads),
`cop-block-cache-size`, `memory-upper-threshold` and `ia` (caches and memory
limiters), the `*-limiter` sections (admission semaphores), `log-level` and
`log-file` (the logger), `security` and `dfs` (clients and the master key),
and the native BR backup settings, `instant-backup-timeout`,
`restore-concurrency-per-core`, `restore-object-cache-capacity` and
`restore-cache-for-decompressed-wal-chunks` (the backup worker, the restore
concurrency limit, and the object cache).

The worker also rereads the file every minute and applies it when it changes
only the live `native-br` settings above. The reread uses the same resolution
and lock as reload: it never applies a file that changes any other setting, or
part of such a file, so a file rejected with `restart_required` stays
unapplied until a restart.

Before this endpoint existed, the reread passed the whole `native-br` section
of any parsable file to the BR manager and ignored every other change. When
upgrading, publish native BR changes as follows:

- Only live `native-br` settings: applied by the reread, as before.
- Live `native-br` settings with a black list change: send `PUT
  /config/reload`; the reread skips the file.
- `native-br` settings with any restart-only setting: publish the live
  settings in a separate file first, or restart. This includes
  `instant-backup-timeout` and `restore-cache-for-decompressed-wal-chunks`,
  which the old reread partially applied (new lightweight backup retries and
  new restores) and which now need a restart even alone.
- A file with unknown fields, a `nan` or infinite float, or an invalid value:
  fix it; the reread skips it.

Because the reread can apply native BR changes first, a later reload of that
file returns `unchanged`. The `tikv-worker` binary exits on a panic, so a panic
while applying a reload usually ends the process, and the client sees a closed
connection instead of a response; treat it like a lost response and retry once
the Pod has restarted. Only where a panic does not end the process, for example
in tests, does the worker return `runtime_state_uncertain` from then on;
restart it.
