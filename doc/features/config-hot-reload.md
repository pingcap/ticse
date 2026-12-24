# Config Hot Reload

`PUT /config/reload` applies the startup config file of a running `tikv-server`
without a restart, when every changed setting can take effect at runtime. It is
meant for ConfigMap rollouts: the caller publishes a file, then asks each Pod to
apply exactly that content. Design: [#7055](https://github.com/tidbcloud/cloud-storage-engine/issues/7055).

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
| 409 | `restart_required` | `fields` changed but reload cannot fully apply them. | Restart the Pod. Nothing was applied. |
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

Changing `raftstore.pd-store-heartbeat-tick-interval` through reload returns
`restart_required`, because some of its consumers read it only at startup. POST
still changes it at runtime: heartbeats follow the new interval, but heartbeat
delay detection, store statistics collection, and the store write throttling
rate keep the startup interval until a restart. After such a POST, reload
returns `unchanged` if the whole resolved file matches the live config, although
these consumers still use the startup interval. A file with a different interval
returns `restart_required`. POST records whole milliseconds, so after a POST of
`1500us` the live value is `1ms`, and a file with `1500us` is different.

A persisting POST rewrites the file and can change its digest. Republish the
desired bytes before reloading them. Avoid POST on a read-only ConfigMap mount
because it can apply a change before the file write fails. A manager failure
during dispatch or a direct engine setting change through `POST /build_columnar`
or `POST /build_fts_index` also disables reload until restart. `PUT /log-level`
uses the config controller, so reload can restore the file's level.
