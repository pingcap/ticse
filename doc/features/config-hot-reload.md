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
| 400 | `invalid_config` | Parse error, unknown field, or failed validation. | Fix the file. Nothing was applied. |
| 409 | `restart_required` | `fields` changed but cannot change at runtime. | Restart the Pod. Nothing was applied. |
| 409 | `runtime_state_uncertain` | An earlier update failed, or a setting changed outside the config controller. | Restart the Pod. |
| 412 | `config_content_mismatch` | The mounted file is not the expected content yet. | Retry later. |
| 500 | `config_read_failed` | The file cannot be read. | Check the mount. |
| 500 | `apply_failed` | A manager failed; other modules may have changed. | Restart the Pod. |

Successful responses list `changed_fields` and `overridden_fields`: file
settings masked by a command-line flag or an environment variable, with the
source kind. Responses never contain config values. `applied_sha256` appears
only on success.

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

Reload compares the file with the running config, including earlier
`POST /config` changes, so a reload of the same file reverts them. A persisting
`POST /config` also rewrites the file, so its digest changes; republish the
desired bytes to revert it. Do not use `POST /config` with a read-only ConfigMap
mount: it can apply the change and then fail to write the file. A
`POST /config` change to a setting without a confirmed runtime update (one
without a config manager, or one a manager only queues) is still recorded, so a
reload that reverts it returns `restart_required`. A `POST /config` that fails
while applying disables reload until a restart: from then on every reload that
reads a file with the expected digest returns `runtime_state_uncertain`. So
does a change through
`POST /build_columnar` or `POST /build_fts_index`, which switch restart-only
engine settings directly. `PUT /log-level` goes through the config controller,
so a reload restores the file's level.
