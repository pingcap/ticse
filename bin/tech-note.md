# Validate remote worker cluster identity

## Problem statement

TiKV sends two correctness-sensitive HTTP workloads to `tikv-worker` without
verifying that the selected endpoint belongs to the same PD cluster:

- remote coprocessor requests sent to `/coprocessor` can return query results;
- remote compaction requests sent to `/compact` can return a `ChangeSet` that
  is later proposed through Raft.

The configured URL can name a Kubernetes Service. If that Service selects a
worker from another cluster, a successful HTTP exchange is currently accepted
based only on reachability and payload decoding. TLS, when configured, secures
the transport but does not by itself express the expected TiKV cluster at this
application boundary.

## Existing architecture and control flow

### Authoritative identity

Both processes already obtain the PD cluster ID during startup:

- `components/cloud_server/src/tikv_server.rs` reads it from PD and stores it in
  `server.cluster_id` before constructing the coprocessor endpoint and
  kvengine.
- `components/cloud_worker/src/lib.rs` reads it from PD and stores it in
  `server::Context.cluster_id`.

The PD cluster ID is therefore the existing, common, authoritative identity.
No additional configuration or persisted identity source is necessary.

### Remote coprocessor

`src/coprocessor/remote_dispatcher.rs::remote_request` builds the HTTP request,
and `components/cloud_worker/src/server.rs::handle_coprocessor` dispatches it.
The worker decodes the embedded coprocessor protobuf only after reading the
body, then constructs a snapshot and executes the request.

Although the embedded `kvrpcpb::Context` has a cluster-ID field, it originates
at the external request boundary and is not the right source of truth for the
TiKV process identity. The remote dispatcher should use the cluster ID TiKV
learned from PD at startup.

Remote coprocessor HTTP status failures are not eligible for local fallback;
only transport failures are. An identity failure can therefore fail closed
without accidentally executing or trusting a response from the selected
worker.

### Remote compaction

`components/kvengine/src/compaction.rs::CompactionClient::remote_compact`
serializes `CompactionRequest` to JSON and posts it to `/compact`.
`components/cloud_worker/src/server.rs::handle_compaction` parses the request,
then performs admission control and compaction. A successful response is
decoded as a protobuf `ChangeSet` and returned through the normal deterministic
Raft proposal path.

The compaction protocol already checks `compactor_version`, but that proves
format compatibility rather than cluster identity. Adding identity to
`CompactionRequest` would mix a transport routing concern into the persisted
compaction data model and its compatibility/version rules. An HTTP header is a
more localized boundary.

Dynamic compactor registration is initiated by a worker connected to PD and is
safer than a static URL, but the store still does not verify the endpoint on
each request. Static `dfs.remote-compactor-addr` has no equivalent indirect
association. Both paths should use the same validation.

## Proposed approach

Introduce one shared HTTP header contract in `tikv_util::http`:

```text
x-tikv-cluster-id: <decimal PD cluster ID>
```

For both remote APIs:

1. TiKV attaches its startup PD cluster ID to every request.
2. `tikv-worker` validates a request header when it is present before parsing
   the request body or acquiring expensive-work permits. A missing header is
   accepted as an unverified request from an old TiKV.
3. The worker attaches its own cluster ID to every response from these two
   handlers, including errors.
4. TiKV validates a response header when it is present before accepting either
   the response status or body. A missing header is accepted as an unverified
   response from an old worker. A malformed or mismatched identity is an
   actionable error and the payload is never decoded or applied.

The shared helper should expose both strict validation and
validation-if-present. The latter returns whether the identity was present and
verified, allowing all HTTP paths to use one compatibility rule while each
caller retains control of its native error type and retry semantics.

### Rolling-upgrade behavior

A rolling upgrade can leave old and new TiKV and worker processes talking to
each other for days. Requiring the new header immediately on either side would
break both mixed-version directions: an old TiKV does not send it, and an old
worker does not return it.

The compatibility rule is therefore:

- Missing header: accept as an unverified legacy peer.
- Present, malformed header: reject as a protocol error.
- Present, well-formed but mismatched header: reject as an identity mismatch.
- Present, matching header: continue with a verified peer.

| TiKV | Worker | Behavior |
| --- | --- | --- |
| Old | Old | Existing protocol; no identity validation |
| Old | New | The worker accepts the missing request header and returns a header that the old TiKV ignores |
| New | Old | The worker ignores the request header and the TiKV accepts the missing response header |
| New | New | Both request and response identities are present and strictly validated |

This keeps remote coprocessor and remote compaction available regardless of
upgrade order. Once all processes are upgraded, every normal exchange carries
the header and cross-cluster routing is rejected in both directions without a
coordinated feature switch.

The tradeoff is explicit: a peer that continues to omit the header remains
indistinguishable from a legitimate old peer, including after the rollout.
Removing that compatibility path safely would require an explicit strict-mode
configuration and a second controlled rollout after operators verify that no
old peers remain. Strict mode can be added separately if a deployment requires
fail-closed handling of missing identities; it should not make the first
protocol rollout disruptive.

### Data plumbing

- Add the startup cluster ID to `coprocessor::Endpoint` and
  `RemoteContextCore`; pass it from the existing server config.
- Add the startup cluster ID to `kvengine::Options` and
  `CompactionClient`; populate the option while cloud_server constructs
  kvengine.
- Keep defaults at `0` for isolated unit-test and embedded-engine construction.
  A production cloud_server rejects PD cluster ID `0` during startup, so the
  wire value is nonzero in deployed use.

### Failure behavior

- Worker-side missing identity is accepted for old-TiKV compatibility.
- Caller-side missing response identity is accepted for old-worker
  compatibility.
- Worker-side malformed identity returns `400 Bad Request`.
- Worker-side mismatch returns `403 Forbidden` and reports expected and actual
  cluster IDs.
- Caller-side malformed or mismatched response identity is treated as a
  non-successful remote operation. Remote coprocessor fails closed. Remote
  compaction follows its existing retry/fallback policy, which may safely run
  the compaction locally but cannot accept the foreign `ChangeSet`.

These responses should remain explicit in logs/errors so a Service selector or
deployment wiring error can be diagnosed directly.

## Why this scope

The reports also mention resource-pool identity, worker instance identity,
role, authorization, and build compatibility. The current worker architecture
does not define authoritative resource-pool, instance, or role configuration:
one `tikv-worker` binary serves both endpoints and is intentionally usable by
multiple keyspaces. Adding ad-hoc labels would create optional, potentially
inconsistent sources of truth.

This change therefore addresses the concrete cross-cluster correctness gap
using identity already owned by the architecture. Existing TLS/security-manager
configuration remains responsible for peer authentication, confidentiality,
and protection against malicious header spoofing. Existing protobuf and
`compactor_version` checks remain responsible for protocol/build
compatibility. If deployments later define an authoritative worker-pool ID,
the same request/response validation pattern can be extended with that ID.

## Compatibility and side effects

- New peers always emit the identity header, but accept an absent header from
  old peers. This makes either one-sided upgrade order compatible and preserves
  remote coprocessor and remote compaction during a multi-day mixed-version
  window.
- A header that is present is always validated. A malformed or mismatched value
  cannot opt into legacy behavior by failing validation.
- Missing-header compatibility necessarily leaves a residual correctness gap
  for genuinely stale or non-upgraded endpoints. Full enforcement of header
  presence requires a later strict-mode rollout.
- No request protobuf, compaction JSON schema, `ChangeSet`, or persisted engine
  metadata changes.
- Header parsing is constant-sized and happens before body decoding/heavy work;
  the hot-path overhead is negligible.
- Online changes to remote worker URLs continue to work because identity is
  attached per request, not cached per URL or connection.
- Load data, native BR, write-SST, CDC, metrics, and debugging endpoints are
  outside this change. Several already carry their own cluster IDs, and a
  blanket server-wide requirement would break public/operational endpoints.

## Validation plan

- Unit-test strict shared header parsing for valid, missing, malformed, and
  mismatched values.
- Unit-test compatibility-aware validation so a missing header is accepted as
  legacy while malformed and mismatched values are rejected.
- Unit-test worker request validation and response stamping for both success
  and identity failures without starting expensive compaction/coprocessor work.
- Unit-test TiKV remote coprocessor response validation so missing identities
  are accepted for compatibility and foreign identities are rejected before
  protobuf decoding.
- Unit-test kvengine remote compaction response validation so missing
  identities are accepted for compatibility and a foreign `ChangeSet` cannot
  be accepted.
- Run the focused affected crate tests, then `make format` and `make clippy` as
  required by repository policy.
