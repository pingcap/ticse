# COP response hold test

Set two `server` configuration values to delay completed coprocessor responses
for one keyspace. The response and the request's coprocessor memory-quota
reservation remain alive during the delay. Other keyspaces are not delayed.

For the default keyspace, configure:

```toml
[server]
coprocessor-response-hold-keyspace-id = 0
coprocessor-response-hold-ms = 60000
```

Set the keyspace ID to the target keyspace and the delay to the desired hold
time in milliseconds. The settings are startup-only.

Build and start TiKV normally with this configuration:

```bash
make release
./target/release/tikv-server --config tikv.toml
```

Send concurrent coprocessor requests to the default keyspace while observing
`tikv_coprocessor_memory_quota{type="in_use"}`, allocator statistics, and
process RSS. Completed responses stay in flight for the configured delay, so
the workload should continue issuing requests during that interval. The quota
metric reports the request reservation, not the exact retained response size.

Use large result sets and tune the delay and request concurrency to control the
memory increase. These startup-only settings are disabled by default; restart
TiKV with the keyspace ID unset and the delay set to zero after the test. Use an
isolated test cluster because held requests continue to occupy COP quota and
read-pool capacity.
