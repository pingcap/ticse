[pd]
report-store-size-with-keyspace-name = true

[raftstore]
pd-heartbeat-tick-interval = "2s"
pd-store-heartbeat-tick-interval = "2s"
update-gc-safe-point-interval = "2s"
skip-storage-size-metrics-threshold = "__GC_METRICS_THRESHOLD__"

[storage]
reserve-space = 0
api-version = 2
enable-ttl = true

[ia]
enabled = true

[gc]
enable-safe-point-v2 = true

[rocksdb.defaultcf]
write-buffer-size = "1MiB"
max-write-buffer-number = 2

[rocksdb.writecf]
write-buffer-size = "1MiB"
max-write-buffer-number = 2
