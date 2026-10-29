# EXTRA_CF Transaction-Status Key Encoding

Transaction-status reads and writes use one encoding:
`raw_key + BigEndian(!start_ts)` (TiKV-style `encode_u64_desc`).
For a given raw key, records sort by descending start timestamp.

`kvengine::encode_extra_txn_status_key` is the shared encoder. Point lookups
perform one lookup with this encoding and return no record on a miss.
There is no fallback to the historical reverse-bits encoding.

This requires transaction-status records needed by active transactions to use
the descending encoding. Historical reverse-bits records are not migrated by
this code, and backups containing such records do not regain point-read
compatibility when restored.
