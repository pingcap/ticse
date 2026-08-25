# RocksDB SST fixtures

These files were produced by the repository's previously locked RocksDB 8.10.2
(`tikv/rocksdb` commit `088f0140`) through `SstFileWriter`. They cover the
block-based table variants reachable from TiKV's Backup gRPC SST writer:

- block-based format versions 0 through 5;
- no checksum, CRC32c, xxHash32, xxHash64, and XXH3;
- no compression, Snappy, LZ4, and Zstd; and
- full Bloom filter metadata.

Every file contains 100 ordered value entries. The Rust reader tests use these
files as golden compatibility inputs, so running the tests does not build or
link RocksDB.
