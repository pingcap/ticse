// Copyright 2019 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2022 PingCAP, Inc.

use std::{
    fmt::Display,
    io::{Cursor, Read},
};

use encryption::{EncrypterReader, Iv};
use engine_traits::{CF_DEFAULT, CF_WRITE, CfName, SstCompressionType};
use external_storage_export::{ExternalStorage, UnpinReader};
use file_system::Sha256Reader;
use futures_util::io::AllowStdIo;
use kvproto::{
    brpb::{CipherInfo, File},
    metapb::Region,
};
use legacy_sst::{CompressionType, Options, Writer as LegacySstWriter};
use tikv::{coprocessor::checksum_crc64_xor, storage::txn::TxnEntry};
use tikv_util::{
    self, box_err,
    time::{Instant, Limiter},
};
use txn_types::{Write, WriteType, is_short_value};

use crate::{Error, Result, backup_file_name, metrics::*};

#[derive(Debug, Clone, Copy)]
/// CfNameWrap wraps the CfName type.
/// For removing the 'static lifetime bound in the async function, which doesn't
/// compile due to 'captures lifetime that does not appear in bounds', see https://github.com/rust-lang/rust/issues/63033
/// FIXME: remove this.
pub struct CfNameWrap(pub &'static str);

impl Display for CfNameWrap {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.fmt(f)
    }
}

impl From<CfName> for CfNameWrap {
    fn from(f: CfName) -> Self {
        Self(f)
    }
}

impl From<CfNameWrap> for CfName {
    fn from(w: CfNameWrap) -> CfName {
        w.0
    }
}

struct Writer {
    writer: LegacySstWriter,
    total_kvs: u64,
    total_bytes: u64,
    checksum: u64,
    digest: crc64fast::Digest,
}

impl Writer {
    fn new(writer: LegacySstWriter) -> Self {
        Writer {
            writer,
            total_kvs: 0,
            total_bytes: 0,
            checksum: 0,
            digest: crc64fast::Digest::new(),
        }
    }

    fn write(&mut self, key: &[u8], value: &[u8]) -> Result<()> {
        // HACK: The actual key stored in TiKV is called
        // data_key and always prefix a `z`. But iterator strips
        // it, we need to add the prefix manually.
        let data_key_write = keys::data_key(key);
        self.writer.put(&data_key_write, value)?;
        Ok(())
    }

    fn update_with(&mut self, entry: TxnEntry, need_checksum: bool) -> Result<()> {
        self.total_kvs += 1;
        if need_checksum {
            let (k, v) = entry
                .into_kvpair()
                .map_err(|err| Error::Other(box_err!("Decode error: {:?}", err)))?;
            self.total_bytes += (k.len() + v.len()) as u64;
            self.checksum = checksum_crc64_xor(self.checksum, self.digest.clone(), &k, &v);
        }
        Ok(())
    }

    // FIXME: we cannot get sst_info in [save_and_build_file], which may cause the
    // !Send type [RocksEnternalSstFileInfo] sent between threads.
    fn finish_read(writer: LegacySstWriter) -> Result<(u64, impl Read)> {
        let bytes = writer.finish()?.bytes;
        Ok((bytes.len() as u64, Cursor::new(bytes)))
    }

    async fn save_and_build_file(
        self,
        name: &str,
        cf: CfNameWrap,
        limiter: Limiter,
        storage: &dyn ExternalStorage,
        cipher: &CipherInfo,
    ) -> Result<File> {
        let (size, sst_reader) = Self::finish_read(self.writer)?;
        BACKUP_RANGE_SIZE_HISTOGRAM_VEC
            .with_label_values(&[cf.into()])
            .observe(size as f64);
        BACKUP_SCAN_KV_SIZE
            .with_label_values(&[cf.into()])
            .inc_by(self.total_bytes);
        BACKUP_SCAN_KV_COUNT
            .with_label_values(&[cf.into()])
            .inc_by(self.total_kvs);
        let file_name = format!("{}_{}.sst", name, cf);
        let iv = Iv::new_ctr();
        let encrypter_reader =
            EncrypterReader::new(sst_reader, cipher.cipher_type, &cipher.cipher_key, iv)
                .map_err(|e| Error::Other(box_err!("new EncrypterReader error: {:?}", e)))?;

        let (reader, hasher) = Sha256Reader::new(encrypter_reader)
            .map_err(|e| Error::Other(box_err!("Sha256 error: {:?}", e)))?;
        storage
            .write(
                &file_name,
                // AllowStdIo here only introduces the Sha256 reader and an in-memory sst reader.
                UnpinReader(Box::new(limiter.limit(AllowStdIo::new(reader)))),
                size,
            )
            .await?;
        let sha256 = hasher
            .lock()
            .unwrap()
            .finish()
            .map(|digest| digest.to_vec())
            .map_err(|e| Error::Other(box_err!("Sha256 error: {:?}", e)))?;

        let mut file = File::default();
        file.set_name(file_name);
        file.set_sha256(sha256);
        file.set_crc64xor(self.checksum);
        file.set_total_kvs(self.total_kvs);
        file.set_total_bytes(self.total_bytes);
        file.set_cf(cf.0.to_owned());
        file.set_size(size);
        file.set_cipher_iv(iv.as_slice().to_vec());
        Ok(file)
    }

    fn is_empty(&self) -> bool {
        self.total_kvs == 0
    }
}

pub struct BackupWriterBuilder {
    store_id: u64,
    limiter: Limiter,
    region: Region,
    compression_type: Option<SstCompressionType>,
    compression_level: i32,
    sst_max_size: u64,
    cipher: CipherInfo,
}

impl BackupWriterBuilder {
    pub fn new(
        store_id: u64,
        limiter: Limiter,
        region: Region,
        compression_type: Option<SstCompressionType>,
        compression_level: i32,
        sst_max_size: u64,
        cipher: CipherInfo,
    ) -> BackupWriterBuilder {
        Self {
            store_id,
            limiter,
            region,
            compression_type,
            compression_level,
            sst_max_size,
            cipher,
        }
    }

    pub fn build(&self, start_key: Vec<u8>, storage_name: &str) -> Result<BackupWriter> {
        let key = file_system::sha256(&start_key).ok().map(hex::encode);
        let store_id = self.store_id;
        let name = backup_file_name(store_id, &self.region, key, storage_name);
        BackupWriter::new(
            &name,
            self.compression_type,
            self.compression_level,
            self.limiter.clone(),
            self.sst_max_size,
            self.cipher.clone(),
        )
    }
}

/// A writer writes txn entries into SST files.
pub struct BackupWriter {
    name: String,
    default: Writer,
    write: Writer,
    limiter: Limiter,
    sst_max_size: u64,
    cipher: CipherInfo,
}

impl BackupWriter {
    /// Create a new BackupWriter.
    pub fn new(
        name: &str,
        compression_type: Option<SstCompressionType>,
        compression_level: i32,
        limiter: Limiter,
        sst_max_size: u64,
        cipher: CipherInfo,
    ) -> Result<BackupWriter> {
        let options = Options {
            compression: to_legacy_compression_type(compression_type),
            compression_level,
            ..Options::default()
        };
        let default = LegacySstWriter::new(options.clone())?;
        let write = LegacySstWriter::new(options)?;
        let name = name.to_owned();
        Ok(BackupWriter {
            name,
            default: Writer::new(default),
            write: Writer::new(write),
            limiter,
            sst_max_size,
            cipher,
        })
    }

    /// Write entries to buffered SST files.
    pub fn write<I>(&mut self, entries: I, need_checksum: bool) -> Result<()>
    where
        I: Iterator<Item = TxnEntry>,
    {
        for e in entries {
            let mut value_in_default = false;
            match &e {
                TxnEntry::Commit {
                    key,
                    start_ts,
                    commit_ts,
                    value,
                    ..
                } => {
                    // Encode legacy CF records only at the SST output boundary.
                    let write_type = if value.is_empty() {
                        WriteType::Delete
                    } else {
                        WriteType::Put
                    };
                    let write = Write::new(write_type, *start_ts, None);
                    let mut write = write.as_ref();
                    if is_short_value(value) {
                        write.short_value = Some(value);
                    } else {
                        let default_key = key.clone().append_ts(*start_ts);
                        self.default.write(default_key.as_encoded(), value)?;
                        value_in_default = true;
                    }
                    let write_key = key.clone().append_ts(*commit_ts);
                    self.write
                        .write(write_key.as_encoded(), &write.to_bytes())?;
                }
                TxnEntry::Prewrite { .. } => {
                    return Err(Error::Other("prewrite is not supported".into()));
                }
            }
            if value_in_default {
                self.default.update_with(e, need_checksum)?;
            } else {
                self.write.update_with(e, need_checksum)?;
            }
        }
        Ok(())
    }

    /// Save buffered SST files to the given external storage.
    pub async fn save(self, storage: &dyn ExternalStorage) -> Result<Vec<File>> {
        let start = Instant::now();
        let mut files = Vec::with_capacity(2);
        let write_written = !self.write.is_empty() || !self.default.is_empty();
        if !self.default.is_empty() {
            // Save default cf contents.
            let default = self
                .default
                .save_and_build_file(
                    &self.name,
                    CF_DEFAULT.into(),
                    self.limiter.clone(),
                    storage,
                    &self.cipher,
                )
                .await?;
            files.push(default);
        }
        if write_written {
            // Save write cf contents.
            let write = self
                .write
                .save_and_build_file(
                    &self.name,
                    CF_WRITE.into(),
                    self.limiter.clone(),
                    storage,
                    &self.cipher,
                )
                .await?;
            files.push(write);
        }
        BACKUP_RANGE_HISTOGRAM_VEC
            .with_label_values(&["save"])
            .observe(start.saturating_elapsed().as_secs_f64());
        Ok(files)
    }

    pub fn need_split_keys(&self) -> bool {
        self.default.total_bytes + self.write.total_bytes >= self.sst_max_size
    }

    pub fn need_flush_keys(&self) -> bool {
        self.default.total_bytes + self.write.total_bytes > 0
    }
}

fn to_legacy_compression_type(compression: Option<SstCompressionType>) -> CompressionType {
    match compression {
        None | Some(SstCompressionType::Lz4) => CompressionType::Lz4,
        Some(SstCompressionType::Snappy) => CompressionType::Snappy,
        Some(SstCompressionType::Zstd) => CompressionType::Zstd,
    }
}

#[cfg(test)]
mod tests {
    use std::{collections::BTreeMap, path::Path};

    use kvproto::encryptionpb;
    use tempfile::TempDir;
    use tikv_util::store::new_peer;
    use txn_types::{Key, OldValue};

    use super::*;

    type CfKvs<'a> = (engine_traits::CfName, &'a [(&'a [u8], &'a [u8])]);

    fn check_sst(ssts: &[(engine_traits::CfName, &Path)], kvs: &[CfKvs<'_>]) {
        for (cf, sst) in ssts {
            let kv = kvs
                .iter()
                .find(|(expected_cf, _)| expected_cf == cf)
                .unwrap()
                .1;
            let reader = legacy_sst::Reader::open(sst).unwrap();
            reader.verify_checksum().unwrap();
            let mut iter = reader.iter();
            let mut map = BTreeMap::new();
            if iter.seek_to_first().unwrap() {
                loop {
                    map.insert(iter.key().to_owned(), iter.value().to_owned());
                    if !iter.next().unwrap() {
                        break;
                    }
                }
            }
            assert_eq!(map.len(), kv.len(), "{} {:?} {:?}", cf, map, kv);
            for &(k, v) in kv {
                assert_eq!(v, map.get(k).unwrap().as_slice());
            }
        }
    }

    #[tokio::test]
    async fn test_writer() {
        let temp = TempDir::new().unwrap();
        let backend = external_storage_export::make_local_backend(temp.path());
        let storage =
            external_storage_export::create_storage(&backend, Default::default()).unwrap();

        // Test empty file.
        let mut r = kvproto::metapb::Region::default();
        r.set_id(1);
        r.mut_peers().push(new_peer(1, 1));
        let mut writer = BackupWriter::new(
            "foo",
            None,
            0,
            Limiter::new(f64::INFINITY),
            144 * 1024 * 1024,
            {
                let mut ci = CipherInfo::default();
                ci.set_cipher_type(encryptionpb::EncryptionMethod::Plaintext);
                ci
            },
        )
        .unwrap();
        writer.write(vec![].into_iter(), false).unwrap();
        assert!(writer.save(&storage).await.unwrap().is_empty());

        let key_a = Key::from_raw(b"a\0");
        let key_b = Key::from_raw(b"b");
        let short_write = Write::new(WriteType::Put, 10.into(), Some(b"a".to_vec()))
            .as_ref()
            .to_bytes();
        let long_write = Write::new(WriteType::Put, 10.into(), None)
            .as_ref()
            .to_bytes();
        let delete_write = Write::new(WriteType::Delete, 11.into(), Some(vec![]))
            .as_ref()
            .to_bytes();
        let long_value = vec![b'a'; txn_types::SHORT_VALUE_MAX_LEN + 1];
        let write_key_a = keys::data_key(key_a.clone().append_ts(20.into()).as_encoded());
        let write_key_b = keys::data_key(key_b.clone().append_ts(21.into()).as_encoded());
        let default_key_a = keys::data_key(key_a.clone().append_ts(10.into()).as_encoded());

        // Test write only txn.
        let mut writer = BackupWriter::new(
            "foo1",
            None,
            0,
            Limiter::new(f64::INFINITY),
            144 * 1024 * 1024,
            {
                let mut ci = CipherInfo::default();
                ci.set_cipher_type(encryptionpb::EncryptionMethod::Plaintext);
                ci
            },
        )
        .unwrap();
        writer
            .write(
                vec![TxnEntry::Commit {
                    key: key_a.clone(),
                    start_ts: 10.into(),
                    commit_ts: 20.into(),
                    value: b"a".to_vec(),
                    old_value: OldValue::None,
                }]
                .into_iter(),
                true,
            )
            .unwrap();
        let files = writer.save(&storage).await.unwrap();
        assert_eq!(files.len(), 1);
        assert_eq!(files[0].get_total_kvs(), 1);
        assert_eq!(files[0].get_total_bytes(), 3);
        assert_eq!(
            files[0].get_crc64xor(),
            checksum_crc64_xor(0, crc64fast::Digest::new(), b"a\0", b"a")
        );
        check_sst(
            &[(
                engine_traits::CF_WRITE,
                &temp.path().join(files[0].get_name()),
            )],
            &[(engine_traits::CF_WRITE, &[(&write_key_a, &short_write)])],
        );

        // Test write and default.
        let mut writer = BackupWriter::new(
            "foo2",
            None,
            0,
            Limiter::new(f64::INFINITY),
            144 * 1024 * 1024,
            {
                let mut ci = CipherInfo::default();
                ci.set_cipher_type(encryptionpb::EncryptionMethod::Plaintext);
                ci
            },
        )
        .unwrap();
        writer
            .write(
                vec![
                    TxnEntry::Commit {
                        key: key_a,
                        start_ts: 10.into(),
                        commit_ts: 20.into(),
                        value: long_value.clone(),
                        old_value: OldValue::None,
                    },
                    TxnEntry::Commit {
                        key: key_b,
                        start_ts: 11.into(),
                        commit_ts: 21.into(),
                        value: vec![],
                        old_value: OldValue::None,
                    },
                ]
                .into_iter(),
                true,
            )
            .unwrap();
        let files = writer.save(&storage).await.unwrap();
        assert_eq!(files.len(), 2);
        assert_eq!(files.iter().map(|f| f.get_total_kvs()).sum::<u64>(), 2);
        assert_eq!(
            files.iter().map(|f| f.get_total_bytes()).sum::<u64>(),
            (long_value.len() + 3) as u64
        );
        let expected_checksum = checksum_crc64_xor(
            checksum_crc64_xor(0, crc64fast::Digest::new(), b"a\0", &long_value),
            crc64fast::Digest::new(),
            b"b",
            b"",
        );
        assert_eq!(
            files.iter().fold(0, |sum, f| sum ^ f.get_crc64xor()),
            expected_checksum
        );
        check_sst(
            &[
                (
                    engine_traits::CF_DEFAULT,
                    &temp.path().join(files[0].get_name()),
                ),
                (
                    engine_traits::CF_WRITE,
                    &temp.path().join(files[1].get_name()),
                ),
            ],
            &[
                (engine_traits::CF_DEFAULT, &[(&default_key_a, &long_value)]),
                (
                    engine_traits::CF_WRITE,
                    &[(&write_key_a, &long_write), (&write_key_b, &delete_write)],
                ),
            ],
        );

        // Check legacy output on both sides of the short-value boundary.
        for len in [
            0,
            128,
            txn_types::SHORT_VALUE_MAX_LEN - 1,
            txn_types::SHORT_VALUE_MAX_LEN,
            txn_types::SHORT_VALUE_MAX_LEN + 1,
            65536,
        ] {
            let key = Key::from_raw(b"boundary\0");
            let value = vec![b'v'; len];
            let mut writer = BackupWriter::new(
                &format!("boundary-{len}"),
                None,
                0,
                Limiter::new(f64::INFINITY),
                144 * 1024 * 1024,
                {
                    let mut ci = CipherInfo::default();
                    ci.set_cipher_type(encryptionpb::EncryptionMethod::Plaintext);
                    ci
                },
            )
            .unwrap();
            writer
                .write(
                    vec![TxnEntry::Commit {
                        key: key.clone(),
                        start_ts: 128.into(),
                        commit_ts: txn_types::TimeStamp::max(),
                        value: value.clone(),
                        old_value: OldValue::None,
                    }]
                    .into_iter(),
                    true,
                )
                .unwrap();
            let files = writer.save(&storage).await.unwrap();
            let inline = len <= txn_types::SHORT_VALUE_MAX_LEN;
            assert_eq!(files.len(), if inline { 1 } else { 2 });
            assert_eq!(files.iter().map(|f| f.get_total_kvs()).sum::<u64>(), 1);
            assert_eq!(
                files.iter().map(|f| f.get_total_bytes()).sum::<u64>(),
                (b"boundary\0".len() + len) as u64
            );
            assert_eq!(
                files.iter().fold(0, |sum, f| sum ^ f.get_crc64xor()),
                checksum_crc64_xor(0, crc64fast::Digest::new(), b"boundary\0", &value)
            );

            let write_key = keys::data_key(
                key.clone()
                    .append_ts(txn_types::TimeStamp::max())
                    .as_encoded(),
            );
            let default_key = keys::data_key(key.append_ts(128.into()).as_encoded());
            let write = Write::new(
                if len == 0 {
                    WriteType::Delete
                } else {
                    WriteType::Put
                },
                128.into(),
                if inline { Some(value.clone()) } else { None },
            )
            .as_ref()
            .to_bytes();
            let write_path = temp.path().join(files.last().unwrap().get_name());
            if inline {
                check_sst(
                    &[(CF_WRITE, &write_path)],
                    &[(CF_WRITE, &[(&write_key, &write)])],
                );
            } else {
                let default_path = temp.path().join(files[0].get_name());
                check_sst(
                    &[(CF_DEFAULT, &default_path), (CF_WRITE, &write_path)],
                    &[
                        (CF_DEFAULT, &[(&default_key, &value)]),
                        (CF_WRITE, &[(&write_key, &write)]),
                    ],
                );
            }
        }
    }
}
