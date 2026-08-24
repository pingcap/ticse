// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

use std::{fs, io::Read, sync::Arc};

use bytes::Bytes;
use encryption::{EncrypterReader, Iv};
use engine_traits::{CF_DEFAULT, CF_WRITE};
use kvengine::{
    BuiltCseSst, EncryptionState, UserMeta,
    table::{
        self,
        file::InMemFile,
        sstable::{BlockCache, SsTable},
    },
};
use kvproto::{
    brpb::CipherInfo,
    encryptionpb::EncryptionMethod,
    import_sstpb::{DownloadRequestType, RewriteRule, SstMeta},
    kvrpcpb::ApiVersion,
};
use legacy_sst::{Options, Writer};
use sst_importer::{SstImporter, sst_meta_to_path};
use tempfile::TempDir;
use txn_types::{Key, TimeStamp, Write, WriteType};

use super::{
    LegacySourceContext, LegacySstDownloadInput, LegacySstDownloadPlan, RewrittenLegacySsts,
};

const SOURCE_RAW_PREFIX: &[u8] = b"source00";
const TARGET_RAW_PREFIX: &[u8] = b"target00";

pub struct LegacySstFixture {
    _dir: TempDir,
    pub importer: Arc<SstImporter>,
}

pub struct ExternalLegacySstFixture {
    import_dir: TempDir,
    source_dir: TempDir,
    pub importer: Arc<SstImporter>,
}

#[derive(Debug, PartialEq, Eq)]
pub struct ExpectedRow {
    pub key: Vec<u8>,
    pub value: Vec<u8>,
    pub version: u64,
    pub start_ts: u64,
    pub commit_ts: u64,
}

impl LegacySstFixture {
    pub fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let importer = Arc::new(
            SstImporter::new(
                &sst_importer::Config::default(),
                dir.path(),
                None,
                ApiVersion::V1,
            )
            .unwrap(),
        );
        Self {
            _dir: dir,
            importer,
        }
    }

    pub fn rewritten_ssts(&self) -> (RewrittenLegacySsts, Vec<ExpectedRow>) {
        let rows = vec![
            ExpectedRow {
                key: b"target/a".to_vec(),
                value: b"short-a".to_vec(),
                version: 5,
                start_ts: 1,
                commit_ts: 5,
            },
            ExpectedRow {
                key: b"target/b".to_vec(),
                value: b"long-b".to_vec(),
                version: 6,
                start_ts: 2,
                commit_ts: 6,
            },
            ExpectedRow {
                key: b"target/c".to_vec(),
                value: b"short-c".to_vec(),
                version: 7,
                start_ts: 3,
                commit_ts: 7,
            },
            ExpectedRow {
                key: b"target/d".to_vec(),
                value: b"long-d".to_vec(),
                version: 8,
                start_ts: 4,
                commit_ts: 8,
            },
        ];

        let write_early = self.write_sst(
            CF_WRITE,
            1,
            b"target/a",
            vec![
                (rocks_key(b"target/a", 5), write_value(1, Some(b"short-a"))),
                (rocks_key(b"target/b", 6), write_value(2, None)),
            ],
        );
        let write_late = self.write_sst(
            CF_WRITE,
            2,
            b"target/c",
            vec![
                (rocks_key(b"target/c", 7), write_value(3, Some(b"short-c"))),
                (rocks_key(b"target/d", 8), write_value(4, None)),
            ],
        );
        let default_early = self.write_sst(
            CF_DEFAULT,
            3,
            b"target/b",
            vec![(rocks_key(b"target/b", 2), b"long-b".to_vec())],
        );
        let default_late = self.write_sst(
            CF_DEFAULT,
            4,
            b"target/d",
            vec![(rocks_key(b"target/d", 4), b"long-d".to_vec())],
        );

        (
            RewrittenLegacySsts {
                write_ssts: vec![write_late, write_early],
                default_ssts: vec![default_late, default_early],
            },
            rows,
        )
    }

    pub fn ssts_with_missing_default(&self) -> RewrittenLegacySsts {
        let default = self.write_sst(
            CF_DEFAULT,
            5,
            b"target/a",
            vec![(rocks_key(b"target/a", 1), b"unused-default".to_vec())],
        );
        let write = self.write_sst(
            CF_WRITE,
            6,
            b"target/a",
            vec![
                (
                    rocks_key(b"target/a", 2),
                    write_value(1, Some(b"valid-short")),
                ),
                (rocks_key(b"target/b", 4), write_value(3, None)),
            ],
        );
        RewrittenLegacySsts {
            write_ssts: vec![write],
            default_ssts: vec![default],
        }
    }

    fn write_sst(
        &self,
        cf_name: &str,
        uuid_byte: u8,
        range_start: &[u8],
        mut kvs: Vec<(Vec<u8>, Vec<u8>)>,
    ) -> SstMeta {
        kvs.sort_by(|a, b| a.0.cmp(&b.0));
        let mut writer = Writer::new(Options::default()).unwrap();
        for (key, value) in kvs {
            writer.put(&key, &value).unwrap();
        }
        let output = writer.finish().unwrap();

        let mut meta = SstMeta::default();
        meta.set_uuid(vec![uuid_byte; 16]);
        meta.set_cf_name(cf_name.to_owned());
        meta.mut_range().set_start(range_start.to_vec());
        fs::write(self.importer.get_path(&meta), output.bytes).unwrap();
        meta
    }
}

impl ExternalLegacySstFixture {
    pub fn new() -> Self {
        let import_dir = tempfile::tempdir().unwrap();
        let source_dir = tempfile::tempdir().unwrap();
        let importer = Arc::new(
            SstImporter::new(
                &sst_importer::Config::default(),
                import_dir.path(),
                None,
                ApiVersion::V2,
            )
            .unwrap(),
        );
        Self {
            import_dir,
            source_dir,
            importer,
        }
    }

    pub fn download_plan(&self) -> (LegacySstDownloadPlan, Vec<ExpectedRow>) {
        let write_early = self.external_sst(
            "write-early.sst",
            CF_WRITE,
            11,
            vec![
                (
                    rocks_key(&source_raw_key(b"a"), 5),
                    write_value(1, Some(b"short-a")),
                ),
                (rocks_key(&source_raw_key(b"b"), 6), write_value(2, None)),
            ],
        );
        let write_late = self.external_sst(
            "write-late.sst",
            CF_WRITE,
            12,
            vec![
                (
                    rocks_key(&source_raw_key(b"c"), 7),
                    write_value(3, Some(b"short-c")),
                ),
                (rocks_key(&source_raw_key(b"c2"), 8), write_value(4, None)),
                (
                    rocks_key(&source_raw_key(b"d"), 9),
                    write_value(5, Some(b"short-d")),
                ),
            ],
        );
        let default_early = self.external_sst(
            "default-early.sst",
            CF_DEFAULT,
            13,
            vec![(rocks_key(&source_raw_key(b"b"), 2), b"long-b".to_vec())],
        );
        let default_late = self.external_sst(
            "default-late.sst",
            CF_DEFAULT,
            14,
            vec![(rocks_key(&source_raw_key(b"c2"), 4), b"long-c2".to_vec())],
        );

        let expected_rows = vec![
            ExpectedRow {
                key: target_raw_key(b"b"),
                value: b"long-b".to_vec(),
                version: 6,
                start_ts: 2,
                commit_ts: 6,
            },
            ExpectedRow {
                key: target_raw_key(b"c"),
                value: b"short-c".to_vec(),
                version: 7,
                start_ts: 3,
                commit_ts: 7,
            },
            ExpectedRow {
                key: target_raw_key(b"c2"),
                value: b"long-c2".to_vec(),
                version: 8,
                start_ts: 4,
                commit_ts: 8,
            },
        ];

        // Deliberately put each CF out of key order. The actual ranges returned
        // by download_ext must restore converter ordering.
        (
            self.plan(vec![write_late, default_late, write_early, default_early]),
            expected_rows,
        )
    }

    pub fn all_empty_plan(&self) -> LegacySstDownloadPlan {
        let (mut plan, _) = self.download_plan();
        for input in &mut plan.ssts {
            input
                .importer_meta
                .mut_range()
                .set_start(target_raw_key(b"x"));
            input
                .importer_meta
                .mut_range()
                .set_end(target_raw_key(b"z"));
            input.importer_meta.set_end_key_exclusive(true);
        }
        plan
    }

    pub fn encrypted_download_plan(&self) -> (LegacySstDownloadPlan, Vec<ExpectedRow>) {
        let (mut plan, expected_rows) = self.download_plan();
        let cipher_key = vec![0x5a; 32];
        for (index, input) in plan.ssts.iter_mut().enumerate() {
            let path = self.source_dir.path().join(&input.object_name);
            let plaintext = fs::read(&path).unwrap();
            let iv = Iv::Ctr([(index + 1) as u8; 16]);
            let mut reader = EncrypterReader::new(
                plaintext.as_slice(),
                EncryptionMethod::Aes256Ctr,
                &cipher_key,
                iv,
            )
            .unwrap();
            let mut ciphertext = Vec::with_capacity(plaintext.len());
            reader.read_to_end(&mut ciphertext).unwrap();
            fs::write(path, &ciphertext).unwrap();
            input.importer_meta.set_length(ciphertext.len() as u64);
            input.importer_meta.set_cipher_iv(iv.as_slice().to_vec());
        }

        let mut cipher = CipherInfo::default();
        cipher.set_cipher_type(EncryptionMethod::Aes256Ctr);
        cipher.set_cipher_key(cipher_key);
        plan.source.cipher = Some(cipher);
        (plan, expected_rows)
    }

    pub fn default_only_plan(&self) -> LegacySstDownloadPlan {
        let input = self.external_sst(
            "default-only.sst",
            CF_DEFAULT,
            15,
            vec![(rocks_key(&source_raw_key(b"b"), 2), b"long-b".to_vec())],
        );
        self.plan(vec![input])
    }

    pub fn missing_default_plan(&self) -> LegacySstDownloadPlan {
        let write = self.external_sst(
            "missing-default-write.sst",
            CF_WRITE,
            16,
            vec![
                (
                    rocks_key(&source_raw_key(b"a"), 2),
                    write_value(1, Some(b"valid-short")),
                ),
                (rocks_key(&source_raw_key(b"b"), 4), write_value(3, None)),
            ],
        );
        let default = self.external_sst(
            "missing-default-default.sst",
            CF_DEFAULT,
            17,
            vec![(
                rocks_key(&source_raw_key(b"a"), 1),
                b"unused-default".to_vec(),
            )],
        );
        let mut plan = self.plan(vec![write, default]);
        for input in &mut plan.ssts {
            input
                .importer_meta
                .mut_range()
                .set_start(target_raw_key(b"a"));
        }
        plan
    }

    pub fn corrupt_object(&self, name: &str) {
        let path = self.source_dir.path().join(name);
        let mut bytes = fs::read(&path).unwrap();
        bytes[0] ^= 0x01;
        fs::write(path, bytes).unwrap();
    }

    pub fn assert_importer_clean(&self, plan: &LegacySstDownloadPlan) {
        for input in &plan.ssts {
            let relative = sst_meta_to_path(&input.importer_meta).unwrap();
            assert!(!self.import_dir.path().join(&relative).exists());
            assert!(
                !self
                    .import_dir
                    .path()
                    .join(".temp")
                    .join(&relative)
                    .exists()
            );
            assert!(
                !self
                    .import_dir
                    .path()
                    .join(".clone")
                    .join(&relative)
                    .exists()
            );
        }
    }

    fn plan(&self, ssts: Vec<LegacySstDownloadInput>) -> LegacySstDownloadPlan {
        LegacySstDownloadPlan {
            source: LegacySourceContext {
                backend: external_storage_export::make_local_backend(self.source_dir.path()),
                cipher: None,
                request_type: DownloadRequestType::Keyspace,
            },
            ssts,
        }
    }

    fn external_sst(
        &self,
        object_name: &str,
        cf_name: &str,
        uuid_byte: u8,
        mut kvs: Vec<(Vec<u8>, Vec<u8>)>,
    ) -> LegacySstDownloadInput {
        kvs.sort_by(|a, b| a.0.cmp(&b.0));
        let mut writer = Writer::new(Options::default()).unwrap();
        for (key, value) in kvs {
            writer.put(&key, &value).unwrap();
        }
        let bytes = writer.finish().unwrap().bytes;
        fs::write(self.source_dir.path().join(object_name), &bytes).unwrap();

        let mut meta = SstMeta::default();
        meta.set_uuid(vec![uuid_byte; 16]);
        meta.set_region_id(42);
        meta.mut_region_epoch().set_conf_ver(5);
        meta.mut_region_epoch().set_version(6);
        meta.set_cf_name(cf_name.to_owned());
        meta.set_length(bytes.len() as u64);
        meta.mut_range().set_start(target_raw_key(b"b"));
        meta.mut_range().set_end(target_raw_key(b"d"));
        meta.set_end_key_exclusive(true);

        let mut rewrite_rule = RewriteRule::default();
        rewrite_rule.set_old_key_prefix(SOURCE_RAW_PREFIX.to_vec());
        rewrite_rule.set_new_key_prefix(TARGET_RAW_PREFIX.to_vec());

        LegacySstDownloadInput {
            importer_meta: meta,
            object_name: object_name.to_owned(),
            rewrite_rule,
        }
    }
}

pub fn target_encoded_key(suffix: &[u8]) -> Vec<u8> {
    Key::from_raw(&target_raw_key(suffix)).into_encoded()
}

pub fn read_cse_rows(files: &[BuiltCseSst]) -> Vec<ExpectedRow> {
    read_cse_rows_from_bytes(files.iter().map(|file| (file.id, &file.data)))
}

pub fn read_regular_cse_rows(files: &[(u64, Bytes)]) -> Vec<ExpectedRow> {
    read_cse_rows_from_bytes(files.iter().map(|(file_id, data)| (*file_id, data)))
}

fn read_cse_rows_from_bytes<'a>(
    files: impl IntoIterator<Item = (u64, &'a Bytes)>,
) -> Vec<ExpectedRow> {
    let mut rows = Vec::new();
    for (file_id, data) in files {
        let table = SsTable::new(
            Arc::new(InMemFile::new(file_id, data.clone())),
            BlockCache::None,
            EncryptionState::Disabled,
        )
        .unwrap();
        let mut iter = table.new_iterator(false, false);
        table::Iterator::rewind(&mut *iter);
        while table::Iterator::valid(&*iter) {
            let value = table::Iterator::value(&*iter);
            let user_meta = UserMeta::from_slice(value.user_meta());
            rows.push(ExpectedRow {
                key: table::Iterator::key(&*iter).to_vec(),
                value: value.get_value().to_vec(),
                version: value.version,
                start_ts: user_meta.start_ts,
                commit_ts: user_meta.commit_ts,
            });
            table::Iterator::next(&mut *iter);
        }
    }
    rows
}

fn source_raw_key(suffix: &[u8]) -> Vec<u8> {
    [SOURCE_RAW_PREFIX, b"/", suffix].concat()
}

fn target_raw_key(suffix: &[u8]) -> Vec<u8> {
    [TARGET_RAW_PREFIX, b"/", suffix].concat()
}

fn rocks_key(raw_key: &[u8], ts: u64) -> Vec<u8> {
    keys::data_key(
        Key::from_raw(raw_key)
            .append_ts(TimeStamp::new(ts))
            .as_encoded(),
    )
}

fn write_value(start_ts: u64, short_value: Option<&[u8]>) -> Vec<u8> {
    Write::new(
        WriteType::Put,
        TimeStamp::new(start_ts),
        short_value.map(ToOwned::to_owned),
    )
    .as_ref()
    .to_bytes()
}
