// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

use std::{fs, sync::Arc};

use engine_traits::{CF_DEFAULT, CF_WRITE};
use kvproto::{import_sstpb::SstMeta, kvrpcpb::ApiVersion};
use legacy_sst::{Options, Writer};
use sst_importer::SstImporter;
use tempfile::TempDir;
use txn_types::{Key, TimeStamp, Write, WriteType};

use super::RewrittenLegacySsts;

pub struct LegacySstFixture {
    _dir: TempDir,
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
