// Copyright 2022 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2022 PingCAP, Inc.

use std::{mem::ManuallyDrop, pin::Pin, sync::Arc};

use engine_traits::{CF_DEFAULT, CF_WRITE};
use kvengine::{
    ShardMeta, UserMeta,
    table::{InnerKey, Value, table},
};
use kvproto::{import_sstpb::SstMeta, raft_cmdpb::RaftCmdRequest};
use legacy_sst::{Reader as LegacySstReader, TableIterator as LegacySstIterator};
use sst_importer::SstImporter;
use tikv_util::{box_err, codec, error, info};
use txn_types::{Key, WriteRef, WriteType};

struct RocksEntriesIterator {
    default: RocksMultiFileIterator,
    write: RocksMultiFileIterator,

    cur_entry: Option<Entry>,
    result: crate::Result<()>,
}

impl table::Iterator for RocksEntriesIterator {
    fn next(&mut self) {
        let res = self.move_to_next_entry().and_then(|has_next| {
            if has_next {
                self.fill_cur_entry()
            } else {
                self.cur_entry = None;
                Ok(())
            }
        });
        self.handle_result(res)
    }

    fn next_version(&mut self) -> bool {
        unreachable!()
    }

    fn rewind(&mut self) {
        self.result = Ok(());

        let res = self.rewind_impl().and_then(|_| self.fill_cur_entry());
        self.handle_result(res);
    }

    fn seek(&mut self, _key: InnerKey<'_>) {
        unreachable!()
    }

    fn key(&self) -> InnerKey<'_> {
        InnerKey::from_outer_key(&self.cur_entry.as_ref().expect("key() on invalid iter").key)
    }

    fn value(&self) -> Value {
        Value::decode(
            &self
                .cur_entry
                .as_ref()
                .expect("value() on invalid iter")
                .val,
        )
    }

    fn valid(&self) -> bool {
        self.cur_entry.is_some()
    }
}

impl RocksEntriesIterator {
    fn new(importer: Arc<SstImporter>, req: &RaftCmdRequest) -> Self {
        let mut write_metas = vec![];
        let mut default_metas = vec![];
        for import_req in req.get_requests() {
            let sst_meta = import_req.get_ingest_sst().get_sst();
            match sst_meta.get_cf_name() {
                CF_WRITE => {
                    write_metas.push(sst_meta.clone());
                }
                CF_DEFAULT | "" => default_metas.push(sst_meta.clone()),
                otherwise => panic!("cf should't be {:?}", otherwise),
            }
        }
        Self {
            default: RocksMultiFileIterator::new(importer.clone(), default_metas),
            write: RocksMultiFileIterator::new(importer, write_metas),
            cur_entry: None,
            result: Ok(()),
        }
    }

    fn handle_result(&mut self, res: crate::Result<()>) {
        if let Err(err) = res {
            error!(
                ?err;
                "RocksEntriesIterator: encountered an error, the backup data may be invalid."
            );
            self.result = Err(err);
            self.write.make_invalid();
            self.default.make_invalid();
        }
    }

    fn ingest_id(&self) -> &[u8] {
        self.write.sst_metas.first().unwrap().get_uuid()
    }

    fn rewind_impl(&mut self) -> crate::Result<()> {
        self.write.open_reader_at(0)?;
        if !self.default.sst_metas.is_empty() {
            self.default.open_reader_at(0)?;
        }
        Ok(())
    }

    fn move_to_next_entry(&mut self) -> crate::Result<bool> {
        self.write.next_impl()?;
        if !self.write.valid_impl()? {
            self.cur_entry = None;
            return Ok(false);
        }

        Ok(true)
    }

    fn fill_cur_entry(&mut self) -> crate::Result<()> {
        let wv = WriteRef::parse(self.write.value())?;
        if wv.short_value.is_some() {
            self.cur_entry = Some(entry(self.must_write_iter(), None)?);
            return Ok(());
        }

        while self.default.key_without_ts() != self.write.key_without_ts() {
            if self.default.key_without_ts() > self.write.key_without_ts() {
                return Err(crate::Error::Other(box_err!(
                    "default not found for key {}",
                    log_wrappers::hex_encode(self.write.key_without_ts())
                )));
            }
            self.default.next_impl()?;
            if !self.default.valid_impl()? {
                return Err(crate::Error::Other(box_err!(
                    "default not found for key {}",
                    log_wrappers::hex_encode(self.write.key_without_ts())
                )));
            }
        }

        self.cur_entry = Some(entry(self.must_write_iter(), Some(self.default.value()))?);
        Ok(())
    }

    fn must_write_iter(&self) -> &LegacySstIterator<'_> {
        &self
            .write
            .state
            .as_ref()
            .expect("mst_write_inner_iter when write is invalid")
            .iter
    }
}

fn entry(write_iter: &LegacySstIterator<'_>, default_value: Option<&[u8]>) -> crate::Result<Entry> {
    let (key, commit_ts) = parse_rocksdb_key(write_iter.key())?;
    let write_ref = WriteRef::parse(write_iter.value())?;
    let start_ts = write_ref.start_ts.into_inner();
    let user_meta = UserMeta::new(start_ts, commit_ts);
    let val = match write_ref.write_type {
        WriteType::Put => match write_ref.short_value {
            Some(short_val) => encode_table_value(user_meta, short_val),
            None => encode_table_value(user_meta, default_value.unwrap()),
        },
        WriteType::Delete => encode_table_value(user_meta, &[]),
        _ => panic!("unexpected write type"),
    };
    Ok(Entry { key, val })
}

struct RocksMultiFileIterator {
    importer: Arc<SstImporter>,
    sst_metas: Vec<SstMeta>,
    state: Option<RocksMultiFileIterState>,
}

// An iterator that yields kv pairs from multiple rocksdb files.
struct RocksMultiFileIterState {
    idx: usize,
    _reader: Pin<Box<LegacySstReader>>,
    // references `reader`.
    // shouldn't outlives `self`.
    iter: ManuallyDrop<LegacySstIterator<'static>>,
}

impl Drop for RocksMultiFileIterState {
    fn drop(&mut self) {
        // SAFETY: `iter` won't be used anymore.
        // `iter` must be dropped before `_reader` because the former references the
        // latter.
        unsafe { ManuallyDrop::drop(&mut self.iter) }
    }
}

impl RocksMultiFileIterator {
    fn new(importer: Arc<SstImporter>, mut sst_metas: Vec<SstMeta>) -> Self {
        // NOTE: maybe make sure there isn't range overlapping?
        sst_metas.sort_by(|a, b| a.get_range().get_start().cmp(b.get_range().get_start()));
        Self {
            importer,
            sst_metas,
            state: None,
        }
    }

    fn make_invalid(&mut self) {
        self.state = None;
    }

    fn key_without_ts(&self) -> &[u8] {
        let key = self
            .state
            .as_ref()
            .expect("key called with invalid iterator")
            .iter
            .key();
        Key::truncate_ts_for(key).expect("key without ts")
    }

    fn value(&self) -> &[u8] {
        self.state
            .as_ref()
            .expect("value() called with invalid iterator")
            .iter
            .value()
    }

    fn valid_impl(&self) -> crate::Result<bool> {
        match self.state.as_ref() {
            Some(x) => Ok(x.iter.valid()?),
            None => Ok(false),
        }
    }

    fn next_impl(&mut self) -> crate::Result<()> {
        let Some(state) = self.state.as_mut() else {
            return Ok(());
        };

        if state.iter.valid()? {
            state.iter.next()?;
        }

        // invalid after next means we reach the end of one sst file.
        if !state.iter.valid()? {
            // move to next sst file
            self.move_to_next_file()?;
        }
        Ok(())
    }

    /// Move cursor to next SST Meta.
    ///
    /// # Returns
    ///
    /// `true` if there is one more SST Meta.
    /// `false` if no more SST Meta.
    fn move_to_next_file(&mut self) -> crate::Result<bool> {
        if self.sst_metas.is_empty() {
            return Ok(false);
        }

        match self.state.take() {
            None => Ok(false),
            Some(state) => {
                let next_idx = state.idx + 1;
                if next_idx < self.sst_metas.len() {
                    self.open_reader_at(next_idx)?;
                    Ok(true)
                } else {
                    Ok(false)
                }
            }
        }
    }

    fn open_reader_at(&mut self, idx: usize) -> crate::Result<()> {
        let reader = Box::pin(self.importer.get_reader(&self.sst_metas[idx])?);
        // SAFETY: `reader` lives as long as `iter` lives.
        // and there isn't public API that allows the caller to extend `iter`'s
        // lifetime.
        let mut iter = unsafe { (*(&*reader as *const LegacySstReader)).iter() };
        iter.seek_to_first()?;
        self.state = Some(RocksMultiFileIterState {
            idx,
            _reader: reader,
            iter: ManuallyDrop::new(iter),
        });
        Ok(())
    }
}

pub(crate) fn convert_sst(
    kv: kvengine::Engine,
    importer: Arc<SstImporter>,
    req: &RaftCmdRequest,
    shard_meta: ShardMeta,
) -> crate::Result<kvenginepb::ChangeSet> {
    info!("{} convert sst {:?}", shard_meta.tag(), req);
    let region_id = req.get_header().get_region_id();
    let region_ver = req.get_header().get_region_epoch().get_version();
    let mut it = RocksEntriesIterator::new(importer, req);
    let ingest_id = it.ingest_id().to_vec();
    let cs = kv.build_ingest_files(region_id, region_ver, &mut it, ingest_id, shard_meta)?;
    it.result?;
    Ok(cs)
}

struct Entry {
    key: Vec<u8>,
    val: Vec<u8>,
}

fn parse_rocksdb_key(data_key: &[u8]) -> codec::Result<(Vec<u8>, u64)> {
    let origin_key = keys::origin_key(data_key);
    let key = txn_types::Key::from_encoded(origin_key.to_vec());
    let ts = key.decode_ts()?.into_inner();
    let raw_key = key.to_raw()?;
    Ok((raw_key, ts))
}

fn encode_table_value(user_meta: UserMeta, val: &[u8]) -> Vec<u8> {
    Value::encode_buf(0, &user_meta.to_array(), user_meta.commit_ts, val)
}

#[cfg(test)]
mod tests {
    use std::fs;

    use kvproto::{
        kvrpcpb::ApiVersion,
        raft_cmdpb::{CmdType, Request},
    };
    use legacy_sst::{Options, Writer};
    use tempfile::TempDir;
    use txn_types::{TimeStamp, Write};
    use uuid::Uuid;

    use super::*;

    #[derive(Debug, PartialEq)]
    struct ConvertedEntry {
        key: Vec<u8>,
        value: Vec<u8>,
        version: u64,
        start_ts: u64,
        commit_ts: u64,
    }

    struct TestImporter {
        _dir: TempDir,
        importer: Arc<SstImporter>,
    }

    impl TestImporter {
        fn new() -> Self {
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

        fn write_sst(
            &self,
            cf_name: &str,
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
            meta.set_uuid(Uuid::new_v4().as_bytes().to_vec());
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

    fn ingest_request(metas: Vec<SstMeta>) -> RaftCmdRequest {
        let mut req = RaftCmdRequest::default();
        for meta in metas {
            let mut ingest = Request::default();
            ingest.set_cmd_type(CmdType::IngestSst);
            ingest.mut_ingest_sst().set_sst(meta);
            req.mut_requests().push(ingest);
        }
        req
    }

    fn collect_entries(mut iter: RocksEntriesIterator) -> (Vec<ConvertedEntry>, crate::Result<()>) {
        table::Iterator::rewind(&mut iter);
        let mut entries = Vec::new();
        while table::Iterator::valid(&iter) {
            let value = table::Iterator::value(&iter);
            let user_meta = UserMeta::from_slice(value.user_meta());
            entries.push(ConvertedEntry {
                key: table::Iterator::key(&iter).to_vec(),
                value: value.get_value().to_vec(),
                version: value.version,
                start_ts: user_meta.start_ts,
                commit_ts: user_meta.commit_ts,
            });
            table::Iterator::next(&mut iter);
        }
        (entries, iter.result)
    }

    #[test]
    fn test_legacy_conversion_preserves_short_and_default_values() {
        let fixture = TestImporter::new();
        let default = fixture.write_sst(
            CF_DEFAULT,
            b"b",
            vec![(rocks_key(b"b", 4), b"long-value".to_vec())],
        );
        let write = fixture.write_sst(
            CF_WRITE,
            b"a",
            vec![
                (rocks_key(b"a", 5), write_value(1, Some(b"short-value"))),
                (rocks_key(b"b", 8), write_value(4, None)),
            ],
        );
        let req = ingest_request(vec![default, write]);

        let (entries, result) =
            collect_entries(RocksEntriesIterator::new(fixture.importer.clone(), &req));

        result.unwrap();
        assert_eq!(
            entries,
            vec![
                ConvertedEntry {
                    key: b"a".to_vec(),
                    value: b"short-value".to_vec(),
                    version: 5,
                    start_ts: 1,
                    commit_ts: 5,
                },
                ConvertedEntry {
                    key: b"b".to_vec(),
                    value: b"long-value".to_vec(),
                    version: 8,
                    start_ts: 4,
                    commit_ts: 8,
                },
            ]
        );
    }

    #[test]
    fn test_legacy_conversion_sorts_write_and_default_ssts_by_range_start() {
        let fixture = TestImporter::new();
        let default_a = fixture.write_sst(
            CF_DEFAULT,
            b"a",
            vec![(rocks_key(b"a", 1), b"value-a".to_vec())],
        );
        let default_c = fixture.write_sst(
            CF_DEFAULT,
            b"c",
            vec![(rocks_key(b"c", 3), b"value-c".to_vec())],
        );
        let write_a = fixture.write_sst(
            CF_WRITE,
            b"a",
            vec![(rocks_key(b"a", 2), write_value(1, None))],
        );
        let write_c = fixture.write_sst(
            CF_WRITE,
            b"c",
            vec![(rocks_key(b"c", 4), write_value(3, None))],
        );
        let req = ingest_request(vec![write_c, default_c, write_a, default_a]);

        let (entries, result) =
            collect_entries(RocksEntriesIterator::new(fixture.importer.clone(), &req));

        result.unwrap();
        assert_eq!(
            entries,
            vec![
                ConvertedEntry {
                    key: b"a".to_vec(),
                    value: b"value-a".to_vec(),
                    version: 2,
                    start_ts: 1,
                    commit_ts: 2,
                },
                ConvertedEntry {
                    key: b"c".to_vec(),
                    value: b"value-c".to_vec(),
                    version: 4,
                    start_ts: 3,
                    commit_ts: 4,
                },
            ]
        );
    }

    #[test]
    fn test_legacy_conversion_reports_missing_default_value_as_sticky_error() {
        let fixture = TestImporter::new();
        let default = fixture.write_sst(
            CF_DEFAULT,
            b"a",
            vec![(rocks_key(b"a", 1), b"unrelated".to_vec())],
        );
        let write = fixture.write_sst(
            CF_WRITE,
            b"b",
            vec![(rocks_key(b"b", 4), write_value(3, None))],
        );
        let req = ingest_request(vec![write, default]);
        let mut iter = RocksEntriesIterator::new(fixture.importer.clone(), &req);

        table::Iterator::rewind(&mut iter);

        assert!(!table::Iterator::valid(&iter));
        assert!(
            iter.result
                .unwrap_err()
                .to_string()
                .contains("default not found for key")
        );
        assert!(!iter.write.valid_impl().unwrap());
        assert!(!iter.default.valid_impl().unwrap());
    }
}
