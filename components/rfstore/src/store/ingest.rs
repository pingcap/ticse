// Copyright 2022 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2022 PingCAP, Inc.

use std::{mem::ManuallyDrop, pin::Pin, sync::Arc};

use engine_traits::{CF_DEFAULT, CF_WRITE};
use kvengine::{
    ShardMeta, UserMeta,
    table::{InnerKey, Value, sstable::BlockFormat, table},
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
    fn next(&mut self) -> table::Result<()> {
        let res = self.move_to_next_entry().and_then(|has_next| {
            if has_next {
                self.fill_cur_entry()
            } else {
                self.cur_entry = None;
                Ok(())
            }
        });
        self.handle_result(res);
        Ok(())
    }

    fn next_version(&mut self) -> table::Result<bool> {
        unreachable!()
    }

    fn rewind(&mut self) -> table::Result<()> {
        self.result = Ok(());

        let res = self.rewind_impl().and_then(|_| self.fill_cur_entry());
        self.handle_result(res);
        Ok(())
    }

    fn seek(&mut self, _key: InnerKey<'_>) -> table::Result<()> {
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
    fn new(importer: Arc<SstImporter>, req: &RaftCmdRequest) -> crate::Result<Self> {
        let mut write_metas = vec![];
        let mut default_metas = vec![];
        for import_req in req.get_requests() {
            let sst_meta = import_req.get_ingest_sst().get_sst();
            match sst_meta.get_cf_name() {
                CF_WRITE => {
                    write_metas.push(sst_meta.clone());
                }
                CF_DEFAULT | "" => default_metas.push(sst_meta.clone()),
                otherwise => {
                    return Err(crate::Error::Other(box_err!(
                        "unsupported SST column family {:?}",
                        otherwise
                    )));
                }
            }
        }
        Ok(Self {
            default: RocksMultiFileIterator::new(importer.clone(), default_metas),
            write: RocksMultiFileIterator::new(importer, write_metas),
            cur_entry: None,
            result: Ok(()),
        })
    }

    fn handle_result(&mut self, res: crate::Result<()>) {
        if let Err(err) = res {
            error!(
                ?err;
                "RocksEntriesIterator: encountered an error, the backup data may be invalid."
            );
            self.result = Err(err);
            self.cur_entry = None;
            self.write.make_invalid();
            self.default.make_invalid();
        }
    }

    fn ingest_id(&self) -> crate::Result<&[u8]> {
        self.write
            .sst_metas
            .first()
            .map(SstMeta::get_uuid)
            .ok_or_else(|| {
                crate::Error::Other(box_err!(
                    "legacy SST ingest requires at least one write SST"
                ))
            })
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
        // Only a Put without a short value needs a default-CF entry. Reject
        // unsupported write types before accessing a possibly absent default SST.
        if wv.write_type != WriteType::Put || wv.short_value.is_some() {
            self.cur_entry = Some(entry(self.must_write_iter(), None)?);
            return Ok(());
        }

        // A malformed ingest may omit the default value or exhaust its SSTs.
        while self.default.valid_impl()? {
            if self.default.key_without_ts() == self.write.key_without_ts() {
                self.cur_entry = Some(entry(self.must_write_iter(), Some(self.default.value()))?);
                return Ok(());
            }
            if self.default.key_without_ts() > self.write.key_without_ts() {
                break;
            }
            self.default.next_impl()?;
        }

        Err(crate::Error::Other(box_err!(
            "default not found for key {}",
            log_wrappers::hex_encode(self.write.key_without_ts())
        )))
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
            None => {
                // An uploaded Put may omit both its short and default-CF values.
                let value = default_value.ok_or_else(|| {
                    crate::Error::Other(box_err!("missing default value for Put record"))
                })?;
                encode_table_value(user_meta, value)
            }
        },
        WriteType::Delete => encode_table_value(user_meta, &[]),
        otherwise => {
            return Err(crate::Error::Other(box_err!(
                "unsupported SST write type {:?}",
                otherwise
            )));
        }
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
    block_format: BlockFormat,
) -> crate::Result<kvenginepb::ChangeSet> {
    info!("{} convert sst {:?}", shard_meta.tag(), req);
    let region_id = req.get_header().get_region_id();
    let region_ver = req.get_header().get_region_epoch().get_version();
    let mut it = RocksEntriesIterator::new(importer, req)?;
    let ingest_id = it.ingest_id()?.to_vec();
    let cs = kv.build_ingest_files(
        region_id,
        region_ver,
        &mut it,
        ingest_id,
        shard_meta,
        block_format,
    )?;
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
    use engine_traits::CF_LOCK;
    use kvengine::table::table::Iterator;
    use kvproto::{kvrpcpb::ApiVersion, raft_cmdpb::CmdType};
    use rstest::rstest;
    use tempfile::{TempDir, tempdir};
    use txn_types::Write;

    use super::*;

    fn new_importer() -> (TempDir, Arc<SstImporter>) {
        let dir = tempdir().unwrap();
        let importer = SstImporter::new(
            &sst_importer::Config::default(),
            dir.path(),
            None,
            ApiVersion::V2,
        )
        .unwrap();
        (dir, Arc::new(importer))
    }

    fn new_request(metas: Vec<SstMeta>) -> RaftCmdRequest {
        let mut req = RaftCmdRequest::default();
        for meta in metas {
            let mut request = kvproto::raft_cmdpb::Request::default();
            request.set_cmd_type(CmdType::IngestSst);
            request.mut_ingest_sst().set_sst(meta);
            req.mut_requests().push(request);
        }
        req
    }

    fn new_sst(importer: &SstImporter, cf_name: &str, entries: &[(Vec<u8>, Vec<u8>)]) -> SstMeta {
        let mut writer = legacy_sst::Writer::new(legacy_sst::Options::default()).unwrap();
        for (key, value) in entries {
            writer.put(key, value).unwrap();
        }
        let data = writer.finish().unwrap().bytes;
        let mut meta = SstMeta::default();
        meta.set_cf_name(cf_name.to_owned());
        meta.set_uuid(uuid::Uuid::new_v4().as_bytes().to_vec());
        meta.set_length(data.len() as u64);
        meta.set_crc32(file_system::calc_crc32_bytes(&data));
        let mut file = importer.create(&meta).unwrap();
        file.append(&data).unwrap();
        file.finish().unwrap();
        meta
    }

    fn write_entry(
        key: &[u8],
        write_type: WriteType,
        short_value: Option<&[u8]>,
    ) -> (Vec<u8>, Vec<u8>) {
        let key = Key::from_raw(key).append_ts(20.into()).into_encoded();
        let write = Write::new(write_type, 10.into(), short_value.map(<[u8]>::to_vec));
        (keys::data_key(&key), write.as_ref().to_bytes())
    }

    #[rstest]
    fn test_ingest_rejects_unsupported_cf(#[values(CF_LOCK, "unknown")] cf_name: &str) {
        let (_dir, importer) = new_importer();
        let mut meta = SstMeta::default();
        meta.set_cf_name(cf_name.to_owned());
        let err = RocksEntriesIterator::new(importer, &new_request(vec![meta]))
            .err()
            .unwrap();
        assert!(err.to_string().contains("unsupported SST column family"));
    }

    #[rstest]
    #[case(vec![])]
    #[case(vec![CF_DEFAULT])]
    #[case(vec![""])]
    #[case(vec![CF_DEFAULT, ""])]
    fn test_ingest_rejects_missing_write_sst(#[case] cf_names: Vec<&str>) {
        let (_dir, importer) = new_importer();
        let metas = cf_names
            .into_iter()
            .map(|cf_name| {
                let mut meta = SstMeta::default();
                meta.set_cf_name(cf_name.to_owned());
                meta
            })
            .collect();
        let iter = RocksEntriesIterator::new(importer, &new_request(metas)).unwrap();
        let err = iter.ingest_id().unwrap_err();
        assert!(err.to_string().contains("requires at least one write SST"));
    }

    #[rstest]
    fn test_ingest_rejects_unsupported_write_type(
        #[values(WriteType::Lock, WriteType::Rollback)] write_type: WriteType,
        #[values(false, true)] with_short_value: bool,
        #[values(false, true)] after_valid_entry: bool,
    ) {
        let (_dir, importer) = new_importer();
        let mut entries = vec![];
        if after_valid_entry {
            entries.push(write_entry(b"a", WriteType::Put, Some(b"value")));
        }
        let short_value = with_short_value.then_some(&b"value"[..]);
        entries.push(write_entry(b"b", write_type, short_value));
        let meta = new_sst(&importer, CF_WRITE, &entries);
        let mut iter = RocksEntriesIterator::new(importer, &new_request(vec![meta])).unwrap();
        iter.rewind().unwrap();
        if after_valid_entry {
            assert!(iter.valid());
            iter.next().unwrap();
        }
        assert!(!iter.valid());
        let err = iter.result.unwrap_err();
        assert!(err.to_string().contains("unsupported SST write type"));
    }

    #[rstest]
    #[case::short_put(WriteType::Put, true, None)]
    #[case::long_put(WriteType::Put, false, Some(CF_DEFAULT))]
    #[case::long_put_empty_cf_name(WriteType::Put, false, Some(""))]
    #[case::delete(WriteType::Delete, false, None)]
    fn test_ingest_converts_put_and_delete(
        #[case] write_type: WriteType,
        #[case] with_short_value: bool,
        #[case] default_cf: Option<&str>,
    ) {
        let (_dir, importer) = new_importer();
        let short_value = with_short_value.then_some(&b"value"[..]);
        let meta = new_sst(
            &importer,
            CF_WRITE,
            &[write_entry(b"key", write_type, short_value)],
        );
        let uuid = meta.get_uuid().to_vec();
        let mut metas = vec![meta];
        if let Some(cf) = default_cf {
            let key = Key::from_raw(b"key").append_ts(10.into()).into_encoded();
            metas.push(new_sst(
                &importer,
                cf,
                &[(keys::data_key(&key), b"value".to_vec())],
            ));
        }
        let mut iter = RocksEntriesIterator::new(importer, &new_request(metas)).unwrap();
        assert_eq!(iter.ingest_id().unwrap(), uuid);
        iter.rewind().unwrap();
        assert!(iter.valid());
        assert_eq!(iter.cur_entry.as_ref().unwrap().key, b"key");
        let expected = if write_type == WriteType::Put {
            &b"value"[..]
        } else {
            &[]
        };
        assert_eq!(
            iter.cur_entry.as_ref().unwrap().val,
            encode_table_value(UserMeta::new(10, 20), expected)
        );
        iter.next().unwrap();
        assert!(!iter.valid());
        iter.result.unwrap();
    }

    #[rstest]
    #[case::absent(None)]
    #[case::exhausted(Some(vec![(b"a".to_vec(), b"value".to_vec())]))]
    #[case::past_key(Some(vec![(b"z".to_vec(), b"value".to_vec())]))]
    fn test_ingest_rejects_missing_default_value(
        #[case] defaults: Option<Vec<(Vec<u8>, Vec<u8>)>>,
    ) {
        let (_dir, importer) = new_importer();
        let meta = new_sst(
            &importer,
            CF_WRITE,
            &[write_entry(b"key", WriteType::Put, None)],
        );
        let mut metas = vec![meta];
        if let Some(defaults) = defaults {
            let entries: Vec<_> = defaults
                .into_iter()
                .map(|(key, value)| {
                    let key = Key::from_raw(&key).append_ts(10.into()).into_encoded();
                    (keys::data_key(&key), value)
                })
                .collect();
            metas.push(new_sst(&importer, CF_DEFAULT, &entries));
        }
        let mut iter = RocksEntriesIterator::new(importer, &new_request(metas)).unwrap();
        iter.rewind().unwrap();
        assert!(!iter.valid());
        let err = iter.result.unwrap_err();
        assert!(err.to_string().contains("default not found for key"));
    }
}
