// Copyright 2021 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2022 PingCAP, Inc.

use std::{
    collections::HashMap,
    fmt,
    fmt::{Debug, Display, Formatter},
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering::Relaxed},
    },
    time::Duration,
};

use async_trait::async_trait;
use bytes::{Buf, BufMut};
use cloud_encryption::{EncryptionKey, EncryptionKeyError, EncryptionState, ToEncryptionState};
use futures::executor::block_on;
use futures_util::compat::Future01CompatExt;
use kvenginepb::EncryptionMeta;
use kvproto::{metapb, raft_cmdpb::RaftCmdRequest};
use protobuf::Message;
use raft_proto::eraftpb;
// Re-export for convenience.
pub use raftstore::store::util::is_region_initialized;
use slog::{Key, Record, Serializer};
use tikv_util::{
    box_err,
    codec::bytes::decode_bytes,
    debug, error,
    sys::thread::Pid,
    time::{Instant, InstantExt},
    timer::GLOBAL_TIMER_HANDLE,
};
use trace_event::types::EventFieldValue;

use crate::{
    Error, RaftRouter, Result,
    store::{
        ProposalContext, SPLIT_FLAG_ENCRYPTION_KEYS, SPLIT_FLAG_ENCRYPTION_METAS, StoreMsg,
        metrics::RAFT_ENTRY_CRYPT_DURATION,
    },
};

/// WARNING: `NORMAL_REQ_CHECK_VER` and `NORMAL_REQ_CHECK_CONF_VER` **MUST NOT**
/// be changed. The reason is the same as `admin_cmd_epoch_lookup`.
pub static NORMAL_REQ_CHECK_VER: bool = true;
pub static NORMAL_REQ_CHECK_CONF_VER: bool = false;

/// Read the source's original decision, including during retries, replay and
/// configuration rollback. Legacy logs without the bit keep start-only
/// semantics. schedule_merge always includes the original PrepareMerge entry,
/// protected by pending-merge log retention. No local source lookup is needed
/// by a consumer.
pub fn commit_merge_keyspace_policy(
    request: &kvproto::raft_cmdpb::CommitMergeRequest,
) -> kvengine::MergeKeyspacePolicy {
    let full_range = request.get_entries().iter().any(|entry| {
        entry.index == request.commit
            && ProposalContext::from_bytes(entry.get_context())
                .contains(ProposalContext::MERGE_FULL_RANGE)
    });
    if full_range {
        kvengine::MergeKeyspacePolicy::FullRange
    } else {
        kvengine::MergeKeyspacePolicy::Legacy
    }
}

pub fn check_region_epoch(
    req: &RaftCmdRequest,
    region: &metapb::Region,
    include_region: bool,
) -> Result<()> {
    let (check_ver, check_conf_ver) = if !req.has_admin_request() {
        // for get/set/delete, we don't care conf_version.
        (NORMAL_REQ_CHECK_VER, NORMAL_REQ_CHECK_CONF_VER)
    } else {
        let epoch_state =
            raftstore::store::util::admin_cmd_epoch_lookup(req.get_admin_request().get_cmd_type());
        (epoch_state.check_ver, epoch_state.check_conf_ver)
    };

    if !check_ver && !check_conf_ver {
        return Ok(());
    }

    if !req.get_header().has_region_epoch() {
        return Err(box_err!("missing epoch!"));
    }

    let from_epoch = req.get_header().get_region_epoch();
    compare_region_epoch(
        from_epoch,
        region,
        check_conf_ver,
        check_ver,
        include_region,
    )
}

pub fn compare_region_epoch(
    from_epoch: &metapb::RegionEpoch,
    region: &metapb::Region,
    check_conf_ver: bool,
    check_ver: bool,
    include_region: bool,
) -> Result<()> {
    // We must check epochs strictly to avoid key not in region error.
    //
    // A 3 nodes TiKV cluster with merge enabled, after commit merge, TiKV A
    // tells TiDB with a epoch not match error contains the latest target Region
    // info, TiDB updates its region cache and sends requests to TiKV B,
    // and TiKV B has not applied commit merge yet, since the region epoch in
    // request is higher than TiKV B, the request must be denied due to epoch
    // not match, so it does not read on a stale snapshot, thus avoid the
    // KeyNotInRegion error.
    let current_epoch = region.get_region_epoch();
    if (check_conf_ver && from_epoch.get_conf_ver() != current_epoch.get_conf_ver())
        || (check_ver && from_epoch.get_version() != current_epoch.get_version())
    {
        debug!(
            "epoch not match";
            "region_id" => region.get_id(),
            "from_epoch" => ?from_epoch,
            "current_epoch" => ?current_epoch,
        );
        let regions = if include_region {
            vec![region.to_owned()]
        } else {
            vec![]
        };
        return Err(Error::EpochNotMatch(
            format!(
                "current epoch of region {} is {:?}, but you \
                 sent {:?}",
                region.get_id(),
                current_epoch,
                from_epoch
            ),
            regions,
        ));
    }

    Ok(())
}

pub fn is_region_epoch_equal(
    from_epoch: &metapb::RegionEpoch,
    current_epoch: &metapb::RegionEpoch,
) -> bool {
    from_epoch.get_conf_ver() == current_epoch.get_conf_ver()
        && from_epoch.get_version() == current_epoch.get_version()
}

#[inline]
pub fn check_store_id(req: &RaftCmdRequest, store_id: u64) -> Result<()> {
    let peer = req.get_header().get_peer();
    if peer.get_store_id() == store_id {
        Ok(())
    } else {
        Err(Error::StoreNotMatch {
            to_store_id: peer.get_store_id(),
            my_store_id: store_id,
        })
    }
}

#[inline]
pub fn check_term(req: &RaftCmdRequest, term: u64) -> Result<()> {
    let header = req.get_header();
    if header.get_term() == 0 || term <= header.get_term() + 1 {
        Ok(())
    } else {
        // If header's term is 2 verions behind current term,
        // leadership may have been changed away.
        Err(Error::StaleCommand)
    }
}

#[inline]
pub fn check_peer_id(req: &RaftCmdRequest, peer_id: u64) -> Result<()> {
    let header = req.get_header();
    if header.get_peer().get_id() == peer_id {
        Ok(())
    } else {
        Err(Error::MismatchPeerId {
            request_peer_id: header.get_peer().get_id(),
            store_peer_id: peer_id,
        })
    }
}

/// Check if key in region range (`start_key`, `end_key`).
pub fn check_key_in_region_exclusive(key: &[u8], region: &metapb::Region) -> Result<()> {
    let end_key = region.get_end_key();
    let start_key = region.get_start_key();
    if start_key < key && (key < end_key || end_key.is_empty()) {
        Ok(())
    } else {
        Err(Error::KeyNotInRegion(key.to_vec(), region.clone()))
    }
}

/// Check if key in region range [`start_key`, `end_key`].
pub fn check_key_in_region_inclusive(key: &[u8], region: &metapb::Region) -> Result<()> {
    let end_key = region.get_end_key();
    let start_key = region.get_start_key();
    if key >= start_key && (end_key.is_empty() || key <= end_key) {
        Ok(())
    } else {
        Err(Error::KeyNotInRegion(key.to_vec(), region.clone()))
    }
}

/// Check if key in region range [`start_key`, `end_key`).
pub fn check_key_in_region(key: &[u8], region: &metapb::Region) -> Result<()> {
    let end_key = region.get_end_key();
    let start_key = region.get_start_key();
    if key >= start_key && (end_key.is_empty() || key < end_key) {
        Ok(())
    } else {
        Err(Error::KeyNotInRegion(key.to_vec(), region.clone()))
    }
}

pub fn cf_name_to_num(cf_name: &str) -> usize {
    match cf_name {
        "write" => 0,
        "lock" => 1,
        "extra" => 2,
        _ => 0,
    }
}

/// Parse data of entry `index`.
///
/// # Panics
///
/// If `data` is corrupted, this function will panic.
// TODO: make sure received entries are not corrupted
#[inline]
pub fn parse_data_at<T: Message + Default>(data: &[u8], index: u64, tag: PeerTag) -> T {
    let mut result = T::default();
    result.merge_from_bytes(data).unwrap_or_else(|e| {
        panic!("{} data is corrupted at {}: {:?}", tag, index, e);
    });
    result
}

/// The largest capacity a reused per-peer encryption or decryption buffer
/// keeps between uses.
const MAX_RETAINED_CRYPT_BUF_CAPACITY: usize = 64 * 1024;

/// Frees a reused per-peer encryption or decryption buffer after a large
/// entry. Otherwise every peer keeps the largest entry it ever handled, which
/// slowly adds up on a store with many small regions. Small entries still reuse
/// the buffer.
pub(crate) fn release_oversized_crypt_buf(buf: &mut Vec<u8>) {
    if buf.capacity() > MAX_RETAINED_CRYPT_BUF_CAPACITY {
        *buf = Vec::new();
    }
}

pub fn try_parse_raft_cmd_with_encryption_state(
    tag: PeerTag,
    entry: &eraftpb::Entry,
    encryption_state: &mut EncryptionState,
    decryption_buf: &mut Vec<u8>,
) -> std::result::Result<RaftCmdRequest, EncryptionKeyError> {
    let mut data = entry.get_data();
    let proposal_ctx = ProposalContext::from_bytes(entry.get_context());
    let index = entry.index;
    if proposal_ctx.contains(ProposalContext::ENCRYPTED) {
        let timer = tikv_util::time::Instant::now_coarse();
        let encryption_header = data.get_u32();
        let encryption_key =
            encryption_state.switch_if_header_mismatch_and_cache(encryption_header)?;
        decryption_buf.truncate(0);
        encryption_key.decrypt(data, tag.id_ver.id(), entry.index as u32, decryption_buf);
        if !encryption_key.is_noop() {
            RAFT_ENTRY_CRYPT_DURATION
                .decrypt
                .observe(timer.saturating_elapsed().as_secs_f64());
        }
        let cmd = parse_data_at(decryption_buf, index, tag);
        release_oversized_crypt_buf(decryption_buf);
        Ok(cmd)
    } else {
        Ok(parse_data_at(data, index, tag))
    }
}

pub fn parse_raft_cmd(
    tag: PeerTag,
    entry: &eraftpb::Entry,
    encryption_key: Option<&EncryptionKey>,
    decryption_buf: &mut Vec<u8>,
) -> RaftCmdRequest {
    let mut encryption_state = encryption_key.to_encryption_state();
    try_parse_raft_cmd_with_encryption_state(tag, entry, &mut encryption_state, decryption_buf)
        .unwrap_or_else(|err| {
            panic!(
                "{} encryption key is not ready while decrypting raft entry {}: {}",
                tag, entry.index, err
            )
        })
}

#[derive(Clone, Copy, Debug, Default)]
pub struct PeerTag {
    pub store_id: u64,
    pub id_ver: RegionIdVer,
}

impl PeerTag {
    pub fn new(store_id: u64, id_ver: RegionIdVer) -> Self {
        Self { store_id, id_ver }
    }
}

impl Display for PeerTag {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "[{}:{}:{}]",
            self.store_id, self.id_ver.id, self.id_ver.ver
        )
    }
}

impl slog::Value for PeerTag {
    fn serialize(
        &self,
        _record: &Record<'_>,
        key: Key,
        serializer: &mut dyn Serializer,
    ) -> slog::Result {
        serializer.emit_str(key, &self.to_string())
    }
}

impl From<kvengine::ShardTag> for PeerTag {
    fn from(tag: kvengine::ShardTag) -> Self {
        Self {
            store_id: tag.engine_id,
            id_ver: RegionIdVer::new(tag.id_ver.id, tag.id_ver.ver),
        }
    }
}

impl trace_event::types::AsEventFieldValue for PeerTag {
    fn as_event_field_value(self) -> EventFieldValue {
        EventFieldValue::String(format!("{}", self))
    }
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Hash)]
pub struct RegionIdVer {
    id: u64,
    ver: u64,
}

impl RegionIdVer {
    pub fn new(id: u64, ver: u64) -> Self {
        Self { id, ver }
    }

    pub fn from_region(region: &metapb::Region) -> Self {
        Self::new(region.get_id(), region.get_region_epoch().get_version())
    }

    pub fn id(&self) -> u64 {
        self.id
    }

    pub fn ver(&self) -> u64 {
        self.ver
    }
}

pub(crate) const EMPTY_KEY: &[u8] = &[];
pub(crate) const RAW_INITIAL_END_KEY: &[u8] = &[255, 255, 255, 255, 255, 255, 255, 255];

// Get the `start_key` of current region in raw form.
pub fn raw_start_key(region: &metapb::Region) -> Vec<u8> {
    // only initialized region's start_key can be encoded, otherwise there must be
    // bugs somewhere.
    if region.start_key.is_empty() {
        return EMPTY_KEY.to_vec();
    }
    let mut slice = region.start_key.as_slice();
    decode_bytes(&mut slice, false).unwrap()
}

// Get the `end_key` of current region in raw form.
pub fn raw_end_key(region: &metapb::Region) -> Vec<u8> {
    // only initialized region's end_key can be encoded, otherwise there must be
    // bugs somewhere.
    if region.end_key.is_empty() {
        return RAW_INITIAL_END_KEY.to_vec();
    }
    let mut slice = region.end_key.as_slice();
    decode_bytes(&mut slice, false).unwrap()
}

pub fn region_has_peer(region: &metapb::Region, peer_id: u64) -> bool {
    region.get_peers().iter().any(|p| p.id == peer_id)
}

pub(crate) fn encode_split_flag_encryption_keys(encryption_keys: Vec<(u32, Vec<u8>)>) -> Vec<u8> {
    let mut buf = vec![];
    buf.put_u64(SPLIT_FLAG_ENCRYPTION_KEYS);
    buf.put_u32(encryption_keys.len() as u32);
    for (keyspace_id, key) in encryption_keys {
        buf.put_u32(keyspace_id);
        buf.put_u32(key.len() as u32);
        buf.extend_from_slice(&key);
    }
    buf
}

pub(crate) fn decode_split_flag_encryption_keys(mut flag_data: &[u8]) -> HashMap<u32, Vec<u8>> {
    let mut keyspace_encryption_keys = HashMap::new();
    let flag = flag_data.get_u64();
    assert_eq!(flag, SPLIT_FLAG_ENCRYPTION_KEYS);
    let mut num_keys = flag_data.get_u32();
    while num_keys > 0 {
        let keyspace_id = flag_data.get_u32();
        let key_len = flag_data.get_u32();
        let key = &flag_data[..key_len as usize];
        keyspace_encryption_keys.insert(keyspace_id, key.to_vec());
        flag_data = &flag_data[key_len as usize..];
        num_keys -= 1;
    }
    keyspace_encryption_keys
}

pub(crate) fn encode_split_flag_encryption_metas(encryption_metas: Vec<EncryptionMeta>) -> Vec<u8> {
    let mut buf = vec![];
    buf.put_u64(SPLIT_FLAG_ENCRYPTION_METAS);
    buf.put_u32(encryption_metas.len() as u32);
    for encryption_meta in encryption_metas {
        let encoded = encryption_meta.write_to_bytes().unwrap();
        buf.put_u32(encoded.len() as u32);
        buf.extend_from_slice(&encoded);
    }
    buf
}

pub(crate) fn decode_split_flag_encryption_metas(
    mut flag_data: &[u8],
) -> HashMap<u32, EncryptionMeta> {
    let mut keyspace_encryption_metas = HashMap::new();
    let flag = flag_data.get_u64();
    assert_eq!(flag, SPLIT_FLAG_ENCRYPTION_METAS);
    let mut num_keys = flag_data.get_u32();
    while num_keys > 0 {
        let key_len = flag_data.get_u32() as usize;
        let key_bytes = &flag_data[..key_len];
        let mut encryption_meta = EncryptionMeta::default();
        encryption_meta.merge_from_bytes(key_bytes).unwrap();
        keyspace_encryption_metas.insert(encryption_meta.keyspace_id, encryption_meta);
        flag_data = &flag_data[key_len..];
        num_keys -= 1;
    }
    keyspace_encryption_metas
}

pub struct PdIdAllocator {
    pd: Arc<dyn pd_client::PdClient>,
}

const ALLOCATE_ID_TIMEOUT: Duration = Duration::from_secs(30 * 60);

impl PdIdAllocator {
    pub fn new(pd: Arc<dyn pd_client::PdClient>) -> Self {
        Self { pd }
    }
}

#[async_trait]
impl kvengine::IdAllocator for PdIdAllocator {
    fn alloc_id(&self, count: usize) -> kvengine::Result<Vec<u64>> {
        let start = Instant::now();
        loop {
            match block_on(self.pd.batch_get_tso(count as u32)) {
                Ok(ts) => {
                    let last = ts.into_inner();
                    let first = last - count as u64 + 1;
                    return Ok((first..=last).collect());
                }
                Err(err) => {
                    error!("failed to allocate file id from PD {:?}", err);
                    std::thread::sleep(Duration::from_secs(3));
                    if start.saturating_elapsed() > ALLOCATE_ID_TIMEOUT {
                        return Err(kvengine::Error::ErrAllocId(
                            "allocate file id timeout".to_string(),
                        ));
                    }
                }
            }
        }
    }

    async fn alloc_id_async(&self, count: usize) -> kvengine::Result<Vec<u64>> {
        fail::fail_point!("rfstore::util::alloc_id_async_timeout", |_| {
            Err(kvengine::Error::ErrAllocId(
                "allocate file id timeout".to_string(),
            ))
        });

        let start = std::time::Instant::now();
        loop {
            match self.pd.batch_get_tso(count as u32).await {
                Ok(ts) => {
                    let last = ts.into_inner();
                    let first = last - count as u64 + 1;
                    return Ok((first..=last).collect());
                }
                Err(err) => {
                    error!("failed to allocate file id from PD {:?}", err);
                    let _ = GLOBAL_TIMER_HANDLE
                        .delay(std::time::Instant::now() + Duration::from_secs(3))
                        .compat()
                        .await;
                    if start.saturating_elapsed() > ALLOCATE_ID_TIMEOUT {
                        return Err(kvengine::Error::ErrAllocId(
                            "allocate file id timeout".to_string(),
                        ));
                    }
                }
            }
        }
    }
}

/// Removes a dependency and wakes a parent whose remaining dependencies permit
/// destruction. A self-dependency does not block destroying that same peer.
/// Returns whether the dependency was present and removed.
pub fn remove_dependent(
    rfengine: &rfengine::RfEngine,
    router: &RaftRouter,
    parent_id: u64,
    dependent_id: u64,
) -> bool {
    let (dependent_len, removed) = rfengine.remove_dependent_with_status(parent_id, dependent_id);
    let mut empty_or_only_self = dependent_len == 0;
    if dependent_len == 1 {
        rfengine.with_dependents(parent_id, |dependents| {
            empty_or_only_self = dependents.len() == 1 && dependents.contains(&parent_id);
        });
    }
    if empty_or_only_self {
        router.send_store(StoreMsg::DependentsEmpty(parent_id));
    }
    removed
}

pub struct CpuUtilCollector {
    cpu_util: Arc<AtomicUsize>,
    thread_prefix: String,
    process_id: Pid,
    thread_ids: Vec<Pid>,
    update_time: std::time::Instant,
    cpu_total: f64,
}

impl CpuUtilCollector {
    pub fn new(thread_prefix: String) -> Self {
        let process_id = tikv_util::sys::thread::process_id();
        let update_time = std::time::Instant::now();
        Self {
            cpu_util: Arc::new(AtomicUsize::new(0)),
            thread_prefix,
            process_id,
            thread_ids: vec![],
            update_time,
            cpu_total: 0.0,
        }
    }

    pub(crate) fn update(&mut self) {
        if self.thread_ids.is_empty() {
            let name_map = tikv_util::sys::thread::THREAD_NAME_HASHMAP.lock().unwrap();
            for (k, v) in name_map.iter() {
                if v.starts_with(&self.thread_prefix) {
                    self.thread_ids.push(*k);
                }
            }
            drop(name_map);
        }
        let mut new_cpu_total = 0.0;
        let now = std::time::Instant::now();
        for tid in &self.thread_ids {
            if let Ok(stat) = tikv_util::sys::thread::thread_stat(self.process_id, *tid) {
                new_cpu_total += stat.total_cpu_time();
            }
        }
        let delta_cpu_time = new_cpu_total - self.cpu_total;
        let delta_duration = now.saturating_duration_since(self.update_time);
        let cpu_util = (delta_cpu_time * 100.0 / delta_duration.as_secs_f64()) as usize;
        self.cpu_util.store(cpu_util, Relaxed);
        self.update_time = now;
        self.cpu_total = new_cpu_total;
    }

    pub(crate) fn get_cpu_util_ref(&self) -> CpuUtilRef {
        CpuUtilRef {
            cpu_util: self.cpu_util.clone(),
            thread_prefix: self.thread_prefix.clone(),
        }
    }
}

#[derive(Clone)]
pub struct CpuUtilRef {
    cpu_util: Arc<AtomicUsize>,
    thread_prefix: String,
}

impl CpuUtilRef {
    pub fn get_cpu_util(&self) -> usize {
        self.cpu_util.load(Relaxed)
    }

    pub fn thread_prefix(&self) -> &str {
        &self.thread_prefix
    }
}

pub struct KeysInfoFormatter<
    'a,
    T: 'a + AsRef<[u8]>,
    I: std::iter::DoubleEndedIterator<Item = &'a T>
        + std::iter::ExactSizeIterator<Item = &'a T>
        + Clone,
>(pub I);

impl<
    'a,
    T: 'a + AsRef<[u8]>,
    I: std::iter::DoubleEndedIterator<Item = &'a T>
        + std::iter::ExactSizeIterator<Item = &'a T>
        + Clone,
> fmt::Display for KeysInfoFormatter<'a, T, I>
{
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut it = self.0.clone();
        match it.len() {
            0 => write!(f, "(no key)"),
            1 => write!(
                f,
                "key {}",
                log_wrappers::Value::key(it.next().unwrap().as_ref())
            ),
            _ => write!(
                f,
                "{} keys range from {} to {}",
                it.len(),
                log_wrappers::Value::key(it.next().unwrap().as_ref()),
                log_wrappers::Value::key(it.next_back().unwrap().as_ref())
            ),
        }
    }
}

#[cfg(test)]
mod tests {
    use protobuf::Message;
    use tikv_util::sys::thread::StdThreadBuildWrapper;

    use super::*;

    #[test]
    fn test_release_oversized_crypt_buf() {
        let mut buf = Vec::with_capacity(MAX_RETAINED_CRYPT_BUF_CAPACITY);
        release_oversized_crypt_buf(&mut buf);
        assert_eq!(buf.capacity(), MAX_RETAINED_CRYPT_BUF_CAPACITY);

        let mut buf = Vec::with_capacity(MAX_RETAINED_CRYPT_BUF_CAPACITY + 1);
        release_oversized_crypt_buf(&mut buf);
        assert_eq!(buf.capacity(), 0);
    }

    #[test]
    #[ignore]
    fn test_cpu_util_collector() {
        let prefix = "cpu_util_test".to_string();
        let mut collector = CpuUtilCollector::new(prefix.clone());
        let cpu_ref = collector.get_cpu_util_ref();
        let mut handles = vec![];
        let sleep_micros = Arc::new(AtomicUsize::new(10));
        for i in 0..3 {
            let sleep_micros = sleep_micros.clone();
            let handle = std::thread::Builder::new()
                .name(format!("{}_{}", cpu_ref.thread_prefix(), i))
                .spawn_wrapper(move || {
                    let mut counter = 0u64;
                    loop {
                        // Busy work: incrementing a counter
                        counter = counter.wrapping_add(1);
                        if counter.is_multiple_of(1 << 20) {
                            let us = sleep_micros.load(Relaxed);
                            std::thread::sleep(Duration::from_micros(us as u64));
                        }
                    }
                })
                .unwrap();
            handles.push(handle);
        }
        for sleep_dur in [10, 100, 1000] {
            sleep_micros.store(sleep_dur, Relaxed);
            println!("sleep {}us", sleep_dur);
            for _ in 0..5 {
                std::thread::sleep(Duration::from_millis(100));
                collector.update();
                println!("cpu:{}", cpu_ref.get_cpu_util());
            }
        }
        assert_eq!(prefix, cpu_ref.thread_prefix());
    }

    #[test]
    fn test_split_flag_encryption_meta_roundtrip() {
        let mut meta1 = EncryptionMeta::default();
        meta1.set_keyspace_id(11);
        meta1.mut_current().set_file_id(101);
        meta1.mut_current().set_data_key_id(7);

        let mut meta2 = EncryptionMeta::default();
        meta2.set_keyspace_id(22);
        meta2.mut_current().set_file_id(202);
        meta2.mut_current().set_data_key_id(8);

        let encoded = encode_split_flag_encryption_metas(vec![meta1.clone(), meta2.clone()]);
        let decoded = decode_split_flag_encryption_metas(&encoded);

        assert_eq!(decoded.len(), 2);
        assert_eq!(
            decoded.get(&11).unwrap().write_to_bytes().unwrap(),
            meta1.write_to_bytes().unwrap()
        );
        assert_eq!(
            decoded.get(&22).unwrap().write_to_bytes().unwrap(),
            meta2.write_to_bytes().unwrap()
        );
    }

    #[test]
    fn test_peer_id_mismatch() {
        use kvproto::errorpb::{Error as RegionError, MismatchPeerId};

        let mut req = RaftCmdRequest::default();
        req.mut_header().mut_peer().set_id(1);
        check_peer_id(&req, 1).unwrap();

        let err = check_peer_id(&req, 2).unwrap_err();
        let region_err: RegionError = err.into();
        assert!(region_err.has_mismatch_peer_id());
        let mut mismatch_err = MismatchPeerId::default();
        mismatch_err.set_request_peer_id(1);
        mismatch_err.set_store_peer_id(2);
        assert_eq!(region_err.get_mismatch_peer_id(), &mismatch_err);
    }
}
