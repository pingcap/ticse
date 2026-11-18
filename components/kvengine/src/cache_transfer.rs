// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Memory-only preparation of a follower's current WRITE_CF SST cache.
//! A source lease is issued by the leader FSM only after the initial ACK.

use std::{
    collections::HashMap,
    convert::{TryFrom, TryInto},
    ops::Range,
    sync::{Arc, OnceLock},
    time::{Duration, Instant},
};

use anyhow::{Result, anyhow, ensure};
use bytes::{Buf, BufMut, Bytes};
use hyper::{Body, Request, Response, StatusCode, body::HttpBody};
use parking_lot::Mutex;
use security::{HttpClient, SecurityManager};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use xorf::BinaryFuse8;

use crate::{
    Engine, IdVer, WRITE_CF,
    metrics::{LEADER_CACHE_BATCH_TABLES, LEADER_CACHE_PUBLISHED_SIZE},
    shard::ShardRange,
    table::{
        BoundedDataSet, ChecksumType, VALUE_VERSION_LEN,
        blobtable::BlobRef,
        is_blob_ref, is_old_version,
        sstable::{BLOCK_FORMAT_V1, BlockCache, BlockCacheKey, CacheItem, Index, SsTable},
    },
};

/// Versioned internal status endpoint for a single SST batch.
pub const PATH: &str = "/kvengine/leader-cache/v1";
/// Maximum preparation wait after the initial pre-transfer ACK.
pub const TIMEOUT: Duration = Duration::from_millis(500);
const MAX_FRAME: usize = 1 << 20;
const MAX_REQUEST: usize = 16 << 10;
const MAX_POSITIONS: usize = 64;
const TABLES_PER_BATCH: usize = 8;
const FILTER: u32 = u32::MAX;
const INDEX: u32 = u32::MAX - 1;
// Opted-in v1 clients accept this flag in the group's examined-position count.
const ACCEPT_END_BLOCK_SCAN: &str = "x-tikv-cache-end-block-scan";
const END_BLOCK_SCAN: u32 = 1 << 31;

type Sessions = Arc<Mutex<HashMap<u128, (IdVer, Instant)>>>;

/// Directional admission is independent so two Stores can exchange leaders at
/// once.
pub struct CacheTransfer {
    concurrency: usize,
    transport: OnceLock<TransferClient>,
    sessions: Sessions,
    incoming: Arc<Semaphore>,
    responses: Arc<Semaphore>,
}

// The status runtime handles both ends of the authenticated HTTP data path.
// CRC, index encoding and block validation must not run on the DFS IO workers.
struct TransferClient {
    http: HttpClient,
    runtime: tokio::runtime::Handle,
}

/// Dropping the FSM's lease revokes subsequent fetches for this transfer.
pub struct SourceLease {
    token: u128,
    sessions: Sessions,
}

impl Drop for SourceLease {
    fn drop(&mut self) {
        self.sessions.lock().remove(&self.token);
    }
}

impl CacheTransfer {
    pub(crate) fn new(concurrency: usize) -> Self {
        Self {
            concurrency,
            transport: OnceLock::new(),
            sessions: Default::default(),
            incoming: Arc::new(Semaphore::new(concurrency)),
            responses: Arc::new(Semaphore::new(concurrency)),
        }
    }

    /// Install the internal client when the authenticated status server starts.
    pub fn configure(
        &self,
        security: &SecurityManager,
        runtime: &tokio::runtime::Handle,
    ) -> Result<()> {
        if self.concurrency != 0 {
            let client = security.http_client(hyper::Client::builder())?;
            ensure!(
                matches!(client, HttpClient::Https(_)),
                "cache transfer requires TLS"
            );
            let _ = self.transport.set(TransferClient {
                http: client,
                runtime: runtime.clone(),
            });
        }
        Ok(())
    }

    /// Both Store admission and an authenticated client must be available.
    pub fn enabled(&self) -> bool {
        self.concurrency != 0 && self.transport.get().is_some()
    }

    /// Authorize only this Region incarnation until its handoff deadline.
    pub fn begin(&self, token: u128, region: u64, version: u64) -> Option<SourceLease> {
        if tikv_util::sys::memory_usage_reaches_high_water(&mut 0) {
            return None;
        }
        let mut sessions = self.sessions.lock();
        if !self.enabled() || sessions.len() >= self.concurrency {
            return None;
        }
        sessions.insert(
            token,
            (IdVer::new(region, version), Instant::now() + TIMEOUT),
        );
        Some(SourceLease {
            token,
            sessions: self.sessions.clone(),
        })
    }

    /// Reserve a complete incoming task before spawning any work.
    pub fn try_receive(&self) -> Option<(OwnedSemaphorePermit, &tokio::runtime::Handle)> {
        let transport = self.transport.get()?;
        if tikv_util::sys::memory_usage_reaches_high_water(&mut 0) {
            return None;
        }
        Some((
            self.incoming.clone().try_acquire_owned().ok()?,
            &transport.runtime,
        ))
    }
}

// A frame owns its Store permit through HTTP consumption or cancellation.
struct ResponseFrame {
    bytes: Vec<u8>,
    _permit: OwnedSemaphorePermit,
}
impl AsRef<[u8]> for ResponseFrame {
    fn as_ref(&self) -> &[u8] {
        &self.bytes
    }
}

async fn bounded_body(mut body: Body, limit: usize) -> Result<Vec<u8>> {
    let mut buf = Vec::new();
    while let Some(chunk) = body.data().await {
        let chunk = chunk?;
        ensure!(chunk.len() <= limit - buf.len(), "oversized cache transfer");
        buf.extend_from_slice(&chunk);
    }
    Ok(buf)
}

// Positions FILTER and INDEX refer to whole-SST metadata. Other positions
// use the same immutable origin address as a normal current-version block read.
struct TransferTable {
    sst: SsTable,
    index: Option<Arc<Index>>,
    blocks: Range<usize>,
}

impl TransferTable {
    fn new(sst: SsTable, range: &ShardRange, cache: &BlockCache, need_blocks: bool) -> Self {
        let index = if need_blocks {
            match cache.peek_for_transfer(&sst.index_cache_key()) {
                Some(CacheItem::Index(index)) => Some(index),
                _ => None,
            }
        } else {
            None
        };
        let blocks = index.as_ref().map_or(0..0, |idx| {
            let (start, end) = idx.seek_overlap_blocks(range.data_bound());
            start..end
        });
        Self { sst, index, blocks }
    }

    fn key(&self, pos: u32) -> Option<BlockCacheKey> {
        match pos {
            FILTER => Some(self.sst.filter_cache_key()),
            INDEX => Some(self.sst.index_cache_key()),
            _ if self.blocks.contains(&(pos as usize)) => self
                .sst
                .transfer_block_key(self.index.as_ref()?, pos as usize),
            _ => None,
        }
    }

    fn export(&self, cache: &BlockCache, pos: u32, frame: &mut Vec<u8>) -> bool {
        let Some(key) = self.key(pos) else {
            return true;
        };
        let Some(item) = cache.peek_for_transfer(&key) else {
            return true;
        };
        // Reserve the record header, response header and trailing checksum.
        let size = 20 + item.size();
        if size + 20 > MAX_FRAME {
            return true;
        }
        if frame.len() + size + 4 > MAX_FRAME {
            return false;
        }
        let record = frame.len();
        frame.put_u32_le(pos);
        frame.put_u64_le(key.origin_id);
        frame.put_u32_le(key.origin_off);
        frame.put_u32_le(0);
        match (pos, item) {
            (FILTER, CacheItem::Filter(filter)) => frame.extend_from_slice(&filter.to_vec()),
            (INDEX, CacheItem::Index(index)) => {
                let Ok(checksum) = ChecksumType::try_from(self.sst.footer().checksum_type) else {
                    frame.truncate(record);
                    return true;
                };
                index.append_transfer_bytes(frame, checksum);
            }
            (_, CacheItem::Block(bytes)) if pos < INDEX => frame.extend_from_slice(&bytes),
            _ => {
                frame.truncate(record);
                return true;
            }
        }
        let len = (frame.len() - record - 20) as u32;
        frame[record + 16..record + 20].copy_from_slice(&len.to_le_bytes());
        true
    }

    // A source without a resident index cannot resolve any data position in
    // this SST. An ordinary block miss still counts as progress on this page.
    fn export_positions(
        &self,
        cache: &BlockCache,
        positions: impl ExactSizeIterator<Item = u32> + Clone,
        frame: &mut Vec<u8>,
        expires: Instant,
    ) -> Option<u32> {
        if self.index.is_none() && positions.clone().all(|pos| pos < INDEX) {
            return Some(END_BLOCK_SCAN | positions.len() as u32);
        }
        let mut examined = 0;
        for pos in positions {
            if Instant::now() >= expires {
                return None;
            }
            if !self.export(cache, pos, frame) {
                break;
            }
            examined += 1;
        }
        Some(examined)
    }

    fn import(&self, cache: &BlockCache, requested: &[u32], frame: &[u8]) -> Result<(usize, bool)> {
        ensure!(frame.len() >= 16, "short cache frame");
        let (mut body, mut crc) = frame.split_at(frame.len() - 4);
        ensure!(
            crc32fast::hash(body) == crc.get_u32_le() && body.get_u64_le() == self.sst.id(),
            "cache frame checksum or SST mismatch"
        );
        let progress = body.get_u32_le();
        let count = (progress & !END_BLOCK_SCAN) as usize;
        ensure!(
            count > 0 && count <= requested.len(),
            "invalid cache batch progress"
        );
        let mut pending = &requested[..count];
        while !body.is_empty() {
            ensure!(body.len() >= 20, "short cache record");
            let pos = body.get_u32_le();
            let key = BlockCacheKey::new(body.get_u64_le(), body.get_u32_le());
            let size = body.get_u32_le() as usize;
            let slot = pending
                .iter()
                .position(|&p| p == pos)
                .ok_or_else(|| anyhow!("unexpected cache position"))?;
            pending = &pending[slot + 1..];
            ensure!(
                size <= body.len() && self.key(pos) == Some(key),
                "invalid cache record"
            );
            let (payload, rest) = body.split_at(size);
            body = rest;
            // Each item owns its allocation so eviction releases its full weight.
            let item = match pos {
                FILTER => {
                    ensure!(
                        size + 12 == self.sst.filter_size() as usize && valid_filter(payload),
                        "invalid transferred filter"
                    );
                    CacheItem::Filter(Arc::new(
                        BinaryFuse8::try_from_bytes(&Bytes::copy_from_slice(payload))
                            .map_err(|e| anyhow!(e))?,
                    ))
                }
                INDEX => {
                    ensure!(
                        size as u64 == self.sst.current_index_size(),
                        "index length mismatch"
                    );
                    let index = self
                        .sst
                        .decode_transfer_index(Bytes::copy_from_slice(payload))?;
                    ensure!(index.num_blocks() > 0, "empty transferred index");
                    CacheItem::Index(index)
                }
                _ => {
                    let index = self
                        .index
                        .as_ref()
                        .ok_or_else(|| anyhow!("missing block index"))?;
                    ensure!(
                        valid_block(index, pos as usize, payload),
                        "invalid transferred block"
                    );
                    CacheItem::Block(Bytes::copy_from_slice(payload))
                }
            };
            let kind = match pos {
                FILTER => "filter",
                INDEX => "index",
                _ => "data",
            };
            if cache.publish_transfer(key, item) {
                LEADER_CACHE_PUBLISHED_SIZE
                    .with_label_values(&[kind])
                    .observe(size as f64);
            }
        }
        Ok((count, progress & END_BLOCK_SCAN != 0))
    }
}

impl Engine {
    fn find_transfer_table(
        &self,
        region: IdVer,
        file: u64,
        smallest: &[u8],
    ) -> Option<(SsTable, ShardRange)> {
        let shard = self.get_shard(region.id)?;
        if shard.ver != region.ver {
            return None;
        }
        let data = shard.get_data();
        let table = data.cfs[WRITE_CF]
            .levels
            .iter()
            .filter_map(|level| {
                let i = level
                    .tables
                    .binary_search_by(|t| t.smallest()[..].cmp(smallest))
                    .ok()?;
                level.tables.get(i)
            })
            .find(|table| table.id() == file && table.overlap_bound(shard.data_bound()))?;
        Some((table.clone(), shard.range.clone()))
    }

    // A request starts with its lease token. Each length-delimited group contains
    // a file ID, its smallest key and up to 64 positions. Responses preserve
    // group order. A short response acknowledges just the examined positions.
    fn export_cache_frame(
        &self,
        mut request: &[u8],
        accept_end_block_scan: bool,
    ) -> Option<Vec<u8>> {
        if request.len() < 16 {
            return None;
        }
        let token = request.get_u128_le();
        let (region, expires) = *self.cache_transfer.sessions.lock().get(&token)?;
        let mut frame = Vec::new();
        let mut groups = 0;
        while !request.is_empty() {
            if request.len() < 2 || groups == TABLES_PER_BATCH || Instant::now() >= expires {
                return None;
            }
            if frame.len() + 20 > MAX_FRAME {
                break;
            }
            let size = request.get_u16_le() as usize;
            let (mut group, rest) = request.split_at_checked(size)?;
            request = rest;
            if group.len() < 10 {
                return None;
            }
            let file = group.get_u64_le();
            let key_len = group.get_u16_le() as usize;
            let (smallest, positions) = group.split_at_checked(key_len)?;
            if positions.is_empty()
                || !positions.len().is_multiple_of(4)
                || positions.len() > MAX_POSITIONS * 4
            {
                return None;
            }
            let begin = frame.len();
            frame.put_u32_le(0); // group length
            frame.put_u64_le(file);
            frame.put_u32_le(0); // positions examined, including source misses
            let positions = positions
                .chunks_exact(4)
                .map(|p| u32::from_le_bytes(p.try_into().unwrap()));
            let requested = positions.len() as u32;
            let progress =
                if let Some((sst, range)) = self.find_transfer_table(region, file, smallest) {
                    let need_blocks = positions.clone().any(|pos| pos < INDEX);
                    let table = TransferTable::new(sst, &range, &self.cache, need_blocks);
                    table.export_positions(&self.cache, positions, &mut frame, expires)?
                } else {
                    END_BLOCK_SCAN | requested
                };
            let count = progress & !END_BLOCK_SCAN;
            if count == 0 {
                frame.truncate(begin);
                break;
            }
            let progress = if accept_end_block_scan {
                progress
            } else {
                count
            };
            frame[begin + 12..begin + 16].copy_from_slice(&progress.to_le_bytes());
            let crc = crc32fast::hash(&frame[begin + 4..]);
            frame.put_u32_le(crc);
            let size = frame.len() - begin - 4;
            frame[begin..begin + 4].copy_from_slice(&(size as u32).to_le_bytes());
            groups += 1;
            if count != requested {
                break;
            }
        }
        if groups == 0 {
            return None;
        }
        LEADER_CACHE_BATCH_TABLES.observe(groups as f64);
        Some(frame)
    }

    /// Serve one bounded batch to an authenticated holder of a live source
    /// lease.
    pub async fn serve_cache_transfer(&self, req: Request<Body>) -> Response<Body> {
        let serve = async {
            let permit = self
                .cache_transfer
                .responses
                .clone()
                .try_acquire_owned()
                .ok()?;
            let accept_end_block_scan = req.headers().contains_key(ACCEPT_END_BLOCK_SCAN);
            let buf = bounded_body(req.into_body(), MAX_REQUEST).await.ok()?;
            let bytes = self.export_cache_frame(&buf, accept_end_block_scan)?;
            Some(Body::from(Bytes::from_owner(ResponseFrame {
                bytes,
                _permit: permit,
            })))
        };
        match tokio::time::timeout(TIMEOUT, serve).await {
            Ok(Some(body)) => Response::new(body),
            _ => Response::builder()
                .status(StatusCode::SERVICE_UNAVAILABLE)
                .body(Body::empty())
                .unwrap(),
        }
    }

    /// Pull missing entries for at most eight live SSTs in one network round
    /// trip. The peer FSM owns receive admission and the handoff deadline.
    pub async fn pull_region_cache(&self, region: IdVer, token: u128, address: &str) -> Result<()> {
        let deadline = Instant::now() + TIMEOUT;
        let authority = address.parse::<hyper::http::uri::Authority>()?;
        let uri = hyper::Uri::builder()
            .scheme("https")
            .authority(authority)
            .path_and_query(PATH)
            .build()?;
        let transport = self
            .cache_transfer
            .transport
            .get()
            .ok_or_else(|| anyhow!("cache transfer disabled"))?;
        let pull = Pull {
            engine: self,
            region,
            token,
            client: &transport.http,
            uri,
            deadline,
        };
        let (mut level, mut slot) = (0, 0);
        while Instant::now() < deadline {
            let mut window = Vec::with_capacity(TABLES_PER_BATCH);
            {
                let shard = self
                    .get_shard_with_ver(region.id, region.ver)
                    .map_err(|e| anyhow!("{e}"))?;
                let data = shard.get_data();
                while window.len() < TABLES_PER_BATCH && Instant::now() < deadline {
                    let Some(tables) = data.cfs[WRITE_CF].levels.get(level) else {
                        break;
                    };
                    let (lo, hi) = shard.data_bound().get_overlap_data_sets(&tables.tables);
                    slot = slot.max(lo);
                    if slot >= hi {
                        level += 1;
                        slot = 0;
                        continue;
                    }
                    let sst = &tables.tables[slot];
                    slot += 1;
                    if 28 + sst.smallest().len() + 4 * MAX_POSITIONS <= MAX_REQUEST {
                        window.push(TableRequest::new(sst, &self.cache));
                    }
                }
            }
            if window.is_empty() {
                break;
            }
            pull.warm_tables(&mut window).await?;
        }
        Ok(())
    }
}

// Only physical identities and positions cross a network await. Holding an SST
// here can keep a whole in-memory file or an evicted index alive.
struct TableRequest {
    file: u64,
    smallest: Vec<u8>,
    next_block: Option<usize>,
    positions: Vec<u32>,
}

impl TableRequest {
    fn new(sst: &SsTable, cache: &BlockCache) -> Self {
        let mut positions = Vec::with_capacity(MAX_POSITIONS);
        if sst.filter_size() > 0 && cache.missing_for_transfer(&sst.filter_cache_key()) {
            positions.push(FILTER);
        }
        if cache.missing_for_transfer(&sst.index_cache_key()) {
            positions.push(INDEX);
        }
        Self {
            file: sst.id(),
            smallest: sst.smallest().to_vec(),
            next_block: Some(0),
            positions,
        }
    }
}

struct Pull<'a> {
    engine: &'a Engine,
    region: IdVer,
    token: u128,
    client: &'a HttpClient,
    uri: hyper::Uri,
    deadline: Instant,
}

impl Pull<'_> {
    fn resolve(&self, request: &TableRequest, need_blocks: bool) -> Option<TransferTable> {
        let (sst, range) =
            self.engine
                .find_transfer_table(self.region, request.file, &request.smallest)?;
        Some(TransferTable::new(
            sst,
            &range,
            &self.engine.cache,
            need_blocks,
        ))
    }

    async fn warm_tables(&self, tables: &mut [TableRequest]) -> Result<()> {
        self.fetch(tables).await?;
        while tables.iter().any(|t| t.next_block.is_some()) && Instant::now() < self.deadline {
            for request in tables.iter_mut() {
                let Some(next) = request.next_block.take() else {
                    continue;
                };
                let Some(table) = self.resolve(request, true) else {
                    continue;
                };
                let start = next.max(table.blocks.start);
                let end = table.blocks.end.min(start + MAX_POSITIONS);
                for pos in start..end {
                    if table
                        .key(pos as u32)
                        .is_some_and(|key| self.engine.cache.missing_for_transfer(&key))
                    {
                        request.positions.push(pos as u32);
                    }
                }
                request.next_block = (end < table.blocks.end).then_some(end);
            }
            self.fetch(tables).await?;
            tokio::task::yield_now().await;
        }
        Ok(())
    }

    async fn fetch(&self, tables: &mut [TableRequest]) -> Result<()> {
        while Instant::now() < self.deadline {
            let mut buf = Vec::new();
            buf.put_u128_le(self.token);
            let mut requested = Vec::with_capacity(tables.len());
            for (slot, table) in tables.iter().enumerate() {
                let positions = &table.positions;
                if positions.is_empty() {
                    continue;
                }
                let key = &table.smallest;
                let size = 10 + key.len() + 4 * positions.len();
                if buf.len() + 2 + size > MAX_REQUEST {
                    break;
                }
                buf.put_u16_le(size as u16);
                buf.put_u64_le(table.file);
                buf.put_u16_le(key.len() as u16);
                buf.extend_from_slice(key);
                for &pos in positions {
                    buf.put_u32_le(pos);
                }
                requested.push(slot);
            }
            if requested.is_empty() {
                break;
            }
            let response = self
                .client
                .request(
                    Request::post(self.uri.clone())
                        .header(ACCEPT_END_BLOCK_SCAN, "1")
                        .body(Body::from(buf))?,
                )
                .await?;
            ensure!(response.status().is_success(), "cache transfer declined");
            let response = bounded_body(response.into_body(), MAX_FRAME).await?;
            let mut body = response.as_slice();
            ensure!(!body.is_empty(), "empty cache batch");
            for slot in requested {
                if body.is_empty() || Instant::now() >= self.deadline {
                    break;
                }
                ensure!(body.len() >= 4, "short cache batch");
                let len = body.get_u32_le() as usize;
                let (frame, rest) = body
                    .split_at_checked(len)
                    .ok_or_else(|| anyhow!("invalid cache batch"))?;
                body = rest;
                let request = &mut tables[slot];
                let need_blocks = request.positions[0] < INDEX;
                let live = self.resolve(request, need_blocks);
                if let Some(table) = live.filter(|t| !need_blocks || t.index.is_some()) {
                    let (count, end_block_scan) =
                        table.import(&self.engine.cache, &request.positions, frame)?;
                    request.positions.drain(..count);
                    if end_block_scan {
                        request.next_block = None;
                    }
                } else {
                    request.positions.clear();
                    request.next_block = None;
                }
            }
            if Instant::now() < self.deadline {
                ensure!(body.is_empty(), "extra cache groups");
            }
        }
        Ok(())
    }
}

fn valid_filter(payload: &[u8]) -> bool {
    if payload.len() < 20 {
        return false;
    }
    let mut params = &payload[8..];
    let segment = u64::from(params.get_u32_le());
    let mask = u64::from(params.get_u32_le());
    let count = u64::from(params.get_u32_le());
    segment.is_power_of_two()
        && mask == segment - 1
        && count > 0
        && count.is_multiple_of(segment)
        && count + 2 * segment == params.len() as u64
}

// Validate every slice the foreground BlockIterator will construct, including
// the user metadata and the fixed-width blob reference consumed by value
// decoding.
fn valid_block(index: &Index, position: usize, mut block: &[u8]) -> bool {
    if block.len() < 10 || block.get_u32_le() != BLOCK_FORMAT_V1 {
        return false;
    }
    let n = block.get_u32_le() as usize;
    if n == 0 || n > (block.len() - 2) / 4 {
        return false;
    }
    let (mut offsets, mut data) = block.split_at(n * 4);
    let prefix = data.get_u16_le() as usize;
    if data.len() < prefix || offsets.get_u32_le() != 0 {
        return false;
    }
    let (prefix, entries) = data.split_at(prefix);
    let mut previous_suffix = None;
    let mut from = 0;
    for i in 0..n {
        let to = if i + 1 == n {
            entries.len()
        } else {
            offsets.get_u32_le() as usize
        };
        let Some(mut entry) = entries.get(from..to) else {
            return false;
        };
        if entry.len() < 2 {
            return false;
        }
        let diff = entry.get_u16_le() as usize;
        let Some(suffix) = entry.get(..diff) else {
            return false;
        };
        if i == 0 && !index.matches_block_key(position, prefix, suffix)
            || previous_suffix.is_some_and(|previous| previous >= suffix)
        {
            return false;
        }
        previous_suffix = Some(suffix);
        let Some((&meta, tail)) = entry.get(diff..).and_then(|v| v.split_first()) else {
            return false;
        };
        let versions = VALUE_VERSION_LEN * (1 + usize::from(is_old_version(meta)));
        let Some((&user_len, value)) = tail.get(versions..).and_then(|v| v.split_first()) else {
            return false;
        };
        if value.len() < user_len as usize
            || (is_blob_ref(meta) && value.len() - user_len as usize != size_of::<BlobRef>())
        {
            return false;
        }
        from = to;
    }
    true
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        EncryptionState,
        table::{
            ChecksumType, InnerKey, NO_COMPRESSION, Value,
            file::InMemFile,
            sstable::{BlockCacheType, Builder},
        },
    };

    #[test]
    fn test_cache_transfer_shared_sst_and_invalid_frames() {
        let mut builder = Builder::new(41, 256, NO_COMPRESSION, 1, ChecksumType::Crc32, None);
        let value = Value::new_with_meta_version(0, 1, 0, &[42; 64]);
        for i in 0..64 {
            builder
                .add(
                    InnerKey::from_inner_buf(format!("key{i:04}").as_bytes()),
                    &value,
                    None,
                )
                .unwrap();
        }
        let mut bytes = Vec::new();
        builder.finish(0, &mut bytes).unwrap();
        let bytes = Bytes::from(bytes);
        let file = Arc::new(InMemFile::new(41, bytes.clone()));
        let cache = || BlockCache::new(BlockCacheType::Quick, 8 << 20, 256);
        let src = cache();
        let dst = cache();
        let open = |cache| SsTable::new(file.clone(), cache, EncryptionState::Disabled).unwrap();
        let sst = open(src.clone());
        let index = sst.load_index(true);
        let mut encoded = Vec::new();
        index.append_transfer_bytes(&mut encoded, ChecksumType::Crc32);
        let offset = sst.index_offset() as usize;
        assert_eq!(
            encoded,
            bytes[offset..offset + sst.current_index_size() as usize]
        );
        // Split inside a block, keeping the physical SST shared across both children.
        let start = [index.clone_block_key(3).to_vec(), vec![0]].concat();
        let end = index.clone_block_key(7).to_vec();
        let range = ShardRange::new(&start, &end);
        let source = TransferTable::new(sst, &range, &src, true);
        assert_eq!(source.blocks, 3..7);
        let target = TransferTable::new(open(dst.clone()), &range, &dst, false);

        let frame = |table: &TransferTable, cache: &BlockCache, positions: &[u32]| {
            let mut frame = Vec::new();
            frame.put_u64_le(41);
            frame.put_u32_le(0);
            let expires = Instant::now() + TIMEOUT;
            let progress = table
                .export_positions(cache, positions.iter().copied(), &mut frame, expires)
                .unwrap();
            frame[8..12].copy_from_slice(&progress.to_le_bytes());
            frame.put_u32_le(crc32fast::hash(&frame));
            frame
        };
        // Both requests yield no records. Only a missing source index ends the scan.
        let cold = TransferTable::new(open(dst.clone()), &range, &dst, true);
        for (table, cache, end) in [(&cold, &dst, true), (&source, &src, false)] {
            let bytes = frame(table, cache, &[3]);
            assert_eq!(target.import(&dst, &[3], &bytes).unwrap(), (1, end));
        }
        for pos in 0..index.num_blocks() {
            source
                .sst
                .load_block(&index, pos, &mut Vec::new(), &mut Vec::new(), true)
                .unwrap();
        }
        let metadata = frame(&source, &src, &[INDEX]);
        target.import(&dst, &[INDEX], &metadata).unwrap();
        let target = TransferTable::new(open(dst.clone()), &range, &dst, true);
        let positions = [2, 3, 4, 5, 6, 7];
        let data = frame(&source, &src, &positions);

        // A wrong origin address is rejected even with a valid frame checksum.
        let mut wrong_origin = data.clone();
        wrong_origin[16] ^= 1;
        let crc_at = wrong_origin.len() - 4;
        let crc = crc32fast::hash(&wrong_origin[..crc_at]);
        wrong_origin[crc_at..].copy_from_slice(&crc.to_le_bytes());
        target.import(&dst, &positions, &wrong_origin).unwrap_err();
        target
            .import(&dst, &positions, &data[..data.len() - 1])
            .unwrap_err();
        let key = target.sst.transfer_block_key(&index, 3).unwrap();
        assert!(dst.missing_for_transfer(&key));

        target.import(&dst, &positions, &data).unwrap();
        for pos in positions {
            let key = target.sst.transfer_block_key(&index, pos as usize).unwrap();
            assert_eq!(dst.get(&key).is_some(), (3..7).contains(&pos));
        }
        let bytes = dst.get(&key).unwrap();
        assert!(valid_block(&index, 3, &bytes));
        assert!(!valid_block(&index, 4, &bytes));
        assert!(!valid_block(&index, 3, &bytes[..9]));
        assert!(!valid_filter(&[0; 32]));
    }
}
