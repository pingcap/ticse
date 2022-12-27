// Copyright 2023 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    borrow::Cow,
    collections::{HashMap, HashSet},
    fs,
    fs::File,
    io::{BufReader, Read, Seek, SeekFrom, Write},
    mem,
    path::PathBuf,
    str::FromStr,
    sync::{Arc, Mutex},
    time::Duration,
};

use api_version::api_v2;
use bytes::{Buf, BufMut, Bytes, BytesMut};
use futures::{future::ok, TryStreamExt};
use http::{header, Method, Response, StatusCode};
use hyper::Body;
use kvengine::{
    dfs,
    dfs::Options,
    table::{
        sstable::{Builder, LZ4_COMPRESSION, NO_COMPRESSION, ZSTD_COMPRESSION},
        Value,
    },
    UserMeta,
};
use pd_client::PdClient;
use tikv_util::{
    error, info,
    mpsc::{Receiver, Sender},
    time::Instant,
    warn,
};

pub(crate) const MAX_IN_MEM_SIZE: usize = 256 * 1024 * 1024;

const SST_FILE_SIZE: usize = 32 * 1024 * 1024;
const BLOCK_SIZE: usize = 64 * 1024;
const ZSTD_COMPRESSION_LEVEL: i32 = 3;
const FLUSH_FILE_CONCURRENCY: usize = 8;
const CREATE_FILE_CONCURRENCY: usize = 32;

const ALLOCATE_ID_TIMEOUT: Duration = Duration::from_secs(10 * 60);

pub(crate) async fn handle_load_data(
    manager: Arc<LoadDataManager>,
    req: hyper::Request<hyper::Body>,
) -> hyper::Result<hyper::Response<hyper::Body>> {
    let query = req.uri().query().unwrap_or("");
    let query_pairs: HashMap<_, _> = url::form_urlencoded::parse(query.as_bytes()).collect();
    let cluster_id = get_u64_param(&query_pairs, "cluster_id").unwrap_or_default();
    if cluster_id != manager.ctx.pd.get_cluster_id().unwrap() {
        return Ok(make_response(
            StatusCode::BAD_REQUEST,
            "cluster id mismatch",
        ));
    }
    let task_id = get_u64_param(&query_pairs, "task_id").unwrap_or_default();
    if task_id == 0 {
        return Ok(make_response(StatusCode::BAD_REQUEST, "task id is missing"));
    }
    match req.method() {
        &Method::GET => {
            if let Some(states) = manager.get_task_states(task_id) {
                let json = serde_json::to_string(&states).unwrap();
                Ok(Response::builder()
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(json.into())
                    .unwrap())
            } else {
                Ok(make_response(StatusCode::NOT_FOUND, "task id npt found"))
            }
        }
        &Method::POST => {
            if query_pairs.get("build").map(|x| x.as_ref()) == Some("true") {
                if !manager.has_task(task_id) {
                    Ok(make_response(StatusCode::NOT_FOUND, ""))
                } else {
                    let compression = query_pairs
                        .get("compression")
                        .map(|x| x.to_string())
                        .unwrap_or_default();
                    let body = get_body(req).await?;
                    manager.build(task_id, &compression, body);
                    Ok(make_response(StatusCode::OK, ""))
                }
            } else {
                if manager.has_task(task_id) {
                    Ok(make_response(StatusCode::BAD_REQUEST, "task exists"))
                } else {
                    let tenant_id = get_u64_param(&query_pairs, "tenant").unwrap_or_default();
                    let start_ts = get_u64_param(&query_pairs, "start_ts").unwrap_or_default();
                    let commit_ts = get_u64_param(&query_pairs, "commit_ts").unwrap_or_default();
                    let task_ctx = TaskContext {
                        task_id,
                        tenant_id,
                        start_ts,
                        commit_ts,
                    };
                    manager.init_task(task_ctx);
                    Ok(make_response(StatusCode::OK, ""))
                }
            }
        }
        &Method::PUT => {
            let chunk_id = get_u64_param(&query_pairs, "chunk_id").unwrap_or_default();
            if chunk_id == 0 {
                return Ok(make_response(
                    StatusCode::BAD_REQUEST,
                    "chunk id is missing",
                ));
            }
            let body = get_body(req).await?;
            manager.put_chunk(task_id, chunk_id, body.into());
            Ok(make_response(StatusCode::OK, "chunk added"))
        }
        &Method::DELETE => {
            if !manager.has_task(task_id) {
                Ok(make_response(StatusCode::NOT_FOUND, ""))
            } else {
                manager.delete(task_id);
                Ok(make_response(StatusCode::OK, "task deleted"))
            }
        }
        _ => Ok(make_response(StatusCode::BAD_REQUEST, "invalid method")),
    }
}

fn get_u64_param(query_pairs: &HashMap<Cow<str>, Cow<str>>, name: &str) -> Option<u64> {
    if let Some(x) = query_pairs.get(name) {
        u64::from_str(x).map_or(None, |x| Some(x))
    } else {
        None
    }
}

async fn get_body(req: hyper::Request<hyper::Body>) -> hyper::Result<Vec<u8>> {
    let length = req
        .headers()
        .get(header::CONTENT_LENGTH)
        .map(|x| usize::from_str(x.to_str().unwrap_or_default()).unwrap_or_default())
        .unwrap_or_default();
    let mut body = Vec::with_capacity(length);
    req.into_body()
        .try_for_each(|bytes| {
            body.extend(bytes);
            ok(())
        })
        .await?;
    Ok(body)
}

fn make_response<T>(status_code: StatusCode, message: T) -> Response<Body>
where
    T: Into<Body>,
{
    Response::builder()
        .status(status_code)
        .body(message.into())
        .unwrap()
}

pub struct KvPair {
    key: Bytes,
    val: Bytes,
}

impl KvPair {
    fn new(key: Bytes, val: Bytes) -> KvPair {
        Self { key, val }
    }
}

pub struct KvPairsReader {
    file_idx: usize,
    key_buf: Vec<u8>,
    val_buf: Vec<u8>,
    val_base_len: usize,
    count: usize,
    idx: usize,
    buf_reader: BufReader<File>,
}

impl KvPairsReader {
    fn new(file_idx: usize, start_ts: u64, commit_ts: u64, count: usize, mut file: File) -> Self {
        file.seek(SeekFrom::Start(0)).unwrap();
        let buf_reader = BufReader::with_capacity(64 * 1024, file);
        let um = UserMeta::new(start_ts, commit_ts);
        let val_buf = Value::encode_buf(0, &um.to_array(), commit_ts, &[]);
        let val_base_len = val_buf.len();
        Self {
            file_idx,
            key_buf: vec![],
            val_buf,
            val_base_len,
            count,
            idx: 0,
            buf_reader,
        }
    }

    fn key(&self) -> &[u8] {
        &self.key_buf
    }

    fn valid(&self) -> bool {
        self.idx <= self.count
    }

    fn next(&mut self) {
        self.idx += 1;
        if self.idx > self.count {
            return;
        }
        let mut key_len_buf = [0u8; 2];
        self.buf_reader.read_exact(&mut key_len_buf[..]).unwrap();
        let key_len = u16::from_le_bytes(key_len_buf);
        self.key_buf.resize(key_len as usize, 0);
        self.buf_reader.read_exact(&mut self.key_buf[..]).unwrap();
        let mut val_len_buf = [0u8; 4];
        self.buf_reader.read_exact(&mut val_len_buf[..]).unwrap();
        let val_len = u32::from_le_bytes(val_len_buf);
        self.val_buf.resize(self.val_base_len + val_len as usize, 0);
        self.buf_reader
            .read_exact(&mut self.val_buf[self.val_base_len..])
            .unwrap();
    }
}

#[derive(Default, Debug, Serialize, Deserialize, Clone)]
#[serde(default)]
#[serde(rename_all = "kebab-case")]
pub struct SstMeta {
    pub id: u64,
    pub smallest: String,
    pub biggest: String,
    pub size: usize,
}

pub(crate) struct LoadTaskWorker {
    ctx: LoadDataContext,
    task_ctx: TaskContext,
    kv_pairs: Vec<KvPair>,
    in_mem_size: usize,
    file_idx: usize,
    readers: Vec<KvPairsReader>,
    scheduler: LoadTaskScheduler,
    receiver: Receiver<LoadTaskMsg>,
    handled_chunks: HashSet<u64>,
    cached_file_ids: Vec<u64>,
    file_tx: Sender<KvPairsReader>,
    file_rx: Receiver<KvPairsReader>,
}

pub(crate) enum LoadTaskMsg {
    AddChunk {
        chunk_id: u64,
        chunk_data: Bytes,
    },
    Build {
        chunk_ids: Vec<u64>,
        compression_type: u8,
    },
}

#[derive(Clone)]
pub(crate) struct LoadTaskScheduler {
    sender: Sender<LoadTaskMsg>,
    states: Arc<Mutex<LoadTaskStates>>,
}

impl LoadTaskScheduler {
    pub(crate) fn cancel(&self) {
        let mut states = self.states.lock().unwrap();
        states.canceled = true;
    }

    pub(crate) fn is_canceled(&self) -> bool {
        let states = self.states.lock().unwrap();
        states.canceled
    }
}

#[derive(Clone)]
pub(crate) struct LoadDataContext {
    dir: PathBuf,
    dfs: Arc<dyn dfs::DFS>,
    pd: Arc<dyn PdClient>,
    runtime: Arc<tokio::runtime::Runtime>,
    max_in_mem_size: usize,
}

#[derive(Copy, Clone)]
pub(crate) struct TaskContext {
    task_id: u64,
    tenant_id: u64,
    start_ts: u64,
    commit_ts: u64,
}

#[derive(Default, Debug, Serialize, Deserialize, Clone)]
#[serde(default)]
#[serde(rename_all = "kebab-case")]
pub struct LoadTaskStates {
    pub canceled: bool,
    pub flushed_files: usize,
    pub built_files: usize,
    pub created_files: usize,
    pub files: Vec<SstMeta>,
}

impl LoadTaskWorker {
    pub(crate) fn new(context: LoadDataContext, task_ctx: TaskContext) -> Self {
        let (sender, receiver) = tikv_util::mpsc::unbounded();
        let scheduler = LoadTaskScheduler {
            sender,
            states: Arc::new(Mutex::new(LoadTaskStates::default())),
        };
        let (file_tx, file_rx) = tikv_util::mpsc::unbounded();
        Self {
            ctx: context,
            task_ctx,
            kv_pairs: vec![],
            in_mem_size: 0,
            file_idx: 0,
            readers: vec![],
            scheduler,
            receiver,
            handled_chunks: Default::default(),
            cached_file_ids: vec![],
            file_tx,
            file_rx,
        }
    }

    pub(crate) fn run(&mut self) {
        while let Ok(msg) = self.receiver.recv() {
            match msg {
                LoadTaskMsg::AddChunk {
                    chunk_id,
                    chunk_data,
                } => {
                    self.handle_add_chunk(chunk_id, chunk_data);
                }
                LoadTaskMsg::Build {
                    chunk_ids,
                    compression_type,
                } => {
                    if !self.check_chunks(chunk_ids) {
                        self.scheduler.cancel();
                    } else {
                        self.build(compression_type);
                    }
                    return;
                }
            }
        }
    }

    fn finish(&mut self, files: Vec<SstMeta>) {
        let mut states = self.scheduler.states.lock().unwrap();
        if !states.canceled {
            states.files = files;
        }
    }

    pub(crate) fn get_scheduler(&self) -> LoadTaskScheduler {
        self.scheduler.clone()
    }

    pub(crate) fn handle_add_chunk(&mut self, chunk_id: u64, chunk_data: Bytes) {
        if self.handled_chunks.contains(&chunk_id) {
            warn!(
                "{} skip duplicated chunk {}",
                self.task_ctx.task_id, chunk_id
            );
            return;
        }
        self.handled_chunks.insert(chunk_id);
        let mut offset = 0;
        while offset < chunk_data.len() {
            let key_len = (&chunk_data[offset..]).get_u16_le();
            offset += 2;
            let key = chunk_data.slice(offset..offset + key_len as usize);
            offset += key_len as usize;
            let val_len = (&chunk_data[offset..]).get_u32_le();
            offset += 4;
            let val = chunk_data.slice(offset..offset + val_len as usize);
            offset += val_len as usize;
            self.kv_pairs.push(KvPair::new(key, val));
            self.in_mem_size += 2 + key_len as usize + 4 + val_len as usize;
        }
        if self.in_mem_size > self.ctx.max_in_mem_size {
            info!(
                "{} flush to local file on in_mem_size {}",
                self.task_ctx.task_id, self.in_mem_size
            );
            let ctx = self.ctx.clone();
            let kv_pairs = mem::take(&mut self.kv_pairs);
            let tx = self.file_tx.clone();
            let task_ctx = self.task_ctx;
            let file_idx = self.file_idx;
            let in_mem_size = self.in_mem_size;
            self.file_idx += 1;
            std::thread::spawn(move || {
                flush_to_local_file(ctx, kv_pairs, tx, task_ctx, file_idx, in_mem_size);
            });
            if self.file_idx + FLUSH_FILE_CONCURRENCY > self.readers.len() {
                let reader = self.file_rx.recv().unwrap();
                self.readers.push(reader);
            }
            self.in_mem_size = 0;
        }
    }

    fn alloc_file_id(&mut self) -> u64 {
        if let Some(id) = self.cached_file_ids.pop() {
            return id;
        }
        let start = Instant::now();
        let count = 64;
        loop {
            match futures::executor::block_on(self.ctx.pd.batch_get_tso(count as u32)) {
                Ok(ts) => {
                    let last = ts.into_inner();
                    let first = last - count as u64 + 1;
                    self.cached_file_ids = (first..=last).rev().collect();
                    return self.cached_file_ids.pop().unwrap();
                }
                Err(err) => {
                    error!("failed to allocate file id from PD {:?}", err);
                    std::thread::sleep(Duration::from_secs(1));
                    if start.saturating_elapsed() > ALLOCATE_ID_TIMEOUT {
                        panic!("allocate file id timeout");
                    }
                }
            }
        }
    }

    fn check_chunks(&mut self, chunk_ids: Vec<u64>) -> bool {
        for id in &chunk_ids {
            if !self.handled_chunks.contains(id) {
                error!("{} chunk {} is not handled", self.task_ctx.task_id, id);
                return false;
            }
        }
        true
    }

    fn build(&mut self, compression_type: u8) {
        if !self.kv_pairs.is_empty() {
            let kv_pairs = mem::take(&mut self.kv_pairs);
            flush_to_local_file(
                self.ctx.clone(),
                kv_pairs,
                self.file_tx.clone(),
                self.task_ctx,
                self.file_idx,
                self.in_mem_size,
            );
            self.file_idx += 1;
        }
        while self.readers.len() < self.file_idx {
            let reader = self.file_rx.recv().unwrap();
            self.readers.push(reader);
        }
        self.readers.sort_by(|a, b| a.file_idx.cmp(&b.file_idx));
        info!("{} start build", self.task_ctx.task_id);
        let (tx, rx) = tikv_util::mpsc::unbounded();
        let mut sent_count = 0;
        let mut recv_count = 0;
        let readers = mem::take(&mut self.readers);
        let mut merge_iter = MergeIterator::new(readers);
        let mut sst_metas = vec![];
        let mut errs = vec![];
        while merge_iter.valid() {
            let batch = self.read_batch(&mut merge_iter);
            if self.scheduler.is_canceled() || batch.is_empty() {
                break;
            }
            let file_id = self.alloc_file_id();
            self.spawn_build_file(file_id, batch, tx.clone(), compression_type);
            sent_count += 1;
            if sent_count > CREATE_FILE_CONCURRENCY {
                recv_count += 1;
                if let Err(err) = rx.recv().unwrap() {
                    error!("{} create file failed {}", self.task_ctx.task_id, err);
                    errs.push(err);
                    break;
                }
            }
        }
        for _ in 0..(sent_count - recv_count) {
            match rx.recv().unwrap() {
                Err(err) => {
                    error!("{} create file failed {}", self.task_ctx.task_id, err);
                    errs.push(err);
                }
                Ok(sst_meta) => {
                    sst_metas.push(sst_meta);
                }
            }
        }
        if !errs.is_empty() {
            self.scheduler.cancel();
            return;
        }
        sst_metas.sort_by(|a, b| a.id.cmp(&b.id));
        self.finish(sst_metas);
    }

    fn spawn_build_file(
        &self,
        file_id: u64,
        mut batch: BytesMut,
        sender: Sender<dfs::Result<SstMeta>>,
        compression_type: u8,
    ) {
        let ctx = self.ctx.clone();
        let task_id = self.task_ctx.task_id;
        self.ctx.runtime.spawn(async move {
            info!("{} start build sst file {}", task_id, file_id);
            let mut builder = Builder::new(
                file_id,
                BLOCK_SIZE,
                compression_type,
                ZSTD_COMPRESSION_LEVEL,
            );
            let mut offset = 0;
            while offset < batch.len() {
                let key_len = (&batch[offset..]).get_u16_le() as usize;
                offset += 2;
                let key = &batch[offset..offset + key_len];
                offset += key_len;
                let val_len = (&batch[offset..]).get_u32_le() as usize;
                offset += 4;
                let val = &batch[offset..offset + val_len];
                offset += val_len;
                builder.add(key, Value::decode(val));
            }
            batch.clear();
            builder.finish(0, &mut batch);
            let data = batch.freeze();
            let sst_meta = SstMeta {
                id: file_id,
                smallest: hex::encode(builder.get_smallest()),
                biggest: hex::encode(builder.get_biggest()),
                size: data.len(),
            };
            info!("{} finish build sst file {:?}", task_id, sst_meta);
            let opts = Options::new(0, 0);
            let res = ctx.dfs.create(file_id, data, opts).await.map(|_| sst_meta);
            sender.send(res).unwrap();
        });
    }

    fn read_batch(&mut self, merge_iter: &mut MergeIterator) -> BytesMut {
        let mut buf = BytesMut::with_capacity(SST_FILE_SIZE);
        while merge_iter.valid() {
            let key = merge_iter.key();
            let key_len = key.len();
            let val = merge_iter.value();
            let val_len = val.len();
            if buf.len() + 2 + key_len + 4 + val_len > buf.capacity() {
                return buf;
            }
            buf.put_u16_le(key_len as u16);
            buf.extend_from_slice(key);
            buf.put_u32_le(val_len as u32);
            buf.extend_from_slice(val);
            merge_iter.next();
        }
        buf
    }
}

fn flush_to_local_file(
    ctx: LoadDataContext,
    mut kv_pairs: Vec<KvPair>,
    tx: Sender<KvPairsReader>,
    task_ctx: TaskContext,
    file_idx: usize,
    in_mem_size: usize,
) {
    kv_pairs.sort_by(|a, b| a.key.cmp(&b.key));
    let path = ctx
        .dir
        .join(format!("kv_pairs_{}_{}", task_ctx.task_id, file_idx));
    let mut file = fs::OpenOptions::new()
        .create(true)
        .write(true)
        .read(true)
        .open(&path)
        .unwrap_or_else(|e| {
            panic!("failed to open file {:?} {:?}", path, e);
        });
    let mut capacity = in_mem_size;
    if task_ctx.tenant_id > 0 {
        capacity += api_v2::KEYSPACE_PREFIX_LEN * kv_pairs.len();
    }
    let mut buf: Vec<u8> = Vec::with_capacity(capacity);
    for pair in &kv_pairs {
        let mut key_len = pair.key.len();
        if task_ctx.tenant_id > 0 {
            key_len += api_v2::KEYSPACE_PREFIX_LEN;
        }
        buf.put_u16_le(key_len as u16);
        if task_ctx.tenant_id > 0 {
            let mut keyspace_prefix: [u8; api_v2::KEYSPACE_PREFIX_LEN] =
                (task_ctx.tenant_id as u32).to_be_bytes();
            keyspace_prefix[0] = api_v2::TXN_KEY_PREFIX;
            buf.extend_from_slice(keyspace_prefix.as_slice());
        }
        buf.extend_from_slice(pair.key.chunk());
        buf.put_u32_le(pair.val.len() as u32);
        buf.extend_from_slice(pair.val.chunk());
        if buf.len() >= 128 * 1024 {
            file.write(&buf).unwrap();
            buf.clear();
        }
    }
    if buf.len() > 0 {
        file.write(&buf).unwrap();
    }
    let reader = KvPairsReader::new(
        file_idx,
        task_ctx.start_ts,
        task_ctx.commit_ts,
        kv_pairs.len(),
        file,
    );
    tx.send(reader).unwrap();
}

struct MergeIterator {
    heap: Vec<Box<KvPairsReader>>,
}

impl MergeIterator {
    fn new(readers: Vec<KvPairsReader>) -> Self {
        let mut heap = Vec::with_capacity(readers.len());
        for mut reader in readers {
            reader.next();
            heap.push(Box::new(reader));
        }
        let mut it = Self { heap };
        it.init_heap();
        it
    }

    fn init_heap(&mut self) {
        for i in (0..self.heap.len() / 2).rev() {
            self.down(i);
        }
    }

    fn down(&mut self, i0: usize) -> bool {
        let n = self.heap.len();
        let mut i = i0;
        loop {
            let left = 2 * i + 1;
            if left >= n {
                break;
            }
            let right = left + 1;
            let j = if right < n && self.less(right, left) {
                right
            } else {
                left
            };
            if !self.less(j, i) {
                break;
            }
            self.heap.swap(i, j);
            i = j;
        }
        i > i0
    }

    fn less(&mut self, a: usize, b: usize) -> bool {
        self.heap[a].key() < self.heap[b].key()
    }

    fn key(&self) -> &[u8] {
        self.heap[0].key()
    }

    fn value(&self) -> &[u8] {
        &self.heap[0].val_buf
    }

    fn valid(&self) -> bool {
        !self.heap.is_empty()
    }

    fn next(&mut self) {
        let heap_len = self.heap.len();
        if heap_len == 0 {
            return;
        }
        let first = &mut self.heap[0];
        first.next();
        if !first.valid() {
            self.heap.swap(0, heap_len - 1);
            self.heap.pop();
        }
        self.down(0);
    }
}

pub(crate) struct LoadDataManager {
    running_tasks: Arc<dashmap::DashMap<u64, LoadTaskScheduler>>,
    ctx: LoadDataContext,
}

impl LoadDataManager {
    pub(crate) fn new(
        pd: Arc<dyn PdClient>,
        dir: PathBuf,
        dfs: Arc<dyn dfs::DFS>,
        runtime: Arc<tokio::runtime::Runtime>,
        max_in_mem_size: usize,
    ) -> Self {
        let context = LoadDataContext {
            pd,
            dir,
            dfs,
            runtime,
            max_in_mem_size,
        };
        Self {
            running_tasks: Arc::new(dashmap::DashMap::default()),
            ctx: context,
        }
    }

    pub(crate) fn get_task_states(&self, task_id: u64) -> Option<LoadTaskStates> {
        self.running_tasks
            .get(&task_id)
            .map(|x| x.states.lock().unwrap().clone())
    }

    pub(crate) fn has_task(&self, task_id: u64) -> bool {
        self.running_tasks.contains_key(&task_id)
    }

    pub(crate) fn init_task(&self, task_ctx: TaskContext) {
        let mut worker = LoadTaskWorker::new(self.ctx.clone(), task_ctx);
        let scheduler = worker.get_scheduler();
        std::thread::spawn(move || {
            worker.run();
        });
        self.running_tasks.insert(task_ctx.task_id, scheduler);
    }

    pub(crate) fn build(&self, task_id: u64, compression: &str, body: Vec<u8>) {
        let mut chunk_ids = vec![];
        let mut data = body.as_slice();
        while data.len() >= 8 {
            chunk_ids.push(data.get_u64_le());
        }
        let compression_type = match compression {
            "lz4" => LZ4_COMPRESSION,
            "zstd" => ZSTD_COMPRESSION,
            _ => NO_COMPRESSION,
        };
        let scheduler = self.running_tasks.get(&task_id).unwrap().clone();
        scheduler
            .sender
            .send(LoadTaskMsg::Build {
                chunk_ids,
                compression_type,
            })
            .unwrap();
    }

    pub(crate) fn put_chunk(&self, task_id: u64, chunk_id: u64, chunk_data: Bytes) {
        let scheduler = self.running_tasks.get(&task_id).unwrap().clone();
        scheduler
            .sender
            .send(LoadTaskMsg::AddChunk {
                chunk_id,
                chunk_data,
            })
            .unwrap();
    }

    pub(crate) fn delete(&self, task_id: u64) {
        if let Some((_, scheduler)) = self.running_tasks.remove(&task_id) {
            scheduler.cancel();
        }
    }
}

#[cfg(test)]
mod tests {
    use std::{collections::HashMap, sync::Arc, time::Duration};

    use bytes::{BufMut, BytesMut};
    use kvengine::{
        dfs,
        dfs::{Options, DFS},
        table::sstable::{InMemFile, SSTable},
        Iterator, UserMeta,
    };
    use rand::RngCore;
    use tikv_util::time::Instant;

    use crate::load_data::{LoadDataManager, TaskContext};

    #[test]
    fn test_load_data() {
        test_util::init_log_for_test();
        let dfs = Arc::new(dfs::InMemFS::new());
        let pd = Arc::new(test_raftstore::TestPdClient::new(1, false));
        let dir = tempfile::tempdir().unwrap();
        let runtime = Arc::new(
            tokio::runtime::Builder::new_multi_thread()
                .worker_threads(8)
                .enable_all()
                .build()
                .unwrap(),
        );
        let manager =
            LoadDataManager::new(pd, dir.into_path(), dfs.clone(), runtime, 8 * 1024 * 1024);
        let task_id = 10;
        let start_ts = 100;
        let commit_ts = 101;
        let task_ctx = TaskContext {
            task_id,
            tenant_id: 2,
            start_ts,
            commit_ts,
        };
        manager.init_task(task_ctx);
        assert!(manager.has_task(10));
        let mut buf = BytesMut::new();
        let mut rng = rand::thread_rng();
        let mut ref_store = HashMap::<Vec<u8>, Vec<u8>>::default();
        let mut chunk_ids = vec![];
        for i in 1..=10000000 {
            let r = rng.next_u64();
            let key = i_to_key(r);
            let r = rng.next_u64();
            let val = i_to_key(r);
            ref_store.insert(key.as_bytes().to_vec(), val.as_bytes().to_vec());
            buf.put_u16_le(key.len() as u16);
            buf.extend_from_slice(key.as_bytes());
            buf.put_u32_le(val.len() as u32);
            buf.extend_from_slice(val.as_bytes());
            if i % 10000 == 0 {
                manager.put_chunk(task_id, i, buf.freeze());
                chunk_ids.push(i);
                buf = BytesMut::new();
            }
        }
        let mut chunk_ids_buf = BytesMut::new();
        for chunk_id in chunk_ids {
            chunk_ids_buf.put_u64_le(chunk_id);
        }
        manager.build(task_id, "lz4", chunk_ids_buf.to_vec());
        let start = Instant::now();
        while start.saturating_elapsed() < Duration::from_secs(100) {
            let state = manager.get_task_states(task_id).unwrap();
            if state.files.len() > 0 {
                let mut last_key = vec![];
                let mut entry_count = 0;
                for file in state.files {
                    let file_data = dfs
                        .get_runtime()
                        .block_on(dfs.read_file(file.id, Options::new(0, 0)))
                        .unwrap();
                    let mem_file = Arc::new(InMemFile::new(file.id, file_data));
                    let sst_file = SSTable::new(mem_file, None, true).unwrap();
                    let mut iter = sst_file.new_iterator(false, false);
                    iter.rewind();
                    while iter.valid() {
                        entry_count += 1;
                        let key = iter.key();
                        let value = iter.value();
                        assert_eq!(value.version, commit_ts);
                        let um = UserMeta::from_slice(value.user_meta());
                        assert_eq!(um.start_ts, start_ts);
                        assert_eq!(ref_store.get(&key[4..]).unwrap().clone(), value.get_value());
                        assert!(last_key.as_slice() < key);
                        last_key = key.to_vec();
                        iter.next();
                    }
                }
                assert_eq!(entry_count, ref_store.len());
                return;
            } else {
                std::thread::sleep(Duration::from_millis(100));
            }
        }
        panic!("failed to load data");
    }

    fn i_to_key(i: u64) -> String {
        hex::encode(i.to_be_bytes().as_slice())
    }
}
