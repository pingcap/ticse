// Copyright 2024 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    cmp::Ordering, collections::HashMap, fs, io::Write, mem, path::PathBuf, sync::MutexGuard,
};

use bytes::{Buf, BufMut, Bytes};
use encryption::{DecrypterReader, EncrypterWriter, Iv};
use kvengine::{
    dfs::Options,
    table::{sstable::Builder, ChecksumType, InnerKey, Value},
    UserMeta,
};
use kvproto::encryptionpb::EncryptionMethod;
use rfengine::compress_lz4;
use tikv_util::{
    info,
    mpsc::{Receiver, Sender},
    time::Instant,
};

use crate::{
    check_point_storage::{LocalFileCheckPointStorage, LocalFileInfo},
    error::{Error, Result},
    kv::{KvPair, KvPairsReader, SstMeta},
    task::{
        get_batch_tso, set_inner_key_off_and_encryption_key, LoadDataContext, LoadTaskScheduler,
        TaskContext,
    },
};

const ZSTD_COMPRESSION_LEVEL: i32 = 3;
const FLUSH_FILE_CONCURRENCY: usize = 8;

pub trait DataHandler: Send {
    fn put_chunk(
        &mut self,
        writer_id: u64,
        chunk_data: Bytes,
        checkpoint_store: &mut MutexGuard<'_, LocalFileCheckPointStorage>,
    ) -> Result<()>;

    fn handle_flush(
        &mut self,
        flush_file_count: Option<usize>,
        checkpoint_store: &mut MutexGuard<'_, LocalFileCheckPointStorage>,
    ) -> Result<(bool, usize)>;

    fn inner_key_off_set(&self) -> bool;

    fn set_key_comm_prefix(&mut self, key_comm_prefix: Vec<u8>);

    fn take_readers(&mut self) -> Vec<KvPairsReader>;

    fn get_key_comm_prefix(&mut self) -> Vec<u8>;

    fn take_deuplicated_sst_metas(&mut self) -> Vec<SstMeta>;

    fn has_flushed(&self) -> bool;

    fn need_build(&self) -> bool;

    fn get_task_ctx(&self) -> &TaskContext;

    fn get_mut_task_ctx(&mut self) -> &mut TaskContext;

    fn recover_from_checkpoint(
        &mut self,
        checkpoint_store: &mut MutexGuard<'_, LocalFileCheckPointStorage>,
    ) -> Result<()>;
}

pub struct UnhandledReader {
    reader: Result<(KvPairsReader, Vec<u8>)>,
    handled_chunk_ids: HashMap<u64 /* writer_id */, u64 /* chunk_id */>,
    file_idx: usize,
    path: PathBuf,
    kv_count: usize,
}

pub struct UnorderedDataHandler {
    ctx: LoadDataContext,
    task_ctx: TaskContext,
    scheduler: LoadTaskScheduler,

    task_dir: PathBuf,
    kv_pairs: Vec<KvPair>,
    in_mem_size: usize,
    file_idx: usize,
    readers: Vec<KvPairsReader>,
    unhandled_readers: Vec<UnhandledReader>,
    file_tx: Sender<UnhandledReader>,
    file_rx: Receiver<UnhandledReader>,
    key_comm_prefix: Vec<u8>,

    max_in_mem_size: usize,
    flush_batch_size: usize,
}

impl DataHandler for UnorderedDataHandler {
    fn put_chunk(
        &mut self,
        _writer_id: u64,
        chunk_data: Bytes,
        checkpoint_store: &mut MutexGuard<'_, LocalFileCheckPointStorage>,
    ) -> Result<()> {
        let inner_key_off = self.task_ctx.inner_key_off.unwrap();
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
            let row_id_len = (&chunk_data[offset..]).get_u16_le();
            offset += 2;
            let row_id = chunk_data.slice(offset..offset + row_id_len as usize);
            offset += row_id_len as usize;

            let inner_key = key.slice(inner_key_off..);
            self.kv_pairs.push(KvPair::new(inner_key, val, row_id));
            self.in_mem_size += 2 + key_len as usize + 4 + val_len as usize;
        }

        if self.in_mem_size > self.max_in_mem_size {
            self.flush_mem_buf();
            if self.file_idx
                > self.readers.len() + self.unhandled_readers.len() + FLUSH_FILE_CONCURRENCY
            {
                self.recv_reader(1, checkpoint_store)?;
            }
        }
        self.try_recv_reader(checkpoint_store)?;
        Ok(())
    }

    fn handle_flush(
        &mut self,
        flush_file_count: Option<usize>,
        checkpoint_store: &mut MutexGuard<'_, LocalFileCheckPointStorage>,
    ) -> Result<(bool, usize)> {
        let file_count;
        match flush_file_count {
            Some(flush_file_count) => {
                if self.file_idx < flush_file_count {
                    self.flush(checkpoint_store)?
                } else {
                    self.try_recv_reader(checkpoint_store)?
                };
                file_count = flush_file_count;
            }
            None => {
                file_count = self.file_idx + if self.kv_pairs.is_empty() { 0 } else { 1 };
                info!(
                    "{} flush memory buffer, got file count {}",
                    self.task_ctx.task_id, file_count
                );
            }
        }
        if self.readers.len() >= file_count {
            info!(
                "{} has flushed file count {}",
                self.task_ctx.task_id, file_count
            );
            Ok((true, file_count))
        } else {
            Ok((false, file_count))
        }
    }

    fn set_key_comm_prefix(&mut self, key_comm_prefix: Vec<u8>) {
        self.key_comm_prefix = key_comm_prefix;
    }

    fn take_readers(&mut self) -> Vec<KvPairsReader> {
        mem::take(&mut self.readers)
    }

    fn get_key_comm_prefix(&mut self) -> Vec<u8> {
        self.key_comm_prefix.clone()
    }

    fn take_deuplicated_sst_metas(&mut self) -> Vec<SstMeta> {
        vec![]
    }

    fn has_flushed(&self) -> bool {
        self.kv_pairs.is_empty() && self.readers.len() == self.file_idx
    }

    fn need_build(&self) -> bool {
        true
    }

    fn inner_key_off_set(&self) -> bool {
        self.task_ctx.inner_key_off.is_some()
    }

    fn get_task_ctx(&self) -> &TaskContext {
        &self.task_ctx
    }

    fn get_mut_task_ctx(&mut self) -> &mut TaskContext {
        &mut self.task_ctx
    }

    fn recover_from_checkpoint(
        &mut self,
        checkpoint_store: &mut MutexGuard<'_, LocalFileCheckPointStorage>,
    ) -> Result<()> {
        let checkpoint_ctx = &checkpoint_store.check_point_ctx;
        set_inner_key_off_and_encryption_key(
            &self.ctx,
            &mut self.task_ctx,
            checkpoint_ctx.get_first_key(),
        )?;

        self.file_idx = checkpoint_ctx.get_flushed_file_idx() + 1;
        self.key_comm_prefix = checkpoint_ctx.get_key_comm_prefix();

        let paths = checkpoint_ctx.get_local_file_infos();
        for local_file_info in paths.iter() {
            let reader = reload_reader(local_file_info, self.task_ctx.clone());
            self.readers.push(reader);
        }

        Ok(())
    }
}

impl UnorderedDataHandler {
    pub fn new(
        ctx: LoadDataContext,
        task_ctx: TaskContext,
        scheduler: LoadTaskScheduler,
        task_dir: PathBuf,
        max_in_mem_size: usize,
        flush_batch_size: usize,
    ) -> Self {
        let (file_tx, file_rx) = tikv_util::mpsc::unbounded();
        Self {
            ctx,
            task_ctx,
            scheduler,

            task_dir,
            kv_pairs: vec![],
            in_mem_size: 0,
            file_idx: 0,
            readers: vec![],
            unhandled_readers: vec![],
            file_tx,
            file_rx,
            key_comm_prefix: vec![],

            max_in_mem_size,
            flush_batch_size,
        }
    }
    fn flush_mem_buf(&mut self) {
        info!(
            "{} flush to local file on in_mem_size {}",
            self.task_ctx.task_id, self.in_mem_size
        );
        let kv_pairs = mem::take(&mut self.kv_pairs);
        let kv_count = kv_pairs.len();
        let tx = self.file_tx.clone();
        let task_id = self.task_ctx.task_id.clone();
        let file_path = self.file_path(self.file_idx);
        let batch_size = self.flush_batch_size;
        let handled_chunk_ids = self.scheduler.get_handled_chunks();
        let file_idx = self.file_idx;
        let task_ctx = self.task_ctx.clone();
        self.in_mem_size = 0;
        self.file_idx += 1;
        self.scheduler.set_flushed_files(self.file_idx);
        std::thread::spawn(move || {
            let start = Instant::now();
            let res = flush_to_local_file(kv_pairs, task_ctx, file_path.clone(), batch_size);
            info!(
                "{} flush to local file {} gets {:?}",
                task_id,
                file_idx,
                start.saturating_elapsed()
            );
            tx.send(UnhandledReader {
                reader: res,
                handled_chunk_ids,
                file_idx,
                path: file_path.clone(),
                kv_count,
            })
            .unwrap();
        });
    }

    fn flush(
        &mut self,
        checkpoint_store: &mut MutexGuard<'_, LocalFileCheckPointStorage>,
    ) -> Result<()> {
        if !self.kv_pairs.is_empty() {
            self.flush_mem_buf();
        }
        self.try_recv_reader(checkpoint_store)?;
        Ok(())
    }

    fn recv_reader(
        &mut self,
        mut recv_count: usize,
        checkpoint_store: &mut MutexGuard<'_, LocalFileCheckPointStorage>,
    ) -> Result<()> {
        while recv_count != 0 {
            let reader = self.file_rx.recv().unwrap();
            self.unhandled_readers.push(reader);
            recv_count -= 1;
        }
        self.handle_readers(checkpoint_store)?;
        Ok(())
    }

    fn try_recv_reader(
        &mut self,
        checkpoint_store: &mut MutexGuard<'_, LocalFileCheckPointStorage>,
    ) -> Result<()> {
        while let Ok(reader) = self.file_rx.try_recv() {
            self.unhandled_readers.push(reader);
        }
        self.handle_readers(checkpoint_store)?;
        Ok(())
    }

    fn file_path(&self, file_idx: usize) -> PathBuf {
        self.task_dir.join(format!("kv_pairs_{}", file_idx))
    }

    fn handle_readers(
        &mut self,
        checkpoint_store: &mut MutexGuard<'_, LocalFileCheckPointStorage>,
    ) -> Result<()> {
        self.unhandled_readers
            .sort_by(|a, b| a.file_idx.cmp(&b.file_idx));

        let handled_file_idx = self.readers.len();
        let mut need_handled = self.unhandled_readers.len();
        for (idx, unhandled_reader) in self.unhandled_readers.iter().enumerate() {
            assert!(unhandled_reader.file_idx >= handled_file_idx + idx);
            if unhandled_reader.file_idx > handled_file_idx + idx {
                need_handled = idx;
                break;
            }
        }

        if need_handled == 0 {
            return Ok(());
        }
        let mut handled_chunk_ids: HashMap<u64, u64> = HashMap::new();
        let mut max_file_idx = 0;
        let mut local_file_infos = vec![];
        let mut last_key_comm_prefix = self.key_comm_prefix.clone();
        for mut unhandled_reader in self.unhandled_readers.drain(0..need_handled) {
            match unhandled_reader.reader {
                Ok((reader, key_comm_prefix)) => {
                    self.readers.push(reader);
                    handled_chunk_ids = mem::take(&mut unhandled_reader.handled_chunk_ids);
                    last_key_comm_prefix =
                        get_common_prefix(&last_key_comm_prefix, &key_comm_prefix)
                }
                Err(err) => {
                    let err_str = err.to_string();
                    return Err(Error::HandleReaderError(err_str));
                }
            }
            if max_file_idx < unhandled_reader.file_idx {
                max_file_idx = unhandled_reader.file_idx;
            }
            local_file_infos.push(LocalFileInfo {
                path: unhandled_reader.path,
                kv_count: unhandled_reader.kv_count,
            })
        }

        checkpoint_store.update_flushed_info(
            handled_chunk_ids.clone(),
            max_file_idx,
            local_file_infos,
            last_key_comm_prefix.clone(),
            vec![],
        )?;

        for (writer_id, chunk_id) in handled_chunk_ids {
            self.scheduler.update_flushed_chunk(writer_id, chunk_id);
        }
        self.key_comm_prefix = last_key_comm_prefix;

        info!(
            "{} handle {} readers, current key common prefix: {:?}",
            self.task_ctx.task_id, need_handled, self.key_comm_prefix
        );
        Ok(())
    }
}

pub fn flush_to_local_file(
    mut kv_pairs: Vec<KvPair>,
    task_ctx: TaskContext,
    path: PathBuf,
    batch_size: usize,
) -> Result<(KvPairsReader, Vec<u8>)> {
    kv_pairs.sort_by(|a, b| {
        let order = a.key.cmp(&b.key);
        if order == Ordering::Equal {
            return a.row_id.cmp(&b.row_id);
        }
        order
    });

    let first = &kv_pairs.first().unwrap().key;
    let last = &kv_pairs.last().unwrap().key;
    let key_comm_prefix = get_common_prefix(first.chunk(), last.chunk());

    let file = fs::OpenOptions::new()
        .create(true)
        .truncate(true)
        .write(true)
        .read(true)
        .open(path.as_path())?;
    let mut buf: Vec<u8> = Vec::with_capacity(batch_size + batch_size / 8);
    let mut compressed_buf: Vec<u8> = Vec::with_capacity(batch_size + batch_size / 8);
    let iv = if task_ctx.encryption_key.is_some() {
        let mut iv_buf = Vec::with_capacity(16);
        iv_buf.put_u64(task_ctx.start_ts);
        iv_buf.put_u64(task_ctx.commit_ts);
        Iv::from_slice(&iv_buf).unwrap()
    } else {
        Iv::Empty
    };
    let (method, key) = if let Some(key) = &task_ctx.encryption_key {
        (EncryptionMethod::Aes256Ctr, key.current_key.as_slice())
    } else {
        (EncryptionMethod::Plaintext, "".as_bytes())
    };
    let mut writer = EncrypterWriter::new(file, method, key, iv).unwrap();
    for pair in &kv_pairs {
        buf.put_u16_le(pair.key.len() as u16);
        buf.extend_from_slice(pair.key.chunk());
        buf.put_u32_le(pair.val.len() as u32);
        buf.extend_from_slice(pair.val.chunk());
        buf.put_u16_le(pair.row_id.len() as u16);
        buf.extend_from_slice(pair.row_id.chunk());

        if buf.len() >= batch_size {
            let compressed_size = compress_lz4(&buf, &mut compressed_buf)? as u32;
            writer.write_all(&compressed_size.to_le_bytes())?;
            writer.write_all(&compressed_buf)?;
            buf.clear();
            compressed_buf.clear();
        }
    }
    if !buf.is_empty() {
        let compressed_size = compress_lz4(&buf, &mut compressed_buf)? as u32;
        writer.write_all(&compressed_size.to_le_bytes())?;
        writer.write_all(&compressed_buf)?;
    }
    writer.flush()?;
    let file = fs::File::open(path)?;
    let reader = DecrypterReader::new(file, method, key, iv).unwrap();
    Ok((KvPairsReader::new(kv_pairs.len(), reader), key_comm_prefix))
}

pub fn get_common_prefix(k1: &[u8], k2: &[u8]) -> Vec<u8> {
    let len = std::cmp::min(k1.len(), k2.len());
    let mut offset = len;
    for i in 0..len {
        if k1[i] != k2[i] {
            offset = i;
            break;
        }
    }
    k1[..offset].to_vec()
}

pub struct UnhandledSstMeta {
    pub sst_meta: Result<SstMeta>,

    pub file_id: u64,
    pub writer_id: u64,
    pub handled_chunk_id: u64,
}

pub struct OrderedDataHandler {
    ctx: LoadDataContext,
    task_ctx: TaskContext,
    scheduler: LoadTaskScheduler,

    buffers: HashMap<u64 /* writer_id */, Vec<u8> /* buffer */>,
    sst_meta_tx: Sender<UnhandledSstMeta>,
    sst_meta_rx: Receiver<UnhandledSstMeta>,
    sst_meta_ids: Vec<u64>,
    unhandled_sst_metas: Vec<UnhandledSstMeta>,
    sst_metas: Vec<SstMeta>,
    cached_file_ids: Vec<u64>,

    sst_file_size: usize,
    block_size: usize,
    checksum_type: ChecksumType,
    compression_type: u8,
}

impl DataHandler for OrderedDataHandler {
    fn put_chunk(
        &mut self,
        writer_id: u64,
        chunk_data: Bytes,
        checkpoint_store: &mut MutexGuard<'_, LocalFileCheckPointStorage>,
    ) -> Result<()> {
        let (_, mut buf) = self.buffers.remove_entry(&writer_id).unwrap_or_default();

        if buf.len() + chunk_data.len() >= self.sst_file_size {
            let batch = mem::take(&mut buf);
            self.spawn_build_file(writer_id, batch)?;
        }
        buf.extend_from_slice(&chunk_data.slice(..));
        self.buffers.insert(writer_id, buf);

        // TODO(zeminzhou): limit concurrency
        self.try_recv_sst_meta(checkpoint_store)?;
        Ok(())
    }

    fn handle_flush(
        &mut self,
        flush_file_count: Option<usize>,
        checkpoint_store: &mut MutexGuard<'_, LocalFileCheckPointStorage>,
    ) -> Result<(bool, usize)> {
        let mut file_count;
        let current_file_count = self.sst_metas.len() + self.sst_meta_ids.len();
        match flush_file_count {
            Some(flush_file_count) => {
                if current_file_count < flush_file_count {
                    self.flush(checkpoint_store)?
                } else {
                    self.try_recv_sst_meta(checkpoint_store)?
                };
                file_count = flush_file_count;
            }
            None => {
                file_count = current_file_count;
                for buf in self.buffers.values() {
                    if !buf.is_empty() {
                        file_count += 1;
                    }
                }
                info!(
                    "{} flush memory buffer, got file count {}",
                    self.task_ctx.task_id, file_count
                );
            }
        }

        if self.sst_metas.len() >= file_count {
            info!(
                "{} has flushed file count {}",
                self.task_ctx.task_id, file_count
            );
            Ok((true, file_count))
        } else {
            Ok((false, file_count))
        }
    }

    fn set_key_comm_prefix(&mut self, _key_comm_prefix: Vec<u8>) {
        // do nothing
    }

    fn take_readers(&mut self) -> Vec<KvPairsReader> {
        vec![]
    }

    fn get_key_comm_prefix(&mut self) -> Vec<u8> {
        vec![]
    }

    fn take_deuplicated_sst_metas(&mut self) -> Vec<SstMeta> {
        let mut sst_metas = mem::take(&mut self.sst_metas);
        sst_metas.sort_by(|a, b| {
            let order = a.smallest.cmp(&b.smallest);
            if order == Ordering::Equal {
                return a.id.cmp(&b.id);
            }
            order
        });

        let mut deuplicated_sst_metas = vec![];
        for i in 0..sst_metas.len() - 1 {
            if sst_metas[i].smallest == sst_metas[i + 1].smallest {
                continue;
            }
            if i > 0 && sst_metas[i].smallest < sst_metas[i - 1].biggest {
                continue;
            }
            deuplicated_sst_metas.push(sst_metas[i].clone());
        }

        deuplicated_sst_metas
    }

    fn has_flushed(&self) -> bool {
        for buf in self.buffers.values() {
            if !buf.is_empty() {
                return false;
            }
        }
        self.sst_meta_ids.is_empty()
    }

    fn need_build(&self) -> bool {
        false
    }

    fn inner_key_off_set(&self) -> bool {
        self.task_ctx.inner_key_off.is_some()
    }

    fn get_task_ctx(&self) -> &TaskContext {
        &self.task_ctx
    }

    fn get_mut_task_ctx(&mut self) -> &mut TaskContext {
        &mut self.task_ctx
    }

    fn recover_from_checkpoint(
        &mut self,
        checkpoint_store: &mut MutexGuard<'_, LocalFileCheckPointStorage>,
    ) -> Result<()> {
        let checkpoint_ctx = &checkpoint_store.check_point_ctx;
        set_inner_key_off_and_encryption_key(
            &self.ctx,
            &mut self.task_ctx,
            checkpoint_ctx.get_first_key(),
        )?;

        self.sst_metas = checkpoint_ctx.get_sst_metas();

        Ok(())
    }
}

impl OrderedDataHandler {
    pub fn new(
        ctx: LoadDataContext,
        task_ctx: TaskContext,
        scheduler: LoadTaskScheduler,
        sst_file_size: usize,
        block_size: usize,
        checksum_type: ChecksumType,
        compression_type: u8,
    ) -> Self {
        let (sst_meta_tx, sst_meta_rx) = tikv_util::mpsc::unbounded();
        Self {
            ctx,
            task_ctx,
            scheduler,

            buffers: HashMap::default(),
            sst_meta_tx,
            sst_meta_rx,
            sst_meta_ids: vec![],
            unhandled_sst_metas: vec![],
            sst_metas: vec![],
            cached_file_ids: vec![],

            sst_file_size,
            block_size,
            checksum_type,
            compression_type,
        }
    }

    fn spawn_build_file(&mut self, writer_id: u64, batch: Vec<u8>) -> Result<()> {
        let mut batch = batch;
        let ctx = self.ctx.clone();
        let block_size = self.block_size;
        let task_id = self.task_ctx.task_id.clone();
        let checksum_type = self.checksum_type;
        let compression_type = self.compression_type;
        let encryption_key = self.task_ctx.encryption_key.clone();
        let inner_key_off = self.task_ctx.inner_key_off.unwrap();
        let handled_chunk_id = self.scheduler.get_handled_chunk(&writer_id);
        let sender = self.sst_meta_tx.clone();

        let um = UserMeta::new(self.task_ctx.start_ts, self.task_ctx.commit_ts);
        let mut val_buf = Value::encode_buf(0, &um.to_array(), self.task_ctx.commit_ts, &[]);
        let base_val_len = val_buf.len();

        let file_id = self.alloc_file_id()?;
        self.sst_meta_ids.push(file_id);

        self.ctx.runtime.spawn(async move {
            info!("{} start build sst file {}", task_id, file_id);
            let mut builder = Builder::new(
                file_id,
                block_size,
                compression_type,
                ZSTD_COMPRESSION_LEVEL,
                checksum_type,
                encryption_key,
            );
            let mut entries = 0;
            let mut offset = 0;
            let mut uncompressed_size = 0;
            while offset < batch.len() {
                let key_len = (&batch[offset..]).get_u16_le() as usize;
                offset += 2;
                let key = &batch[offset..offset + key_len];
                offset += key_len;
                uncompressed_size += key_len;
                let val_len = (&batch[offset..]).get_u32_le() as usize;
                offset += 4;
                let val = &batch[offset..offset + val_len];
                offset += val_len;
                uncompressed_size += base_val_len + val_len;
                val_buf.resize(base_val_len, 0);
                val_buf.extend_from_slice(val);

                let inner_key = InnerKey::from_outer_key(key, inner_key_off);
                builder.add(inner_key, &Value::decode(&val_buf), None);
                entries += 1;
            }
            batch.clear();
            builder.finish(0, &mut batch);
            let data: Bytes = batch.into();
            let sst_meta = SstMeta {
                id: file_id,
                smallest: builder.get_smallest().to_vec(),
                biggest: builder.get_biggest().to_vec(),
                size: data.len(),
                uncompressed_size,
                keys: entries,
            };
            info!("{} finish build sst file {:?}", task_id, sst_meta);
            let opts = Options::default();
            let sst_meta = ctx
                .dfs
                .create(file_id, data, opts)
                .await
                .map(|_| sst_meta.clone())
                .map_err(|e| Error::from(e));

            sender
                .send(UnhandledSstMeta {
                    sst_meta,
                    writer_id,
                    handled_chunk_id,
                    file_id,
                })
                .unwrap();
        });
        Ok(())
    }

    fn flush(
        &mut self,
        checkpoint_store: &mut MutexGuard<'_, LocalFileCheckPointStorage>,
    ) -> Result<()> {
        let mut buffers = mem::take(&mut self.buffers);
        for (writer_id, buf) in buffers.drain() {
            if !buf.is_empty() {
                self.spawn_build_file(writer_id, buf)?;
            }
        }

        self.try_recv_sst_meta(checkpoint_store)?;
        Ok(())
    }

    fn try_recv_sst_meta(
        &mut self,
        checkpoint_store: &mut MutexGuard<'_, LocalFileCheckPointStorage>,
    ) -> Result<()> {
        while let Ok(sst_meta) = self.sst_meta_rx.try_recv() {
            self.unhandled_sst_metas.push(sst_meta);
        }
        self.handle_sst_meta(checkpoint_store)?;
        Ok(())
    }

    fn handle_sst_meta(
        &mut self,
        checkpoint_store: &mut MutexGuard<'_, LocalFileCheckPointStorage>,
    ) -> Result<()> {
        self.unhandled_sst_metas
            .sort_by(|a, b| a.file_id.cmp(&b.file_id));

        let mut need_handled = self.unhandled_sst_metas.len();
        for i in 0..self.unhandled_sst_metas.len() {
            if self.unhandled_sst_metas[i].file_id != self.sst_meta_ids[i] {
                need_handled = i;
                break;
            }
        }

        let mut handled_chunk_ids: HashMap<u64, u64> = HashMap::default();
        for unhandled_sst_meta in self.unhandled_sst_metas.drain(0..need_handled) {
            match unhandled_sst_meta.sst_meta {
                Ok(sst_meta) => {
                    self.sst_metas.push(sst_meta);
                }
                Err(err) => {
                    let err_str = err.to_string();
                    return Err(Error::HandleSstMetaError(err_str));
                }
            }
            handled_chunk_ids.insert(
                unhandled_sst_meta.writer_id,
                unhandled_sst_meta.handled_chunk_id,
            );
        }
        self.sst_meta_ids.drain(0..need_handled);

        checkpoint_store.update_flushed_info(
            handled_chunk_ids.clone(),
            0,
            vec![],
            vec![],
            self.sst_metas.clone(),
        )?;

        for (writer_id, chunk_id) in handled_chunk_ids {
            self.scheduler.update_flushed_chunk(writer_id, chunk_id);
        }

        info!("{} handle {} sst", self.task_ctx.task_id, need_handled);
        Ok(())
    }

    fn alloc_file_id(&mut self) -> Result<u64> {
        if let Some(id) = self.cached_file_ids.pop() {
            return Ok(id);
        }
        self.cached_file_ids = get_batch_tso(self.ctx.pd.clone())?;

        Ok(self.cached_file_ids.pop().unwrap())
    }
}

fn reload_reader(local_file_info: &LocalFileInfo, task_ctx: TaskContext) -> KvPairsReader {
    let file = fs::File::open(local_file_info.clone().path).unwrap();

    let (method, key) = if let Some(key) = &task_ctx.encryption_key {
        (EncryptionMethod::Aes256Ctr, key.current_key.as_slice())
    } else {
        (EncryptionMethod::Plaintext, "".as_bytes())
    };

    let iv = if task_ctx.encryption_key.is_some() {
        let mut iv_buf = Vec::with_capacity(16);
        iv_buf.put_u64(task_ctx.start_ts);
        iv_buf.put_u64(task_ctx.commit_ts);
        Iv::from_slice(&iv_buf).unwrap()
    } else {
        Iv::Empty
    };

    let reader = DecrypterReader::new(file, method, key, iv).unwrap();
    KvPairsReader::new(local_file_info.kv_count, reader)
}

#[cfg(test)]
mod tests {
    use super::get_common_prefix;

    #[test]
    fn test_get_common_prefix() {
        let keys = vec![
            vec![b't', 128, 0, 0, 0, 0, 0, 0, 1, b'_', 1],
            vec![b't', 128, 0, 0, 0, 0, 0, 0, 1, b'_', 2],
            vec![b't', 128, 0, 0, 0, 0, 0, 0, 1, b'_', 3],
        ];
        let mut key_comm_prefix = keys[0].clone();

        for key in keys.iter() {
            key_comm_prefix = get_common_prefix(&key_comm_prefix, key);
        }

        let target_key_comm_prefix = vec![b't', 128, 0, 0, 0, 0, 0, 0, 1, b'_'];
        assert_eq!(key_comm_prefix, target_key_comm_prefix);
    }
}
