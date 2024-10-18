// Copyright 2024 TiKV Project Authors. Licensed under Apache-2.0.

// TODO: remote this
#![allow(dead_code)]

use std::{fmt, ops, path::PathBuf, sync::Arc, time::Duration};

use bytes::Bytes;
use engine_traits::GetObjectOptions;
use tokio::sync::mpsc;

use crate::{
    dfs::{FileType, S3Fs},
    ia::{
        queue::{FifoItem, S3Fifo},
        types::{FooterInfo, GuardMap},
        util::{LocalFileStore, LocalMemoryStore, LocalStore},
    },
    table::{Error, Result},
};

// The channel size should not be too large. Otherwise, if enqueue is faster
// than evict worker, the capacity of the cache will be exceeded.
const EVICT_CHANNEL_SIZE_MIN: usize = 32;
const EVICT_CHANNEL_SIZE_MAX: usize = 1024;

/// Note that the capacity is not strictly limited for performance. So some
/// additional buffer (maybe 10%) should be reserved.
#[derive(Default, Clone, Debug)]
pub struct QueueOptions {
    /// It means in memory when `path` is `None`.
    pub path: Option<PathBuf>,
    pub cap: i64,
}

#[derive(Default, Clone, Debug)]
pub struct IaManagerOptions {
    pub small_queue: QueueOptions,
    pub main_queue: QueueOptions,
    pub segment_size: i64,

    /// The minimum interval to update "freq" counter in queue.
    ///
    /// Used to handle the scene that a single request touch multiple slice of a
    /// segment and increase the freq unexpectedly.
    pub freq_update_interval: Duration,
}

#[derive(Clone)]
pub struct IaManager {
    core: Arc<IaManagerCore>,
}

impl ops::Deref for IaManager {
    type Target = IaManagerCore;

    fn deref(&self) -> &Self::Target {
        &self.core
    }
}

impl IaManager {
    pub async fn new(opts: IaManagerOptions, s3fs: S3Fs) -> Result<Self> {
        let main_store: Arc<dyn LocalStore> = if let Some(local_dir) = opts.main_queue.path.as_ref()
        {
            Arc::new(LocalFileStore::new(local_dir.to_path_buf())) as _
        } else {
            Arc::new(LocalMemoryStore::default()) as _
        };
        let small_store = if opts.small_queue.path == opts.main_queue.path {
            main_store.clone()
        } else if let Some(local_dir) = opts.small_queue.path.as_ref() {
            Arc::new(LocalFileStore::new(local_dir.to_path_buf())) as _
        } else {
            Arc::new(LocalMemoryStore::default()) as _
        };

        let main_queue_len = opts.main_queue.cap / opts.segment_size;
        let worker_channel_len =
            (main_queue_len as usize / 10).clamp(EVICT_CHANNEL_SIZE_MIN, EVICT_CHANNEL_SIZE_MAX);
        let (worker_tx, _worker_rx) = mpsc::channel(worker_channel_len);

        // When the local store of small & main queue are different, manager need the
        // notify to move item to main store.
        let notify_items_move_to_main = opts.small_queue.path != opts.main_queue.path;

        let core = Arc::new(IaManagerCore {
            segment_size: opts.segment_size,
            s3fs,
            small_store,
            main_store,
            footers: Default::default(),
            fifo: S3Fifo::new(
                opts.small_queue.cap,
                opts.main_queue.cap,
                opts.segment_size,
                worker_tx.clone(),
                notify_items_move_to_main,
                opts.freq_update_interval,
            ),
            worker_tx,
        });

        let mgr = Self { core };
        mgr.init().await?;

        Ok(mgr)
    }
}

pub struct IaManagerCore {
    segment_size: i64,
    s3fs: S3Fs,
    small_store: Arc<dyn LocalStore>,
    main_store: Arc<dyn LocalStore>,
    footers: GuardMap<u64 /* file_id */, Option<FooterInfo>>,
    fifo: S3Fifo,
    worker_tx: mpsc::Sender<WorkerTask>,
}

impl IaManagerCore {
    async fn init(&self) -> Result<()> {
        let mut entries = self.main_store.init().await?;
        if let Some(footers) = entries.remove("footer") {
            self.init_footers(footers).await?;
        }
        Ok(())
    }

    async fn init_footers(&self, keys: Vec<String>) -> Result<()> {
        for k in keys {
            if let Some(file_id) = FooterInfo::parse_local_filename(&k) {
                let (footer_info, _) = FooterInfo::read_from_local(
                    self.get_footer_store().clone(),
                    file_id,
                    None::<fn()>,
                )
                .await?;
                self.footers.get_locked(file_id).await.replace(footer_info);
            }
        }
        Ok(())
    }

    #[inline]
    fn get_footer_store(&self) -> &Arc<dyn LocalStore> {
        &self.main_store
    }

    async fn read_footer(
        &self,
        file_id: u64,
        ftype: FileType,
    ) -> Result<(Bytes, u64 /* total_size */)> {
        let mut guard = self.footers.get_locked(file_id).await;
        if let Some(footer_info) = guard.clone() {
            match FooterInfo::read_from_local(
                self.get_footer_store().clone(),
                footer_info.file_id,
                Some(|| drop(guard)),
            )
            .await
            {
                Ok((local_info, footer)) => {
                    debug_assert_eq!(local_info, footer_info);
                    Ok((footer, footer_info.file_total_size))
                }
                Err(err) => {
                    error!("read footer from local failed"; "file_id" => file_id, "err" => ?err);
                    let _ = self.drop_footer_from_local(file_id).await;
                    Err(err)
                }
            }
        } else {
            let (footer, total_size) = self.read_footer_from_remote(file_id, ftype).await?;
            if footer.len() != ftype.footer_size() {
                return Err(Error::Other(format!(
                    "invalid footer size, expect {}, got {}, file_id {}, footer {:?}",
                    ftype.footer_size(),
                    footer.len(),
                    file_id,
                    footer,
                )));
            }
            let footer_info = FooterInfo {
                file_id,
                ftype,
                file_total_size: total_size,
            };
            if let Err(err) = footer_info
                .save_to_local(self.get_footer_store().clone(), &footer)
                .await
            {
                error!("save footer to local failed"; "file_id" => file_id, "err" => ?err);
                debug_assert!(false);
            } else {
                *guard = Some(footer_info);
            }
            Ok((footer, total_size))
        }
    }

    /// Use when meet error on opening/reading local footer.
    async fn drop_footer_from_local(&self, file_id: u64) -> Result<()> {
        let mut guard = self.footers.get_locked(file_id).await;
        if let Some(footer_info) = guard.clone() {
            let res = footer_info
                .drop_from_local(self.get_footer_store().clone())
                .await;
            *guard = None;

            if let Err(err) = res.as_ref() {
                warn!("drop footer from local failed";
                    "footer" => ?footer_info,
                    "err" => ?err);
            }
            res
        } else {
            Ok(())
        }
    }

    async fn read_footer_from_remote(
        &self,
        file_id: u64,
        ftype: FileType,
    ) -> Result<(Bytes, u64 /* total_size */)> {
        let opts = GetObjectOptions {
            start_off: None,
            end_off: Some(ftype.footer_size() as u64),
        };
        let file_key = self.s3fs.file_key(file_id, ftype);
        let filename = format!("{}.{}.footer", file_id, ftype.suffix());
        let (footer, total_size) = self
            .s3fs
            .get_object_ext(file_key, filename, opts, true)
            .await?;
        Ok((footer, total_size.unwrap()))
    }

    #[cfg(any(test, feature = "testexport"))]
    pub fn get_footers_file_id(&self) -> Vec<u64> {
        self.footers.iter().map(|r| *r.key()).collect()
    }
}

#[derive(Debug)]
pub(crate) enum WorkerTask {
    Evict(EvictTask),
    MoveMain(MoveMainTask),
}

pub(crate) struct EvictTask {
    pub(crate) items: Vec<FifoItem>,
    pub(crate) cb: Option<Box<dyn FnOnce(usize /* evicted_cnt */) + Send>>,
}

impl fmt::Debug for EvictTask {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("EvictTask")
            .field("items", &self.items)
            .finish()
    }
}

#[derive(Debug)]
pub(crate) struct MoveMainTask {
    pub(crate) items: Vec<FifoItem>,
}
