// Copyright 2023 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    collections::HashMap,
    fs,
    fs::OpenOptions,
    io::Write,
    path::PathBuf,
    sync::{Mutex, MutexGuard},
};

use bytes::Bytes;
use tikv_util::{error, info};

use crate::{
    checkpoint::{
        BuildingWorkerCtx, FileMeta, KvPairsWorkerCtx, LoadDataCheckpointCtx, LoadDataWorkerState,
    },
    kv::{DuplicateEntry, SstMeta},
    task::TaskContext,
    Error,
};

pub type Result<T> = std::result::Result<T, Error>;
// checkpoint_dir format:
// `/data-path/${CHECKPOINT_DIR_NAME}/${task_id}/${checkpoint files}`
pub const CHECKPOINT_DIR_NAME: &str = "load_data_checkpoint";
pub const ROOT_CHECKPOINT_FILE_NAME: &str = "LOAD_DATA_CHECKPOINT";
pub const KVPAIRS_WORKER_CHECKPOINT_FILE_NAME_PREFIX: &str = "KVPAIRS_WORKER_CHECKPOINT_";
pub const BUILDING_WORKER_CHECKPOINT_FILE_NAME_PREFIX: &str = "BUILDING_WORKER_CHECKPOINT_";

pub struct LocalFileCheckpointStorageV2 {
    pub checkpoint_dir: PathBuf,
    pub kvpairs_workers_ctx: Vec<Mutex<KvPairsWorkerCtx>>,
    pub building_workers_ctx: Vec<Mutex<BuildingWorkerCtx>>,
    pub root_checkpoint_ctx: Mutex<LoadDataCheckpointCtx>,
}

impl LocalFileCheckpointStorageV2 {
    fn load_workers_checkpoint_ctx(
        checkpoint_dir: &PathBuf,
        kvpairs_worker_num: usize,
        building_worker_num: usize,
    ) -> Result<(Vec<Mutex<KvPairsWorkerCtx>>, Vec<Mutex<BuildingWorkerCtx>>)> {
        let mut kvpairs_workers_ctx: Vec<_> = (0..kvpairs_worker_num)
            .map(|_| Mutex::new(KvPairsWorkerCtx::default()))
            .collect();
        let mut building_workers_ctx: Vec<_> = (0..building_worker_num)
            .map(|_| Mutex::new(BuildingWorkerCtx::default()))
            .collect();

        for entry in fs::read_dir(checkpoint_dir)? {
            let entry = entry?;
            let file_name = entry.file_name().into_string().unwrap();
            // Skip temporary files
            if file_name.ends_with(".tmp") {
                continue;
            }
            // Process KVPairs worker checkpoints
            if let Some(worker_id_str) =
                file_name.strip_prefix(KVPAIRS_WORKER_CHECKPOINT_FILE_NAME_PREFIX)
            {
                let worker_id = worker_id_str.parse::<u64>().unwrap() as usize;
                if worker_id >= kvpairs_worker_num {
                    return Err(Error::CheckError(format!(
                        "invalid kvpairs worker_id {} from checkpoint, worker_num is {}",
                        worker_id, kvpairs_worker_num
                    )));
                }
                let json_str = fs::read_to_string(entry.path())?;
                let ctx: KvPairsWorkerCtx = serde_json::from_str(&json_str)?;
                kvpairs_workers_ctx[worker_id] = Mutex::new(ctx);
            }
            // Process Building worker checkpoints
            if let Some(worker_id_str) =
                file_name.strip_prefix(BUILDING_WORKER_CHECKPOINT_FILE_NAME_PREFIX)
            {
                let worker_id = worker_id_str.parse::<u64>().unwrap() as usize;
                if worker_id >= building_worker_num {
                    return Err(Error::CheckError(format!(
                        "invalid building worker_id {} from checkpoint, worker_num is {}",
                        worker_id, building_worker_num
                    )));
                }
                let json_str = fs::read_to_string(entry.path())?;
                let ctx: BuildingWorkerCtx = serde_json::from_str(&json_str)?;
                building_workers_ctx[worker_id] = Mutex::new(ctx);
            }
        }

        Ok((kvpairs_workers_ctx, building_workers_ctx))
    }

    pub fn new(
        checkpoint_dir: PathBuf,
        kvparis_worker_num: usize,
        building_worker_num: usize,
        task_ctx: Option<TaskContext>,
    ) -> Result<Self> {
        if !checkpoint_dir.exists() {
            fs::create_dir_all(&checkpoint_dir)?;
        }

        let file_path = checkpoint_dir.join(ROOT_CHECKPOINT_FILE_NAME);
        let (root_checkpoint_ctx, kvpairs_workers_ctx, building_workers_ctx) =
            if let Some(task_ctx) = task_ctx {
                // Creating new checkpoint
                if file_path.exists() {
                    return Err(Error::CheckError(format!(
                        "checkpoint file already exists: {:?}",
                        file_path
                    )));
                }

                let ctx = LoadDataCheckpointCtx::new(task_ctx, true);
                let json = serde_json::to_string(&ctx)?;
                Self::write_atomic_file(json.as_bytes(), file_path)?;
                (
                    ctx,
                    (0..kvparis_worker_num)
                        .map(|_| Mutex::new(KvPairsWorkerCtx::default()))
                        .collect(),
                    (0..building_worker_num)
                        .map(|_| Mutex::new(BuildingWorkerCtx::default()))
                        .collect(),
                )
            } else {
                // Loading existing checkpoint
                if !file_path.exists() {
                    return Err(Error::CheckError(format!(
                        "checkpoint file does not exist: {:?}",
                        file_path
                    )));
                }

                let json_str = fs::read_to_string(&file_path)?;
                let root_ctx: LoadDataCheckpointCtx = serde_json::from_str(&json_str)?;
                let (kvpairs_ctx, building_ctx) = Self::load_workers_checkpoint_ctx(
                    &checkpoint_dir,
                    kvparis_worker_num,
                    building_worker_num,
                )?;
                (root_ctx, kvpairs_ctx, building_ctx)
            };

        Ok(Self {
            checkpoint_dir,
            root_checkpoint_ctx: Mutex::new(root_checkpoint_ctx),
            kvpairs_workers_ctx,
            building_workers_ctx,
        })
    }

    pub fn new_from_root_checkpoint_ctx(
        checkpoint_dir: PathBuf,
        kvparis_worker_num: usize,
        building_worker_num: usize,
        root_checkpoint_ctx: LoadDataCheckpointCtx,
    ) -> Result<Self> {
        if !checkpoint_dir.exists() {
            fs::create_dir_all(&checkpoint_dir)?;
        }

        // Save root checkpoint context to file
        let file_path = checkpoint_dir.join(ROOT_CHECKPOINT_FILE_NAME);
        if !file_path.exists() {
            let json = serde_json::to_string(&root_checkpoint_ctx)?;
            Self::write_atomic_file(json.as_bytes(), file_path)?;
        }

        // Load worker contexts if they exist
        let (kvpairs_workers_ctx, building_workers_ctx) = Self::load_workers_checkpoint_ctx(
            &checkpoint_dir,
            kvparis_worker_num,
            building_worker_num,
        )?;

        Ok(Self {
            checkpoint_dir,
            root_checkpoint_ctx: Mutex::new(root_checkpoint_ctx),
            building_workers_ctx,
            kvpairs_workers_ctx,
        })
    }

    fn get_root_checkpoint_file_path(&self) -> PathBuf {
        self.checkpoint_dir.join(ROOT_CHECKPOINT_FILE_NAME)
    }

    fn get_kvpairs_worker_checkpoint_file_path(&self, worker_id: u64) -> PathBuf {
        let file_name = format!(
            "{}{}",
            KVPAIRS_WORKER_CHECKPOINT_FILE_NAME_PREFIX, worker_id
        );
        self.checkpoint_dir.join(file_name)
    }

    fn get_building_worker_checkpoint_file_path(&self, worker_id: u64) -> PathBuf {
        let file_name = format!(
            "{}{}",
            BUILDING_WORKER_CHECKPOINT_FILE_NAME_PREFIX, worker_id
        );
        self.checkpoint_dir.join(file_name)
    }

    pub fn get_root_checkpoint_ctx(&self) -> LoadDataCheckpointCtx {
        self.root_checkpoint_ctx.lock().unwrap().clone()
    }

    pub fn get_kvpairs_worker_checkpoint_ctx(&self, worker_id: u64) -> KvPairsWorkerCtx {
        self.kvpairs_workers_ctx[worker_id as usize]
            .lock()
            .unwrap()
            .clone()
    }

    pub fn get_building_worker_checkpoint_ctx(&self, worker_id: u64) -> BuildingWorkerCtx {
        self.building_workers_ctx[worker_id as usize]
            .lock()
            .unwrap()
            .clone()
    }

    fn write_atomic_file(content: &[u8], file_path: PathBuf) -> Result<()> {
        let tmp_file_path = file_path.with_extension("tmp");

        // Write to temporary file
        let mut file = OpenOptions::new()
            .write(true)
            .truncate(true)
            .create(true)
            .open(&tmp_file_path)?;

        // Write content and ensure it's flushed to disk
        file.write_all(content)?;
        file.sync_all()?;
        drop(file);

        // Atomically rename temp file to target file
        fs::rename(tmp_file_path, file_path)?;
        Ok(())
    }

    pub fn clean_checkpoint_data(&self) {
        info!("removing checkpoint directory: {:?}", self.checkpoint_dir);
        if let Err(err) = fs::remove_dir_all(&self.checkpoint_dir) {
            if err.kind() != std::io::ErrorKind::NotFound {
                error!("failed to delete checkpoint directory: {}", err);
            }
        }
    }

    pub fn update_cancel_and_errmsg(&self, canceled: bool, errmsg: String) -> Result<()> {
        // Update root checkpoint context
        let mut ctx = self.root_checkpoint_ctx.lock().unwrap();
        ctx.canceled = canceled;
        ctx.error = errmsg;

        self.flush_root_checkpoint_ctx_with_guard(&ctx)?;
        Ok(())
    }

    pub fn get_state(&self) -> LoadDataWorkerState {
        self.root_checkpoint_ctx.lock().unwrap().state
    }

    pub fn flush_root_checkpoint_ctx(&self) -> Result<()> {
        let ctx = self.root_checkpoint_ctx.lock().unwrap();
        let json = serde_json::to_string(&*ctx)?;
        Self::write_atomic_file(json.as_bytes(), self.get_root_checkpoint_file_path())?;
        Ok(())
    }

    pub fn flush_kvpairs_worker_checkpoint_ctx(&self, worker_id: u64) -> Result<()> {
        let guard = self.kvpairs_workers_ctx[worker_id as usize].lock().unwrap();
        let json = serde_json::to_string(&*guard)?;
        Self::write_atomic_file(
            json.as_bytes(),
            self.get_kvpairs_worker_checkpoint_file_path(worker_id),
        )?;
        Ok(())
    }

    pub fn flush_building_worker_checkpoint_ctx(&self, worker_id: u64) -> Result<()> {
        let guard = self.building_workers_ctx[worker_id as usize]
            .lock()
            .unwrap();
        let json = serde_json::to_string(&*guard)?;
        Self::write_atomic_file(
            json.as_bytes(),
            self.get_building_worker_checkpoint_file_path(worker_id),
        )?;
        Ok(())
    }

    pub fn flush_root_checkpoint_ctx_with_guard(
        &self,
        guard: &MutexGuard<'_, LoadDataCheckpointCtx>,
    ) -> Result<()> {
        let json = serde_json::to_string(&**guard)?;
        Self::write_atomic_file(json.as_bytes(), self.get_root_checkpoint_file_path())?;
        Ok(())
    }

    pub fn update_build_msg(&self, compression_type: u8) -> Result<()> {
        let mut ctx = self.root_checkpoint_ctx.lock().unwrap();
        ctx.compression = compression_type;
        ctx.state = LoadDataWorkerState::BuildingSst;

        self.flush_root_checkpoint_ctx_with_guard(&ctx)?;
        Ok(())
    }

    pub fn update_first_key(&self, first_key: Bytes) -> Result<()> {
        let mut ctx = self.root_checkpoint_ctx.lock().unwrap();
        ctx.first_key = first_key;
        ctx.state = LoadDataWorkerState::AddingChunks;

        self.flush_root_checkpoint_ctx_with_guard(&ctx)?;
        Ok(())
    }

    pub fn update_l0_flushed_info(
        &self,
        worker_id: u64,
        handled_chunk_ids: HashMap<u64, u64>,
        mut l0_file_metas: Vec<FileMeta>,
        key_comm_prefix: Vec<u8>,
    ) -> Result<()> {
        let mut guard = self.kvpairs_workers_ctx[worker_id as usize].lock().unwrap();
        guard.flushed_chunk_ids = handled_chunk_ids;
        guard.key_comm_prefix = key_comm_prefix;
        guard.l0_file_metas.append(&mut l0_file_metas);

        let json = serde_json::to_string(&*guard)?;
        Self::write_atomic_file(
            json.as_bytes(),
            self.get_kvpairs_worker_checkpoint_file_path(worker_id),
        )?;
        Ok(())
    }

    pub fn update_l1_flushed_info(
        &self,
        worker_id: u64,
        l1_file_metas: Vec<FileMeta>,
        duplicated_entries: Vec<DuplicateEntry>,
    ) -> Result<()> {
        let mut guard = self.kvpairs_workers_ctx[worker_id as usize].lock().unwrap();
        guard.l1_file_metas = l1_file_metas;
        guard.duplicated_entries = duplicated_entries;

        let json = serde_json::to_string(&*guard)?;
        Self::write_atomic_file(
            json.as_bytes(),
            self.get_kvpairs_worker_checkpoint_file_path(worker_id),
        )?;
        Ok(())
    }

    pub fn update_sst_metas(
        &self,
        worker_id: u64,
        sst_metas: Vec<SstMeta>,
        duplicated_entries: Vec<DuplicateEntry>,
    ) -> Result<()> {
        let mut guard = self.building_workers_ctx[worker_id as usize]
            .lock()
            .unwrap();
        guard.sst_metas = sst_metas;
        guard.duplicated_entries = duplicated_entries;

        let json = serde_json::to_string(&*guard)?;
        Self::write_atomic_file(
            json.as_bytes(),
            self.get_building_worker_checkpoint_file_path(worker_id),
        )?;
        Ok(())
    }

    pub fn set_worker_ingested(&self, worker_id: u64) -> Result<()> {
        let mut guard = self.building_workers_ctx[worker_id as usize]
            .lock()
            .unwrap();
        guard.ingested = true;

        let json = serde_json::to_string(&*guard)?;
        Self::write_atomic_file(
            json.as_bytes(),
            self.get_building_worker_checkpoint_file_path(worker_id),
        )?;
        Ok(())
    }

    pub fn set_ingested(&self, duplicated_entries: Vec<DuplicateEntry>) -> Result<()> {
        let mut ctx = self.root_checkpoint_ctx.lock().unwrap();
        ctx.duplicated_entries = duplicated_entries;
        ctx.state = LoadDataWorkerState::IngestedSst;

        self.flush_root_checkpoint_ctx_with_guard(&ctx)?;
        Ok(())
    }

    pub fn get_first_key(&self) -> Bytes {
        let ctx = self.root_checkpoint_ctx.lock().unwrap();
        ctx.first_key.clone()
    }
}

#[cfg(test)]
mod tests {
    use std::{collections::HashMap, path::PathBuf};

    use bytes::Bytes;
    use tempfile::TempDir;

    use super::*;
    use crate::{
        kv::{DuplicateEntry, SstMeta},
        task::TaskContext,
    };

    fn new_task_ctx(task_id: &str) -> TaskContext {
        TaskContext {
            task_id: task_id.to_string(),
            start_ts: 1,
            commit_ts: 2,
            ..Default::default()
        }
    }

    #[test]
    fn test_checkpoint_v2() {
        let temp_dir = TempDir::new().unwrap();
        let checkpoint_dir = temp_dir.path().join("task_1");
        let task_ctx = new_task_ctx("task_1");

        // 1. Create a new checkpoint storage.
        let storage = LocalFileCheckpointStorageV2::new(
            checkpoint_dir.clone(),
            2, // kvpairs_worker_num
            1, // building_worker_num
            Some(task_ctx.clone()),
        )
        .unwrap();

        // Verify root checkpoint file is created.
        let root_path = checkpoint_dir.join(ROOT_CHECKPOINT_FILE_NAME);
        assert!(root_path.exists());

        // Verify initial state.
        let root_ctx = storage.get_root_checkpoint_ctx();
        assert_eq!(root_ctx.task_id, "task_1");
        assert_eq!(root_ctx.state, LoadDataWorkerState::InitTask);
        let kv_ctx_0 = storage.get_kvpairs_worker_checkpoint_ctx(0);
        assert!(kv_ctx_0.l0_file_metas.is_empty());

        // 2. Simulate some updates and then drop the storage to test loading.
        // 2.1 Update first key
        storage.update_first_key(Bytes::from("first_key")).unwrap();
        assert_eq!(storage.get_state(), LoadDataWorkerState::AddingChunks);
        let mut l0_metas = vec![FileMeta::default()];
        // 2.2 Update l0 flushed files information
        let mut handled_chunk_ids = HashMap::new();
        handled_chunk_ids.insert(1, 1);
        l0_metas[0].file_path = PathBuf::from("/l0/file1");
        storage
            .update_l0_flushed_info(0, handled_chunk_ids.clone(), l0_metas, vec![1, 2, 3])
            .unwrap();
        // 2.3 Update build msg
        storage.update_build_msg(1).unwrap();
        assert_eq!(storage.get_state(), LoadDataWorkerState::BuildingSst);
        // 2.4 Update sst file metas
        let mut sst_metas = vec![SstMeta::default()];
        sst_metas[0].id = 100;
        storage.update_sst_metas(0, sst_metas, vec![]).unwrap();
        // 2.5 Set worker ingested
        storage.set_worker_ingested(0).unwrap();
        // 2.6 Set task ingested
        let dup_entries = vec![DuplicateEntry {
            key: "dup_key".to_string(),
            values: vec!["v1".to_string()],
        }];
        storage.set_ingested(dup_entries.clone()).unwrap();
        drop(storage);

        // 3. Load the checkpoint from disk.
        let loaded_storage = LocalFileCheckpointStorageV2::new(
            checkpoint_dir.clone(),
            2,    // kvpairs_worker_num
            1,    // building_worker_num
            None, // Load from disk
        )
        .unwrap();

        // Verify loaded state.
        let loaded_root_ctx = loaded_storage.get_root_checkpoint_ctx();
        assert_eq!(loaded_root_ctx.task_id, "task_1");
        assert_eq!(loaded_root_ctx.first_key, Bytes::from("first_key"));
        assert_eq!(loaded_root_ctx.compression, 1);
        assert_eq!(loaded_root_ctx.state, LoadDataWorkerState::IngestedSst);
        assert_eq!(loaded_root_ctx.duplicated_entries, dup_entries);

        let loaded_kv_ctx_0 = loaded_storage.get_kvpairs_worker_checkpoint_ctx(0);
        assert_eq!(loaded_kv_ctx_0.flushed_chunk_ids, handled_chunk_ids);
        assert_eq!(loaded_kv_ctx_0.l0_file_metas.len(), 1);
        assert_eq!(
            loaded_kv_ctx_0.l0_file_metas[0].file_path,
            PathBuf::from("/l0/file1")
        );
        assert_eq!(loaded_kv_ctx_0.key_comm_prefix, vec![1, 2, 3]);

        let loaded_building_ctx_0 = loaded_storage.get_building_worker_checkpoint_ctx(0);
        assert_eq!(loaded_building_ctx_0.sst_metas.len(), 1);
        assert_eq!(loaded_building_ctx_0.sst_metas[0].id, 100);
        assert!(loaded_building_ctx_0.ingested);

        // 4. Test cleanup.
        loaded_storage.clean_checkpoint_data();
        assert!(!checkpoint_dir.exists());
    }
}
