use std::{
    collections::HashMap,
    fs,
    fs::File,
    io::Write,
    path::{Path, PathBuf},
    sync::Mutex,
};

use bytes::Bytes;
use serde_derive::{Deserialize, Serialize};
use tikv_client::Value;
use tikv_util::{error, info};

use crate::{
    kv::{DuplicateEntry, SstMeta},
    task::TaskContext,
    Error,
};

pub type Result<T> = std::result::Result<T, Error>;
pub const CHECKPOINT_WORKER_PREFIX: &str = "LOAD_DATA_CHECK_POINT_";
pub const CHECKPOINT_FILE_DIR: &str = "load_data_checkpoint";
lazy_static::lazy_static! {
    static ref FILE_LOCK: Mutex<()> = Mutex::new(());
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, PartialOrd, Eq, Ord)]
pub enum LoadDataWorkerState {
    InitTask = 0,
    AddingChunks = 20,
    BuildingSst = 60,
    IngestingSst = 90,
    IngestedSst = 100,
}

impl LoadDataWorkerState {
    pub fn transition(&mut self, new_state: LoadDataWorkerState) -> bool {
        if !self.check_state(new_state) {
            return false;
        }
        *self = new_state;
        true
    }

    pub fn check_state(&self, new_state: LoadDataWorkerState) -> bool {
        if *self == new_state {
            return true;
        }

        match self {
            LoadDataWorkerState::InitTask => {
                if new_state == LoadDataWorkerState::AddingChunks
                    || new_state == LoadDataWorkerState::BuildingSst
                {
                    return true;
                }
            }
            LoadDataWorkerState::AddingChunks => {
                if new_state == LoadDataWorkerState::BuildingSst {
                    return true;
                }
            }
            LoadDataWorkerState::BuildingSst => {
                if new_state == LoadDataWorkerState::IngestingSst {
                    return true;
                }
            }
            LoadDataWorkerState::IngestingSst => {
                if new_state == LoadDataWorkerState::IngestedSst {
                    return true;
                }
            }
            LoadDataWorkerState::IngestedSst => {
                if new_state == LoadDataWorkerState::IngestedSst {
                    return true;
                }
            }
        }
        false
    }
}

#[derive(Clone, Serialize, Deserialize, Debug)]
pub struct LoadDataCheckPointCtx {
    // From TaskContext.
    pub task_id: String, // Comes from TaskContext.
    start_ts: u64,       // Comes from TaskContext, Used to recover readers.
    commit_ts: u64,      // Comes from TaskContext, Used to recover readers.

    local_file_infos: Vec<LocalFileInfo>, // Used to recover readers.

    first_key: Bytes,

    compression: u8, // Comes from build request, Used to build sst.

    state: LoadDataWorkerState,
    sst_metas: Vec<SstMeta>,                 // Used to ingest.
    duplicated_entries: Vec<DuplicateEntry>, // Used to ingest.
    is_recover: bool,                        /* If is_recover is true, it means that the
                                              * task is recovered using checkpoint
                                              * information. */

    flushed_chunk_ids: HashMap<u64 /* writer_id */, u64 /* chunk_id */>,
    flushed_file_idx: usize,
}

#[derive(Clone, Serialize, Deserialize, Debug)]
pub struct LocalFileInfo {
    pub path: PathBuf,
    pub kv_count: usize,
}

impl LoadDataCheckPointCtx {
    pub fn new(task_ctx: TaskContext) -> Self {
        Self {
            task_id: task_ctx.clone().task_id,
            start_ts: task_ctx.start_ts,
            commit_ts: task_ctx.commit_ts,
            compression: 0,
            state: LoadDataWorkerState::InitTask,
            sst_metas: vec![],
            local_file_infos: vec![],
            duplicated_entries: vec![],
            is_recover: false,
            first_key: Default::default(),
            flushed_chunk_ids: Default::default(),
            flushed_file_idx: 0,
        }
    }

    pub fn get_first_key(&self) -> Bytes {
        self.first_key.clone()
    }

    pub fn get_local_file_infos(&self) -> Vec<LocalFileInfo> {
        self.local_file_infos.clone()
    }

    pub fn get_compression(&self) -> u8 {
        self.compression
    }

    pub fn get_state(&self) -> LoadDataWorkerState {
        self.state
    }

    pub fn get_sst_metas(&self) -> Vec<SstMeta> {
        self.sst_metas.clone()
    }

    pub fn get_duplicated_entries(&self) -> Vec<DuplicateEntry> {
        self.duplicated_entries.clone()
    }

    pub fn get_flushed_chunk_ids(&self) -> HashMap<u64 /* writer_id */, u64 /* chunk_id */> {
        self.flushed_chunk_ids.clone()
    }

    pub fn get_flushed_file_idx(&self) -> usize {
        self.flushed_file_idx
    }

    pub fn get_is_recover(&self) -> bool {
        self.is_recover
    }

    pub fn set_is_recover(&mut self, is_recover: bool) {
        self.is_recover = is_recover;
    }

    pub fn get_commit_ts(&self) -> u64 {
        self.commit_ts
    }

    pub fn get_start_ts(&self) -> u64 {
        self.start_ts
    }

    pub fn get_task_id(&self) -> String {
        self.task_id.clone()
    }
}

pub struct LocalFileCheckPointStorage {
    data_path: PathBuf,
    file_name: String,
    pub check_point_msg: LoadDataCheckPointCtx,
}

impl LocalFileCheckPointStorage {
    pub fn get_check_point_file_dir() -> PathBuf {
        return Path::new(CHECKPOINT_FILE_DIR).to_path_buf();
    }

    pub fn get_file_name() -> String {
        CHECKPOINT_WORKER_PREFIX.to_string()
    }

    pub fn get_file_name_by_taskid(task_id: String) -> String {
        CHECKPOINT_WORKER_PREFIX.to_string() + &task_id
    }
    pub fn new(check_point_msg: LoadDataCheckPointCtx) -> Result<Self> {
        let data_path = LocalFileCheckPointStorage::get_check_point_file_dir();
        let file_name =
            LocalFileCheckPointStorage::get_file_name_by_taskid(check_point_msg.clone().task_id);
        if !LocalFileCheckPointStorage::is_path_exists(data_path.clone()) {
            LocalFileCheckPointStorage::init_data_dir(data_path.clone())?;
        }

        Ok(Self {
            data_path,
            file_name,
            check_point_msg,
        })
    }

    fn init_data_dir(data_path: PathBuf) -> Result<()> {
        fs::create_dir_all(data_path)?;
        Ok(())
    }

    fn check_point_msg_to_binary(&self) -> Vec<u8> {
        let res = serde_json::to_string(&self.check_point_msg.clone()).unwrap();
        res.as_bytes().to_owned()
    }

    pub fn binary_to_check_point(json_str: &str) -> LoadDataCheckPointCtx {
        serde_json::from_str(json_str).unwrap()
    }

    fn write_atomic_file(&mut self, content: &[u8]) -> Result<()> {
        // Get mutex lock.
        let _lock = FILE_LOCK.lock();

        if !LocalFileCheckPointStorage::is_path_exists(
            LocalFileCheckPointStorage::get_check_point_file_dir(),
        ) {
            LocalFileCheckPointStorage::init_data_dir(self.data_path.clone())?;
        }

        // Create temp file.
        let temp_file_name = format!("{}.tmp", self.file_name.clone());
        let temp_file_path = self.data_path.join(temp_file_name);

        let mut temp_file = File::create(temp_file_path.clone())?;
        // write data to temp file.
        temp_file.write_all(content)?;
        // Close temp file.
        drop(temp_file);
        // Rename temp file to data dir.
        fs::rename(temp_file_path.as_path(), self.get_file_path())?;
        Ok(())
    }

    fn get_file_path(&self) -> PathBuf {
        LocalFileCheckPointStorage::get_load_data_file_path(
            self.data_path.clone(),
            self.file_name.clone(),
        )
    }

    pub fn get_load_data_file_path(data_path: PathBuf, file_name: String) -> PathBuf {
        data_path.join(file_name)
    }

    pub fn read_file(path: PathBuf) -> String {
        fs::read_to_string(path).unwrap()
    }

    pub fn is_path_exists(path: PathBuf) -> bool {
        if let Ok(metadata) = fs::metadata(path.clone()) {
            if metadata.is_dir() {
                return true;
            } else {
                info!(
                    "[check point store] data_path is a dir, but it need to be a file. path:{:?}",
                    path
                );
                return false;
            }
        }
        info!("[check point store] file is not exist.{:?}", path);
        false
    }

    pub fn is_file_exists(data_path: PathBuf, file_name: String) -> bool {
        if let Ok(metadata) = fs::metadata(LocalFileCheckPointStorage::get_load_data_file_path(
            data_path, file_name,
        )) {
            if metadata.is_file() {
                return true;
            } else {
                info!("[check point store] data_path is a dir, but it need to be a file.");
                return false;
            }
        }
        info!("[check point store] file is not exist.");
        false
    }

    fn transition(&mut self, new_state: LoadDataWorkerState) -> bool {
        let old_state=self.check_point_msg.state;
        let is_succ = self.check_point_msg.state.transition(new_state);
        if !is_succ {
            error!(
                "{} [check point] transition try check state failed, from {:?} to {:?}",
                self.check_point_msg.task_id, old_state, new_state
            );
        } else {
            info!(
                "{} [check point] transition try check state succeed, from {:?} to {:?}",
                self.check_point_msg.task_id, old_state, new_state
            );
        }
        is_succ
    }

    pub fn get_sst_meta(&self) -> Vec<SstMeta> {
        self.check_point_msg.sst_metas.clone()
    }

    pub fn update_check_point_build_msg(&mut self, compression_type: u8) -> Result<()> {
        self.check_point_msg.compression = compression_type;
        self.flush_check_point_msg()?;
        Ok(())
    }

    pub fn update_check_point_flushed_chunks(
        &mut self,
        writer_id: u64,
        chunk_id: u64,
    ) -> Result<()> {
        let flushed_chunk_id = self
            .check_point_msg
            .flushed_chunk_ids
            .entry(writer_id)
            .or_insert(0);
        assert!(*flushed_chunk_id <= chunk_id);
        *flushed_chunk_id = chunk_id;
        self.flush_check_point_msg()?;
        Ok(())
    }

    pub fn update_check_point_file_idx(&mut self, file_idx: usize) -> Result<()> {
        self.check_point_msg.flushed_file_idx = file_idx;
        self.flush_check_point_msg()?;
        Ok(())
    }

    pub fn update_check_point_first_key(&mut self, first_key: Bytes) -> Result<()> {
        self.check_point_msg.first_key = first_key;
        self.flush_check_point_msg()?;
        Ok(())
    }

    pub fn update_check_point_msg_sst_meta(&mut self, sst_metas: Vec<SstMeta>) -> Result<()> {
        self.check_point_msg.sst_metas = sst_metas;
        self.flush_check_point_msg()?;
        Ok(())
    }

    pub fn update_duplicated_entries(
        &mut self,
        duplicated_entries: Vec<DuplicateEntry>,
    ) -> Result<()> {
        self.check_point_msg.duplicated_entries = duplicated_entries;
        self.flush_check_point_msg()?;
        Ok(())
    }

    pub fn update_local_file_info(&mut self, path: PathBuf, kv_count: usize) -> Result<()> {
        let file_info = LocalFileInfo { path, kv_count };
        self.check_point_msg.local_file_infos.push(file_info);
        info!(
            "{} [check point store] update local_file_infos {:?}",
            self.check_point_msg.task_id,
            self.check_point_msg.local_file_infos.clone()
        );
        self.flush_check_point_msg_with_state(LoadDataWorkerState::AddingChunks)?;
        Ok(())
    }

    pub fn update_is_recover(&mut self, is_recover: bool) -> Result<()> {
        self.check_point_msg.is_recover = is_recover;
        self.flush_check_point_msg()?;
        Ok(())
    }

    pub fn get_local_file_infos(&self) -> Vec<LocalFileInfo> {
        self.check_point_msg.local_file_infos.clone()
    }

    pub fn get_state(&self) -> LoadDataWorkerState {
        self.check_point_msg.get_state()
    }

    pub fn remove_local_file_info(&mut self, path: PathBuf) -> Result<()> {
        self.check_point_msg
            .local_file_infos
            .retain(|item| item.path != path);
        info!(
            "{} [check point store] remove local file info {:?}",
            self.check_point_msg.task_id, path
        );
        self.flush_check_point_msg_with_state(LoadDataWorkerState::AddingChunks)?;
        Ok(())
    }

    pub fn flush_check_point_msg_with_state(
        &mut self,
        new_state: LoadDataWorkerState,
    ) -> Result<()> {
        let is_succ = self.transition(new_state);
        if !is_succ {
            return Err(Error::CheckError("transition state err".to_string()));
        }
        self.check_point_msg.state = new_state;
        self.flush_check_point_msg()?;
        Ok(())
    }

    pub fn flush_check_point_msg(&mut self) -> Result<()> {
        let value: Value = self.check_point_msg_to_binary().to_vec();
        self.write_atomic_file(value.as_slice())?;
        self.print_log();
        Ok(())
    }

    pub fn print_log(&self) {
        let cp = self.check_point_msg.clone();
        let duplicated_entries_size = cp.duplicated_entries.len();
        info!(
            "{} [check point store] check point context:{:?},duplicated_entries_size:{},sst_metas.len():{},",
            self.check_point_msg.task_id,
            cp,
            duplicated_entries_size,
            cp.sst_metas.len()
        );
    }

    pub fn load_check_point_msg(&self) -> LoadDataCheckPointCtx {
        // When restart tikv worker, it need read check point msg from storage.
        if !LocalFileCheckPointStorage::is_path_exists(self.data_path.clone()) {
            info!(
                "{} [check point store] loaded file not exists {},",
                self.check_point_msg.task_id,
                self.data_path
                    .clone()
                    .into_os_string()
                    .into_string()
                    .unwrap()
            );
            let task_ctx = TaskContext {
                task_id: "".to_string(),
                start_ts: 0,
                commit_ts: 0,
                inner_key_off: None,
                key_prefix: vec![],
                encryption_key: None,
            };

            let check_point = LoadDataCheckPointCtx::new(task_ctx);
            info!(
                "{} [check point store] loaded check point:{:?},",
                self.check_point_msg.task_id, check_point
            );
            return check_point;
        }

        let file_data = LocalFileCheckPointStorage::read_file(self.get_file_path());
        let check_point = LocalFileCheckPointStorage::binary_to_check_point(file_data.as_str());
        info!(
            "{} [check point store] loaded check point:{:?},",
            self.check_point_msg.task_id, check_point
        );
        check_point
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_local_file_store() {
        let expect_task_id = "task_id_001".to_string();
        let expect_state = LoadDataWorkerState::AddingChunks;
        let task_ctx = TaskContext {
            task_id: expect_task_id.clone(),
            start_ts: 1_u64,
            commit_ts: 1_u64,
            inner_key_off: None,
            key_prefix: vec![],
            encryption_key: None,
        };
        let check_point = LoadDataCheckPointCtx::new(task_ctx);

        let mut store = LocalFileCheckPointStorage::new(check_point).unwrap();
        store
            .flush_check_point_msg_with_state(expect_state)
            .unwrap();
        let loaddata_checkpoint_msg = store.load_check_point_msg();
        let res_task_id = loaddata_checkpoint_msg.task_id;

        assert_eq!(
            expect_task_id, res_task_id,
            "case {}: {}",
            expect_task_id, res_task_id
        );
        assert_eq!(
            expect_state, loaddata_checkpoint_msg.state,
            "case {:?}: {:?}",
            expect_state, loaddata_checkpoint_msg.state
        );

        let compression_type = 1;

        // update_check_point_build_msg
        store
            .update_check_point_build_msg(compression_type)
            .unwrap();
        let loaddata_checkpoint_msg = store.load_check_point_msg();
        assert_eq!(compression_type, loaddata_checkpoint_msg.compression);

        // update_check_point_msg_sst_meta
        let smallest = vec![1, 2, 3];
        let biggest = vec![4, 5, 6];

        let sst_meta = SstMeta {
            id: 1,
            smallest,
            biggest,
            size: 3,
            keys: 3,
        };

        let sst_metas = vec![sst_meta.clone()];
        store.update_check_point_msg_sst_meta(sst_metas).unwrap();
        let loaddata_checkpoint_msg = store.load_check_point_msg();
        assert_eq!(sst_meta, loaddata_checkpoint_msg.sst_metas[0]);

        // update_duplicated_entries
        let key = "test_key".to_string();
        let values = vec!["value1".to_string(), "value2".to_string()];
        let entry = DuplicateEntry { key, values };
        let entries = vec![entry.clone()];
        store.update_duplicated_entries(entries).unwrap();
        let loaddata_checkpoint_msg = store.load_check_point_msg();
        assert_eq!(entry, loaddata_checkpoint_msg.duplicated_entries[0]);

        // update_sst_file_info
        let path = Path::new("test_path").to_path_buf();
        let kv_count = 1;
        store
            .update_local_file_info(path.clone(), kv_count)
            .unwrap();
        let loaddata_checkpoint_msg = store.load_check_point_msg();
        assert_eq!(path, loaddata_checkpoint_msg.local_file_infos[0].path);
        assert_eq!(
            kv_count.clone(),
            loaddata_checkpoint_msg.local_file_infos[0].kv_count
        );
    }
}
