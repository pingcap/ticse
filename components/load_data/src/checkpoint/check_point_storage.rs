use std::{
    collections::HashSet,
    fs,
    fs::File,
    io::Write,
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
};

use serde_derive::{Deserialize, Serialize};
use tikv_client::Value;
use tikv_util::info;

use crate::{
    kv::{DuplicateEntry, SstMeta},
    task::{LoadDataWorkerState, TaskContext},
    Error,
};

pub type Result<T> = std::result::Result<T, Error>;
const CHECKPOINT_WORKER_PREFIX: &str = "LOAD_DATA";
pub const CHECKPOINT_PATH_PREFIX: &str = "load_data_checkpoint";
lazy_static::lazy_static! {
    static ref FILE_LOCK: Mutex<()> = Mutex::new(());
}

#[derive(Clone, Serialize, Deserialize, Debug)]
pub struct LoadDataCheckPointCtx {
    pub task_context: TaskContext,
    pub compression: u8,     // Used to build sst.
    pub chunk_ids: Vec<u64>, // Used to build sst.
    pub state: LoadDataWorkerState,
    pub sst_metas: Vec<SstMeta>,                 // Used to ingest.
    pub sst_file_infos: Vec<SstFileInfo>,        // Used to recover readers.
    pub duplicated_entries: Vec<DuplicateEntry>, // Used to ingest.
    pub is_recover: bool,                        /* If is_recover is true, it means that the
                                                  * task is recovered using checkpoint
                                                  * information. */
    pub handled_chunks: HashSet<u64>,
}

#[derive(Clone, Serialize, Deserialize, Debug)]
pub struct SstFileInfo {
    pub path: PathBuf,
    pub kv_count: usize,
}

impl LoadDataCheckPointCtx {
    pub fn new(task_context: TaskContext) -> Self {
        Self {
            task_context,
            compression: 0,
            chunk_ids: vec![],
            state: LoadDataWorkerState::InitSst,
            sst_metas: vec![],
            sst_file_infos: vec![],
            duplicated_entries: vec![],
            is_recover: false,
            handled_chunks: Default::default(),
        }
    }
}

pub struct LocalFileCheckPointStorage {
    data_path: PathBuf,
    file_name: String,
    pub check_point_state: Arc<Mutex<LoadDataWorkerState>>,
    pub check_point_msg: LoadDataCheckPointCtx,
}

impl LocalFileCheckPointStorage {
    pub fn get_load_data_check_point_file_path() -> PathBuf {
        return Path::new(CHECKPOINT_PATH_PREFIX).to_path_buf();
    }

    pub fn get_file_name() -> String {
        CHECKPOINT_WORKER_PREFIX.to_string()
    }
    pub fn new(
        check_point_msg: LoadDataCheckPointCtx,
        state: Arc<Mutex<LoadDataWorkerState>>,
    ) -> Self {
        let data_path = LocalFileCheckPointStorage::get_load_data_check_point_file_path();
        let file_name = LocalFileCheckPointStorage::get_file_name();
        Self {
            data_path,
            file_name,
            check_point_state: state,
            check_point_msg,
        }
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
            LocalFileCheckPointStorage::get_load_data_check_point_file_path(),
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
                info!("data_path is a dir, but it need to be a file.");
                return false;
            }
        }
        info!("file is not exist.{:?}", path);
        false
    }

    pub fn is_file_exists(data_path: PathBuf, file_name: String) -> bool {
        if let Ok(metadata) = fs::metadata(LocalFileCheckPointStorage::get_load_data_file_path(
            data_path, file_name,
        )) {
            if metadata.is_file() {
                return true;
            } else {
                info!("data_path is a dir, but it need to be a file.");
                return false;
            }
        }
        info!("[is_file_exists]file is not exist.");
        false
    }

    fn transition(&mut self, new_state: LoadDataWorkerState) -> bool {
        let a = Arc::clone(&self.check_point_state);
        let mut b = a.lock().unwrap();
        b.transition(new_state)
    }

    pub fn get_sst_meta(&self) -> Vec<SstMeta> {
        self.check_point_msg.sst_metas.clone()
    }

    pub fn update_check_point_build_msg(
        &mut self,
        chunk_ids: Vec<u64>,
        compression_type: u8,
        tast_ctx: TaskContext,
    ) -> Result<()> {
        self.check_point_msg.chunk_ids = chunk_ids;
        self.check_point_msg.compression = compression_type;
        self.flush_check_point_msg(tast_ctx)?;
        Ok(())
    }

    pub fn update_check_point_msg_sst_meta(
        &mut self,
        sst_metas: Vec<SstMeta>,
        tast_ctx: TaskContext,
    ) -> Result<()> {
        self.check_point_msg.sst_metas = sst_metas;
        self.flush_check_point_msg(tast_ctx)?;
        Ok(())
    }

    pub fn update_duplicated_entries(
        &mut self,
        duplicated_entries: Vec<DuplicateEntry>,
        tast_ctx: TaskContext,
    ) -> Result<()> {
        self.check_point_msg.duplicated_entries = duplicated_entries;
        self.flush_check_point_msg(tast_ctx)?;
        Ok(())
    }

    pub fn update_sst_file_info(
        &mut self,
        path: PathBuf,
        kv_count: usize,
        tast_ctx: TaskContext,
    ) -> Result<()> {
        let file_info = SstFileInfo { path, kv_count };
        self.check_point_msg.sst_file_infos.push(file_info);
        info!(
            "[check point] update sst_file_infos {:?}",
            self.check_point_msg.sst_file_infos.clone()
        );
        self.flush_check_point_msg_with_state(tast_ctx, LoadDataWorkerState::AddingChunks)?;
        Ok(())
    }

    pub fn flush_check_point_msg_with_state(
        &mut self,
        task_ctx: TaskContext,
        new_state: LoadDataWorkerState,
    ) -> Result<()> {
        let is_succ = self.transition(new_state);
        if !is_succ {
            return Err(Error::CheckError("transition state err".to_string()));
        }
        self.check_point_msg.state = new_state;
        self.flush_check_point_msg(task_ctx)?;
        Ok(())
    }

    pub fn flush_check_point_msg(&mut self, task_ctx: TaskContext) -> Result<()> {
        self.check_point_msg.task_context = task_ctx;
        let value: Value = self.check_point_msg_to_binary().to_vec();
        self.write_atomic_file(value.as_slice())?;
        info!(
            "[check point] updated check_point_msg:{:?},",
            self.check_point_msg.clone()
        );
        Ok(())
    }

    pub fn load_check_point_msg(&self) -> LoadDataCheckPointCtx {
        // When restart tikv worker, it need read check point msg from storage.
        if !LocalFileCheckPointStorage::is_path_exists(self.data_path.clone()) {
            info!(
                "[check point] loaded file not exists {},",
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
            info!("[check point] loaded check point:{:?},", check_point);
            return check_point;
        }

        let file_data = LocalFileCheckPointStorage::read_file(self.get_file_path());
        let check_point = LocalFileCheckPointStorage::binary_to_check_point(file_data.as_str());
        info!("[check point] loaded check point:{:?},", check_point);
        check_point
    }

    pub fn update_handled_chunks(&mut self, chunk_id: u64, tast_ctx: TaskContext) -> Result<()> {
        self.check_point_msg.handled_chunks.insert(chunk_id);
        self.flush_check_point_msg_with_state(tast_ctx, LoadDataWorkerState::AddingChunks)?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_local_file_store() {
        let expect_task_id = "task_id_001".to_string();
        let expect_state = LoadDataWorkerState::AddingChunks;
        let state = Arc::new(Mutex::new(LoadDataWorkerState::InitSst));
        let task_ctx = TaskContext {
            task_id: expect_task_id.clone(),
            start_ts: 1_u64,
            commit_ts: 1_u64,
            inner_key_off: None,
            key_prefix: vec![],
            encryption_key: None,
        };
        let check_point = LoadDataCheckPointCtx::new(task_ctx.clone());
        let mut store = LocalFileCheckPointStorage::new(check_point, state);
        store
            .flush_check_point_msg_with_state(task_ctx.clone(), expect_state)
            .unwrap();
        let loaddata_checkpoint_msg = store.load_check_point_msg();
        let res_task_id = loaddata_checkpoint_msg.task_context.task_id;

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

        let chunk_ids = vec![1, 2, 3];
        let compression_type = 1;

        // update_check_point_build_msg
        store
            .update_check_point_build_msg(chunk_ids.clone(), compression_type, task_ctx.clone())
            .unwrap();
        let loaddata_checkpoint_msg = store.load_check_point_msg();
        assert_eq!(chunk_ids, loaddata_checkpoint_msg.chunk_ids);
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
        store
            .update_check_point_msg_sst_meta(sst_metas, task_ctx.clone())
            .unwrap();
        let loaddata_checkpoint_msg = store.load_check_point_msg();
        assert_eq!(sst_meta, loaddata_checkpoint_msg.sst_metas[0]);

        // update_duplicated_entries
        let key = "test_key".to_string();
        let values = vec!["value1".to_string(), "value2".to_string()];
        let entry = DuplicateEntry { key, values };
        let entries = vec![entry.clone()];
        store
            .update_duplicated_entries(entries, task_ctx.clone())
            .unwrap();
        let loaddata_checkpoint_msg = store.load_check_point_msg();
        assert_eq!(entry, loaddata_checkpoint_msg.duplicated_entries[0]);

        // update_sst_file_info
        let path = Path::new("test_path").to_path_buf();
        let kv_count = 1;
        store
            .update_sst_file_info(path.clone(), kv_count, task_ctx)
            .unwrap();
        let loaddata_checkpoint_msg = store.load_check_point_msg();
        assert_eq!(path, loaddata_checkpoint_msg.sst_file_infos[0].path);
        assert_eq!(
            kv_count.clone(),
            loaddata_checkpoint_msg.sst_file_infos[0].kv_count
        );
    }
}
