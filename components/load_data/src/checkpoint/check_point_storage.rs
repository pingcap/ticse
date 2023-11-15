use std::{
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
    kv::SstMeta,
    task::{LoadDataStateMachine, LoadDataWorkerState, TaskContext},
    Error,
};
use crate::kv::DuplicateEntry;

const CHECKPOINT_WORKER_PREFIX: &str = "LOAD_DATA";
pub const CHECKPOINT_PATH_PREFIX: &str = "load_data_checkpoint";
lazy_static::lazy_static! {
    static ref FILE_LOCK: Mutex<()> = Mutex::new(());
}
// CheckPointStorage is the interface for check point persistence.
pub(crate) trait CheckPointStorage: Send {
    fn create_check_point_msg(&mut self);
    fn update_check_point_build_msg(&mut self, chunk_ids: Vec<u64>, compression_type: u8);
    fn update_check_point_msg_sst_meta(&mut self, sst_metas: Vec<SstMeta>);
    fn update_duplicated_entries(&mut self,duplicated_entries:Vec<DuplicateEntry>);

    fn flush_check_point_msg(&mut self, task_ctx: TaskContext, new_state: LoadDataWorkerState);

    fn update_sst_file_info(&mut self, path: PathBuf, kv_count: usize);

    fn load_check_point_msg(&self) -> LoadDataWorkerCheckPointMsg;
}

#[derive(Clone, Serialize, Deserialize, Debug)]
pub struct LoadDataWorkerCheckPointMsg {
    pub task_context: TaskContext,
    pub task_id: String,
    pub compression: u8,
    pub chunk_ids: Vec<u64>,
    pub state: LoadDataWorkerState,
    pub sst_metas: Vec<SstMeta>,
    pub sst_file_infos: Vec<SSTFileInfo>,
    pub duplicated_entries:Vec<DuplicateEntry>,
}

#[derive(Clone, Serialize, Deserialize, Debug)]
pub struct SSTFileInfo {
    pub path: PathBuf,
    pub kv_count: usize,
}

impl LoadDataWorkerCheckPointMsg {
    pub fn new(task_context: TaskContext, task_id: String) -> Self {
        Self {
            task_context,
            task_id,
            compression: 0,
            chunk_ids: vec![],
            state: LoadDataWorkerState::InitSST,
            sst_metas: vec![],
            sst_file_infos: vec![],
            duplicated_entries: vec![],
        }
    }
}

pub struct LocalFileCheckPointStorage {
    data_path: PathBuf,
    file_name: String,
    task_ctx: TaskContext,
    pub check_point_machine: Arc<Mutex<LoadDataStateMachine>>,
    pub check_point_msg: LoadDataWorkerCheckPointMsg,
}

impl LocalFileCheckPointStorage {
    pub fn get_load_data_check_point_file_path() -> PathBuf {
        return Path::new(CHECKPOINT_PATH_PREFIX).to_path_buf();
    }

    pub fn get_file_name() -> String {
        let task_key = format!("{}", CHECKPOINT_WORKER_PREFIX);
        return task_key;
    }
    pub fn new(
        task_ctx: TaskContext,
        check_point_msg: LoadDataWorkerCheckPointMsg,
        machine: Arc<Mutex<LoadDataStateMachine>>,
    ) -> Self {
        let data_path = LocalFileCheckPointStorage::get_load_data_check_point_file_path();
        let file_name = LocalFileCheckPointStorage::get_file_name();
        let mut store = LocalFileCheckPointStorage {
            data_path: data_path.clone(),
            file_name,
            task_ctx: task_ctx.clone(),
            check_point_machine: machine,
            check_point_msg,
        };
        if !LocalFileCheckPointStorage::is_file_exists(
            LocalFileCheckPointStorage::get_load_data_check_point_file_path(),
            LocalFileCheckPointStorage::get_file_name(),
        ) {
            LocalFileCheckPointStorage::init_data_dir(data_path.clone());
            store.flush_check_point_msg(task_ctx.clone(), LoadDataWorkerState::InitSST);
        }
        info!("LocalFileCheckPointStorage new end .");
        return store;
    }

    fn init_data_dir(data_path: PathBuf) {
        match fs::create_dir_all(data_path) {
            Ok(_) => {
                println!("[test-yjy] init_data_dir success.")
            }
            Err(err) => {
                println!("[test-yjy] init_data_dir error.{:?}", err)
            }
        }
    }

    fn check_point_msg_to_binary(&self) -> Vec<u8> {
        let res = serde_json::to_string(&self.check_point_msg.clone()).unwrap();
        println!("[test-yjy] will write check point {}", res);
        let res_bytes = res.as_bytes();
        return res_bytes.to_owned();
    }

    pub fn binary_to_check_point(json_str: &str) -> LoadDataWorkerCheckPointMsg {
        println!("read check point {}", json_str);
        let deserialized: LoadDataWorkerCheckPointMsg = serde_json::from_str(json_str).unwrap();
        return deserialized;
    }

    fn write_atomic_file(&self, content: &[u8]) -> Result<(), Error> {
        // Get mutex lock.
        let _lock = FILE_LOCK.lock();

        // Create temp file.
        let temp_file_name = format!("{}.tmp", self.file_name.clone());
        let temp_file_path = self.data_path.join(temp_file_name);

        match fs::canonicalize(self.data_path.clone()) {
            Ok(abs_path) => {
                if let Some(s) = abs_path.to_str() {
                    println!("[test-yjy]Absolute path: {}", s);
                    info!("[test-yjy]Absolute path: {}", s);
                } else {
                    println!("[test-yjy]Failed to convert absolute path to string.");
                    info!("[test-yjy]Failed to convert absolute path to string.");
                }
            }
            Err(e) => {
                println!("[test-yjy]Error: {}", e);
                info!("[test-yjy]Error: {}", e);
            }
        }
        println!("[test-yjy] temp_path {:?}", temp_file_path.clone());
        info!("[test-yjy] temp_path {:?}", temp_file_path.clone());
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
        return LocalFileCheckPointStorage::get_load_data_file_path(
            self.data_path.clone(),
            self.file_name.clone(),
        );
    }

    pub fn get_load_data_file_path(data_path: PathBuf, file_name: String) -> PathBuf {
        return data_path.join(file_name.clone());
    }

    pub fn read_file(path: PathBuf) -> String {
        let jdata = fs::read_to_string(path).unwrap();
        return jdata;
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
        info!("file is not exist.{:?}", path.clone());
        return false;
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
        return false;
    }

    pub fn is_any_file_exists(data_path: PathBuf, file_name: String) -> bool {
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
        info!("file is not exist.");
        return false;
    }

    fn get_state(&mut self) -> LoadDataWorkerState {
        let a = Arc::clone(&self.check_point_machine);
        let b = a.lock().unwrap();
        return b.state;
    }

    fn check_state(&mut self, new_state: LoadDataWorkerState) -> bool {
        let a = Arc::clone(&self.check_point_machine);
        let b = a.lock().unwrap();
        return b.check_state(new_state);
    }

    fn trans(&mut self, new_state: LoadDataWorkerState) {
        let a = Arc::clone(&self.check_point_machine);
        let mut b = a.lock().unwrap();
        b.transition(new_state);
    }

    pub fn get_sst_meta(&self) -> Vec<SstMeta> {
        return self.check_point_msg.sst_metas.clone();
    }
}

impl CheckPointStorage for LocalFileCheckPointStorage {
    fn create_check_point_msg(&mut self) {
        // todo(ystaticy) create file and write check point meta into the file.
        // self.update_check_point_msg(&state_machine)
    }

    fn update_check_point_build_msg(&mut self, chunk_ids: Vec<u64>, compression_type: u8) {
        self.check_point_msg.chunk_ids = chunk_ids;
        self.check_point_msg.compression = compression_type;
    }

    fn update_check_point_msg_sst_meta(&mut self, sst_metas: Vec<SstMeta>) {
        self.check_point_msg.sst_metas = sst_metas;
    }

    fn update_duplicated_entries(&mut self, duplicated_entries: Vec<DuplicateEntry>) {
        self.check_point_msg.duplicated_entries=duplicated_entries;
    }

    fn flush_check_point_msg(&mut self, task_ctx: TaskContext, new_state: LoadDataWorkerState) {
        info!(
            "[check point] will trans state from {:?} to {:?}",
            self.get_state(),
            new_state
        );
        if !self.check_state(new_state) {
            return;
        }
        self.check_point_msg.task_id = task_ctx.clone().task_id;
        self.check_point_msg.task_context = task_ctx.clone();
        self.check_point_msg.state = new_state;
        let value: Value = self.check_point_msg_to_binary().to_vec();
        self.write_atomic_file(value.as_slice());
        self.trans(new_state);
        println!(
            "[check point] updated check_point_msg:{:?},",
            self.check_point_msg.clone()
        );
        info!(
            "[check point] updated check_point_msg:{:?},",
            self.check_point_msg.clone()
        );
    }

    fn update_sst_file_info(&mut self, path: PathBuf, kv_count: usize) {
        let file_info = SSTFileInfo { path, kv_count };
        self.check_point_msg.sst_file_infos.push(file_info);
        info!(
            "[check point] update sst_file_infos {:?}",
            self.check_point_msg.sst_file_infos.clone()
        );
    }

    fn load_check_point_msg(&self) -> LoadDataWorkerCheckPointMsg {
        // When restart tikv worker, it need read check point msg from storage.
        if !LocalFileCheckPointStorage::is_path_exists(self.data_path.clone()) {
            println!(
                "[check point] loaded file not exists {},",
                self.data_path
                    .clone()
                    .into_os_string()
                    .into_string()
                    .unwrap()
            );
            info!(
                "[check point] loaded file not exists {},",
                self.data_path
                    .clone()
                    .into_os_string()
                    .into_string()
                    .unwrap()
            );
            return LoadDataWorkerCheckPointMsg::new(
                self.task_ctx.clone(),
                self.task_ctx.task_id.clone(),
            );
        }

        let file_data = LocalFileCheckPointStorage::read_file(self.get_file_path());
        let check_point = LocalFileCheckPointStorage::binary_to_check_point(file_data.as_str());
        println!(
            "[check point] loaded task_id:{},state:{:?},",
            check_point.task_id, check_point.state
        );
        info!(
            "[check point] loaded task_id:{},state:{:?},",
            check_point.task_id, check_point.state
        );
        return check_point;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // tikv storage
    #[test]
    fn test_local_file_store() {
        let expect_task_id = "task_id_001".to_string();
        let expect_state = LoadDataWorkerState::UploadedSST;
        let state_machine = Arc::new(Mutex::new(LoadDataStateMachine {
            state: expect_state,
        }));
        let chunk_ids: Vec<u64> = vec![1, 2, 3];
        let task_ctx = TaskContext {
            task_id: expect_task_id.clone(),
            start_ts: 1 as u64,
            commit_ts: 1 as u64,
            inner_key_off: None,
            key_prefix: vec![],
            encryption_key: None,
        };
        let check_point = LoadDataWorkerCheckPointMsg {
            task_context: task_ctx.clone(),
            task_id: "".to_string(),
            compression: 0,
            chunk_ids,
            state: LoadDataWorkerState::InitSST,
            sst_metas: vec![],
            sst_file_infos: vec![],
            duplicated_entries: vec![],
        };
        let mut store =
            LocalFileCheckPointStorage::new(task_ctx.clone(), check_point, state_machine);
        let mut loaddata_checkpoint_msg = store.load_check_point_msg();
        store.flush_check_point_msg(task_ctx.clone(), expect_state);
        loaddata_checkpoint_msg = store.load_check_point_msg();
        println!(
            "[test_local_file_store]  case {}: {}",
            expect_task_id, loaddata_checkpoint_msg.task_id
        );
        assert_eq!(
            expect_task_id, loaddata_checkpoint_msg.task_id,
            "case {}: {}",
            expect_task_id, loaddata_checkpoint_msg.task_id
        );
        assert_eq!(
            expect_state, loaddata_checkpoint_msg.state,
            "case {:?}: {:?}",
            expect_state, loaddata_checkpoint_msg.state
        );
    }
}
