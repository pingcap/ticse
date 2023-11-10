use std::{env, fs};
use std::fs::File;
use std::future::Future;
use std::io::{BufWriter, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use serde_derive::{Deserialize, Serialize};
use tikv_client::KvPair;
use crate::task::{LoadDataStateMachine, TaskContext, LoadDataWorkerState};
use tikv_client::transaction::{Client as TiKVClient, Client};
use tikv_client::{Key,Value};
use pd_client::PdClient;
use security::SecurityConfig;
use futures::executor::block_on;
use test_pd_client::TestPdClient;
use tikv_util::info;
use crate::Error;
use std::sync::Mutex;

const CHECKPOINT_TiKVPREFIX:char='e';
const CHECKPOINT_WORKER_PREFIX:&str= "LOAD_DATA";
const CHECKPOINT_PATH_PREFIX:&str= "load_data_checkpoint";
lazy_static::lazy_static! {
    static ref FILE_LOCK: Mutex<()> = Mutex::new(());
}
// CheckPointStorage is the interface for check point persistence.
pub(crate) trait CheckPointStorage : Send {

    fn create_check_point_msg(&mut self);

    fn update_check_point_msg(&mut self,new_state:LoadDataWorkerState);

    fn load_check_point_msg(&self)-> LoadDataWorkerCheckPointMsg;
}

pub struct TiKVCheckPointStorage{
    tikv_client:TiKVClient,
    task_ctx: TaskContext,
    check_point_msg:LoadDataWorkerCheckPointMsg,
}

#[derive(Clone, Serialize, Deserialize)]
pub struct LoadDataWorkerCheckPointMsg{
    pub task_id: String,
    pub state :LoadDataWorkerState,
}

// #[derive(Clone, Serialize, Deserialize, PartialEq, Debug, Default)]
// #[serde(default)]
// #[serde(rename_all = "kebab-case")]
pub struct TiKVCheckPointConfig {
    pub pd_config: pd_client::Config,
    pub security: SecurityConfig,
}


pub struct LocalFileCheckPointStorage{
    data_path:PathBuf,
    file_name:String,
    task_ctx: TaskContext,
    check_point_msg:LoadDataWorkerCheckPointMsg,
}



impl LocalFileCheckPointStorage{

    fn getLoadDataCheckPointFilePath()->PathBuf{
        return Path::new(CHECKPOINT_PATH_PREFIX).to_path_buf();;

    }

    fn getFileName(task_id:String)->String{
        let task_key = format!("{}_{}_{}",
                               CHECKPOINT_TiKVPREFIX.to_string(),
                               CHECKPOINT_WORKER_PREFIX,
                               task_id.clone());
        return task_key;
    }
    pub fn new( task_ctx: TaskContext ) -> Self {
        let data_path = LocalFileCheckPointStorage::getLoadDataCheckPointFilePath();
        let file_name=LocalFileCheckPointStorage::getFileName(task_ctx.task_id.clone());
        let mut store = LocalFileCheckPointStorage {
            data_path: data_path.clone(),
            file_name: file_name,
            task_ctx:task_ctx.clone(),
            check_point_msg: LoadDataWorkerCheckPointMsg { task_id: task_ctx.task_id.clone(), state: LoadDataWorkerState::BuildingSST },
        };
        LocalFileCheckPointStorage::init_data_dir(data_path.clone());
        store.update_check_point_msg(LoadDataWorkerState::BuildingSST);
        return store;
    }

    fn init_data_dir(data_path:PathBuf){
       match fs::create_dir_all(data_path){
           Ok(_) => {println!("[test-yjy] init_data_dir success.")}
           Err(err) => {println!("[test-yjy] init_data_dir error.{:?}",err)}
       }
    }

    fn checkPointMsgToBinary(&self)->Vec<u8>{
        let res = serde_json::to_string(&self.check_point_msg).unwrap();
        println!("[test-yjy]res{}",res);
        let res_bytes=res.as_bytes();
        println!("[test-yjy]res_bytes{:?}",res_bytes);
        return res_bytes.to_owned();
    }

    fn binaryToCheckPoint(&self, json_str :&str) -> LoadDataWorkerCheckPointMsg{

         println!("json_string {}",json_str);
        let deserialized: LoadDataWorkerCheckPointMsg = serde_json::from_str(json_str).unwrap();
        return deserialized;
    }

    fn write_atomic_file(&self, content: &[u8]) -> Result<(), Error> {
        // Get mutex lock.
        let _lock = FILE_LOCK.lock();

        // Create temp file.
        let temp_file_name=format!("{}.tmp", self.file_name.clone());
        let temp_file_path =self.data_path.join(temp_file_name);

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
        println!("[test-yjy] temp_path {:?}",temp_file_path.clone());
        info!("[test-yjy] temp_path {:?}",temp_file_path.clone());
        let mut temp_file = File::create(temp_file_path.clone())?;
        // write data to temp file.
        temp_file.write_all(content)?;
        // Close temp file.
        drop(temp_file);
        // Rename temp file to data dir.
        fs::rename(temp_file_path.as_path(),self.getFilePath() )?;
        Ok(())
    }

    fn getFilePath(&self)->PathBuf{
        return self.data_path.join(self.file_name.clone());
    }

    fn read_file(&self) -> String {
        info!("[check point]read file path:{}",self.data_path.clone().into_os_string().into_string().unwrap());
        match fs::canonicalize(self.getFilePath()) {
            Ok(abs_path) => {
                if let Some(s) = abs_path.to_str() {
                    info!("[test-yjy] read_file Absolute path: {}", s);
                } else {
                    info!("[test-yjy] read_file Failed to convert absolute path to string.");
                }
            }
            Err(e) => {
                info!("[test-yjy] read_file Error: {}", e);
            }
        }
        let jdata = fs::read_to_string(self.getFilePath()).unwrap();
        return jdata
    }

    fn is_file_exists(&self)->bool{
        if let Ok(metadata) = fs::metadata(self.data_path.clone()) {
            if metadata.is_dir() {
                return true;
            } else {
                info!("data_path is a dir, but it need to be a file.");
                return false;
            }
        }
            info!("file is not exist.");
            return false;
    }
}

impl CheckPointStorage for LocalFileCheckPointStorage{
    fn create_check_point_msg(&mut self) {
        // todo(ystaticy) create file and write check point meta into the file.
//self.update_check_point_msg(&state_machine)
    }

    fn update_check_point_msg(&mut self, load_data_state: LoadDataWorkerState) {
        self.check_point_msg.task_id = self.task_ctx.task_id.clone();
        self.check_point_msg.state = load_data_state;
        let value: Value = self.checkPointMsgToBinary().to_vec();
        self.write_atomic_file(value.as_slice());
        println!("[check point] updated task_id:{},state:{:?},",self.task_ctx.task_id.clone(),load_data_state);
        info!("[check point] updated task_id:{},state:{:?},",self.task_ctx.task_id.clone(),load_data_state);
    }

    fn load_check_point_msg(&self) -> LoadDataWorkerCheckPointMsg {

        // When restart tikv worker, it need read check point msg from storage.
        // TODO(ystaticy) impl by tikv
        if !self.is_file_exists() {
            println!("[check point] loaded file not exists {},",self.data_path.clone().into_os_string().into_string().unwrap());
            info!("[check point] loaded file not exists {},",self.data_path.clone().into_os_string().into_string().unwrap());
            return LoadDataWorkerCheckPointMsg{ task_id: self.task_ctx.task_id.clone(), state: LoadDataWorkerState::BuildingSST };
        }

        let file_data=self.read_file();
         let check_point=self.binaryToCheckPoint(file_data.as_str());
         println!("[check point] loaded task_id:{},state:{:?},",check_point.task_id,check_point.state);
         info!("[check point] loaded task_id:{},state:{:?},",check_point.task_id,check_point.state);
        return check_point;
    }

}


#[cfg(test)]
mod tests {
    use super::*;

    // tikv storage
    #[test]
    fn test_local_file_store() {
        let expect_task_id="task_id_001".to_string();
        let expect_state=LoadDataWorkerState::UploadedSST;
        let task_ctx = TaskContext {
            task_id: expect_task_id.clone(),
            start_ts:1 as u64,
            commit_ts:1 as u64,
            inner_key_off: None,
            key_prefix: vec![],
            encryption_key: None,
        };
        let mut store =LocalFileCheckPointStorage::new(task_ctx.clone());
        let mut loaddata_checkpoint_msg =store.load_check_point_msg();
        store.update_check_point_msg(expect_state);
        loaddata_checkpoint_msg=store.load_check_point_msg();
        println!("[test_local_file_store]  case {}: {}",expect_task_id, loaddata_checkpoint_msg.task_id);
        assert_eq!(expect_task_id, loaddata_checkpoint_msg.task_id, "case {}: {}", expect_task_id, loaddata_checkpoint_msg.task_id);
        assert_eq!(expect_state, loaddata_checkpoint_msg.state, "case {:?}: {:?}", expect_state, loaddata_checkpoint_msg.state);
    }
}