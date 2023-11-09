use std::fs;
use std::fs::File;
use std::future::Future;
use std::io::{BufWriter, Write};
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

impl TiKVCheckPointStorage {
    pub fn new(task_ctx: TaskContext, pd_config:pd_client::Config, security_config: SecurityConfig) -> Self {

            let tikv_client =
                TiKVCheckPointStorage::getClient(pd_config,security_config);

                let store= TiKVCheckPointStorage {
                    tikv_client: tikv_client,
                    task_ctx:task_ctx,
                    check_point_msg: LoadDataWorkerCheckPointMsg { task_id: "".to_string(), state: LoadDataWorkerState::BuildingSST },
                };
                return store;
    }

    fn getClient(pd_config:pd_client::Config, security_config: SecurityConfig) -> Client {
        let tikv_client_config = if security_config.ca_path.is_empty() {
            tikv_client::Config::default()
        } else {
            tikv_client::Config::default().with_security(
                security_config.ca_path.clone(),
                security_config.cert_path.clone(),
                security_config.key_path.clone(),
            )
        };
        let result =
            block_on(TiKVClient::new_with_config(pd_config.endpoints.clone(), tikv_client_config)).unwrap();
        return result;
    }

    async fn puts(&self, pairs: impl IntoIterator<Item = impl Into<KvPair>>) {
        let mut txn = self.tikv_client
            .begin_optimistic()
            .await
            .expect("Could not begin a transaction");
        for pair in pairs {
            let (key, value) = pair.into().into();
            txn.put(key, value).await.expect("Could not set key value");
        }
        txn.commit().await.expect("Could not commit transaction");
    }

    async fn get(&self, key: Key) -> Option<Value> {
        let mut txn = self.tikv_client
            .begin_optimistic()
            .await
            .expect("Could not begin a transaction");
        let res = txn.get(key).await.expect("Could not get value");
        txn.commit()
            .await
            .expect("Committing read-only transaction should not fail");
        res
    }

    fn checkPointMsgToBinary(&self)->Vec<u8>{
        let res = serde_json::to_string(&self.check_point_msg).unwrap();
        return res.as_bytes().to_owned();
    }

    fn binaryToCheckPoint(&self, val: Vec<u8>) -> LoadDataWorkerCheckPointMsg{
        let json_string = serde_json::to_string(&val).expect("Failed to convert to JSON string");
        let deserialized: LoadDataWorkerCheckPointMsg = serde_json::from_str(&json_string).unwrap();
        return deserialized;
    }
}

impl CheckPointStorage for TiKVCheckPointStorage {

    fn create_check_point_msg(&mut self){
        let state_machine=LoadDataStateMachine::new();
        //self.update_check_point_msg(&state_machine)
    }

    fn update_check_point_msg(&mut self, load_data_state:LoadDataWorkerState){
        let task_key = format!("{}_{}_{}", CHECKPOINT_TiKVPREFIX.to_string(), CHECKPOINT_WORKER_PREFIX,self.task_ctx.task_id);
        let key:Key=task_key.as_bytes().to_vec().into();
        self.check_point_msg.task_id = self.task_ctx.task_id.clone();
        self.check_point_msg.state = load_data_state;
        let value: Value = self.checkPointMsgToBinary().to_vec();
        Box::pin(async {
            self.puts(vec![(key, value)]).await;
        });
        info!("[update data] check point update task_id:{},state:{:?},",self.task_ctx.task_id.clone(),load_data_state);
    }

    fn load_check_point_msg(&self)-> LoadDataWorkerCheckPointMsg{
        // When restart tikv worker, it need read check point msg from storage.
        // TODO(ystaticy) impl by tikv
        let check_point:LoadDataWorkerCheckPointMsg;
        let task_key = format!("{}_{}_{}", CHECKPOINT_TiKVPREFIX.to_string(), CHECKPOINT_WORKER_PREFIX,self.task_ctx.task_id);
        let key:Key=task_key.as_bytes().to_vec().into();
        let val=block_on(self.get(key));
        match val {
            Some(val) => {
                check_point=self.binaryToCheckPoint(val);
            }
            None => {
                panic!("load check point error.")
            }
        }
        info!("[load data] check point task_id:{},state:{:?},",check_point.task_id,check_point.state);
        return check_point;
    }

}

pub struct LocalFileCheckPointStorage{
    data_path:String,
    task_ctx: TaskContext,
    check_point_msg:LoadDataWorkerCheckPointMsg,
}



impl LocalFileCheckPointStorage{

    fn getPath(task_id:String)->String{
        let task_key = format!("{}/{}_{}_{}",
                               task_id.clone(),
                               CHECKPOINT_TiKVPREFIX.to_string(),
                               CHECKPOINT_WORKER_PREFIX,
                               task_id.clone());
        return task_key;

    }
    pub fn new( task_ctx: TaskContext ) -> Self {
        let task_key = LocalFileCheckPointStorage::getPath(task_ctx.task_id.clone());
        let store= LocalFileCheckPointStorage {
            data_path: task_key,
            task_ctx:task_ctx.clone(),
            check_point_msg: LoadDataWorkerCheckPointMsg { task_id: task_ctx.task_id.clone(), state: LoadDataWorkerState::BuildingSST },
        };
        return store;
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
        // 获取互斥锁
        let _lock = FILE_LOCK.lock();
        // Create temp file.
        let temp_path = format!("{}.tmp", self.data_path);
        println!("[test-yjy] temp_path {}",temp_path);
        let mut temp_file = File::create(&temp_path)?;
        // write data to temp file.
        temp_file.write_all(content)?;
        // Close temp file.
        drop(temp_file);
        // Rename temp file to data dir.
        std::fs::rename(temp_path, self.data_path.clone())?;
        Ok(())
    }

    fn read_file(&self) -> String {
        info!("[check point]read file path:{}",self.data_path.clone());
        let jdata = fs::read_to_string(self.data_path.clone()).unwrap();
        println!("read 'test.json': {}", jdata);
        return jdata
    }

    fn is_file_exists(&self)->bool{
        if let Ok(metadata) = fs::metadata(self.data_path.clone()) {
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
}

impl CheckPointStorage for LocalFileCheckPointStorage{
    fn create_check_point_msg(&mut self) {
        // todo(ystaticy) create file and write check point meta into the file.
//self.update_check_point_msg(&state_machine)
    }

    fn update_check_point_msg(&mut self, load_data_state: LoadDataWorkerState) {
        let task_key = LocalFileCheckPointStorage::getPath(self.task_ctx.task_id.clone());
        let key:Key=task_key.as_bytes().to_vec().into();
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
            info!("[check point] loaded file not exists {},",self.data_path.clone());
            return LoadDataWorkerCheckPointMsg{ task_id: "".to_string(), state: LoadDataWorkerState::BuildingSST };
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
        store.update_check_point_msg(expect_state);
        let loaddata_checkpoint_msg=store.load_check_point_msg();
        assert_eq!(expect_state, loaddata_checkpoint_msg.state, "case {:?}: {:?}", expect_state, loaddata_checkpoint_msg.state);
        assert_eq!(expect_task_id, loaddata_checkpoint_msg.task_id, "case {}: {}", expect_task_id, loaddata_checkpoint_msg.task_id);
    }
}