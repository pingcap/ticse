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

const CHECKPOINT_TiKVPREFIX:char='e';
const CHECKPOINT_WORKER_PREFIX:&str= "LOAD_DATA";
const  local_file_prefix:&str="/Users/yaojingyi/yaojingyi_workspace/test/test_data/";
// CheckPointStorage is the interface for check point persistence.
pub(crate) trait CheckPointStorage : Send {

    fn create_check_point_msg(&mut self);

    fn update_check_point_msg(&mut self,new_state:LoadDataWorkerState);

    fn load_check_point_msg(&self)-> LoadDataWorkerCheckPointMsg;

    fn archive_check_point_msg(&self);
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

    fn archive_check_point_msg(&self){
        // TODO(ystaticy) impl by tikv
    }
}


pub struct LocalFileCheckPointStorage{
    data_dir:String,
    task_ctx: TaskContext,
    check_point_msg:LoadDataWorkerCheckPointMsg,
}



impl LocalFileCheckPointStorage{
    pub fn new( task_ctx: TaskContext ) -> Self {
        let task_key = format!("{}_{}_{}", CHECKPOINT_TiKVPREFIX.to_string(), CHECKPOINT_WORKER_PREFIX,task_ctx.task_id);
        let store= LocalFileCheckPointStorage {
            data_dir: task_key,
            task_ctx:task_ctx.clone(),
            check_point_msg: LoadDataWorkerCheckPointMsg { task_id: task_ctx.task_id.clone(), state: LoadDataWorkerState::BuildingSST },
        };
        return store;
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

    fn write_atomic_file(&self, content: &[u8]) -> Result<(), Error> {
        // Create temp file.
        let temp_path = format!("{}.tmp", self.data_dir);
        let mut temp_file = File::create(&temp_path)?;
        // write data to temp file.
        temp_file.write_all(content)?;
        // Close temp file.
        drop(temp_file);
        // Rename temp file to data dir.
        std::fs::rename(temp_path, self.data_dir.clone())?;
        Ok(())
    }

    fn read_file(&self) -> Vec<u8> {
        let file_data = match fs::read(&self.data_dir) {
            Ok(data) => data,
            Err(error) => panic!("can not read file: {}", error),
        };
        file_data
    }
}

impl CheckPointStorage for LocalFileCheckPointStorage{
    fn create_check_point_msg(&mut self) {
        // todo(ystaticy) create file and write check point meta into the file.

    }

    fn update_check_point_msg(&mut self, load_data_state: LoadDataWorkerState) {
        let task_key = format!("{}_{}_{}", CHECKPOINT_TiKVPREFIX.to_string(), CHECKPOINT_WORKER_PREFIX,self.task_ctx.task_id);
        let key:Key=task_key.as_bytes().to_vec().into();
        self.check_point_msg.task_id = self.task_ctx.task_id.clone();
        self.check_point_msg.state = load_data_state;
        let value: Value = self.checkPointMsgToBinary().to_vec();
        self.write_atomic_file(value.as_slice());
        info!("[check point] updated task_id:{},state:{:?},",self.task_ctx.task_id.clone(),load_data_state);
    }

    fn load_check_point_msg(&self) -> LoadDataWorkerCheckPointMsg {
        // When restart tikv worker, it need read check point msg from storage.
        // TODO(ystaticy) impl by tikv
        let file_data=self.read_file();
        let check_point=self.binaryToCheckPoint(file_data);
        info!("[check point] loaded task_id:{},state:{:?},",check_point.task_id,check_point.state);
        return check_point;
    }

    fn archive_check_point_msg(&self) {
        todo!()
    }
}


#[cfg(test)]
mod tests {
    use super::*;

    // tikv storage
    #[test]
    fn test_store_checkpoint_by_tikv_storage() {
        let pd_cli = Arc::new(TestPdClient::new(1, false));
    }

}