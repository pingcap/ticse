use crate::task::LoadDataStateMachine;

const CHECKPOINTTiKVPREFIX:char='e';
// CheckPointStorage is the interface for check point persistence.
pub(crate) trait CheckPointStorage : Send {
    fn create_check_point_msg(&self);

    fn update_check_point_msg(&self,load_data_state:*LoadDataStateMachine);

    fn load_check_point_msg(&self);

    fn archive_check_point_msg(&self);
}

pub struct TiKVCheckPointStorage;

impl CheckPointStorage for TiKVCheckPointStorage {
    fn create_check_point_msg(&self){
        self.update_check_point_msg()
    }

    fn update_check_point_msg(&self){
        // TODO(ystaticy) impl by tikv
    }

    fn load_check_point_msg(&self){
        // TODO(ystaticy) impl by tikv
    }

    fn archive_check_point_msg(&self){
        // TODO(ystaticy) impl by tikv
    }
}