
const CHECKPOINTTiKVPREFIX:char='e';
// CheckPointStorage is the interface for check point persistence.
pub(crate) trait CheckPointStorage : Send {

    fn createCheckPointMsg(&self);

    fn updateCheckPointMsg(&self);

    fn loadCheckPointMsg(&self);

    fn archiveCheckPointMsg(&self);
}

pub struct TiKVCheckPointStorage;

impl CheckPointStorage for TiKVCheckPointStorage {
    fn createCheckPointMsg(&self){

    }

    fn updateCheckPointMsg(&self){

    }

    fn loadCheckPointMsg(&self){

    }

    fn archiveCheckPointMsg(&self){

    }
}