
const CHECKPOINTTiKVPREFIX:char='e';
// CheckPointStorage is the interface for check point persistence.
pub(crate) trait CheckPointStorage{

    fn createCheckPointMsg(&self);

    fn updateCheckPointMsg(&self);

    fn loadCheckPointMsg(&self);

    fn archiveCheckPointMsg(&self);
    fn new(&self) -> Self;
}

pub struct TiKVCheckPointStorage;

impl CheckPointStorage for TiKVCheckPointStorage {
    fn new(&self) -> Self {
        Self {  }
    }
    fn createCheckPointMsg(&self){

    }

    fn updateCheckPointMsg(&self){

    }

    fn loadCheckPointMsg(&self){

    }

    fn archiveCheckPointMsg(&self){

    }
}