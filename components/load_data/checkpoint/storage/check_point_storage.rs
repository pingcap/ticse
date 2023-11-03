
const CHECKPOINTTiKVPREFIX:string='e';
// CheckPointStorage is the interface for check point persistence.
trait CheckPointStorage{

    fn createCheckPointMsg(&self);

    fn updateCheckPointMsg(&self);

    fn loadCheckPointMsg(&self);

    fn archiveCheckPointMsg(&self);
}

struct TiKVCheckPointStorage;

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