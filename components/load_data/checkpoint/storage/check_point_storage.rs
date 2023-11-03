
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