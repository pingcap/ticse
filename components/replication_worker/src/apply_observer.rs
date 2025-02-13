use std::collections::{HashMap, HashSet};
use std::mem;
use std::sync::{Arc, RwLock};
use kvproto::cdcpb;
use kvengine::{UserMeta, WriteBatch, EXTRA_CF, LOCK_CF, WRITE_CF};
use rfstore::store::ApplyObserver;
use tikv_util::error;
use txn_types::{Lock, LockType};
use crate::CdcMsg;

pub(crate) struct CdcApplyObserver {
    registered: Arc<RwLock<HashSet<u64>>>,
    kv: kvengine::Engine,
    sender: tikv_util::mpsc::Sender<CdcMsg>,
    region_events: HashMap<u64, RegionEvents>,
}

#[derive(Default)]
pub(crate) struct RegionEvents {
    pub(crate) rows: Vec<cdcpb::EventRow>,
    pub(crate) tracked_locks: Vec<(Vec<u8>, u64)>,
}

impl CdcApplyObserver {
    pub(crate) fn new(kv: kvengine::Engine, sender: tikv_util::mpsc::Sender<CdcMsg>, registered: Arc<RwLock<HashSet<u64>>>) -> Self {
        Self {
            registered,
            kv,
            sender,
            region_events: HashMap::default(),
        }
    }
}

impl ApplyObserver for CdcApplyObserver {
    fn on_apply(&mut self, region_id: u64, _log_index: u64, wb: &WriteBatch) {
        if !self.registered.read().unwrap().contains(&region_id) {
            return;
        }
        let events = self.region_events.entry(region_id).or_default();
        let write_cf = wb.get_cf(WRITE_CF);
        write_cf.iterate(|entry, buf| {
            let mut event = cdcpb::EventRow::default();
            event.set_key(entry.key(buf).to_vec());
            event.set_value(entry.value(buf).to_vec());
            event.set_commit_ts(entry.version);
            let user_meta = UserMeta::from_slice(entry.user_meta(buf));
            event.set_start_ts(user_meta.start_ts);
            if !event.value.is_empty() {
                event.set_op_type(cdcpb::EventRowOpType::Delete);
            } else {
                event.set_op_type(cdcpb::EventRowOpType::Put);
            }
            event.set_type(cdcpb::EventLogType::Committed);
            events.rows.push(event);
        });
        let lock_cf = wb.get_cf(LOCK_CF);
        lock_cf.iterate(|entry, buf| {
            if entry.value(buf).is_empty() {
                events.tracked_locks.push((entry.key(buf).to_vec(), 0));
                return;
            }
            let mut event = cdcpb::EventRow::default();
            event.set_key(entry.key(buf).to_vec());
            let mut lock = Lock::parse(entry.value(buf)).unwrap();
            event.set_start_ts(lock.ts.into_inner());
            events.tracked_locks.push((entry.key(buf).to_vec(), event.get_start_ts()));
            let short_value = lock.short_value.unwrap_or_default();
            event.set_value(short_value);
            match lock.lock_type {
                LockType::Put => {
                    event.set_op_type(cdcpb::EventRowOpType::Put);
                }
                LockType::Delete => {
                    event.set_op_type(cdcpb::EventRowOpType::Delete);
                }
                LockType::Lock => {}, // in extra cf.
                LockType::Pessimistic => {
                    // ignore pessimistic lock
                    return;
                }
            }
            event.set_type(cdcpb::EventLogType::Prewrite);
            events.rows.push(event);
        });
        // TODO: handle extra cf.
    }

    fn flush(&mut self) {
        for (region_id, region_events) in self.region_events.drain() {
            let msg = CdcMsg::Applied {
                region_id,
                region_events,
            };
            if let Err(e) = self.sender.send(msg) {
                error!("send cdc event failed"; "error" => ?e);
            }
        }
    }
}