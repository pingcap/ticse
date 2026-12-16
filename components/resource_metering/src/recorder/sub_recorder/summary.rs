// Copyright 2021 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2022 PingCAP, Inc.

use std::sync::atomic::Ordering::{Relaxed, SeqCst};

use collections::HashMap;
use tikv_util::sys::thread::Pid;

use crate::{
    RawRecords, ReadCpuTag, TagInfos, io_collection_config,
    recorder::{
        SubRecorder,
        localstorage::{LocalStorage, STORAGE},
    },
};

/// Records how many keys have been read in the current context.
pub fn record_read_keys(count: u32) {
    STORAGE.with(|s| {
        s.borrow()
            .summary_cur_record
            .read_keys
            .fetch_add(count, Relaxed);
    })
}

/// Records how many keys have been written in the current context.
pub fn record_write_keys(count: u32) {
    STORAGE.with(|s| {
        s.borrow()
            .summary_cur_record
            .write_keys
            .fetch_add(count, Relaxed);
    })
}

/// Records how many bytes have been received in the current context.
pub fn record_network_in_bytes(bytes: u64) {
    let config = io_collection_config();
    if !config.network_io_collection_enabled() {
        return;
    }
    STORAGE.with(|s| {
        s.borrow()
            .summary_cur_record
            .network_in_bytes
            .fetch_add(bytes, Relaxed);
    })
}

/// Records how many bytes have been sent in the current context.
pub fn record_network_out_bytes(bytes: u64) {
    let config = io_collection_config();
    if !config.network_io_collection_enabled() {
        return;
    }
    STORAGE.with(|s| {
        s.borrow()
            .summary_cur_record
            .network_out_bytes
            .fetch_add(bytes, Relaxed);
    })
}

/// Records how many bytes have been read in the current context.
pub fn record_logical_read_bytes(bytes: u64) {
    let config = io_collection_config();
    if !config.network_io_collection_enabled() {
        return;
    }
    STORAGE.with(|s| {
        s.borrow()
            .summary_cur_record
            .logical_read_bytes
            .fetch_add(bytes, Relaxed);
    })
}

/// Records how many bytes have been written in the current context.
pub fn record_logical_write_bytes(bytes: u64) {
    let config = io_collection_config();
    if !config.network_io_collection_enabled() {
        return;
    }
    STORAGE.with(|s| {
        s.borrow()
            .summary_cur_record
            .logical_write_bytes
            .fetch_add(bytes, Relaxed);
    })
}

/// An implementation of [SubRecorder] for collecting summary data.
///
/// `SummaryRecorder` uses some special methods
/// ([record_read_keys]/[record_write_keys]) to collect external statistical
/// information.
///
/// See [SubRecorder] for more relevant designs.
///
/// [SubRecorder]: crate::recorder::SubRecorder
#[derive(Default)]
pub struct SummaryRecorder {
    enabled: bool,
}

impl SubRecorder for SummaryRecorder {
    fn collect(
        &mut self,
        records: &mut RawRecords,
        thread_stores: &mut HashMap<Pid, LocalStorage>,
    ) {
        thread_stores.iter_mut().for_each(|(_, ls)| {
            for (k, v) in {
                let mut summary_records = ls.summary_records.lock().unwrap();
                std::mem::take(&mut *summary_records)
            } {
                records
                    .records
                    .entry(TagInfos::from_summary_key(k))
                    .or_default()
                    .merge_summary(&v);
            }
            // The request currently being polled has not yet been merged into the hashmap,
            // so it needs to be processed separately. (For example, a slow request that is
            // blocking needs to reflect in real time how many keys have been read
            // currently)
            if let Some(t) = ls.attached_tag.load_full() {
                if !t.extra_attachment().is_empty() {
                    let s = ls.summary_cur_record.take_and_reset();
                    if !s.is_empty() {
                        let tag = if matches!(t.read_cpu_tag(), ReadCpuTag::Excluded) {
                            t
                        } else {
                            TagInfos::from_summary_key(t.summary_key.clone())
                        };
                        records.records.entry(tag).or_default().merge_summary(&s);
                    }
                }
            }
            // Update latest switch.
            ls.summary_enable.store(self.enabled, SeqCst);
        });
    }

    fn pause(&mut self, _records: &mut RawRecords, thread_stores: &mut HashMap<Pid, LocalStorage>) {
        thread_stores.iter().for_each(|(_, ls)| {
            ls.summary_enable.store(false, SeqCst);
        });
        self.enabled = false;
    }

    fn resume(
        &mut self,
        _records: &mut RawRecords,
        thread_stores: &mut HashMap<Pid, LocalStorage>,
    ) {
        thread_stores.iter().for_each(|(_, ls)| {
            ls.summary_enable.store(true, SeqCst);
        });
        self.enabled = true;
    }

    fn thread_created(&mut self, _id: Pid, store: &LocalStorage) {
        store.summary_enable.store(self.enabled, SeqCst);
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use kvproto::kvrpcpb::Context;
    use tikv_util::sys::thread;

    use super::*;
    use crate::{MAX_SUMMARY_RECORDS_LEN, ResourceTagFactory, ThreadPoolType};

    #[test]
    fn test_summary_recorder_keeps_one_entry_for_distinct_ranges() {
        let factory = ResourceTagFactory::new_for_test();
        let mut ctx = Context::default();
        ctx.set_region_id(1);
        ctx.set_resource_group_tag(b"resource-group".to_vec());
        let storage = STORAGE.with(|s| s.borrow().clone());
        let mut stores = std::iter::once((thread::thread_id(), storage.clone())).collect();
        let mut recorder = SummaryRecorder::default();
        let mut raw = RawRecords::default();
        recorder.resume(&mut raw, &mut stores);

        let new_span = |start: Box<[u8]>, end: Box<[u8]>| {
            factory.new_tag_from_infos(TagInfos::from_rpc_context_with_read_cpu_tag(
                &ctx,
                ReadCpuTag::Span(start, end),
            ))
        };
        for index in 0..=MAX_SUMMARY_RECORDS_LEN {
            let tag = new_span(
                Box::new(index.to_be_bytes()),
                Box::new((index + 1).to_be_bytes()),
            );
            let _guard = tag.attach();
            record_read_keys(1);
        }
        let inflight = new_span(Box::new([0]), Box::new([1]));
        let _guard = inflight.attach();
        record_read_keys(2);
        recorder.collect(&mut raw, &mut stores);

        let key = Arc::new(TagInfos::from_rpc_context(&ctx));
        let total_reads = MAX_SUMMARY_RECORDS_LEN as u32 + 3;
        assert_eq!(raw.records.len(), 1);
        assert_eq!(raw.records[&key].read_keys, total_reads);

        for (range, cpu_ms) in [((vec![0], vec![1]), 30), ((vec![1], vec![2]), 12)] {
            let cpu_tag = Arc::new(TagInfos::from_rpc_context_with_read_cpu_tag(
                &ctx,
                ReadCpuTag::Span(range.0.into(), range.1.into()),
            ));
            raw.records
                .entry(cpu_tag)
                .or_default()
                .add_cpu_time(cpu_ms, ThreadPoolType::UnifiedRead);
        }
        let aggregated = raw.aggregate_by_extra_tag();
        let group_total = &aggregated[&Arc::new(b"resource-group".to_vec())];
        assert_eq!(group_total.read_keys, total_reads);
        assert_eq!(group_total.cpu_time, 42);
        assert_eq!(group_total.unified_read_cpu_time, 42);

        let attached = storage.attached_tag.load_full().unwrap();
        assert!(matches!(attached.read_cpu_tag(), ReadCpuTag::Span(..)));
        raw.records.clear();
        recorder.collect(&mut raw, &mut stores);
        assert!(raw.records.is_empty());
    }
}
