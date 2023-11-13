// Copyright 2023 TiKV Project Authors. Licensed under Apache-2.0.

use std::{collections::HashMap, mem, time::Duration};

use bytes::{BufMut, Bytes, BytesMut};
use futures::executor::block_on;
use load_data::task::{
    LoadDataConfig, LoadDataContext, LoadTaskMsg, LoadTaskScheduler, LoadTaskWorker, TaskContext,
};
use tikv_util::{error, time::Instant};

use crate::{client::RefStore, try_wait};

pub fn init_task(
    config: LoadDataConfig,
    ctx: LoadDataContext,
    start_ts: u64,
    commit_ts: u64,
) -> LoadTaskScheduler {
    let task_id = format!("load_data_{}", start_ts);
    let task_ctx = TaskContext {
        task_id,
        start_ts,
        commit_ts,
        inner_key_off: None,
        key_prefix: vec![],
        encryption_key: None,
    };

    let mut worker = LoadTaskWorker::new(config, ctx, task_ctx);
    let scheduler = worker.get_scheduler();
    std::thread::spawn(move || {
        worker.run();
    });

    assert!(
        !scheduler.is_canceled(),
        "task canceled: {}",
        scheduler.error_msg()
    );
    scheduler
}

pub fn put_chunks<FnKey, FnVal, FnDup>(
    scheduler: &LoadTaskScheduler,
    writer_count: usize,
    data_count: usize,
    batch_size: usize,
    i_to_key: FnKey,
    i_to_val: FnVal,
    timeout: Duration,
    dup_count: FnDup,
) -> (HashMap<u64, u64>, RefStore)
where
    FnKey: Fn(usize) -> Vec<u8>,
    FnVal: Fn(usize) -> Vec<u8>,
    FnDup: Fn(usize) -> usize,
{
    let mut chunk_ids: HashMap<u64, u64> = HashMap::with_capacity(5);
    let mut ref_store = RefStore::default();

    let capacity = (mem::size_of::<u16>() /* key length */ + i_to_key(0).len() + mem::size_of::<u32>() /* val length */ + i_to_val(0).len())
        * batch_size;
    for i in (0..data_count).step_by(batch_size) {
        let mut buf = BytesMut::with_capacity(capacity);
        for j in 0..batch_size {
            let idx = i + j;
            if idx >= data_count {
                break;
            }
            let key = i_to_key(idx);
            let val = i_to_val(idx);

            buf.put_u16_le(key.len() as u16);
            buf.put_slice(&key);
            buf.put_u32_le(val.len() as u32);
            buf.put_slice(&val);

            ref_store.put_kv(key, val);
            for k in 1..=dup_count(idx) {
                let dup_key = i_to_key(idx);
                let dup_val = i_to_val(idx + k);
                buf.put_u16_le(dup_key.len() as u16);
                buf.put_slice(&dup_key);
                buf.put_u32_le(dup_val.len() as u32);
                buf.put_slice(&dup_val);
                // do not put dup_key into ref_store
            }
        }

        let writer_id = ((i / batch_size) % writer_count) as u64;
        let chunk_id = chunk_ids.entry(writer_id).or_default();
        *chunk_id += 1;
        scheduler
            .sender
            .send(LoadTaskMsg::AddChunk {
                writer_id,
                chunk_id: *chunk_id,
                flush: false,
                chunk_data: buf.freeze(),
            })
            .unwrap();
    }
    scheduler
        .sender
        .send(LoadTaskMsg::AddChunk {
            writer_id: 0,
            chunk_id: 0,
            flush: true,
            chunk_data: Bytes::new(),
        })
        .unwrap();

    let mut unhandled_chunk_ids = chunk_ids.clone();
    let ok = try_wait(
        || {
            assert!(
                !scheduler.is_canceled(),
                "task canceled: {}",
                scheduler.error_msg()
            );
            let mut res = block_on(scheduler.query_unhandled_chunks(unhandled_chunk_ids.clone()));
            unhandled_chunk_ids = mem::take(&mut res);
            unhandled_chunk_ids.is_empty()
        },
        timeout.as_secs() as usize,
    );
    assert!(ok, "put_chunks timeout, states: {:?}", scheduler.states());

    (chunk_ids, ref_store)
}

pub fn build(
    scheduler: &LoadTaskScheduler,
    chunk_ids: HashMap<u64, u64>,
    compression_type: u8,
    timeout: Duration,
) -> std::result::Result<(), String> {
    scheduler
        .sender
        .send(LoadTaskMsg::Build {
            chunk_ids,
            compression_type,
        })
        .unwrap();

    let start_time = Instant::now_coarse();
    while start_time.saturating_elapsed() < timeout {
        if scheduler.is_finished() {
            return Ok(());
        } else if scheduler.is_canceled() {
            error!("build task canceled"; "error_msg" => scheduler.error_msg(), "states" => ?scheduler.states());
            return Err(format!("task canceled: {}", scheduler.error_msg()));
        }
        std::thread::sleep(Duration::from_millis(100));
    }
    panic!("build timeout, states: {:?}", scheduler.states());
}

pub fn cleanup(scheduler: &LoadTaskScheduler) {
    scheduler.cancel("deleted".to_string());
    scheduler.sender.send(LoadTaskMsg::Cleanup).unwrap();
}
