// Copyright 2023 TiKV Project Authors. Licensed under Apache-2.0.

use std::thread;

use kvproto::coprocessor as coppb;
use protobuf::Message;
use serde::{Deserialize, Serialize};
use test_cloud_server::{client::ClusterClient, ServerCluster};

// use tikv_util::mpsc::{self, Receiver, Sender};
use super::*;
use crate::alloc_node_id;

// FIXME: The break points don't work and so the test fails.

#[cfg(test)]
struct Breakpoint {
    // tx: Sender<()>,
    // rx: Receiver<()>,
}

#[cfg(test)]
impl Breakpoint {
    // pub fn new(name: &str) -> Self {
    // assert!(fail::has_failpoints());
    // let (tx_0, rx_0) = mpsc::bounded::<()>(1);
    // let (tx_1, rx_1) = mpsc::bounded::<()>(1);

    // let breakpoint = {
    // move || {
    // let _ = tx_0.send(());
    // let _ = rx_1.recv();
    // }
    // };

    // fail::cfg_callback(name, breakpoint).unwrap();

    // Self { tx: tx_1, rx: rx_0 }
    // }

    // pub fn wait(&self, timeout_in_secs: u64) {
    // FIXME: This times out and crashes because the failpoints don't work for some
    // reason.
    // self.rx
    // .recv_timeout(Duration::from_secs(timeout_in_secs))
    // .unwrap();
    // }

    // pub fn resume(&self) {
    // let _ = self.tx.send(());
    // }

    fn list() {
        for (failpoint, __) in fail::list() {
            println!("failpoint: {}", failpoint);
        }
    }
}

#[cfg(test)]
fn insert_rows(client: &mut ClusterClient, start: usize, end: usize) {
    client.put_kv(start..end, i_to_key, i_to_val);
}

// FIXME: This should be defined in a common file
#[derive(Serialize, Deserialize, Debug)]
pub struct Row {
    pub key: Vec<u8>,
    pub value: Vec<u8>,
}

#[cfg(test)]
fn create_cluster() -> ServerCluster {
    let node_id = alloc_node_id();

    ServerCluster::new(vec![node_id], |_, conf| {
        conf.rocksdb.writecf.write_buffer_size = tikv_util::config::ReadableSize::kb(256);
    })
}

#[cfg(test)]
fn fetch_snapshot(client: &mut ClusterClient, start_ts: u64, key_ranges: Vec<coppb::KeyRange>,) -> (Vec<Row>, kvenginepb::ChangeSet, kvproto::kvrpcpb::Context) {
    match client.get_memtable_snapshot(start_ts, key_ranges) {
        Ok((rows, change_set_data, ctx)) => {
            let rows: Vec<Row> = bincode::deserialize(rows.as_slice()).unwrap();
            let mut change_set = kvenginepb::ChangeSet::default();
            change_set.merge_from_bytes(&change_set_data).unwrap();
            (rows, change_set, ctx)
        }
        Err(e) => panic!("get_memtable_snapshot failed: {}", e),
    }
}

#[cfg(test)]
fn create_ranges(start: usize, end: usize) -> Vec<coppb::KeyRange> {
    let mut range = coppb::KeyRange::default();

    range.set_start(i_to_key(start).to_vec());
    range.set_end(i_to_key(end).to_vec());

    vec![range]
}

#[cfg(test)]
fn print(rows: &Vec<Row>, change_set: &kvenginepb::ChangeSet, ctx: &kvproto::kvrpcpb::Context) {
    for row in rows {
        println!(
            "{:?} => {:?}",
            std::str::from_utf8(&row.key).unwrap(),
            std::str::from_utf8(&row.value).unwrap()
        );
    }
    println!("changeset: {:?}, ctx: {:?}", change_set, ctx);
}

#[test]
fn test_basic() {
    test_util::init_log_for_test();

    let mut cluster = create_cluster();
    let key_ranges = create_ranges(10, 15);
    let mut client = cluster.new_client();

    insert_rows(&mut client, 0, 100);

    let (rows, change_set, ctx) = fetch_snapshot(&mut client, 100, key_ranges);

    print(&rows, &change_set, &ctx);

    cluster.stop();
}

#[test]
fn test_lock_conflict() {
    test_util::init_log_for_test();

    let mut cluster = create_cluster();

    // let breakpoint = Breakpoint::new("kv_commit");

    {
        let  mut client = cluster.new_client();

        let t = thread::spawn(move || {
            insert_rows(&mut client, 0, 100);
        });

        // FIXME: Until fail works we have to skip the lock test.
        let _ = t.join();
    }

    let key_ranges = create_ranges(50, 55);
    let mut client = cluster.new_client();

    // breakpoint.wait(1);

    // match client.get_memtable_snapshot(100, ranges.clone()) {
    // Ok((..)) => panic!("Should not succeed"),
    // Err(e) => println!("get_memtable_snapshot failed: {}", e),
    // }

    // breakpoint.resume();

    let (rows, change_set, ctx) = fetch_snapshot(&mut client, 100, key_ranges);

    print(&rows, &change_set, &ctx);

    cluster.stop();

    Breakpoint::list();
}
