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
fn insert_rows(mut client: ClusterClient, start: usize, end: usize) {
    client.put_kv(start..end, i_to_key, i_to_val);
}

// FIXME: This should be defined in a common file
#[derive(Serialize, Deserialize, Debug)]
pub struct Row {
    pub key: Vec<u8>,
    pub value: Vec<u8>,
}

#[test]
fn test_delegate_request_basic() {
    test_util::init_log_for_test();

    let node_id = alloc_node_id();
    let mut cluster = ServerCluster::new(vec![node_id], |_, conf| {
        conf.rocksdb.writecf.write_buffer_size = tikv_util::config::ReadableSize::kb(256);
    });

    // let breakpoint = Breakpoint::new("kv_commit");

    {
        let inserter = cluster.new_client();

        let t = thread::spawn(|| {
            insert_rows(inserter, 0, 100);
        });

        // FIXME: Until fail works we have to skip the lock test.
        let _ = t.join();
    }

    let mut range = coppb::KeyRange::default();

    range.set_start(i_to_key(51).to_vec());
    range.set_end(i_to_key(55).to_vec());

    let ranges = vec![range];
    let mut client = cluster.new_client();

    // breakpoint.wait(1);

    // match client.get_memtable_snapshot(100, ranges.clone()) {
    // Ok((..)) => panic!("Should not succeed"),
    // Err(e) => println!("get_memtable_snapshot failed: {}", e),
    // }

    // breakpoint.resume();

    match client.get_memtable_snapshot(100, ranges) {
        Ok((rows, snap_bytes, ctx)) => {
            let rows: Vec<Row> = bincode::deserialize(rows.as_slice()).unwrap();

            for row in &rows {
                println!(
                    "{:?} => {:?}",
                    std::str::from_utf8(&row.key).unwrap(),
                    std::str::from_utf8(&row.value).unwrap()
                );
            }

            // FIXME: This will create an empty changeset because of the
            // small data set.
            let mut change_set = kvenginepb::ChangeSet::default();
            change_set.merge_from_bytes(&snap_bytes).unwrap();

            println!("changeset: {:?}, ctx: {:?}", change_set, ctx);
        }
        Err(e) => panic!("get_memtable_snapshot failed: {}", e),
    }

    cluster.stop();

    Breakpoint::list();
}

#[test]
fn test_create_cloudstore() {
    // FIXME: 
}
