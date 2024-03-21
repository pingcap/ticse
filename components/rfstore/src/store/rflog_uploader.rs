// Copyright 2024 TiKV Project Authors. Licensed under Apache-2.0.

use std::collections::HashMap;
use std::collections::VecDeque;
use raft_proto::eraftpb::Entry;
use std::sync::mpsc;

pub enum RfLogMsg {
    // Stop the listener.
    Stop,

    // Committd raft entries from the rfstore.
    // (region_id, committed raft entries)
    Committed(u64, Vec<Entry>),

    // Detach a specifed region from the listener. It means the region is removed from the
    // store or its leader is changed to another store. Only the leader need to listen to the
    // raft log and upload them to remote storage.
    // (region_id)
    Detach(u64),
}

pub struct RfLogUploader {
    // messages receiver, receive committed raft log from the rfstore.
    rx: mpsc::Receiver<RfLogMsg>,

    // region_id -> raft log buffer which is not uploaded to remote storage like s3 yet.
    raftlog_buffer: HashMap<u64, VecDeque<Entry>>,

    // Progress of the raft log to be uploaded to remote storage like s3.
    // region_id -> uploaded_index
    raftlog_progress: HashMap<u64, u64>,

    // Upload interval.
    upload_interval: std::time::Duration,

    // Upload file size.
    upload_file_size: u64,
}

impl RfLogUploader {
    pub fn new(rx: mpsc::Receiver<RfLogMsg>, upload_interval: std::time::Duration, upload_file_size: u64) -> RfLogUploader {
        RfLogUploader {
            rx,
            raftlog_buffer: HashMap::default(),
            raftlog_progress: HashMap::default(),
            upload_interval,
            upload_file_size,
        }
    }

    pub fn run(&mut self) {
        let mut last_upload_time = std::time::Instant::now();
        let mut raftlog_size: u64 = 0;
        loop {
            match self.rx.recv_timeout(std::time::Duration::from_millis(100)) {
                Ok(RfLogMsg::Stop) => {
                    break;
                }
                Ok(RfLogMsg::Committed(region_id, entries)) => {
                    let buffer = self.raftlog_buffer.entry(region_id).or_insert_with(VecDeque::new);
                    for entry in entries {
                        buffer.push_back(entry);
                        raftlog_size += entry.compute_size() as u64;
                    }

                    if raftlog_size > self.upload_file_size || last_upload_time.elapsed() > self.upload_interval{
                        self.upload_raftlog();
                        last_upload_time = std::time::Instant::now();
                        raftlog_size = 0;
                    }
                }
                Ok(RfLogMsg::Detach(region_id)) => {
                    self.raftlog_buffer.remove(&region_id);
                    self.raftlog_progress.remove(&region_id);
                }
                Ok(RfLogMsg::UploadResult(result)) => {
                    match result {
                        Ok(progress) => {
                            // Send the progress to rfstore, and let rfstore broadcast the progress to
                            // all followers, if there is leader change or current leader is down, the
                            // new leader can continue to upload the raft log to remote storage from the
                            // correct index.
                            // Todo: implement send progress to rfstore.
                        }
                        Err(e) => {
                            error!("failed to upload raft log to remote storage"; "err" => ?e);
                        }
                    }
                }
                Err(mpsc::RecvTimeoutError::Timeout) => {
                    if last_upload_time.elapsed() > self.upload_interval {
                        self.upload_raftlog();
                        last_upload_time = std::time::Instant::now();
                    }
                }
                Err(e) => {
                    error!("failed to receive raft log from rfstore"; "err" => ?e);
                }
            }
        }
    }

    fn upload_raftlog(&mut self) {
        // Todo: implement upload_raftlog, use an async thread to upload raft log to remote storage.
        // 1) drain all raft log from buffer and encode them into a file.
        // 2) upload raft log to remote storage like s3.
        // 3) update raftlog_progress.
        // 4) send the progress to rfstore.
        // Todo: split files by tenant.
        for (region_id, buffer) in &mut self.raftlog_buffer {
            // 1) 
            let latest_log_index = buffer.back().unwrap().index;
            for entry in buffer.drain(..) {
                // encode entry into file.
            }

            self.raftlog_progress.insert(*region_id, latest_log_index);
        }

        // 2) upload raft log to remote storage like s3.

        // 3) update raftlog_progress.

        // 4) Send the progress to rfstore, and let rfstore broadcast the progress to
        // all followers, if there is leader change or current leader is down, the
        // new leader can continue to upload the raft log to remote storage from the
        // correct index.
        // Todo: implement send progress to rfstore.
    }
}
