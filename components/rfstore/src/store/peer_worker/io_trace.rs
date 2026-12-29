// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Opt-in, benchmark-only observations. No key, command, value, log or file
//! contents are exported. A bounded nonblocking queue isolates replica IO from
//! the trace writer. Missing events invalidate replay, never the live write.

use std::{
    fmt::Write as _,
    fs::OpenOptions,
    io::{BufWriter, Write},
    sync::{
        LazyLock,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use crossbeam::channel::{self, Sender};
use kvproto::raft_cmdpb::RaftCmdRequest;
use protobuf::Message;
use raft_proto::eraftpb::{Entry, EntryType};
use tikv_util::sys::thread::StdThreadBuildWrapper;

use super::{PersistUnit, ProposalContext};
use crate::store::rlog::{CustomRaftLog, is_engine_meta_log};

static LOST: AtomicU64 = AtomicU64::new(0);
static NEXT: AtomicU64 = AtomicU64::new(1);
static OUTPUT: LazyLock<Option<Sender<String>>> = LazyLock::new(|| {
    if std::env::var("CSE_RAFT_IO_TIMELINE").as_deref() != Ok("1") {
        return None;
    }
    let path = format!("/var/lib/tikv/raft-io-{}.tsv", now());
    let file = OpenOptions::new()
        .create_new(true)
        .write(true)
        .open(path)
        .ok()?;
    let (tx, rx) = channel::bounded::<String>(32768);
    std::thread::Builder::new()
        .name("io-timeline".into())
        .spawn_wrapper(move || {
            let mut out = BufWriter::with_capacity(128 * 1024, file);
            let mut bytes = 0;
            while bytes < 1536 * 1024 * 1024 {
                match rx.recv_timeout(Duration::from_millis(250)) {
                    Ok(line) => {
                        if writeln!(out, "{line}\t{}", LOST.load(Ordering::Relaxed)).is_err() {
                            break;
                        }
                        bytes += line.len() + 3;
                    }
                    Err(channel::RecvTimeoutError::Timeout) => {
                        if out.flush().is_err() {
                            break;
                        }
                    }
                    Err(channel::RecvTimeoutError::Disconnected) => break,
                }
            }
        })
        .ok()?;
    Some(tx)
});

fn now() -> u128 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_micros()
}

pub(in crate::store) fn enabled() -> bool {
    OUTPUT.is_some()
}

fn emit(line: String) {
    if OUTPUT.as_ref().is_some_and(|tx| tx.try_send(line).is_err()) {
        LOST.fetch_add(1, Ordering::Relaxed);
    }
}

pub(in crate::store) fn command(keyspace: u32, wait: Duration) {
    if enabled() {
        emit(format!("C\t{}\t{keyspace}\t{}", now(), wait.as_micros()));
    }
}

// These are operation hints for offline analysis only. Neither a primary
// barrier reason nor a parsed payload grants independent persistence.
#[derive(Default, Clone, Copy)]
pub(in crate::store) struct Hints {
    owner: Option<u32>,
    flags: u8,
    // Metadata advance, GC truncate and obsolete version cleanup, respectively.
    pub(in crate::store) gc: u8,
}

impl Hints {
    pub(in crate::store) fn observe(&mut self, keyspace: u32, entry: &Entry, committed: bool) {
        if !enabled() {
            return;
        }
        if entry.entry_type == EntryType::EntryNormal
            && ProposalContext::is_independent_mvcc(&entry.context)
        {
            return;
        }
        if self
            .owner
            .replace(keyspace)
            .is_some_and(|id| id != keyspace)
        {
            self.flags |= 16;
        }
        if let Some(op) = maintenance(entry) {
            self.flags |= if committed { op << 2 } else { op };
        } else {
            self.flags |= 16;
        }
    }
}

fn maintenance(entry: &Entry) -> Option<u8> {
    if entry.entry_type != EntryType::EntryNormal || entry.context[..] != [8] {
        return None;
    }
    let mut cmd = RaftCmdRequest::new();
    cmd.merge_from_bytes(&entry.data).ok()?;
    if cmd.has_admin_request() || !cmd.get_requests().is_empty() || !cmd.has_custom_request() {
        return None;
    }
    let data = cmd.get_custom_request().get_data();
    if data.len() < 2 || data[1] != 0 || !is_engine_meta_log(data) {
        return None;
    }
    let mut cs = CustomRaftLog::new_from_data(data).get_change_set().ok()?;
    let plain = kvengine::new_change_set(cs.shard_id, cs.shard_ver);
    if cs.has_flush() {
        cs.clear_flush();
        (cs == plain).then_some(1)
    } else if cs.has_compaction() {
        cs.clear_compaction();
        (cs == plain).then_some(2)
    } else {
        None
    }
}

/// Unit identity, visibility, channel residence, raw bytes, provenance and
/// per-Ready ownership. A zero log count preserves notification-only heads.
pub(super) fn receive(unit: &mut PersistUnit, turn: u64) {
    if !enabled() {
        return;
    }
    let id = NEXT.fetch_add(1, Ordering::Relaxed);
    unit.trace_id = id;
    let mut line = format!(
        "E\t{}\t{id}\t{turn}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}",
        now(),
        unit.send_time.saturating_elapsed().as_micros(),
        unit.raft_wb.estimated_size(),
        unit.keyspace_id.map_or(-1, i64::from),
        unit.peer_id.unwrap_or(0),
        unit.barrier_reason.map_or("-", |r| r.as_str()),
        unit.hints.flags,
        unit.hints.owner.map_or(-1, i64::from),
        unit.mvcc_entries,
        unit.raft_wb.raft_logs().count()
    );
    let mut indexes = format!(
        "L\t{id}\t{}\t{}\t{}",
        unit.hints.gc,
        unit.readies.len(),
        unit.readies
            .iter()
            .map(|r| r.raft_messages.len())
            .sum::<usize>()
    );
    for ready in &unit.readies {
        let mut count = 0;
        let mut bytes = 0;
        unit.raft_wb.read_peer_logs(ready.peer_id, |logs| {
            for log in logs {
                let _ = write!(
                    indexes,
                    "\t{}:{}:{}:{}:{}:{}:{}",
                    ready.region_id,
                    ready.peer_id,
                    ready.keyspace_id,
                    log.term,
                    log.index,
                    log.data.len(),
                    log.context
                );
                if log.e_type == EntryType::EntryNormal as u8
                    && ProposalContext::is_independent_mvcc(&[log.context])
                {
                    count += 1;
                    bytes += log.data.len();
                }
            }
        });
        let _ = write!(
            line,
            "\t{}:{}:{}:{}:{}",
            ready.keyspace_id, ready.peer_id, ready.ready_number, count, bytes
        );
    }
    emit(line);
    emit(indexes);
}

pub(super) fn selected(unit: &PersistUnit, barrier: bool, wait: Option<Duration>) {
    if enabled() {
        emit(format!(
            "S\t{}\t{}\t{}\t{}",
            now(),
            unit.trace_id,
            u8::from(barrier),
            wait.map_or(0, |w| w.as_micros())
        ));
    }
}

pub(super) fn persisted(turn: u64, elapsed: Duration, selected: usize) {
    if enabled() {
        emit(format!(
            "P\t{}\t{turn}\t{}\t{selected}",
            now(),
            elapsed.as_micros()
        ));
    }
}

/// Capture the transport boundary, router ingress and Raft step separately.
/// ACK indexes are cumulative. A reject or a different term is never an ACK.
pub(crate) fn message(stage: &str, region: u64, m: &raft_proto::eraftpb::Message) {
    use raft_proto::eraftpb::MessageType;
    if !enabled() {
        return;
    }
    let kind = match m.get_msg_type() {
        MessageType::MsgAppend if !m.entries.is_empty() => "rep",
        MessageType::MsgAppendResponse => "ack",
        _ => return,
    };
    let entries = m.get_entries();
    let last = entries.last().map_or(m.index, |e| e.index);
    let first = entries.first().map_or(m.index, |e| e.index);
    let bytes: usize = entries.iter().map(|e| e.data.len()).sum();
    emit(format!(
        "M\t{}\t{stage}\t{kind}\t{region}\t{}\t{}\t{}\t{first}\t{last}\t{bytes}\t{}\t{}",
        now(),
        m.from,
        m.to,
        m.term,
        u8::from(m.reject),
        m.commit
    ));
}

/// Publish a local monotonic index transition and the peer that triggered it.
pub(in crate::store) fn progress(
    stage: &str,
    region: u64,
    term: u64,
    first: u64,
    last: u64,
    from: u64,
) {
    if first <= last && enabled() {
        emit(format!(
            "I\t{}\t{stage}\t{region}\t{term}\t{first}\t{last}\t{from}",
            now()
        ));
    }
}

pub(super) fn nonfit(turn: u64, prefix: usize, next: u64) {
    if enabled() {
        emit(format!("N\t{}\t{turn}\t{prefix}\t{next}", now()));
    }
}

/// A non-fitting winner accepted by the FIFO-style target experiment.
pub(super) fn overrun(turn: u64, prefix: usize, next: u64) {
    if enabled() {
        emit(format!("O\t{}\t{turn}\t{prefix}\t{next}", now()));
    }
}

pub(super) fn physical(turn: u64, merged: usize, merge: Duration) {
    let w = rfengine::finish_sync_write_observation().unwrap_or_default();
    emit(format!(
        "W\t{}\t{turn}\t{merged}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}",
        now(),
        merge.as_micros(),
        w.bytes,
        w.write.as_micros(),
        w.throttle.as_micros(),
        w.rotation_wait.as_micros(),
        w.epoch,
        w.compacted,
        u8::from(w.rotated)
    ));
}

pub(super) fn finished(turn: u64, work: Duration, requested: Duration, pause: Duration) {
    emit(format!(
        "F\t{}\t{turn}\t{}\t{}\t{}",
        now(),
        work.as_micros(),
        requested.as_micros(),
        pause.as_micros()
    ));
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn measurement_does_not_infer_maintenance_from_context_alone() {
        let mut entry = Entry {
            context: vec![8].into(),
            ..Default::default()
        };
        assert_eq!(maintenance(&entry), None);
        let mut cs = kvengine::new_change_set(31, 2);
        cs.mut_flush();
        let encode = |cs: &kvenginepb::ChangeSet| {
            let mut cmd = RaftCmdRequest::new();
            let mut data = vec![crate::store::rlog::CustomRaftLogType::EngineMeta as u8, 0];
            data.extend(cs.write_to_bytes().unwrap());
            cmd.mut_custom_request().set_data(data);
            cmd.write_to_bytes().unwrap().into()
        };
        entry.data = encode(&cs);
        assert_eq!(maintenance(&entry), Some(1));
        cs.mut_compaction();
        entry.data = encode(&cs);
        assert_eq!(maintenance(&entry), None);
        cs.clear_flush();
        entry.data = encode(&cs);
        assert_eq!(maintenance(&entry), Some(2));
        entry.context = vec![0x88].into();
        assert_eq!(maintenance(&entry), None);
    }
}
