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

//! Opt-in, benchmark-only observations. Only synthetic row ordinals are
//! captured, no key, command, value, log or file contents are exported. A
//! bounded nonblocking queue isolates replica IO from the trace writer. Missing
//! events invalidate replay, never the live write.

use std::{
    convert::TryInto,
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
use tikv_util::sys::thread::StdThreadBuildWrapper;

use super::PersistUnit;

static LOST: AtomicU64 = AtomicU64::new(0);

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

/// A measurement-only join key for the test fixture's 4096 clustered integer
/// handles. Never serialize arbitrary keys or row contents.
pub(in crate::store) fn row(region: u64, term: u64, index: u64, op: &str, key: &[u8]) {
    if !enabled() {
        return;
    }
    if let Some(handle) = fixture_handle(key) {
        emit(format!(
            "R\t{}\t{region}\t{term}\t{index}\t{op}\t{handle}",
            now()
        ));
    }
}

// Apply receives the outer API v2 key, while some builders use inner keys.
fn fixture_handle(key: &[u8]) -> Option<u64> {
    let inner = match key.len() {
        19 => key,
        23 => &key[4..],
        _ => return None,
    };
    if inner[0] != b't' || &inner[9..11] != b"_r" {
        return None;
    }
    let h = u64::from_be_bytes(inner[11..].try_into().ok()?) ^ (1 << 63);
    (1..=4096).contains(&h).then_some(h)
}

/// Record all units before consuming the original envelopes. Attribute bytes
/// by log owner even for FIFO and unsplit barriers. Empty Readies need no row.
pub(super) fn batch(turn: u64, tasks: &[PersistUnit], barrier: bool) {
    let at = now();
    let mut line = format!("B\t{at}\t{turn}\t{}", u8::from(barrier));
    for (pos, unit) in tasks.iter().enumerate() {
        let wait = unit.send_time.saturating_elapsed().as_micros();
        let reason = unit.barrier_reason.map_or("-", |r| r.as_str());
        for ready in &unit.readies {
            unit.raft_wb.read_peer_logs(ready.peer_id, |logs| {
                for log in logs {
                    let _ = write!(
                        line,
                        "\t{}:{}:{}:{}:{}:{}:{}:{pos}:{wait}:{reason}",
                        ready.region_id,
                        ready.peer_id,
                        ready.keyspace_id,
                        log.term,
                        log.index,
                        log.data.len(),
                        log.context
                    );
                }
            });
        }
    }
    emit(line);
}

pub(super) fn end(turn: u64, actual: usize, elapsed: Duration) {
    emit(format!(
        "P\t{}\t{turn}\t{actual}\t{}",
        now(),
        elapsed.as_micros()
    ));
}

#[cfg(test)]
mod tests {
    use super::fixture_handle;
    #[test]
    fn synthetic_handle_accepts_api_v2_and_inner_record_keys() {
        for h in [0u64, 1, 1024, 4096, 4097] {
            let mut key = api_version::ApiV2::get_txn_keyspace_prefix(1);
            key.push(b't');
            key.extend_from_slice(&(55u64 ^ (1 << 63)).to_be_bytes());
            key.extend_from_slice(b"_r");
            key.extend_from_slice(&(h ^ (1 << 63)).to_be_bytes());
            let expected = matches!(h, 1 | 1024 | 4096).then_some(h);
            assert_eq!(fixture_handle(&key), expected);
            assert_eq!(fixture_handle(&key[4..]), expected);
            key[14] = b'i';
            assert_eq!(fixture_handle(&key), None);
        }
    }
}
