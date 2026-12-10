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

use std::collections::HashMap;

use kvengine::ColumnarSyncBytes;
use kvproto::pdpb::{ColumnarSyncReport, ColumnarSyncStat};

/// One snapshot already attached to a store heartbeat and not yet acknowledged
/// by a successful RPC for that same `report_id`.
struct Inflight {
    report_id: [u8; 16],
    report: ColumnarSyncReport,
}

/// Decides which columnar snapshot a store heartbeat carries, and when that
/// snapshot can be dropped.
///
/// `inflight` lives only on the PD worker. Apply threads write the shared
/// `ColumnarSyncBytes` map. A heartbeat that is not actually sent must not
/// call [`Self::attach`].
#[derive(Default)]
pub(crate) struct ColumnarSyncOutbox {
    inflight: Option<Inflight>,
}

impl ColumnarSyncOutbox {
    /// Attach the in-flight snapshot, or take a new one from `active`.
    ///
    /// Returns `None` when metering is off or there is nothing to send.
    /// A non-empty in-flight snapshot is returned unchanged so retries keep
    /// the same `report_id` and do not include bytes applied after the take.
    pub(crate) fn attach(&mut self, active: &ColumnarSyncBytes) -> Option<ColumnarSyncReport> {
        if let Some(inflight) = &self.inflight {
            return Some(inflight.report.clone());
        }
        if !active.enabled() {
            return None;
        }
        let stats = active.take();
        if stats.is_empty() {
            return None;
        }
        let report_id = *uuid::Uuid::new_v4().as_bytes();
        let report = report_from_stats(report_id, stats);
        self.inflight = Some(Inflight {
            report_id,
            report: report.clone(),
        });
        Some(report)
    }

    /// `report_id` is the id carried by the RPC that just finished.
    ///
    /// A successful RPC for an older snapshot must not drop a newer in-flight
    /// snapshot. A heartbeat that carried no snapshot passes `None`.
    pub(crate) fn on_rpc_done(&mut self, report_id: Option<[u8; 16]>, ok: bool) {
        if !ok {
            return;
        }
        let Some(sent) = report_id else {
            return;
        };
        if self
            .inflight
            .as_ref()
            .is_some_and(|inflight| inflight.report_id == sent)
        {
            self.inflight = None;
        }
    }

    #[cfg(test)]
    pub(crate) fn inflight_id(&self) -> Option<[u8; 16]> {
        self.inflight.as_ref().map(|inflight| inflight.report_id)
    }
}

pub(crate) fn report_id_bytes(report: &ColumnarSyncReport) -> Option<[u8; 16]> {
    let bytes = report.get_report_id();
    if bytes.len() != 16 {
        return None;
    }
    let mut id = [0u8; 16];
    id.copy_from_slice(bytes);
    Some(id)
}

fn report_from_stats(report_id: [u8; 16], stats: HashMap<u32, u64>) -> ColumnarSyncReport {
    let mut report = ColumnarSyncReport::default();
    report.set_report_id(report_id.to_vec());
    for (keyspace_id, column_write_bytes) in stats {
        if column_write_bytes == 0 {
            continue;
        }
        let mut stat = ColumnarSyncStat::default();
        stat.set_keyspace_id(keyspace_id);
        stat.set_column_write_bytes(column_write_bytes);
        report.mut_stats().push(stat);
    }
    report
}

#[cfg(test)]
mod tests {
    use super::*;

    fn bytes_of(report: &ColumnarSyncReport, keyspace_id: u32) -> u64 {
        report
            .get_stats()
            .iter()
            .find(|stat| stat.get_keyspace_id() == keyspace_id)
            .map(|stat| stat.get_column_write_bytes())
            .unwrap_or(0)
    }

    #[test]
    fn real_heartbeat_takes_active_and_retry_keeps_the_same_id() {
        let active = ColumnarSyncBytes::new(true);
        active.record(7, 100);
        active.record(9, 50);
        let mut outbox = ColumnarSyncOutbox::default();

        let first = outbox.attach(&active).unwrap();
        let first_id = report_id_bytes(&first).unwrap();
        assert_eq!(bytes_of(&first, 7), 100);
        assert_eq!(bytes_of(&first, 9), 50);
        assert_eq!(active.get(7), 0);

        active.record(7, 20);
        let retry = outbox.attach(&active).unwrap();
        assert_eq!(report_id_bytes(&retry), Some(first_id));
        assert_eq!(bytes_of(&retry, 7), 100);
        assert_eq!(active.get(7), 20);

        outbox.on_rpc_done(Some(first_id), false);
        assert_eq!(outbox.inflight_id(), Some(first_id));

        outbox.on_rpc_done(Some(first_id), true);
        assert!(outbox.inflight_id().is_none());

        let next = outbox.attach(&active).unwrap();
        assert_ne!(report_id_bytes(&next), Some(first_id));
        assert_eq!(bytes_of(&next, 7), 20);
    }

    #[test]
    fn late_success_does_not_clear_a_newer_snapshot() {
        let active = ColumnarSyncBytes::new(true);
        active.record(1, 5);
        let mut outbox = ColumnarSyncOutbox::default();
        let first = outbox.attach(&active).unwrap();
        let first_id = report_id_bytes(&first).unwrap();
        outbox.on_rpc_done(Some(first_id), true);

        active.record(1, 8);
        let second = outbox.attach(&active).unwrap();
        let second_id = report_id_bytes(&second).unwrap();
        outbox.on_rpc_done(Some(first_id), true);
        assert_eq!(outbox.inflight_id(), Some(second_id));
        outbox.on_rpc_done(None, true);
        assert_eq!(outbox.inflight_id(), Some(second_id));
    }

    #[test]
    fn disabled_meter_does_not_attach() {
        let active = ColumnarSyncBytes::new(false);
        active.record(1, 5);
        let mut outbox = ColumnarSyncOutbox::default();
        assert!(outbox.attach(&active).is_none());
        assert!(outbox.inflight_id().is_none());
    }
}
