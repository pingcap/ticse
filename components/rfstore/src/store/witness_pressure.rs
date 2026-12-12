// Copyright 2026 PingCAP, Inc.

use std::{
    collections::VecDeque,
    time::{Duration, Instant},
};

use collections::HashMap;
use kvproto::{
    metapb::RegionEpoch,
    raft_cmdpb::{CmdType, RaftCmdRequest},
    raft_serverpb::{WitnessLogPressure, WitnessLogPressureLevel},
};
use raft_proto::eraftpb::{Entry, EntryType};
use uuid::Uuid;

use super::{Config, CustomRaftLog, CustomRaftLogType};

pub const MAX_UNCOMMITTED_BUSINESS_BYTES: u64 = 256 * 1024 * 1024;
pub const MAX_UNCOMMITTED_BUSINESS_ENTRIES: u64 = 1024;
pub const MAX_INFLIGHT_APPEND_MESSAGES: usize = 1;
/// Maximum payload per Append or individual proposal.
pub const MAX_APPEND_DATA_BYTES: u64 = 128 * 1024 * 1024;

/// Filesystem observation returned by the existing async read worker. Unknown
/// usage/space is explicit, and never releases an established critical state.
#[derive(Debug)]
pub struct WitnessResourceSample {
    pub usage: Option<rfengine::RetainedLogUsage>,
    pub available: Option<u64>,
    /// Highest used percentage among the rlog and configured sync-WAL
    /// devices. Unknown is never treated as spare capacity.
    pub used_percent: Option<u64>,
}

/// Local progress used to interpret retained-log pressure. The existing Raft
/// truncation is also a valid start for measuring the remaining suffix, even
/// when a split child has not produced its first shared-data checkpoint.
#[derive(Clone, Copy, Debug)]
pub struct WitnessPressureProgress {
    pub data_persisted_index: u64,
    pub control_applied_index: u64,
    pub truncated_index: u64,
}

impl WitnessPressureProgress {
    /// This is only an accounting boundary, never permission to truncate logs
    /// or discard parent dependencies. GC still needs its durable checkpoint.
    pub fn retention_boundary(self) -> u64 {
        self.truncated_index
            .max(self.data_persisted_index.min(self.control_applied_index))
    }
}

/// A replayed reply carries no new resource evidence. It must neither refresh
/// the normal-report lease nor turn an already consumed normal reply unknown.
#[derive(Debug, PartialEq, Eq)]
pub enum ReportStatus {
    Accepted,
    Obsolete,
    Invalid,
}

struct Session {
    term: u64,
    epoch: RegionEpoch,
    id: Uuid,
    request: u64,
}

#[derive(Default)]
struct RemotePressure {
    request: u64,
    critical: bool,
    critical_report: Option<WitnessLogPressure>,
    writable_observed_at: Option<Instant>,
    flush_requested: bool,
}

#[derive(Default)]
pub struct WitnessPressure {
    session: Option<Session>,
    remote: HashMap<u64, RemotePressure>,
    full_observed_at: HashMap<u64, Instant>,
    received_request: Option<(u64, RegionEpoch, WitnessLogPressure)>,
    sample: Option<WitnessResourceSample>,
    sample_id: u64,
    sampling: Option<Instant>,
    sampled_at: Option<Instant>,
    received_bytes: u64,
    durable_received_bytes: u64,
    ready_received_bytes: VecDeque<(u64, u64)>,
    sampled_received_bytes: u64,
    flush_pending: bool,
    last_flush: Option<Instant>,
}

impl WitnessPressure {
    fn session(&mut self, term: u64, epoch: &RegionEpoch) -> &mut Session {
        if self
            .session
            .as_ref()
            .is_none_or(|session| session.term != term || &session.epoch != epoch)
        {
            self.session = Some(Session {
                term,
                epoch: epoch.clone(),
                id: Uuid::new_v4(),
                request: 0,
            });
            // A new term/session invalidates replies, never an outstanding
            // critical condition. Only a trustworthy new report can release it.
            for pressure in self.remote.values_mut() {
                pressure.request = 0;
                pressure.writable_observed_at = None;
                pressure.flush_requested = false;
            }
            self.full_observed_at.clear();
        }
        self.session.as_mut().unwrap()
    }

    /// Preserve current-term evidence from a real Full voter response across
    /// raft-rs's periodic `recent_active` reset. This uses the same bounded
    /// liveness window as Raft and never treats an assumed startup heartbeat
    /// as response evidence.
    pub fn observe_full_response(&mut self, peer_id: u64, term: u64, epoch: &RegionEpoch) {
        self.session(term, epoch);
        self.full_observed_at.insert(peer_id, Instant::now());
    }

    pub fn has_recent_full_response(
        &self,
        peer_id: u64,
        term: u64,
        epoch: &RegionEpoch,
        timeout: Duration,
    ) -> bool {
        self.session
            .as_ref()
            .is_some_and(|session| session.term == term && &session.epoch == epoch)
            && self
                .full_observed_at
                .get(&peer_id)
                .is_some_and(|observed| observed.elapsed() <= timeout)
    }

    pub fn request(&mut self, term: u64, epoch: &RegionEpoch) -> WitnessLogPressure {
        let session = self.session(term, epoch);
        session.request = session.request.saturating_add(1);
        let mut request = WitnessLogPressure::default();
        request.set_session_id(session.id.as_bytes().to_vec());
        request.set_request_id(session.request);
        request
    }

    pub fn receive_request(
        &mut self,
        term: u64,
        epoch: &RegionEpoch,
        request: &WitnessLogPressure,
    ) {
        if request.has_drain_plan()
            || request.get_response()
            || request.get_request_id() == 0
            || Uuid::from_slice(request.get_session_id()).is_err()
            || !request.get_accepted_drain_plan_id().is_empty()
            || !request.get_drain_owner_id().is_empty()
        {
            return;
        }
        if let Some((old_term, old_epoch, old)) = &self.received_request {
            if *old_term == term
                && old_epoch == epoch
                && old.get_session_id() == request.get_session_id()
                && old.get_request_id() >= request.get_request_id()
            {
                return;
            }
        }
        self.received_request = Some((term, epoch.clone(), request.clone()));
    }

    pub fn account_received_bytes(&mut self, bytes: u64) {
        // Duplicated Append payloads may temporarily overestimate pressure.
        // Only a fresh filesystem observation discards that conservative charge.
        self.received_bytes = self.received_bytes.saturating_add(bytes);
    }

    pub fn record_ready(&mut self, number: u64) {
        self.ready_received_bytes
            .push_back((number, self.received_bytes));
    }

    pub fn record_persisted(&mut self, number: u64) {
        while self
            .ready_received_bytes
            .front()
            .is_some_and(|(ready, _)| *ready <= number)
        {
            self.durable_received_bytes = self.ready_received_bytes.pop_front().unwrap().1;
        }
    }

    pub fn start_sample(&mut self, interval: Duration) -> Option<(u64, u64)> {
        if self
            .sampling
            .is_some_and(|started| started.elapsed() < interval.saturating_mul(3))
            || self
                .sampled_at
                .is_some_and(|sampled| sampled.elapsed() < interval)
        {
            return None;
        }
        self.sample_id = self.sample_id.saturating_add(1);
        self.sampling = Some(Instant::now());
        Some((self.sample_id, self.durable_received_bytes))
    }

    pub fn complete_sample(
        &mut self,
        sample_id: u64,
        received_bytes: u64,
        sample: WitnessResourceSample,
    ) {
        if sample_id != self.sample_id {
            return;
        }
        self.sampling = None;
        self.sampled_at = Some(Instant::now());
        self.sampled_received_bytes = received_bytes;
        self.sample = Some(sample);
    }

    pub fn sample_failed_to_schedule(&mut self) {
        self.sampling = None;
    }

    fn current_sample(&self, cfg: &Config) -> Option<&WitnessResourceSample> {
        self.sample.as_ref().filter(|_| {
            self.sampled_at.is_some_and(|sampled| {
                sampled.elapsed() <= cfg.witness_pressure_sample_interval.0.saturating_mul(3)
            })
        })
    }

    /// Disk pressure is only a liveness trigger. The caller still caps the
    /// actual truncation at the persisted ShardMeta/control SafeMax and keeps
    /// leader, parent, merge and snapshot gates intact. The absolute reserve
    /// trigger matters for small Raft devices: business admission starts
    /// applying pressure before a percentage-only high watermark is reached.
    pub fn should_gc_checkpointed_prefix(&self, cfg: &Config) -> bool {
        self.current_sample(cfg).is_some_and(|sample| {
            sample
                .used_percent
                .is_some_and(|used| used >= cfg.witness_raft_disk_gc_high_watermark)
                || sample.available.is_some_and(|available| {
                    available <= cfg.witness_control_reserve.0.saturating_mul(2)
                })
                // The pressure level turns critical at the hard limit, so a
                // witness whose disk is far from full would otherwise stay
                // critical forever while refusing to truncate: keep growing
                // the retained suffix, and loop through recovery handoffs.
                || sample.usage.as_ref().is_some_and(|usage| {
                    usage.bytes_after_checkpoint >= cfg.witness_log_retention_soft_limit.0
                })
        })
    }

    /// Two Full replicas can keep committing while W is short of space.
    /// Stop extending the local business suffix until disk space returns.
    /// Never acknowledge a skipped batch or remove entries from its middle.
    pub fn defer_append(&self, cfg: &Config, last_index: u64, entries: &[Entry]) -> bool {
        let disk_ready = self.current_sample(cfg).is_some_and(|sample| {
            sample
                .available
                .is_some_and(|free| free > cfg.witness_control_reserve.0)
                && sample
                    .used_percent
                    .is_some_and(|used| used < cfg.witness_raft_disk_pressure_high_watermark)
        });
        !disk_ready
            && entries
                .iter()
                .any(|entry| entry.index > last_index && is_business_entry(entry))
    }

    pub fn response(
        &self,
        term: u64,
        epoch: &RegionEpoch,
        persisted: u64,
        progress: WitnessPressureProgress,
        cfg: &Config,
    ) -> Option<WitnessLogPressure> {
        let (request_term, request_epoch, request) = self.received_request.as_ref()?;
        if *request_term != term || request_epoch != epoch {
            return None;
        }
        let mut report = request.clone();
        report.set_response(true);
        report.set_persisted_index(persisted);
        report.set_data_persisted_index(progress.data_persisted_index);
        report.set_control_applied_index(progress.control_applied_index);
        report.set_truncated_index(progress.truncated_index);
        self.update_resource_report(&mut report, progress.retention_boundary(), cfg);
        Some(report)
    }

    pub fn has_normal_resources(&self, progress: WitnessPressureProgress, cfg: &Config) -> bool {
        let mut report = WitnessLogPressure::default();
        self.update_resource_report(&mut report, progress.retention_boundary(), cfg);
        report.get_level() == WitnessLogPressureLevel::PressureNormal
    }

    /// Resource evidence behind the last pressure verdict, for diagnostics.
    /// Unknown inputs are reported as `None`; the caller must not infer a
    /// healthy disk from a missing value.
    pub(crate) fn resource_evidence(
        &self,
        progress: WitnessPressureProgress,
        cfg: &Config,
    ) -> (bool, u64, Option<u64>, Option<u64>) {
        let mut report = WitnessLogPressure::default();
        self.update_resource_report(&mut report, progress.retention_boundary(), cfg);
        (
            report.get_raft_disk_space_known(),
            report.get_retained_log_bytes(),
            Some(report.get_raft_disk_available_bytes())
                .filter(|_| report.get_raft_disk_space_known()),
            {
                let sample = self.current_sample(cfg);
                sample.and_then(|sample| sample.used_percent)
            },
        )
    }

    fn update_resource_report(
        &self,
        report: &mut WitnessLogPressure,
        retention_boundary: u64,
        cfg: &Config,
    ) {
        let sample = self.current_sample(cfg);
        let usage = sample
            .and_then(|sample| sample.usage.as_ref())
            .filter(|usage| usage.checkpoint_index <= retention_boundary);
        let available = sample.and_then(|sample| sample.available);
        let used_percent = sample.and_then(|sample| sample.used_percent);
        let retained = usage.map(|usage| {
            usage.bytes_after_checkpoint.saturating_add(
                self.received_bytes
                    .saturating_sub(self.sampled_received_bytes),
            )
        });
        report.set_retained_log_bytes(retained.unwrap_or_default());
        report.set_raft_disk_space_known(
            retained.is_some() && available.is_some() && used_percent.is_some(),
        );
        report.set_raft_disk_available_bytes(available.unwrap_or_default());
        let level = if !report.get_raft_disk_space_known()
            || retained.is_some_and(|bytes| bytes >= cfg.witness_log_retention_hard_limit.0)
            || available.is_some_and(|bytes| bytes <= cfg.witness_control_reserve.0)
            || used_percent
                .is_some_and(|used| used >= cfg.witness_raft_disk_pressure_high_watermark)
        {
            WitnessLogPressureLevel::PressureCritical
        } else if retained.is_some_and(|bytes| bytes >= cfg.witness_log_retention_soft_limit.0)
            || available
                .is_some_and(|bytes| bytes <= cfg.witness_control_reserve.0.saturating_mul(2))
            || used_percent.is_some_and(|used| {
                used >= cfg
                    .witness_raft_disk_pressure_high_watermark
                    .saturating_sub(5)
            })
        {
            WitnessLogPressureLevel::PressureFlush
        } else {
            WitnessLogPressureLevel::PressureNormal
        };
        report.set_level(level);
    }

    /// Accept only a fresh reply to this Full leader's term/epoch session.
    /// The caller separately validates the sender against current membership.
    pub fn receive_report(
        &mut self,
        peer_id: u64,
        term: u64,
        epoch: &RegionEpoch,
        report: &WitnessLogPressure,
        cfg: &Config,
    ) -> ReportStatus {
        let Some(session) = self.session.as_ref() else {
            return ReportStatus::Invalid;
        };
        if !report.get_response()
            || session.term != term
            || &session.epoch != epoch
            || report.get_session_id() != session.id.as_bytes()
            || report.get_request_id() == 0
            || report.get_request_id() > session.request
            || report.has_drain_plan()
            || !report.get_accepted_drain_plan_id().is_empty()
            || !report.get_drain_owner_id().is_empty()
        {
            return ReportStatus::Invalid;
        }
        let pressure = self.remote.entry(peer_id).or_default();
        if report.get_request_id() <= pressure.request {
            return ReportStatus::Obsolete;
        }
        pressure.request = report.get_request_id();
        let unknown = !report.get_raft_disk_space_known();
        if unknown || report.get_level() == WitnessLogPressureLevel::PressureCritical {
            pressure.critical = true;
            if pressure.critical_report.is_none() || !unknown {
                pressure.critical_report = Some(report.clone());
            }
        } else if pressure.critical {
            let actual_relief = pressure.critical_report.as_ref().is_some_and(|old| {
                !old.get_raft_disk_space_known()
                    || (report.get_truncated_index() >= old.get_truncated_index()
                        && report.get_persisted_index() >= old.get_persisted_index()
                        && (report.get_retained_log_bytes() < old.get_retained_log_bytes()
                            || report.get_raft_disk_available_bytes()
                                > old.get_raft_disk_available_bytes()))
            });
            if actual_relief
                && report.get_level() == WitnessLogPressureLevel::PressureNormal
                && report.get_retained_log_bytes() < cfg.witness_log_retention_soft_limit.0
                && report.get_raft_disk_available_bytes()
                    > cfg.witness_control_reserve.0.saturating_mul(2)
            {
                pressure.critical = false;
                pressure.critical_report = None;
            }
        }
        pressure.writable_observed_at = (!pressure.critical
            && !unknown
            && matches!(
                report.get_level(),
                WitnessLogPressureLevel::PressureNormal | WitnessLogPressureLevel::PressureFlush
            ))
        .then(Instant::now);
        let needs_flush =
            pressure.critical || report.get_level() != WitnessLogPressureLevel::PressureNormal;
        if needs_flush && !pressure.flush_requested {
            pressure.flush_requested = true;
            self.flush_pending = true;
        } else if !needs_flush {
            pressure.flush_requested = false;
        }
        ReportStatus::Accepted
    }

    /// A replying W must implement the negotiated protocol. A missing payload
    /// is unknown pressure, not an implicit normal report. An absent W sends
    /// no ACK and therefore does not create this condition.
    pub fn missing_report(&mut self, peer_id: u64, term: u64, epoch: &RegionEpoch) {
        if self
            .session
            .as_ref()
            .is_none_or(|session| session.term != term || &session.epoch != epoch)
        {
            return;
        }
        let pressure = self.remote.entry(peer_id).or_default();
        pressure.critical = true;
        pressure.writable_observed_at = None;
        if pressure.critical_report.is_none() {
            pressure.critical_report = Some(WitnessLogPressure::default());
        }
        if !pressure.flush_requested {
            pressure.flush_requested = true;
            self.flush_pending = true;
        }
    }

    pub fn retain_peers(&mut self, peers: &[kvproto::metapb::Peer]) {
        self.remote.retain(|id, _| {
            peers
                .iter()
                .any(|peer| peer.get_is_witness() && peer.get_id() == *id)
        });
        self.full_observed_at.retain(|id, _| {
            peers.iter().any(|peer| {
                !peer.get_is_witness()
                    && peer.get_role() != kvproto::metapb::PeerRole::Learner
                    && peer.get_id() == *id
            })
        });
    }

    #[cfg(test)]
    pub fn blocks_business(&self) -> bool {
        self.remote.values().any(|pressure| pressure.critical)
    }

    pub fn needs_checkpoint(&self, peer_id: u64) -> bool {
        self.remote
            .get(&peer_id)
            .is_some_and(|pressure| pressure.critical)
    }

    /// A writable report from an older term/epoch or a stale disk observation
    /// cannot fund a new business prefix when Full voters alone lack quorum.
    pub fn has_current_writable_report(
        &self,
        peer_id: u64,
        term: u64,
        epoch: &RegionEpoch,
        cfg: &Config,
    ) -> bool {
        self.session
            .as_ref()
            .is_some_and(|session| session.term == term && &session.epoch == epoch)
            && self.remote.get(&peer_id).is_some_and(|pressure| {
                pressure.request > 0
                    && !pressure.critical
                    && pressure.writable_observed_at.is_some_and(|observed| {
                        observed.elapsed()
                            <= cfg.witness_pressure_sample_interval.0.saturating_mul(3)
                    })
            })
    }

    pub fn take_flush_request(&mut self, interval: Duration) -> bool {
        if !self.flush_pending
            || self
                .last_flush
                .is_some_and(|sent| sent.elapsed() < interval)
        {
            return false;
        }
        self.flush_pending = false;
        self.last_flush = Some(Instant::now());
        true
    }
}

/// Separate business admission from the control entries required to commit a
/// checkpoint, finish topology, or repair membership under storage pressure.
pub fn is_business_request(request: &RaftCmdRequest) -> bool {
    if request.has_admin_request() {
        return false;
    }
    if request.has_custom_request() {
        let data = request.get_custom_request().get_data();
        if data.is_empty() {
            return false;
        }
        let log = CustomRaftLog::new_from_data(data);
        return match log.get_type() {
            CustomRaftLogType::SwitchMemTable | CustomRaftLogType::TriggerTrimOverBound => false,
            CustomRaftLogType::EngineMeta => match log.get_change_set() {
                Ok(change) => change.has_ingest_files() || change.has_restore_shard(),
                Err(_) => true,
            },
            _ => true,
        };
    }
    request.get_requests().iter().any(|request| {
        !matches!(
            request.get_cmd_type(),
            CmdType::Get | CmdType::Snap | CmdType::ReadIndex
        )
    })
}

/// New topology expansion waits for resource recovery; already committed
/// topology and its CommitMerge/RollbackMerge completion remain control.
pub fn needs_resource_admission(request: &RaftCmdRequest) -> bool {
    is_business_request(request)
        || (request.has_admin_request()
            && matches!(
                request.get_admin_request().get_cmd_type(),
                kvproto::raft_cmdpb::AdminCmdType::Split
                    | kvproto::raft_cmdpb::AdminCmdType::BatchSplit
                    | kvproto::raft_cmdpb::AdminCmdType::PrepareMerge
            ))
}

/// Classification remains available on W without decrypting user data. Only
/// a Full leader may inject CONTROL after validating the request semantics;
/// legacy unmarked normal entries are conservatively business, even when they
/// carry PRE_PROCESS (notably user transaction-file references).
pub fn is_business_entry(entry: &Entry) -> bool {
    !entry.data.is_empty()
        && entry.entry_type == EntryType::EntryNormal
        && !super::ProposalContext::from_bytes(&entry.context)
            .contains(super::ProposalContext::CONTROL)
}

#[cfg(test)]
mod tests {
    use kvproto::{metapb::Peer, raft_cmdpb::AdminCmdType};
    use protobuf::Message;
    use tikv_util::config::ReadableSize;

    use super::*;
    use crate::store::CustomBuilder;

    fn epoch() -> RegionEpoch {
        let mut epoch = RegionEpoch::default();
        epoch.set_conf_ver(3);
        epoch.set_version(7);
        epoch
    }

    fn progress(data: u64, control: u64, truncated: u64) -> WitnessPressureProgress {
        WitnessPressureProgress {
            data_persisted_index: data,
            control_applied_index: control,
            truncated_index: truncated,
        }
    }

    fn report(
        request: &WitnessLogPressure,
        level: WitnessLogPressureLevel,
        bytes: u64,
        available: Option<u64>,
    ) -> WitnessLogPressure {
        let mut report = request.clone();
        report.set_response(true);
        report.set_level(level);
        report.set_retained_log_bytes(bytes);
        report.set_raft_disk_space_known(available.is_some());
        report.set_raft_disk_available_bytes(available.unwrap_or_default());
        report.set_persisted_index(11);
        report.set_truncated_index(5);
        report
    }

    #[test]
    fn test_witness_pressure_requires_current_session_and_real_relief() {
        let cfg = Config::default();
        let epoch = epoch();
        let mut state = WitnessPressure::default();
        assert!(!state.blocks_business()); // An unreachable W cannot stop two healthy Full peers.
        let request = state.request(9, &epoch);
        state.missing_report(4, 9, &epoch);
        assert!(state.blocks_business());
        let critical = report(
            &request,
            WitnessLogPressureLevel::PressureCritical,
            cfg.witness_log_retention_hard_limit.0,
            Some(cfg.witness_control_reserve.0 * 4),
        );
        assert_eq!(
            state.receive_report(4, 9, &epoch, &critical, &cfg),
            ReportStatus::Accepted
        );
        assert!(state.blocks_business());
        assert!(state.take_flush_request(Duration::ZERO));
        assert!(!state.take_flush_request(Duration::ZERO));
        let mut old_clear = report(
            &request,
            WitnessLogPressureLevel::PressureNormal,
            0,
            Some(cfg.witness_control_reserve.0 * 4),
        );
        assert_eq!(
            state.receive_report(4, 9, &epoch, &old_clear, &cfg),
            ReportStatus::Obsolete
        );
        assert!(state.blocks_business());

        let next = state.request(10, &epoch);
        assert!(state.blocks_business()); // A new term is not evidence of free space.
        old_clear.set_request_id(next.get_request_id());
        assert_eq!(
            state.receive_report(4, 10, &epoch, &old_clear, &cfg),
            ReportStatus::Invalid
        );
        let unknown = report(&next, WitnessLogPressureLevel::PressureCritical, 0, None);
        assert_eq!(
            state.receive_report(4, 10, &epoch, &unknown, &cfg),
            ReportStatus::Accepted
        );
        assert!(state.blocks_business());
        let request = state.request(10, &epoch);
        let clear = report(
            &request,
            WitnessLogPressureLevel::PressureNormal,
            0,
            Some(cfg.witness_control_reserve.0 * 4),
        );
        assert_eq!(
            state.receive_report(4, 10, &epoch, &clear, &cfg),
            ReportStatus::Accepted
        );
        assert!(!state.blocks_business());

        let request = state.request(10, &epoch);
        assert_eq!(
            state.receive_report(
                4,
                10,
                &epoch,
                &report(&request, WitnessLogPressureLevel::PressureCritical, 0, None),
                &cfg
            ),
            ReportStatus::Accepted
        );
        let mut witness = Peer::default();
        witness.set_id(4);
        witness.set_is_witness(true);
        state.retain_peers(&[witness]);
        assert!(state.blocks_business());
        state.retain_peers(&[]); // Only committed removal releases this W's obligation.
        assert!(!state.blocks_business());
    }

    #[test]
    fn test_witness_soft_pressure_allows_writes_but_cannot_clear_critical() {
        use WitnessLogPressureLevel::{PressureCritical, PressureFlush, PressureNormal};
        let cfg = Config::default();
        let epoch = epoch();
        let mut state = WitnessPressure::default();
        for (level, free, writable) in [
            (PressureFlush, 15, true),
            (PressureCritical, 10, false),
            (PressureFlush, 14, false),
            (PressureNormal, 16, true),
        ] {
            let request = state.request(9, &epoch);
            let reply = report(&request, level, 0, Some(ReadableSize::gb(free).0));
            assert_eq!(
                state.receive_report(4, 9, &epoch, &reply, &cfg),
                ReportStatus::Accepted
            );
            assert_eq!(
                state.has_current_writable_report(4, 9, &epoch, &cfg),
                writable
            );
        }
    }

    #[test]
    fn test_pressure_episode_requests_only_one_memtable_flush() {
        let cfg = Config::default();
        let epoch = epoch();
        let mut state = WitnessPressure::default();

        let request = state.request(9, &epoch);
        let critical = report(
            &request,
            WitnessLogPressureLevel::PressureCritical,
            cfg.witness_log_retention_hard_limit.0,
            Some(cfg.witness_control_reserve.0 * 4),
        );
        assert_eq!(
            state.receive_report(4, 9, &epoch, &critical, &cfg),
            ReportStatus::Accepted
        );
        assert!(state.take_flush_request(Duration::ZERO));

        let request = state.request(9, &epoch);
        let repeated = report(
            &request,
            WitnessLogPressureLevel::PressureCritical,
            cfg.witness_log_retention_hard_limit.0,
            Some(cfg.witness_control_reserve.0 * 4),
        );
        assert_eq!(
            state.receive_report(4, 9, &epoch, &repeated, &cfg),
            ReportStatus::Accepted
        );
        state.missing_report(4, 9, &epoch);
        assert!(!state.take_flush_request(Duration::ZERO));

        let request = state.request(9, &epoch);
        let normal = report(
            &request,
            WitnessLogPressureLevel::PressureNormal,
            0,
            Some(cfg.witness_control_reserve.0 * 4),
        );
        assert_eq!(
            state.receive_report(4, 9, &epoch, &normal, &cfg),
            ReportStatus::Accepted
        );
        assert!(!state.blocks_business());

        let request = state.request(9, &epoch);
        let critical = report(
            &request,
            WitnessLogPressureLevel::PressureCritical,
            cfg.witness_log_retention_hard_limit.0,
            Some(cfg.witness_control_reserve.0 * 4),
        );
        assert_eq!(
            state.receive_report(4, 9, &epoch, &critical, &cfg),
            ReportStatus::Accepted
        );
        assert!(state.take_flush_request(Duration::ZERO));

        let request = state.request(10, &epoch);
        let critical = report(
            &request,
            WitnessLogPressureLevel::PressureCritical,
            cfg.witness_log_retention_hard_limit.0,
            Some(cfg.witness_control_reserve.0 * 4),
        );
        assert_eq!(
            state.receive_report(4, 10, &epoch, &critical, &cfg),
            ReportStatus::Accepted
        );
        assert!(state.take_flush_request(Duration::ZERO));
    }

    #[test]
    fn test_witness_pressure_duplicate_report_neither_refreshes_nor_poisons_normal() {
        let cfg = Config::default();
        let epoch = epoch();
        let mut state = WitnessPressure::default();
        let request = state.request(9, &epoch);
        let normal = report(
            &request,
            WitnessLogPressureLevel::PressureNormal,
            0,
            Some(cfg.witness_control_reserve.0 * 4),
        );
        assert_eq!(
            state.receive_report(4, 9, &epoch, &normal, &cfg),
            ReportStatus::Accepted
        );
        let observed = state.remote[&4].writable_observed_at;
        assert_eq!(
            state.receive_report(4, 9, &epoch, &normal, &cfg),
            ReportStatus::Obsolete
        );
        assert_eq!(state.remote[&4].writable_observed_at, observed);
        assert!(!state.blocks_business());
        let fresh = state.request(9, &epoch);
        let critical = report(
            &fresh,
            WitnessLogPressureLevel::PressureCritical,
            cfg.witness_log_retention_hard_limit.0,
            Some(cfg.witness_control_reserve.0 * 4),
        );
        assert_eq!(
            state.receive_report(4, 9, &epoch, &critical, &cfg),
            ReportStatus::Accepted
        );
        assert_eq!(
            state.receive_report(4, 9, &epoch, &normal, &cfg),
            ReportStatus::Obsolete
        );
        assert!(state.blocks_business());
        assert!(state.remote[&4].writable_observed_at.is_none());
    }

    #[test]
    fn test_split_child_pressure_uses_existing_truncation_without_a_data_checkpoint() {
        let cfg = Config::default();
        let epoch = epoch();
        let mut leader = WitnessPressure::default();
        let request = leader.request(9, &epoch);
        let mut witness = WitnessPressure::default();
        witness.receive_request(9, &epoch, &request);
        let (sample_id, received) = witness.start_sample(Duration::ZERO).unwrap();
        witness.complete_sample(
            sample_id,
            received,
            WitnessResourceSample {
                usage: Some(rfengine::RetainedLogUsage {
                    checkpoint_index: 5,
                    last_index: 5,
                    truncated_index: 5,
                    ..Default::default()
                }),
                available: Some(cfg.witness_control_reserve.0 * 4),
                used_percent: Some(10),
            },
        );
        let child = progress(0, 5, 5);
        let response = witness.response(9, &epoch, 5, child, &cfg).unwrap();
        assert_eq!(
            response.get_level(),
            WitnessLogPressureLevel::PressureNormal
        );
        assert!(response.get_raft_disk_space_known());
        assert_eq!(response.get_data_persisted_index(), 0);
        assert_eq!(response.get_control_applied_index(), 5);
        assert_eq!(response.get_truncated_index(), 5);
        assert!(witness.has_normal_resources(child, &cfg));
        // The sample cannot prove a truncation newer than local state, and
        // the report must not manufacture a data checkpoint at index 5.
        assert!(!witness.has_normal_resources(progress(0, 5, 4), &cfg));
        assert_eq!(response.get_retained_log_bytes(), 0);
        // An older sample can conservatively account for retained bytes, but
        // must not overwrite the peer's current truncation in the wire report.
        let advanced = witness
            .response(9, &epoch, 6, progress(0, 6, 6), &cfg)
            .unwrap();
        assert_eq!(advanced.get_truncated_index(), 6);
    }

    #[test]
    fn test_witness_pressure_sampling_never_forgets_an_unpersisted_append() {
        let cfg = Config::default();
        let epoch = epoch();
        let mut leader = WitnessPressure::default();
        let request = leader.request(9, &epoch);
        let mut witness = WitnessPressure::default();
        witness.receive_request(9, &epoch, &request);
        witness.account_received_bytes(100);
        witness.record_ready(1);
        witness.account_received_bytes(200);
        witness.record_ready(2);
        witness.record_persisted(1);
        let (sample_id, received) = witness.start_sample(Duration::ZERO).unwrap();
        assert_eq!(received, 100);
        witness.complete_sample(
            sample_id,
            received,
            WitnessResourceSample {
                usage: Some(rfengine::RetainedLogUsage {
                    bytes: 100,
                    bytes_after_checkpoint: 100,
                    checkpoint_index: 5,
                    last_index: 6,
                    truncated_index: 5,
                }),
                available: Some(cfg.witness_control_reserve.0 * 4),
                used_percent: Some(10),
            },
        );
        let response = witness
            .response(9, &epoch, 6, progress(5, 5, 0), &cfg)
            .unwrap();
        assert_eq!(response.get_retained_log_bytes(), 300);
        assert!(response.get_raft_disk_space_known());
        witness.record_persisted(2);
        let (new_id, received) = witness.start_sample(Duration::ZERO).unwrap();
        assert_eq!(received, 300);
        witness.complete_sample(
            new_id,
            received,
            WitnessResourceSample {
                usage: None,
                available: None,
                used_percent: None,
            },
        );
        // A late successful callback from the old sample cannot clear unknown.
        witness.complete_sample(
            sample_id,
            100,
            WitnessResourceSample {
                usage: Some(rfengine::RetainedLogUsage::default()),
                available: Some(u64::MAX),
                used_percent: Some(0),
            },
        );
        let response = witness
            .response(9, &epoch, 7, progress(5, 5, 0), &cfg)
            .unwrap();
        assert!(!response.get_raft_disk_space_known());
        assert_eq!(
            response.get_level(),
            WitnessLogPressureLevel::PressureCritical
        );
        assert!(
            witness
                .response(10, &epoch, 7, progress(5, 5, 0), &cfg)
                .is_none()
        );
    }

    #[test]
    fn test_online_gc_watermark_keeps_business_pressure_and_critical_relief_unchanged() {
        let mut cfg = Config::default();
        let epoch = epoch();
        let mut leader = WitnessPressure::default();
        let mut witness = WitnessPressure::default();
        let (sample, received) = witness.start_sample(Duration::ZERO).unwrap();
        witness.complete_sample(
            sample,
            received,
            WitnessResourceSample {
                usage: Some(rfengine::RetainedLogUsage {
                    bytes: cfg.witness_log_retention_hard_limit.0 * 8,
                    checkpoint_index: 10,
                    last_index: 11,
                    truncated_index: 5,
                    bytes_after_checkpoint: 1,
                }),
                available: Some(cfg.witness_control_reserve.0 * 4),
                used_percent: Some(50),
            },
        );

        // A lower GC trigger reclaims optional history without fabricating a
        // critical resource episode. Full receives fresh nonces throughout.
        for watermark in [90, 1, 90] {
            cfg.witness_raft_disk_gc_high_watermark = watermark;
            cfg.validate_witness_pressure().unwrap();
            assert_eq!(witness.should_gc_checkpointed_prefix(&cfg), watermark == 1);
            let request = leader.request(9, &epoch);
            witness.receive_request(9, &epoch, &request);
            let response = witness
                .response(9, &epoch, 11, progress(10, 10, 0), &cfg)
                .unwrap();
            assert_eq!(
                response.get_level(),
                WitnessLogPressureLevel::PressureNormal
            );
            assert_eq!(
                leader.receive_report(4, 9, &epoch, &response, &cfg),
                ReportStatus::Accepted
            );
            assert!(!leader.blocks_business());
        }

        // Real known-space pressure still latches. Changing retention policy
        // cannot clear it, even if a purported Normal reply uses a fresh nonce.
        let request = leader.request(9, &epoch);
        let critical = report(
            &request,
            WitnessLogPressureLevel::PressureCritical,
            1,
            Some(cfg.witness_control_reserve.0 * 4),
        );
        assert_eq!(
            leader.receive_report(4, 9, &epoch, &critical, &cfg),
            ReportStatus::Accepted
        );
        cfg.witness_raft_disk_gc_high_watermark = 1;
        let request = leader.request(9, &epoch);
        let unchanged = report(
            &request,
            WitnessLogPressureLevel::PressureNormal,
            1,
            Some(cfg.witness_control_reserve.0 * 4),
        );
        assert_eq!(
            leader.receive_report(4, 9, &epoch, &unchanged, &cfg),
            ReportStatus::Accepted
        );
        assert!(leader.blocks_business());
    }

    #[test]
    fn test_witness_watermark_defers_only_new_business_batches() {
        let cfg = Config::default();
        let mut w = WitnessPressure::default();
        let mut business = Entry::default();
        business.set_index(11);
        business.set_data(vec![1].into());
        let mut control = Entry::default();
        control.set_index(12);
        let batch = [business, control];
        assert!(w.defer_append(&cfg, 10, &batch));
        for (used, free, blocked) in [
            (89, u64::MAX, false),
            (90, u64::MAX, true),
            (50, cfg.witness_control_reserve.0, true),
            (50, u64::MAX, false),
        ] {
            let (id, received) = w.start_sample(Duration::ZERO).unwrap();
            w.complete_sample(
                id,
                received,
                WitnessResourceSample {
                    usage: None,
                    used_percent: Some(used),
                    available: Some(free),
                },
            );
            assert_eq!(w.defer_append(&cfg, 10, &batch), blocked);
            assert!(!w.defer_append(&cfg, 11, &batch));
            assert!(!w.defer_append(&cfg, 10, &batch[1..]));
        }
    }

    #[test]
    fn test_checkpointed_history_waits_for_disk_high_watermark() {
        let cfg = Config::default();
        let epoch = epoch();
        let mut leader = WitnessPressure::default();
        let request = leader.request(9, &epoch);
        let mut witness = WitnessPressure::default();
        witness.receive_request(9, &epoch, &request);

        let (sample_id, received) = witness.start_sample(Duration::ZERO).unwrap();
        witness.complete_sample(
            sample_id,
            received,
            WitnessResourceSample {
                usage: Some(rfengine::RetainedLogUsage {
                    bytes: cfg.witness_log_retention_hard_limit.0 * 8,
                    bytes_after_checkpoint: 1,
                    checkpoint_index: 10,
                    last_index: 11,
                    truncated_index: 5,
                }),
                available: Some(cfg.witness_control_reserve.0 * 4),
                used_percent: Some(cfg.witness_raft_disk_gc_high_watermark - 10),
            },
        );
        let response = witness
            .response(9, &epoch, 11, progress(10, 10, 0), &cfg)
            .unwrap();
        assert_eq!(response.get_retained_log_bytes(), 1);
        assert_eq!(
            response.get_level(),
            WitnessLogPressureLevel::PressureNormal
        );
        assert!(!witness.should_gc_checkpointed_prefix(&cfg));
        assert!(witness.has_normal_resources(progress(10, 10, 0), &cfg));
        assert!(!witness.has_normal_resources(progress(9, 9, 0), &cfg));

        let (sample_id, received) = witness.start_sample(Duration::ZERO).unwrap();
        witness.complete_sample(
            sample_id,
            received,
            WitnessResourceSample {
                usage: Some(rfengine::RetainedLogUsage {
                    bytes: cfg.witness_log_retention_hard_limit.0 * 8,
                    bytes_after_checkpoint: 1,
                    checkpoint_index: 10,
                    last_index: 11,
                    truncated_index: 5,
                }),
                available: Some(cfg.witness_control_reserve.0 * 4),
                used_percent: Some(cfg.witness_raft_disk_gc_high_watermark),
            },
        );
        let response = witness
            .response(9, &epoch, 11, progress(10, 10, 0), &cfg)
            .unwrap();
        assert_eq!(
            response.get_level(),
            WitnessLogPressureLevel::PressureCritical
        );
        assert!(witness.should_gc_checkpointed_prefix(&cfg));
        assert!(!witness.has_normal_resources(progress(10, 10, 0), &cfg));
    }

    #[test]
    fn test_witness_pressure_reserves_control_entries_and_validates_byte_bounds() {
        let cfg = Config::default();
        cfg.validate_witness_wire_limits().unwrap();
        let mut invalid = cfg.clone();
        invalid.witness_uncommitted_entry_limit = 0;
        assert!(invalid.validate_witness_pressure().is_err());
        invalid.witness_uncommitted_entry_limit = MAX_UNCOMMITTED_BUSINESS_ENTRIES + 1;
        assert!(invalid.validate_witness_pressure().is_err());
        let mut invalid = cfg.clone();
        invalid.witness_uncommitted_size_limit.0 = MAX_UNCOMMITTED_BUSINESS_BYTES + 1;
        assert!(invalid.validate_witness_pressure().is_err());
        let mut invalid = cfg.clone();
        invalid.witness_raft_disk_gc_high_watermark = 0;
        assert!(invalid.validate_witness_pressure().is_err());
        invalid.witness_raft_disk_gc_high_watermark = 100;
        assert!(invalid.validate_witness_pressure().is_err());
        let mut invalid = cfg.clone();
        invalid.witness_raft_disk_pressure_high_watermark = 0;
        assert!(invalid.validate_witness_pressure().is_err());
        invalid.witness_raft_disk_pressure_high_watermark = 100;
        assert!(invalid.validate_witness_pressure().is_err());
        invalid.witness_raft_disk_pressure_high_watermark = 89;
        assert!(invalid.validate_witness_pressure().is_err());
        invalid.witness_raft_disk_gc_high_watermark = 99;
        invalid.witness_raft_disk_pressure_high_watermark = 99;
        invalid.validate_witness_pressure().unwrap();
        let mut invalid = cfg.clone();
        invalid.witness_control_reserve = ReadableSize(
            invalid.witness_uncommitted_size_limit.0
                + invalid.witness_max_inflight_msgs as u64
                    * invalid
                        .raft_max_size_per_msg
                        .0
                        .max(invalid.raft_entry_max_size.0)
                + invalid.raft_entry_max_size.0,
        );
        assert!(invalid.validate_witness_wire_limits().is_err());
        invalid.witness_control_reserve.0 += 1;
        invalid.validate_witness_wire_limits().unwrap();
        invalid.raft_entry_max_size.0 *= 2;
        assert!(invalid.validate_witness_wire_limits().is_err());

        let mut request = RaftCmdRequest::default();
        request.mut_requests().push(Default::default());
        request.mut_requests()[0].set_cmd_type(CmdType::Put);
        assert!(is_business_request(&request));
        request.mut_requests()[0].set_cmd_type(CmdType::Get);
        assert!(!is_business_request(&request));
        request.clear_requests();
        request
            .mut_admin_request()
            .set_cmd_type(AdminCmdType::ChangePeerV2);
        assert!(!is_business_request(&request));
        request.clear_admin_request();
        let mut builder = CustomBuilder::new();
        builder.set_switch_mem_table(0);
        request.set_custom_request(builder.build());
        assert!(!is_business_request(&request));
        let mut change = kvengine::new_change_set(1, 1);
        change.mut_initial_flush();
        let mut builder = CustomBuilder::new();
        builder.set_change_set(&change);
        request.set_custom_request(builder.build());
        assert!(!is_business_request(&request));
        change.clear_initial_flush();
        change.mut_ingest_files();
        let mut builder = CustomBuilder::new();
        builder.set_change_set(&change);
        request.set_custom_request(builder.build());
        assert!(is_business_request(&request));
        assert!(!request.write_to_bytes().unwrap().is_empty());
        change.clear_ingest_files();
        change
            .mut_restore_shard()
            .mut_schema_meta()
            .set_restore_version(1);
        let mut builder = CustomBuilder::new();
        builder.set_change_set(&change);
        request.set_custom_request(builder.build());
        assert!(is_business_request(&request));
        let mut builder = CustomBuilder::new();
        builder.set_txn_file(&kvenginepb::TxnFileRef::default());
        request.set_custom_request(builder.build());
        assert!(is_business_request(&request));
        let mut entry = Entry::default();
        entry.set_data(request.write_to_bytes().unwrap().into());
        entry.set_context(super::super::ProposalContext::PRE_PROCESS.to_vec().into());
        assert!(is_business_entry(&entry));
        entry.set_context(super::super::ProposalContext::CONTROL.to_vec().into());
        assert!(!is_business_entry(&entry));
        entry.clear_context();
        assert!(is_business_entry(&entry));
    }
}
