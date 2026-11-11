// Copyright 2026 PingCAP, Inc.

use std::{
    collections::VecDeque,
    time::{Duration, Instant},
};

use collections::HashMap;
use kvengine::CapturedFlushView;
use kvproto::{
    metapb::RegionEpoch,
    raft_cmdpb::{CmdType, RaftCmdRequest},
    raft_serverpb::{WitnessDrainPlan, WitnessLogPressure, WitnessLogPressureLevel},
};
use protobuf::Message;
use raft_proto::eraftpb::{Entry, EntryType};
use uuid::Uuid;

use super::{
    Config, CustomRaftLog, CustomRaftLogType,
    witness_drain_plan::{
        WitnessDrainFrontier, build_witness_drain_plan, validate_witness_drain_plan,
    },
};

/// Protocol-v2 ceilings shared by every Full proposer and W physical quote.
/// Local configuration may lower Full admission, never enlarge W's promise.
pub const MAX_UNCOMMITTED_BUSINESS_BYTES: u64 = 256 * 1024 * 1024;
pub const MAX_UNCOMMITTED_BUSINESS_ENTRIES: u64 = 1024;
pub const MAX_INFLIGHT_APPEND_MESSAGES: usize = 1;
/// One supported packet/entry payload leaves framing space below RFEngine's
/// complete 256MiB WAL-batch bound; metadata still needs an independent quote.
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
    drain_plan: Option<WitnessDrainPlan>,
}

#[derive(Default)]
struct RemotePressure {
    request: u64,
    critical: bool,
    critical_report: Option<WitnessLogPressure>,
    normal_observed_at: Option<Instant>,
    accepted_drain_owner: Option<(Uuid, Uuid)>,
    // One pressure episode may close the writable memtable only once. The
    // immutable drain plan prices that SwitchMemTable plus the resulting
    // ChangeSets; retrying it for every report would manufacture unbounded
    // control logs after the owner has reserved a finite window.
    flush_requested: bool,
}

struct FullLeaderActivity {
    peer_id: u64,
    term: u64,
    observed_at: Instant,
}

/// Region-scoped pressure admission. It reserves a bounded Raft window and
/// excludes business proposals while retaining control/flush progress. Store
/// physical-space credits are separate from this per-Region mechanism.
#[derive(Default)]
pub struct WitnessPressure {
    session: Option<Session>,
    remote: HashMap<u64, RemotePressure>,
    full_observed_at: HashMap<u64, Instant>,
    full_leader_activity: Option<FullLeaderActivity>,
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
    accepted_drain_owner: Option<(Uuid, Uuid)>,
    // The durable Store owner outlives Raft terms and pressure sessions. Even
    // when a new Full leader cannot name the old plan, W must not advertise a
    // writable Normal quorum until physical reclamation removes that owner.
    store_owner_active: bool,
}

impl WitnessPressure {
    /// Record only an accepted current-leader Append/Heartbeat after Raft step.
    /// Startup metadata and vote traffic cannot fund a follower handoff.
    pub fn observe_full_leader(&mut self, peer_id: u64, term: u64) {
        self.full_leader_activity = Some(FullLeaderActivity {
            peer_id,
            term,
            observed_at: Instant::now(),
        });
    }

    /// Expire in wall-clock time even while physical seal pauses Raft ticks.
    pub fn has_recent_full_leader(&self, peer_id: u64, term: u64, timeout: Duration) -> bool {
        self.full_leader_activity.as_ref().is_some_and(|activity| {
            activity.peer_id == peer_id
                && activity.term == term
                && activity.observed_at.elapsed() <= timeout
        })
    }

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
                drain_plan: None,
            });
            // A new term/session invalidates replies, never an outstanding
            // critical condition. Only a trustworthy new report can release it.
            for pressure in self.remote.values_mut() {
                pressure.request = 0;
                pressure.normal_observed_at = None;
                pressure.accepted_drain_owner = None;
                pressure.flush_requested = false;
            }
            self.full_observed_at.clear();
        }
        self.session.as_mut().unwrap()
    }

    /// Install one immutable Full plan into the current pressure session. A
    /// retry may reuse the same UUID only with byte-identical semantics. Full
    /// must revalidate its local ledger/frontier before every call.
    #[allow(dead_code)] // Called when production Full drain planning is enabled.
    pub fn install_drain_plan(
        &mut self,
        term: u64,
        epoch: &RegionEpoch,
        plan: WitnessDrainPlan,
    ) -> crate::Result<()> {
        let validated = validate_witness_drain_plan(&plan)?;
        let session = self.session(term, epoch);
        if let Some(current) = session.drain_plan.as_ref() {
            let current = validate_witness_drain_plan(current)?;
            if current.id == validated.id && session.drain_plan.as_ref() != Some(&plan) {
                return Err(crate::Error::Other(tikv_util::box_err!(
                    "Witness drain plan UUID was reused with different evidence"
                )));
            }
        }
        session.drain_plan = Some(plan);
        Ok(())
    }

    /// Reuse one byte-identical plan while the Full frontier and coherent
    /// flush ledger remain unchanged. Any accepted/appended entry, apply
    /// progress, ledger phase or writable-generation mutation replaces the
    /// plan UUID, so a W cannot acknowledge an earlier physical quote.
    pub fn ensure_drain_plan(
        &mut self,
        term: u64,
        epoch: &RegionEpoch,
        frontier: WitnessDrainFrontier,
        evidence: &CapturedFlushView,
    ) -> crate::Result<Uuid> {
        let current = self.session(term, epoch).drain_plan.clone();
        if let Some(current) = current {
            let validated = validate_witness_drain_plan(&current)?;
            if validated.matches_full_evidence(frontier, evidence)? {
                return Ok(validated.id);
            }
        }
        let id = Uuid::new_v4();
        let plan = build_witness_drain_plan(id, frontier, evidence)?;
        let session = self.session(term, epoch);
        session.drain_plan = Some(plan);
        for pressure in self.remote.values_mut() {
            pressure.accepted_drain_owner = None;
        }
        Ok(id)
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
        if let Some(plan) = session.drain_plan.as_ref() {
            request.set_drain_plan(plan.clone());
        }
        request
    }

    pub fn receive_request(
        &mut self,
        term: u64,
        epoch: &RegionEpoch,
        request: &WitnessLogPressure,
    ) {
        let requested_plan = if request.has_drain_plan() {
            let Ok(plan) = validate_witness_drain_plan(request.get_drain_plan()) else {
                return;
            };
            Some(plan.id)
        } else {
            None
        };
        if request.get_response()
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
        if self
            .accepted_drain_owner
            .is_some_and(|(plan, _)| Some(plan) != requested_plan)
        {
            self.accepted_drain_owner = None;
        }
        self.received_request = Some((term, epoch.clone(), request.clone()));
    }

    /// Bind a successfully selected Store owner to the exact currently
    /// received plan. Merely receiving or echoing a plan never creates this
    /// evidence.
    pub fn record_drain_owner(
        &mut self,
        term: u64,
        epoch: &RegionEpoch,
        plan_id: Uuid,
        owner_id: Uuid,
    ) -> bool {
        if plan_id.is_nil() || owner_id.is_nil() {
            return false;
        }
        let Some((request_term, request_epoch, request)) = self.received_request.as_ref() else {
            return false;
        };
        if *request_term != term || request_epoch != epoch || !request.has_drain_plan() {
            return false;
        }
        let Ok(plan) = validate_witness_drain_plan(request.get_drain_plan()) else {
            return false;
        };
        if plan.id != plan_id {
            return false;
        }
        if self
            .accepted_drain_owner
            .is_some_and(|accepted| accepted != (plan_id, owner_id))
        {
            return false;
        }
        self.accepted_drain_owner = Some((plan_id, owner_id));
        true
    }

    /// Retain owner acceptance only while that exact Store owner still
    /// exists, and independently fence Normal reports for any live Store
    /// owner. The latter survives term/session replacement where the new Full
    /// leader cannot validate the old plan UUID. Store owner removal follows
    /// physical seal/reclamation, so its disappearance is the durable boundary
    /// at which a later normal report may again participate in a writable
    /// quorum.
    pub fn retain_drain_owner(&mut self, owner_id: Option<Uuid>) {
        self.store_owner_active = owner_id.is_some();
        self.accepted_drain_owner = self
            .accepted_drain_owner
            .filter(|(_, accepted)| Some(*accepted) == owner_id);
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
        report.clear_drain_plan();
        report.clear_accepted_drain_plan_id();
        report.clear_drain_owner_id();
        if let Some((plan, owner)) = self.accepted_drain_owner.filter(|(plan, _)| {
            request.has_drain_plan()
                && validate_witness_drain_plan(request.get_drain_plan())
                    .is_ok_and(|requested| requested.id == *plan)
        }) {
            report.set_accepted_drain_plan_id(plan.as_bytes().to_vec());
            report.set_drain_owner_id(owner.as_bytes().to_vec());
        }
        report.set_persisted_index(persisted);
        report.set_data_persisted_index(progress.data_persisted_index);
        report.set_control_applied_index(progress.control_applied_index);
        report.set_truncated_index(progress.truncated_index);
        self.update_resource_report(&mut report, progress.retention_boundary(), cfg);
        // A Store owner is a durable physical reservation, not merely one
        // Full leader's plan acknowledgement. PressureFlush keeps this W out
        // of a writable quorum without overwriting the real disk evidence;
        // once reclamation removes the owner, the same healthy sample can
        // immediately publish a fresh Normal report.
        if self.store_owner_active && report.get_level() == WitnessLogPressureLevel::PressureNormal
        {
            report.set_level(WitnessLogPressureLevel::PressureFlush);
        }
        Some(report)
    }

    /// Fresh local resource relief makes an old Full drain request obsolete.
    /// This deliberately excludes the live-owner fence: callers must first
    /// prove the Store owner has completed physical reclamation.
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
        {
            return ReportStatus::Invalid;
        }
        let accepted_drain_owner = match (
            report.get_accepted_drain_plan_id().is_empty(),
            report.get_drain_owner_id().is_empty(),
        ) {
            (true, true) => None,
            (false, false) => {
                let (Ok(plan), Ok(owner)) = (
                    Uuid::from_slice(report.get_accepted_drain_plan_id()),
                    Uuid::from_slice(report.get_drain_owner_id()),
                ) else {
                    return ReportStatus::Invalid;
                };
                if plan.is_nil()
                    || owner.is_nil()
                    || session
                        .drain_plan
                        .as_ref()
                        .and_then(|sent| validate_witness_drain_plan(sent).ok())
                        .is_none_or(|sent| sent.id != plan)
                {
                    return ReportStatus::Invalid;
                }
                Some((plan, owner))
            }
            _ => return ReportStatus::Invalid,
        };
        let pressure = self.remote.entry(peer_id).or_default();
        if report.get_request_id() <= pressure.request {
            return ReportStatus::Obsolete;
        }
        pressure.request = report.get_request_id();
        pressure.accepted_drain_owner = accepted_drain_owner;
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
        pressure.normal_observed_at = (!pressure.critical
            && !unknown
            && report.get_level() == WitnessLogPressureLevel::PressureNormal)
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

    /// Owner accepted by a fresh response for this exact Full plan.
    #[allow(dead_code)] // Consumed by production Full drain completion.
    pub fn accepted_drain_owner(&self, peer_id: u64, plan_id: Uuid) -> Option<Uuid> {
        self.remote
            .get(&peer_id)
            .and_then(|pressure| pressure.accepted_drain_owner)
            .and_then(|(plan, owner)| (plan == plan_id).then_some(owner))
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
        pressure.normal_observed_at = None;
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

    pub fn blocks_business(&self) -> bool {
        self.remote.values().any(|pressure| pressure.critical)
    }

    pub fn needs_checkpoint(&self, peer_id: u64) -> bool {
        self.remote
            .get(&peer_id)
            .is_some_and(|pressure| pressure.critical)
    }

    /// A Full drain plan may describe only logs already known durable on W.
    /// Raft `matched` alone is not enough for this physical admission
    /// boundary: require a current, known-space critical report whose durable
    /// index covers the sealed Full source. Unknown/missing reports therefore
    /// keep plan publication closed.
    pub fn has_durable_drain_source(&self, peer_id: u64, source_index: u64) -> bool {
        source_index > 0
            && self.remote.get(&peer_id).is_some_and(|pressure| {
                pressure.critical
                    && pressure.request > 0
                    && pressure.critical_report.as_ref().is_some_and(|report| {
                        report.get_raft_disk_space_known()
                            && report.get_persisted_index() >= source_index
                    })
            })
    }

    /// A normal report from an older term/epoch or a stale disk observation
    /// cannot fund a new business prefix when Full voters alone lack quorum.
    pub fn has_current_normal_report(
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
                    && pressure.accepted_drain_owner.is_none()
                    && pressure.normal_observed_at.is_some_and(|observed| {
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

/// The protected election quote covers raft-rs's empty leader entry, including
/// fixed protobuf framing. Context or unknown fields are arbitrary payload and
/// must not borrow that fixed-size no-op allowance.
pub(crate) fn is_witness_recovery_noop(entry: &Entry) -> bool {
    entry.get_entry_type() == EntryType::EntryNormal
        && entry.get_index() != 0
        && entry.get_term() != 0
        && entry.get_data().is_empty()
        && entry.get_context().is_empty()
        && entry.get_unknown_fields().iter().next().is_none()
}

/// Accept only the finite Full work represented by a sealed drain plan.
/// Encrypted CONTROL entries are limited by the proposer contract to
/// SwitchMemTable: metadata entries carry PRE_PROCESS and remain parseable on
/// W. Plaintext entries are checked down to flush/initial-flush ChangeSets so
/// unrelated compaction, topology or trim work cannot borrow the owner quote.
pub(crate) fn is_witness_drain_control_entry(entry: &Entry) -> bool {
    if entry.get_entry_type() != EntryType::EntryNormal || entry.get_data().is_empty() {
        return false;
    }
    let context = super::ProposalContext::from_bytes(entry.get_context());
    if !context.contains(super::ProposalContext::CONTROL) {
        return false;
    }
    if context.contains(super::ProposalContext::ENCRYPTED) {
        return !context.contains(super::ProposalContext::PRE_PROCESS);
    }
    let Ok(request) = protobuf::parse_from_bytes::<RaftCmdRequest>(entry.get_data()) else {
        return false;
    };
    if request.has_admin_request()
        || !request.has_custom_request()
        || request.get_custom_request().get_data().is_empty()
    {
        return false;
    }
    let log = CustomRaftLog::new_from_data(request.get_custom_request().get_data());
    match log.get_type() {
        CustomRaftLogType::SwitchMemTable => true,
        CustomRaftLogType::EngineMeta => log
            .get_change_set()
            .is_ok_and(|change| change.has_flush() || change.has_initial_flush()),
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use kvengine::{
        CapturedFlushView, CapturedNormalFlushDebt, CapturedNormalFlushPhase,
        CapturedWritableFlushDebt, NormalFlushDebt,
    };
    use kvproto::{metapb::Peer, raft_cmdpb::AdminCmdType};
    use protobuf::Message;
    use tikv_util::config::ReadableSize;

    use super::*;

    #[test]
    fn test_full_leader_activity_expires_and_fences_peer_and_term() {
        let mut pressure = WitnessPressure::default();
        let timeout = Duration::from_millis(100);
        assert!(!pressure.has_recent_full_leader(2, 7, timeout));
        pressure.observe_full_leader(2, 7);
        assert!(pressure.has_recent_full_leader(2, 7, timeout));
        assert!(!pressure.has_recent_full_leader(3, 7, timeout));
        assert!(!pressure.has_recent_full_leader(2, 8, timeout));
        pressure.full_leader_activity.as_mut().unwrap().observed_at = Instant::now() - timeout * 2;
        assert!(!pressure.has_recent_full_leader(2, 7, timeout));
    }
    use crate::store::CustomBuilder;

    fn epoch() -> RegionEpoch {
        let mut epoch = RegionEpoch::default();
        epoch.set_conf_ver(3);
        epoch.set_version(7);
        epoch
    }

    fn drain_plan(id: Uuid, index: u64) -> WitnessDrainPlan {
        let mut plan = WitnessDrainPlan::default();
        plan.set_format_version(
            super::super::witness_drain_plan::WITNESS_DRAIN_PLAN_FORMAT_VERSION,
        );
        plan.set_plan_id(id.as_bytes().to_vec());
        plan.set_source_applied_index(index);
        plan.set_source_commit_index(index);
        plan.set_source_last_index(index);
        plan.set_flush_ledger_incarnation(3);
        plan.set_flush_ledger_revision(5);
        plan.set_writable_generation(7);
        plan.set_writable_write_sequence(11);
        plan.set_flush_change_sets(2);
        plan.set_flush_change_set_bytes(4096);
        plan.set_flush_l0_files(8);
        plan.set_max_flush_change_set_bytes(2048);
        plan
    }

    fn drain_evidence(revision: u64) -> CapturedFlushView {
        CapturedFlushView {
            shard_id: 7,
            shard_ver: 3,
            incarnation: 3,
            revision,
            writable: CapturedWritableFlushDebt {
                generation: 7,
                write_sequence: 11,
                debt: NormalFlushDebt {
                    change_set_bytes: 2048,
                    l0_files: 4,
                    properties_bytes: 1,
                },
            },
            initial: None,
            normal: vec![CapturedNormalFlushDebt {
                snap_version: 13,
                capture_id: None,
                phase: CapturedNormalFlushPhase::Sealed,
                debt: NormalFlushDebt {
                    change_set_bytes: 2048,
                    l0_files: 4,
                    properties_bytes: 1,
                },
            }],
        }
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
    fn test_drain_plan_requires_explicit_owner_acceptance() {
        let cfg = Config::default();
        let epoch = epoch();
        let plan_id = Uuid::new_v4();
        let owner_id = Uuid::new_v4();
        let plan = drain_plan(plan_id, 17);
        let mut leader = WitnessPressure::default();
        leader.install_drain_plan(9, &epoch, plan.clone()).unwrap();

        let request = leader.request(9, &epoch);
        assert_eq!(request.get_drain_plan(), &plan);
        let mut witness = WitnessPressure::default();
        witness.receive_request(9, &epoch, &request);
        let (sample_id, received_bytes) = witness.start_sample(Duration::ZERO).unwrap();
        witness.complete_sample(
            sample_id,
            received_bytes,
            WitnessResourceSample {
                usage: Some(rfengine::RetainedLogUsage {
                    checkpoint_index: 17,
                    last_index: 17,
                    truncated_index: 17,
                    ..Default::default()
                }),
                available: Some(cfg.witness_control_reserve.0 * 4),
                used_percent: Some(10),
            },
        );
        let first = witness
            .response(9, &epoch, 17, progress(17, 17, 0), &cfg)
            .unwrap();
        assert!(!first.has_drain_plan());
        assert!(first.get_accepted_drain_plan_id().is_empty());
        assert!(first.get_drain_owner_id().is_empty());
        assert_eq!(
            leader.receive_report(4, 9, &epoch, &first, &cfg),
            ReportStatus::Accepted
        );
        assert_eq!(leader.accepted_drain_owner(4, plan_id), None);

        assert!(witness.record_drain_owner(9, &epoch, plan_id, owner_id));
        assert!(!witness.record_drain_owner(9, &epoch, plan_id, Uuid::new_v4()));
        let retry = leader.request(9, &epoch);
        witness.receive_request(9, &epoch, &retry);
        let accepted = witness
            .response(9, &epoch, 17, progress(17, 17, 0), &cfg)
            .unwrap();
        assert_eq!(accepted.get_accepted_drain_plan_id(), plan_id.as_bytes());
        assert_eq!(accepted.get_drain_owner_id(), owner_id.as_bytes());
        assert_eq!(
            leader.receive_report(4, 9, &epoch, &accepted, &cfg),
            ReportStatus::Accepted
        );
        assert_eq!(leader.accepted_drain_owner(4, plan_id), Some(owner_id));
        assert!(!leader.has_current_normal_report(4, 9, &epoch, &cfg));

        // A distinct newly selected Store owner cannot inherit this old
        // acceptance, even if Full retransmits the same immutable plan.
        let next_owner = Uuid::new_v4();
        witness.retain_drain_owner(Some(next_owner));
        assert!(witness.record_drain_owner(9, &epoch, plan_id, next_owner));
        let rebound = witness
            .response(9, &epoch, 17, progress(17, 17, 0), &cfg)
            .unwrap();
        assert_eq!(rebound.get_drain_owner_id(), next_owner.as_bytes());

        // The owner ID disappears only after Store-level physical reclaim.
        // A fresh owner-free normal report can then fund the writable quorum.
        witness.retain_drain_owner(None);
        let released_request = leader.request(9, &epoch);
        witness.receive_request(9, &epoch, &released_request);
        let released = witness
            .response(9, &epoch, 17, progress(17, 17, 0), &cfg)
            .unwrap();
        assert!(released.get_accepted_drain_plan_id().is_empty());
        assert!(released.get_drain_owner_id().is_empty());
        assert_eq!(
            leader.receive_report(4, 9, &epoch, &released, &cfg),
            ReportStatus::Accepted
        );
        assert!(leader.has_current_normal_report(4, 9, &epoch, &cfg));

        let mut conflicting = plan;
        conflicting.set_flush_ledger_revision(6);
        leader
            .install_drain_plan(9, &epoch, conflicting)
            .unwrap_err();

        // A new Full term carries no stale plan UUID, but the durable Store
        // owner is still an independent fence. This models election/restart
        // after the old plan acknowledgement has disappeared from memory.
        witness.retain_drain_owner(Some(owner_id));
        let mut replacement = WitnessPressure::default();
        let next_term = replacement.request(10, &epoch);
        assert!(!next_term.has_drain_plan());
        witness.receive_request(10, &epoch, &next_term);
        let response = witness
            .response(10, &epoch, 17, progress(17, 17, 0), &cfg)
            .unwrap();
        assert!(response.get_accepted_drain_plan_id().is_empty());
        assert!(response.get_drain_owner_id().is_empty());
        assert_eq!(response.get_level(), WitnessLogPressureLevel::PressureFlush);
        assert_eq!(
            replacement.receive_report(4, 10, &epoch, &response, &cfg),
            ReportStatus::Accepted
        );
        assert!(!replacement.has_current_normal_report(4, 10, &epoch, &cfg));

        witness.retain_drain_owner(None);
        let owner_free = replacement.request(10, &epoch);
        witness.receive_request(10, &epoch, &owner_free);
        let response = witness
            .response(10, &epoch, 17, progress(17, 17, 0), &cfg)
            .unwrap();
        assert_eq!(
            response.get_level(),
            WitnessLogPressureLevel::PressureNormal
        );
        assert_eq!(
            replacement.receive_report(4, 10, &epoch, &response, &cfg),
            ReportStatus::Accepted
        );
        assert!(replacement.has_current_normal_report(4, 10, &epoch, &cfg));
    }

    #[test]
    fn test_full_drain_plan_reuses_only_identical_sealed_evidence() {
        let epoch = epoch();
        let frontier = WitnessDrainFrontier {
            applied_index: 17,
            commit_index: 17,
            last_index: 17,
        };
        let mut pressure = WitnessPressure::default();
        let first = pressure
            .ensure_drain_plan(9, &epoch, frontier, &drain_evidence(5))
            .unwrap();
        assert_eq!(
            pressure
                .ensure_drain_plan(9, &epoch, frontier, &drain_evidence(5))
                .unwrap(),
            first
        );
        assert_eq!(
            validate_witness_drain_plan(pressure.request(9, &epoch).get_drain_plan())
                .unwrap()
                .id,
            first
        );

        let changed = pressure
            .ensure_drain_plan(9, &epoch, frontier, &drain_evidence(6))
            .unwrap();
        assert_ne!(changed, first);
        let mut unsealed = frontier;
        unsealed.applied_index -= 1;
        pressure
            .ensure_drain_plan(9, &epoch, unsealed, &drain_evidence(6))
            .unwrap_err();
        assert_eq!(
            validate_witness_drain_plan(pressure.request(9, &epoch).get_drain_plan())
                .unwrap()
                .id,
            changed
        );

        let next_term = pressure
            .ensure_drain_plan(10, &epoch, frontier, &drain_evidence(6))
            .unwrap();
        assert_ne!(next_term, changed);
    }

    #[test]
    fn test_drain_plan_response_rejects_partial_or_unsent_owner_identity() {
        let cfg = Config::default();
        let epoch = epoch();
        let mut leader = WitnessPressure::default();
        let request = leader.request(9, &epoch);
        let mut response = report(&request, WitnessLogPressureLevel::PressureCritical, 0, None);
        response.set_accepted_drain_plan_id(Uuid::new_v4().as_bytes().to_vec());
        assert_eq!(
            leader.receive_report(4, 9, &epoch, &response, &cfg),
            ReportStatus::Invalid
        );
        response.set_drain_owner_id(Uuid::new_v4().as_bytes().to_vec());
        assert_eq!(
            leader.receive_report(4, 9, &epoch, &response, &cfg),
            ReportStatus::Invalid
        );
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
    fn test_drain_source_requires_known_critical_durable_progress() {
        let cfg = Config::default();
        let epoch = epoch();
        let mut state = WitnessPressure::default();
        let request = state.request(9, &epoch);
        state.missing_report(4, 9, &epoch);
        assert!(!state.has_durable_drain_source(4, 11));

        let mut behind = report(
            &request,
            WitnessLogPressureLevel::PressureCritical,
            cfg.witness_log_retention_hard_limit.0,
            Some(cfg.witness_control_reserve.0 * 4),
        );
        behind.set_persisted_index(10);
        assert_eq!(
            state.receive_report(4, 9, &epoch, &behind, &cfg),
            ReportStatus::Accepted
        );
        assert!(!state.has_durable_drain_source(4, 11));

        let request = state.request(9, &epoch);
        let mut durable = report(
            &request,
            WitnessLogPressureLevel::PressureCritical,
            cfg.witness_log_retention_hard_limit.0,
            Some(cfg.witness_control_reserve.0 * 4),
        );
        durable.set_persisted_index(11);
        assert_eq!(
            state.receive_report(4, 9, &epoch, &durable, &cfg),
            ReportStatus::Accepted
        );
        assert!(state.has_durable_drain_source(4, 11));

        let request = state.request(9, &epoch);
        let mut unknown = report(
            &request,
            WitnessLogPressureLevel::PressureCritical,
            cfg.witness_log_retention_hard_limit.0,
            None,
        );
        unknown.set_persisted_index(12);
        assert_eq!(
            state.receive_report(4, 9, &epoch, &unknown, &cfg),
            ReportStatus::Accepted
        );
        // Unknown evidence never widens the last known durable source.
        assert!(state.has_durable_drain_source(4, 11));
        assert!(!state.has_durable_drain_source(4, 12));

        state.request(10, &epoch);
        assert!(!state.has_durable_drain_source(4, 11));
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
        let observed = state.remote[&4].normal_observed_at;
        assert_eq!(
            state.receive_report(4, 9, &epoch, &normal, &cfg),
            ReportStatus::Obsolete
        );
        assert_eq!(state.remote[&4].normal_observed_at, observed);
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
        assert!(state.remote[&4].normal_observed_at.is_none());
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

    #[test]
    fn test_recovery_noop_rejects_payload_outside_empty_data() {
        let mut entry = Entry::default();
        entry.set_index(7);
        entry.set_term(6);
        assert!(is_witness_recovery_noop(&entry));

        let mut with_context = entry.clone();
        with_context.set_context(vec![0; 8192].into());
        assert!(!is_witness_recovery_noop(&with_context));
        let mut with_unknown_field = entry.clone();
        with_unknown_field
            .mut_unknown_fields()
            .add_length_delimited(100, vec![0; 8192]);
        assert!(!is_witness_recovery_noop(&with_unknown_field));
        entry.set_data(vec![1].into());
        assert!(!is_witness_recovery_noop(&entry));
        entry.clear_data();
        entry.set_entry_type(EntryType::EntryConfChange);
        assert!(!is_witness_recovery_noop(&entry));
    }

    #[test]
    fn test_drain_control_entry_accepts_only_switch_and_flush() {
        let entry = |request: &RaftCmdRequest| {
            let mut entry = Entry::default();
            entry.set_index(7);
            entry.set_term(3);
            entry.set_data(request.write_to_bytes().unwrap().into());
            entry.set_context(super::super::ProposalContext::CONTROL.to_vec().into());
            entry
        };

        let mut switch = RaftCmdRequest::default();
        let mut builder = CustomBuilder::new();
        builder.set_switch_mem_table(9);
        switch.set_custom_request(builder.build());
        assert!(is_witness_drain_control_entry(&entry(&switch)));

        let mut flush = RaftCmdRequest::default();
        let mut change = kvengine::new_change_set(1, 1);
        change.mut_flush();
        let mut builder = CustomBuilder::new();
        builder.set_change_set(&change);
        flush.set_custom_request(builder.build());
        assert!(is_witness_drain_control_entry(&entry(&flush)));

        change.clear_flush();
        change.mut_compaction();
        let mut builder = CustomBuilder::new();
        builder.set_change_set(&change);
        flush.set_custom_request(builder.build());
        assert!(!is_witness_drain_control_entry(&entry(&flush)));

        let mut admin = RaftCmdRequest::default();
        admin
            .mut_admin_request()
            .set_cmd_type(AdminCmdType::ChangePeerV2);
        assert!(!is_witness_drain_control_entry(&entry(&admin)));

        let mut encrypted_switch = Entry::default();
        encrypted_switch.set_data(vec![0; 32].into());
        encrypted_switch.set_context(
            (super::super::ProposalContext::CONTROL | super::super::ProposalContext::ENCRYPTED)
                .to_vec()
                .into(),
        );
        assert!(is_witness_drain_control_entry(&encrypted_switch));
        encrypted_switch.set_entry_type(EntryType::EntryConfChangeV2);
        assert!(!is_witness_drain_control_entry(&encrypted_switch));
    }
}
