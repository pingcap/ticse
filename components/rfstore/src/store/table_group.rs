// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! The in-memory, read-mostly view of Table Group state applied to local
//! Regions.
//!
//! PD remains the only authority for complete Table Group records. The only
//! durable CSE observation is `Region.table_group`; this registry validates and
//! combines those two inputs without creating another persistent authority.

use std::{
    collections::HashSet,
    fmt,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};

use api_version::{
    ApiV2,
    table_group::{TableGroupKeyLayout, TableGroupKeyspace},
};
use kvengine::{Engine, Shard, ShardMeta};
use kvproto::{
    metapb::{Region, RegionEpoch, TableGroupRegionMeta},
    table_grouppb::{
        CapacityBudget, CapacityDimension, CapacityLimitAction, CapacityState, CapacityUsage,
        PlacementConstraint, PlacementConstraintOperator, SplitPolicyMode, SplitRejectionReason,
        SplitSource, TableGroup, TableGroupHashAlgorithm, TableGroupMembership,
        TableGroupOperationKind, TableGroupPartitionMethod, TableGroupRegionBinding,
        TableGroupState,
    },
};
use parking_lot::Mutex;
use sha2::{Digest, Sha256};
use thiserror::Error;
use tikv_util::codec::bytes::decode_bytes;

use super::{
    metrics::{
        TableGroupCapacityDecisionMetric, TableGroupQuarantineOrigin,
        TableGroupQuarantineReasonMetric, TableGroupRegistryOperation,
        TableGroupRegistryPhaseMetric, record_table_group_capacity_decision,
        record_table_group_quarantine, record_table_group_registry_publication,
        record_table_group_split_rejection,
    },
    util::RAW_INITIAL_END_KEY,
};

const MAX_OPERATION_TOKEN_BYTES: usize = 64;
const MAX_MEMBERSHIP_MEMBERS: usize = 1024;
const MAX_MEMBERSHIP_INDEXES: usize = 4096;
const MAX_TABLE_GROUP_FRAGMENTS: usize = 1024;
const MAX_LOCATION_LABELS: usize = 64;
const MAX_PLACEMENT_CONSTRAINTS: usize = 64;
const MAX_CONSTRAINT_VALUES: usize = 16;
const MAX_CAPACITY_DIMENSIONS: usize = 6;
const MAX_LABEL_BYTES: usize = 128;

const ALL_CAPACITY_DIMENSIONS: [CapacityDimension; MAX_CAPACITY_DIMENSIONS] = [
    CapacityDimension::CapacityDimensionDataBytes,
    CapacityDimension::CapacityDimensionWriteBytesPerSecond,
    CapacityDimension::CapacityDimensionRequestsPerSecond,
    CapacityDimension::CapacityDimensionRaftLogBytes,
    CapacityDimension::CapacityDimensionSnapshotBytes,
    CapacityDimension::CapacityDimensionRecoverySeconds,
];

/// A bounded reason why a local Table Group entry cannot be trusted or served.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum QuarantineReason {
    /// The durable Region mirror is absent or structurally incomplete.
    MalformedMirror,
    /// PD no longer returns the authority for a protected Region.
    AuthorityMissing,
    /// The authority violates bounded Table Group invariants.
    InvalidAuthority,
    /// The keyspace or Table Group identity conflicts with trusted state.
    IdentityMismatch,
    /// The authority binds a different Region.
    RegionMismatch,
    /// The Region mirror or binding names another fragment.
    FragmentMismatch,
    /// The authority binds a different Region epoch.
    EpochMismatch,
    /// The authority has not caught up with the Region peer configuration.
    PeerConfigurationMismatch,
    /// The authority binds a different kvengine Shard.
    ShardMismatch,
    /// Region and Shard key ranges do not agree.
    RangeMismatch,
    /// The authority metadata version is older than trusted state.
    StaleMetadataVersion,
    /// The authority status version is older than trusted state.
    StaleStatusVersion,
    /// Equal metadata versions carry different authoritative content.
    ConflictingMetadataVersion,
    /// Equal status versions carry different observed status.
    ConflictingStatusVersion,
    /// A previously protected Region lost its durable mirror.
    MirrorRemoved,
}

impl QuarantineReason {
    fn is_refresh_recoverable(self) -> bool {
        matches!(
            self,
            Self::AuthorityMissing | Self::PeerConfigurationMismatch
        )
    }
}

/// The local lifecycle phase of one Table Group Region.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum TableGroupPhase {
    /// Authority was discovered, but no attach log has been durably applied.
    AttachPending,
    /// A durable mirror exists, but no matching active authority is available.
    MirrorOnly,
    /// A newer authority snapshot is waiting to be applied through Raft.
    UpdatePending,
    /// The durable mirror exactly matches a validated active authority
    /// snapshot.
    Ready,
    /// Conflicting or malformed state is protected but unavailable.
    Quarantined,
}

/// A typed registry failure. Callers must branch on variants, not message text.
#[derive(Clone, Debug, Error, Eq, PartialEq)]
pub enum RegistryError {
    #[error("table group registry is shutting down")]
    Shutdown,
    #[error("table group Region {region_id} is not registered")]
    NotFound { region_id: u64 },
    #[error("table group Region {region_id} is not ready: {phase:?}")]
    NotReady {
        region_id: u64,
        phase: TableGroupPhase,
    },
    #[error("table group Region {region_id} is transferring leadership")]
    LeaderTransferInProgress { region_id: u64 },
    #[error("table group Region {region_id} local transaction guard capacity is exhausted")]
    LocalTransactionGuardExhausted { region_id: u64 },
    #[error("table group route {keyspace_id}/{table_group_id}/{fragment_id} is not registered")]
    RouteNotFound {
        keyspace_id: u32,
        table_group_id: u64,
        fragment_id: u32,
    },
    #[error("table group Region {region_id} failed validation: {reason:?}")]
    Validation {
        region_id: u64,
        reason: QuarantineReason,
    },
    #[error("table group Region {region_id} cannot issue a catalog transition proof: {decision:?}")]
    CatalogTransitionCapacity {
        region_id: u64,
        decision: CatalogTransitionCapacityDecision,
    },
    #[error("split is forbidden for table group Region {region_id}: {reason:?}")]
    SplitForbidden {
        region_id: u64,
        split_source: SplitSource,
        reason: SplitRejectionReason,
    },
}

/// The exact Table Group identity and version durably mirrored by one Region.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct TableGroupMirror {
    keyspace_id: u32,
    table_group_id: u64,
    applied_metadata_version: u64,
    fragment_id: u32,
}

impl TableGroupMirror {
    fn from_meta(meta: &TableGroupRegionMeta) -> Self {
        Self {
            keyspace_id: meta.get_keyspace_id(),
            table_group_id: meta.get_table_group_id(),
            applied_metadata_version: meta.get_applied_metadata_version(),
            fragment_id: meta.get_fragment_id(),
        }
    }

    /// Returns the keyspace which exclusively owns this Table Group.
    pub fn keyspace_id(&self) -> u32 {
        self.keyspace_id
    }

    /// Returns the stable Table Group identifier within the keyspace.
    pub fn table_group_id(&self) -> u64 {
        self.table_group_id
    }

    /// Returns the metadata version durably applied to the Region.
    pub fn applied_metadata_version(&self) -> u64 {
        self.applied_metadata_version
    }

    /// Returns the zero-based fragment durably owned by this Region.
    pub fn fragment_id(&self) -> u32 {
        self.fragment_id
    }
}

/// A complete validated authority snapshot shared by registry readers.
#[derive(Clone, Debug)]
pub struct TableGroupSnapshot {
    record: TableGroup,
    keyspace_id: u32,
    table_group_id: u64,
    metadata_version: u64,
    status_version: u64,
    state: TableGroupState,
    key_layout: TableGroupKeyLayout,
    fragment_count: u32,
    fragment_id: u32,
    region_id: u64,
    region_epoch: RegionEpoch,
    region_start_key: Vec<u8>,
    region_end_key: Vec<u8>,
    shard_id: u64,
    shard_version: u64,
    shard_start_key: Vec<u8>,
    shard_end_key: Vec<u8>,
    authority_generation: u64,
    capacity_limits: [u64; MAX_CAPACITY_DIMENSIONS],
    capacity_action: CapacityLimitAction,
}

impl TableGroupSnapshot {
    /// Returns the immutable generated authority record.
    pub fn record(&self) -> &TableGroup {
        &self.record
    }

    /// Returns the owning keyspace identifier.
    pub fn keyspace_id(&self) -> u32 {
        self.keyspace_id
    }

    /// Returns the stable Table Group identifier.
    pub fn table_group_id(&self) -> u64 {
        self.table_group_id
    }

    /// Returns the authority metadata version.
    pub fn metadata_version(&self) -> u64 {
        self.metadata_version
    }

    /// Returns the independently advancing observed-status version.
    pub fn status_version(&self) -> u64 {
        self.status_version
    }

    /// Returns the validated Table Group lifecycle state.
    pub fn state(&self) -> TableGroupState {
        self.state
    }

    /// Returns whether keys use the version-two fragment-first layout.
    pub fn is_fragmented(&self) -> bool {
        matches!(self.key_layout, TableGroupKeyLayout::Fragmented { .. })
    }

    /// Returns the number of canonical fragments in the logical group.
    pub fn fragment_count(&self) -> u32 {
        self.fragment_count
    }

    fn route_fragment(&self, routing_value: u64) -> u32 {
        (routing_value % u64::from(self.fragment_count)) as u32
    }

    /// Returns the zero-based fragment owned by this Region.
    pub fn fragment_id(&self) -> u32 {
        self.fragment_id
    }

    /// Returns the bound Region and Raft Group identifier.
    pub fn region_id(&self) -> u64 {
        self.region_id
    }

    /// Returns the exact Region epoch captured by this snapshot.
    pub fn region_epoch(&self) -> &RegionEpoch {
        &self.region_epoch
    }

    /// Returns the bound kvengine Shard identifier.
    pub fn shard_id(&self) -> u64 {
        self.shard_id
    }

    /// Returns the exact encoded Region start bound validated at publication.
    pub fn region_start_key(&self) -> &[u8] {
        &self.region_start_key
    }

    /// Returns the exact encoded Region end bound validated at publication.
    pub fn region_end_key(&self) -> &[u8] {
        &self.region_end_key
    }

    /// Returns the kvengine Shard version validated against the Region epoch.
    pub fn shard_version(&self) -> u64 {
        self.shard_version
    }

    /// Returns the exact raw Shard start bound validated at publication.
    pub fn shard_start_key(&self) -> &[u8] {
        &self.shard_start_key
    }

    /// Returns the exact raw Shard end bound validated at publication.
    pub fn shard_end_key(&self) -> &[u8] {
        &self.shard_end_key
    }

    /// Returns the monotonic generation of this immutable authority snapshot.
    pub fn authority_generation(&self) -> u64 {
        self.authority_generation
    }
}

/// A copyable diagnostic view which does not expose mutable registry state.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct TableGroupStatus {
    /// Current local lifecycle phase.
    pub phase: TableGroupPhase,
    /// Durable Region mirror, when one has been applied.
    pub mirror: Option<TableGroupMirror>,
    /// Bounded reason when the phase is quarantined.
    pub quarantine_reason: Option<QuarantineReason>,
}

/// The committed-order persistence action for one validated Table Group log.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum TableGroupUpdateKind {
    Attach,
    Update,
    Replay,
}

/// A fully validated Region mirror update prepared before rfengine persistence.
#[derive(Clone, Debug)]
pub(crate) struct PreparedTableGroupUpdate {
    next_region: Region,
    kind: TableGroupUpdateKind,
}

impl PreparedTableGroupUpdate {
    pub(crate) fn next_region(&self) -> &Region {
        &self.next_region
    }

    pub(crate) fn requires_persist(&self) -> bool {
        self.kind != TableGroupUpdateKind::Replay
    }
}

/// A complete monotonic capacity observation for all six bounded dimensions.
#[derive(Clone, Debug)]
pub struct CapacitySample {
    usage: CapacityUsage,
    observed_at: Instant,
    max_age: Duration,
}

impl CapacitySample {
    /// Creates one complete observation with a monotonic freshness deadline.
    pub fn new(usage: CapacityUsage, observed_at: Instant, max_age: Duration) -> Self {
        Self {
            usage,
            observed_at,
            max_age,
        }
    }

    fn age_at(&self, now: Instant) -> Duration {
        now.saturating_duration_since(self.observed_at)
    }

    fn is_fresh_at(&self, now: Instant) -> bool {
        !self.max_age.is_zero() && self.age_at(now) <= self.max_age
    }
}

/// Availability of the latest complete local capacity observation.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CapacityObservationState {
    /// No complete observation is currently installed.
    Missing,
    /// The installed observation is within its monotonic freshness deadline.
    Fresh,
    /// The installed observation has exceeded its freshness deadline.
    Stale,
}

/// A fixed-size diagnostic view which does not expose mutable sample data.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct CapacityDiagnostics {
    /// Current observation availability.
    pub state: CapacityObservationState,
    /// Monotonic sample age, absent when no sample is installed.
    pub age: Option<Duration>,
    /// Configured freshness deadline, absent when no sample is installed.
    pub max_age: Option<Duration>,
}

/// Complete bounded evidence for the latest production capacity observation.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct CapacityEvidence {
    /// Current observation availability.
    pub state: CapacityObservationState,
    /// Monotonic sample age.
    pub age: Duration,
    /// Configured freshness deadline.
    pub max_age: Duration,
    /// Current persisted data bytes.
    pub data_bytes: u64,
    /// Current logical write bytes per second.
    pub write_bytes_per_second: u64,
    /// Current logical requests per second.
    pub requests_per_second: u64,
    /// Current retained Raft log bytes.
    pub raft_log_bytes: u64,
    /// Current conservative snapshot bytes.
    pub snapshot_bytes: u64,
    /// Current projected recovery duration in seconds.
    pub recovery_seconds: u64,
}

/// Non-negative projected capacity growth in U1 dimension order.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct CapacityDelta {
    /// Projected persisted user and index bytes.
    pub data_bytes: u64,
    /// Projected logical write bytes per second.
    pub write_bytes_per_second: u64,
    /// Projected read and write requests per second.
    pub requests_per_second: u64,
    /// Projected retained Raft log bytes.
    pub raft_log_bytes: u64,
    /// Projected snapshot bytes.
    pub snapshot_bytes: u64,
    /// Projected recovery duration in seconds.
    pub recovery_seconds: u64,
}

impl CapacityDelta {
    fn values(self) -> [u64; MAX_CAPACITY_DIMENSIONS] {
        [
            self.data_bytes,
            self.write_bytes_per_second,
            self.requests_per_second,
            self.raft_log_bytes,
            self.snapshot_bytes,
            self.recovery_seconds,
        ]
    }
}

/// The result of projecting one growth delta against a ready Table Group.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum AdmissionDecision {
    /// The projected growth remains within every capacity limit.
    Admit,
    /// Policy requires throttling for all reported dimensions.
    Throttle { dimensions: Vec<CapacityDimension> },
    /// Policy rejects growth for all reported dimensions.
    Reject { dimensions: Vec<CapacityDimension> },
    /// A complete fresh capacity observation is unavailable.
    Unknown { dimensions: Vec<CapacityDimension> },
}

/// Fixed capacity classification when a catalog transition proof is denied.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CatalogTransitionCapacityDecision {
    /// A complete fresh capacity observation is unavailable.
    Unknown,
    /// Current policy requires the projected mutation to wait.
    Throttle,
    /// Current policy rejects the projected mutation.
    Reject,
}

/// An immutable U3 proof for one exact prepared membership transition.
///
/// The proof contains no writable Registry handle and exposes only a SHA-256
/// digest of the opaque operation token. Callers must reacquire and compare a
/// proof before every protected transition operation.
#[derive(Clone)]
pub struct CatalogTransitionProof {
    snapshot: Arc<TableGroupSnapshot>,
    mirror: TableGroupMirror,
    operation_token_digest: [u8; 32],
    base_metadata_version: u64,
    target_metadata_version: u64,
    active_membership_version: u64,
    prepared_membership_version: u64,
    capacity_delta: CapacityDelta,
    capacity_evidence: CapacityEvidence,
    admission_decision: AdmissionDecision,
}

impl CatalogTransitionProof {
    /// Returns the owning keyspace identifier.
    pub fn keyspace_id(&self) -> u32 {
        self.snapshot.keyspace_id
    }

    /// Returns the stable Table Group identifier.
    pub fn table_group_id(&self) -> u64 {
        self.snapshot.table_group_id
    }

    /// Returns the catalog-owning fragment. Catalog transitions are valid only
    /// for fragment zero.
    pub fn fragment_id(&self) -> u32 {
        self.snapshot.fragment_id
    }

    /// Returns whether the catalog uses the version-two fragment-first layout.
    pub fn is_fragmented(&self) -> bool {
        self.snapshot.is_fragmented()
    }

    /// Returns the immutable fragment count of the logical group.
    pub fn fragment_count(&self) -> u32 {
        self.snapshot.fragment_count
    }

    /// Returns the bound Region and Raft Group identifier.
    pub fn region_id(&self) -> u64 {
        self.snapshot.region_id
    }

    /// Returns the exact Region epoch validated for the prepared authority.
    pub fn region_epoch(&self) -> &RegionEpoch {
        &self.snapshot.region_epoch
    }

    /// Returns the exact encoded Region range validated for the proof.
    pub fn region_range(&self) -> (&[u8], &[u8]) {
        (
            &self.snapshot.region_start_key,
            &self.snapshot.region_end_key,
        )
    }

    /// Returns the bound Shard identifier and version.
    pub fn shard_identity(&self) -> (u64, u64) {
        (self.snapshot.shard_id, self.snapshot.shard_version)
    }

    /// Returns the exact raw Shard range validated for the proof.
    pub fn shard_range(&self) -> (&[u8], &[u8]) {
        (&self.snapshot.shard_start_key, &self.snapshot.shard_end_key)
    }

    /// Returns the durable base mirror retained during PREPARED.
    pub fn base_mirror(&self) -> TableGroupMirror {
        self.mirror
    }

    /// Returns the base metadata version named by the pending operation.
    pub fn base_metadata_version(&self) -> u64 {
        self.base_metadata_version
    }

    /// Returns the consecutive target metadata version.
    pub fn target_metadata_version(&self) -> u64 {
        self.target_metadata_version
    }

    /// Returns the active membership version retained by PREPARED.
    pub fn active_membership_version(&self) -> u64 {
        self.active_membership_version
    }

    /// Returns the consecutive prepared membership version.
    pub fn prepared_membership_version(&self) -> u64 {
        self.prepared_membership_version
    }

    /// Returns the generation of the immutable prepared authority snapshot.
    pub fn authority_generation(&self) -> u64 {
        self.snapshot.authority_generation
    }

    /// Returns the projected growth admitted when this proof was issued.
    pub fn capacity_delta(&self) -> CapacityDelta {
        self.capacity_delta
    }

    /// Returns the complete fresh capacity evidence used by the proof.
    pub fn capacity_evidence(&self) -> CapacityEvidence {
        self.capacity_evidence
    }

    /// Returns the successful capacity decision bound to this proof.
    pub fn admission_decision(&self) -> &AdmissionDecision {
        &self.admission_decision
    }

    /// Returns the non-reversible digest used for exact request comparison.
    pub fn operation_token_digest(&self) -> [u8; 32] {
        self.operation_token_digest
    }

    /// Compares one opaque operation token without exposing the original.
    pub fn matches_operation_token(&self, token: &[u8]) -> bool {
        operation_token_digest(token) == self.operation_token_digest
    }
}

impl fmt::Debug for CatalogTransitionProof {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("CatalogTransitionProof")
            .field("region_id", &self.snapshot.region_id)
            .field("base_metadata_version", &self.base_metadata_version)
            .field("target_metadata_version", &self.target_metadata_version)
            .field("active_membership_version", &self.active_membership_version)
            .field(
                "prepared_membership_version",
                &self.prepared_membership_version,
            )
            .field("authority_generation", &self.snapshot.authority_generation)
            .field("operation_token_digest", &"<redacted>")
            .field("region_range", &"<validated>")
            .field("shard_range", &"<validated>")
            .field("capacity_evidence", &self.capacity_evidence)
            .finish()
    }
}

#[derive(Debug, Default)]
struct RegionLocalityGate {
    state: Mutex<RegionLocalityState>,
}

#[derive(Debug, Default)]
struct RegionLocalityState {
    active_transactions: usize,
    leader_transfer_in_progress: bool,
    retired: bool,
}

/// Keeps one local transaction inside the Region leadership interval pinned at
/// begin time.
///
/// Dropping the guard releases the Region for a later leader-transfer attempt.
/// A guard is process-local and must never be persisted or transferred.
#[must_use = "dropping the guard permits leader transfer"]
pub struct LocalTransactionRegionGuard {
    gate: Arc<RegionLocalityGate>,
}

impl Drop for LocalTransactionRegionGuard {
    fn drop(&mut self) {
        let mut state = self.gate.state.lock();
        state.active_transactions = state
            .active_transactions
            .checked_sub(1)
            .expect("local transaction Region guard count underflow");
    }
}

#[derive(Clone, Debug)]
struct TableGroupEntry {
    region_id: u64,
    mirror: Option<TableGroupMirror>,
    snapshot: Option<Arc<TableGroupSnapshot>>,
    phase: TableGroupPhase,
    quarantine_reason: Option<QuarantineReason>,
    capacity: Option<CapacitySample>,
    capacity_invalidated_at: Option<Instant>,
    locality_gate: Arc<RegionLocalityGate>,
}

impl TableGroupEntry {
    fn status(&self) -> TableGroupStatus {
        TableGroupStatus {
            phase: self.phase,
            mirror: self.mirror,
            quarantine_reason: self.quarantine_reason,
        }
    }
}

/// One concrete, memory-only registry for local Table Group consumers.
///
/// Writers validate and construct complete replacement entries before one map
/// insertion. Readers pin the map only long enough to clone one `Arc`.
#[derive(Clone, Default)]
pub struct TableGroupRegistry {
    entries: Arc<papaya::HashMap<u64, Arc<TableGroupEntry>>>,
    write_lock: Arc<Mutex<()>>,
    shutting_down: Arc<AtomicBool>,
}

impl TableGroupRegistry {
    /// Creates an empty running registry.
    pub fn new() -> Self {
        Self::default()
    }

    /// Returns a ready immutable snapshot without cloning its protobuf payload.
    pub fn snapshot(&self, region_id: u64) -> Result<Arc<TableGroupSnapshot>, RegistryError> {
        if self.shutting_down.load(Ordering::Acquire) {
            return Err(RegistryError::Shutdown);
        }
        let entry = self
            .entry(region_id)
            .ok_or(RegistryError::NotFound { region_id })?;
        if entry.phase != TableGroupPhase::Ready {
            return Err(RegistryError::NotReady {
                region_id,
                phase: entry.phase,
            });
        }
        entry.snapshot.clone().ok_or(RegistryError::NotReady {
            region_id,
            phase: entry.phase,
        })
    }

    /// Resolves one unsigned routing value through a complete validated
    /// authority and returns the exact Ready fragment snapshot.
    pub fn route_snapshot(
        &self,
        keyspace_id: u32,
        table_group_id: u64,
        routing_value: u64,
    ) -> Result<Arc<TableGroupSnapshot>, RegistryError> {
        if self.shutting_down.load(Ordering::Acquire) {
            return Err(RegistryError::Shutdown);
        }
        let guard = self.entries.pin();
        let authority = guard
            .iter()
            .filter(|(_, entry)| entry.phase == TableGroupPhase::Ready)
            .filter_map(|(_, entry)| entry.snapshot.as_ref())
            .find(|snapshot| {
                snapshot.keyspace_id == keyspace_id && snapshot.table_group_id == table_group_id
            })
            .cloned()
            .ok_or(RegistryError::RouteNotFound {
                keyspace_id,
                table_group_id,
                fragment_id: 0,
            })?;
        let fragment_id = authority.route_fragment(routing_value);
        let entry = guard
            .iter()
            .map(|(_, entry)| entry)
            .find(|entry| {
                entry
                    .mirror
                    .map(|mirror| {
                        mirror.keyspace_id == keyspace_id
                            && mirror.table_group_id == table_group_id
                            && mirror.fragment_id == fragment_id
                    })
                    .unwrap_or_else(|| {
                        entry.snapshot.as_ref().is_some_and(|snapshot| {
                            snapshot.keyspace_id == keyspace_id
                                && snapshot.table_group_id == table_group_id
                                && snapshot.fragment_id == fragment_id
                        })
                    })
            })
            .ok_or(RegistryError::RouteNotFound {
                keyspace_id,
                table_group_id,
                fragment_id,
            })?;
        if entry.phase != TableGroupPhase::Ready {
            return Err(RegistryError::NotReady {
                region_id: entry.region_id,
                phase: entry.phase,
            });
        }
        let snapshot = entry.snapshot.as_ref().ok_or(RegistryError::NotReady {
            region_id: entry.region_id,
            phase: entry.phase,
        })?;
        if snapshot.record != authority.record {
            return Err(RegistryError::Validation {
                region_id: entry.region_id,
                reason: QuarantineReason::InvalidAuthority,
            });
        }
        Ok(Arc::clone(snapshot))
    }

    /// Issues one immutable proof for a prepared membership transition.
    ///
    /// The query fails closed unless the durable mirror is exactly the pending
    /// operation base, the target authority and memberships are consecutive,
    /// all Region/Shard facts remain the validated snapshot facts, and one
    /// complete fresh capacity sample admits `delta`.
    pub fn catalog_transition_proof(
        &self,
        region_id: u64,
        delta: CapacityDelta,
    ) -> Result<CatalogTransitionProof, RegistryError> {
        self.catalog_transition_proof_at(region_id, delta, Instant::now())
    }

    /// Returns whether one Region currently has a consumable authority
    /// snapshot. Shutdown makes every entry unavailable without clearing it.
    pub fn is_ready(&self, region_id: u64) -> bool {
        !self.shutting_down.load(Ordering::Acquire)
            && self
                .entry(region_id)
                .is_some_and(|entry| entry.phase == TableGroupPhase::Ready)
    }

    /// Acquires the Region-local transaction side of the leader-transfer gate.
    ///
    /// Ready data transactions and update-pending catalog transitions share the
    /// same Region gate. The caller's required pin revalidation distinguishes
    /// the two phases and rejects a concurrent phase change.
    ///
    /// The caller must revalidate its immutable pin after this method returns.
    /// That closes the interval between building the pin and acquiring the
    /// gate if a Region entry was removed or leadership changed concurrently.
    pub fn acquire_local_transaction(
        &self,
        region_id: u64,
    ) -> Result<LocalTransactionRegionGuard, RegistryError> {
        if self.shutting_down.load(Ordering::Acquire) {
            return Err(RegistryError::Shutdown);
        }
        let entry = self
            .entry(region_id)
            .ok_or(RegistryError::NotFound { region_id })?;
        if !matches!(
            entry.phase,
            TableGroupPhase::Ready | TableGroupPhase::UpdatePending
        ) {
            return Err(RegistryError::NotReady {
                region_id,
                phase: entry.phase,
            });
        }
        let gate = Arc::clone(&entry.locality_gate);
        let mut state = gate.state.lock();
        if self.shutting_down.load(Ordering::Acquire) || state.retired {
            return Err(RegistryError::NotFound { region_id });
        }
        if state.leader_transfer_in_progress {
            return Err(RegistryError::LeaderTransferInProgress { region_id });
        }
        let current = self
            .entry(region_id)
            .ok_or(RegistryError::NotFound { region_id })?;
        if !Arc::ptr_eq(&current.locality_gate, &gate) {
            return Err(RegistryError::NotFound { region_id });
        }
        if !matches!(
            current.phase,
            TableGroupPhase::Ready | TableGroupPhase::UpdatePending
        ) {
            return Err(RegistryError::NotReady {
                region_id,
                phase: current.phase,
            });
        }
        state.active_transactions = state
            .active_transactions
            .checked_add(1)
            .ok_or(RegistryError::LocalTransactionGuardExhausted { region_id })?;
        drop(state);
        Ok(LocalTransactionRegionGuard { gate })
    }

    /// Starts the Region leader-transfer side of the locality gate.
    ///
    /// Ordinary Regions have no Registry entry and retain their existing
    /// transfer behavior. Repeated messages for one in-progress transfer are
    /// idempotently accepted.
    pub fn try_begin_leader_transfer(&self, region_id: u64) -> bool {
        let Some(entry) = self.entry(region_id) else {
            return true;
        };
        let mut state = entry.locality_gate.state.lock();
        if state.retired || state.active_transactions != 0 {
            return false;
        }
        state.leader_transfer_in_progress = true;
        true
    }

    /// Clears a completed or timed-out Region leader-transfer attempt.
    pub fn finish_leader_transfer(&self, region_id: u64) {
        if let Some(entry) = self.entry(region_id) {
            entry.locality_gate.state.lock().leader_transfer_in_progress = false;
        }
    }

    /// Prevents later consumers from acquiring ready snapshots during process
    /// shutdown while retaining mirror-backed split protection.
    pub fn shutdown(&self) {
        if !self.shutting_down.swap(true, Ordering::AcqRel) {
            record_table_group_registry_publication(
                TableGroupRegistryOperation::shutdown,
                TableGroupRegistryPhaseMetric::shutdown,
            );
        }
    }

    /// Returns bounded status for diagnostics and lifecycle classification.
    pub fn status(&self, region_id: u64) -> Option<TableGroupStatus> {
        self.entry(region_id).map(|entry| entry.status())
    }

    /// Validates a recovered durable mirror and publishes protected mirror-only
    /// state. An ordinary Region creates no registry entry.
    pub fn publish_recovered(
        &self,
        region: &Region,
        shard: &Shard,
    ) -> Result<Option<TableGroupStatus>, RegistryError> {
        let previous = self.status(region.get_id());
        let result = self.publish_recovered_with_facts(region, ShardFacts::from(shard));
        record_recovery_result(previous, &result);
        result
    }

    /// Loads and validates the live Shard before publishing restart or
    /// post-snapshot mirror-only state.
    pub fn publish_recovered_from_engine(
        &self,
        region: &Region,
        engine: &Engine,
    ) -> Result<Option<TableGroupStatus>, RegistryError> {
        let existing = self.entry(region.get_id());
        let previous = existing.as_ref().map(|entry| entry.status());
        if !region.has_table_group() && existing.is_none() {
            return Ok(None);
        }
        let Some(shard) = engine.get_shard(region.get_id()) else {
            let mirror = region
                .has_table_group()
                .then(|| TableGroupMirror::from_meta(region.get_table_group()))
                .or_else(|| existing.and_then(|entry| entry.mirror));
            let result = self.quarantine(region.get_id(), mirror, QuarantineReason::ShardMismatch);
            record_recovery_result(previous, &result);
            return result;
        };
        let result = self.publish_recovered_with_facts(region, ShardFacts::from(shard.as_ref()));
        record_recovery_result(previous, &result);
        result
    }

    /// Validates a recovered mirror against preprocessed Shard metadata.
    pub fn publish_recovered_from_meta(
        &self,
        region: &Region,
        shard: &ShardMeta,
    ) -> Result<Option<TableGroupStatus>, RegistryError> {
        let previous = self.status(region.get_id());
        let result = self.publish_recovered_with_facts(region, ShardFacts::from(shard));
        record_recovery_result(previous, &result);
        result
    }

    fn publish_recovered_with_facts(
        &self,
        region: &Region,
        shard: ShardFacts<'_>,
    ) -> Result<Option<TableGroupStatus>, RegistryError> {
        if !region.has_table_group() {
            let _write_guard = self.write_lock.lock();
            if let Some(existing) = self.entry(region.get_id()) {
                if existing.mirror.is_some() {
                    return self.quarantine_locked(
                        region.get_id(),
                        existing.mirror,
                        QuarantineReason::MirrorRemoved,
                    );
                }
                return Ok(Some(existing.status()));
            }
            return Ok(None);
        }

        let mirror = TableGroupMirror::from_meta(region.get_table_group());
        if let Err(reason) = validate_mirror(region, shard, mirror) {
            return self.quarantine(region.get_id(), Some(mirror), reason);
        }
        let _write_guard = self.write_lock.lock();
        if let Some(existing) = self.entry(region.get_id()) {
            if let Err(reason) = reconcile_mirror(&existing, mirror) {
                return self.quarantine_locked(region.get_id(), Some(mirror), reason);
            }
        }
        if let Some(alias) = self.find_identity_alias(
            region.get_id(),
            mirror.keyspace_id,
            mirror.table_group_id,
            mirror.fragment_id,
        ) {
            self.quarantine_existing_locked(&alias, QuarantineReason::IdentityMismatch);
            return self.quarantine_locked(
                region.get_id(),
                Some(mirror),
                QuarantineReason::IdentityMismatch,
            );
        }
        let entry = TableGroupEntry {
            region_id: region.get_id(),
            mirror: Some(mirror),
            snapshot: None,
            phase: TableGroupPhase::MirrorOnly,
            quarantine_reason: None,
            capacity: None,
            capacity_invalidated_at: None,
            locality_gate: self
                .entry(region.get_id())
                .map(|entry| Arc::clone(&entry.locality_gate))
                .unwrap_or_default(),
        };
        Ok(Some(self.replace(entry).status()))
    }

    /// Publishes a validated PD observation before proposal dispatch. A missing
    /// mirror becomes attach-pending; a newer snapshot becomes update-pending.
    pub fn observe_authority(
        &self,
        region: &Region,
        shard: &Shard,
        record: TableGroup,
    ) -> Result<TableGroupStatus, RegistryError> {
        let previous = self.status(region.get_id());
        let result =
            self.observe_authority_with_facts(region, ShardFacts::from(shard), record, false);
        record_registry_result(
            previous,
            TableGroupRegistryOperation::discovery,
            TableGroupQuarantineOrigin::discovery,
            &result,
        );
        result
    }

    /// Publishes an authority snapshot after its matching mirror was durably
    /// applied. The resulting entry is ready only when the authority is active.
    pub fn publish_applied(
        &self,
        region: &Region,
        shard: &Shard,
        record: TableGroup,
    ) -> Result<TableGroupStatus, RegistryError> {
        let previous = self.status(region.get_id());
        let result =
            self.observe_authority_with_facts(region, ShardFacts::from(shard), record, true);
        record_registry_result(
            previous,
            TableGroupRegistryOperation::apply,
            TableGroupQuarantineOrigin::apply,
            &result,
        );
        result
    }

    /// Publishes an applied snapshot using preprocessed Shard metadata.
    pub fn publish_applied_from_meta(
        &self,
        region: &Region,
        shard: &ShardMeta,
        record: TableGroup,
    ) -> Result<TableGroupStatus, RegistryError> {
        let previous = self.status(region.get_id());
        let result =
            self.observe_authority_with_facts(region, ShardFacts::from(shard), record, true);
        record_registry_result(
            previous,
            TableGroupRegistryOperation::apply,
            TableGroupQuarantineOrigin::apply,
            &result,
        );
        result
    }

    /// Rejects every split source when a durable mirror or discovered authority
    /// protects the Region. Ordinary Regions retain existing behavior.
    pub fn ensure_split_allowed(
        &self,
        region: &Region,
        source: SplitSource,
    ) -> Result<(), RegistryError> {
        ensure_mirrored_region_split_allowed(region, source)?;
        let Some(entry) = self.entry(region.get_id()) else {
            return Ok(());
        };
        let reason = SplitRejectionReason::SplitRejectionReasonPolicyForbidsSplit;
        record_table_group_split_rejection(source, reason);
        Err(RegistryError::SplitForbidden {
            region_id: entry.region_id,
            split_source: source,
            reason,
        })
    }

    /// Replaces the latest complete capacity observation without mutating the
    /// immutable authority snapshot. An older observation is ignored so an
    /// out-of-order producer callback cannot roll freshness backward.
    ///
    /// Returns `true` when the observation was installed and `false` when it
    /// was older than the currently installed observation.
    pub fn observe_capacity(
        &self,
        region_id: u64,
        sample: CapacitySample,
    ) -> Result<bool, RegistryError> {
        let _write_guard = self.write_lock.lock();
        let entry = self
            .entry(region_id)
            .ok_or(RegistryError::NotFound { region_id })?;
        if entry.phase == TableGroupPhase::Quarantined {
            return Err(RegistryError::NotReady {
                region_id,
                phase: entry.phase,
            });
        }
        if entry
            .capacity_invalidated_at
            .is_some_and(|invalidated_at| sample.observed_at <= invalidated_at)
            || entry
                .capacity
                .as_ref()
                .is_some_and(|current| sample.observed_at < current.observed_at)
        {
            return Ok(false);
        }
        let mut replacement = (*entry).clone();
        replacement.capacity = Some(sample);
        replacement.capacity_invalidated_at = None;
        self.replace(replacement);
        Ok(true)
    }

    /// Clears only the volatile capacity observation.
    ///
    /// Authority, mirror, readiness, quarantine, and split-protection state
    /// remain unchanged. Missing Regions and already-empty entries are
    /// idempotent from an admission perspective. Every call advances a
    /// monotonic fence so an older in-flight producer callback cannot restore
    /// capacity after leadership or input validity was lost. The return value
    /// reports whether a sample was actually removed.
    pub fn invalidate_capacity(&self, region_id: u64) -> bool {
        self.invalidate_capacity_at(region_id, Instant::now())
    }

    fn invalidate_capacity_at(&self, region_id: u64, invalidated_at: Instant) -> bool {
        let _write_guard = self.write_lock.lock();
        let Some(entry) = self.entry(region_id) else {
            return false;
        };
        let removed = entry.capacity.is_some();
        let mut invalidation_fence = invalidated_at;
        if let Some(current) = entry.capacity.as_ref() {
            invalidation_fence = invalidation_fence.max(current.observed_at);
        }
        if let Some(current) = entry.capacity_invalidated_at {
            invalidation_fence = invalidation_fence.max(current);
        }
        let mut replacement = (*entry).clone();
        replacement.capacity = None;
        replacement.capacity_invalidated_at = Some(invalidation_fence);
        self.replace(replacement);
        removed
    }

    /// Returns bounded freshness evidence for the current observation.
    pub fn capacity_diagnostics(&self, region_id: u64) -> Option<CapacityDiagnostics> {
        self.capacity_diagnostics_at(region_id, Instant::now())
    }

    /// Returns all six bounded values and freshness for Gate F1 diagnostics.
    pub fn capacity_evidence(&self, region_id: u64) -> Option<CapacityEvidence> {
        self.capacity_evidence_at(region_id, Instant::now())
    }

    /// Projects growth with saturating arithmetic across all six dimensions.
    pub fn admit_growth(
        &self,
        region_id: u64,
        delta: CapacityDelta,
    ) -> Result<AdmissionDecision, RegistryError> {
        self.admit_growth_at(region_id, delta, Instant::now())
    }

    /// Removes volatile state after the existing durable peer-destroy flow.
    pub fn remove_region(&self, region_id: u64) {
        let removed = {
            let _write_guard = self.write_lock.lock();
            if let Some(entry) = self.entry(region_id) {
                entry.locality_gate.state.lock().retired = true;
            }
            self.entries.pin().remove(&region_id).is_some()
        };
        if removed {
            record_table_group_registry_publication(
                TableGroupRegistryOperation::remove,
                TableGroupRegistryPhaseMetric::removed,
            );
        }
    }

    /// Marks a durably mirrored Region unavailable after a post-apply runtime
    /// inconsistency. The mirror remains protected until operator repair.
    pub fn quarantine_applied_region(
        &self,
        region: &Region,
        reason: QuarantineReason,
    ) -> TableGroupStatus {
        self.quarantine_region(
            region,
            reason,
            TableGroupRegistryOperation::apply,
            TableGroupQuarantineOrigin::apply,
        )
    }

    /// Marks a Region unavailable after an authoritative discovery failure.
    pub(crate) fn quarantine_discovered_region(
        &self,
        region: &Region,
        reason: QuarantineReason,
    ) -> TableGroupStatus {
        self.quarantine_region(
            region,
            reason,
            TableGroupRegistryOperation::discovery,
            TableGroupQuarantineOrigin::discovery,
        )
    }

    fn quarantine_region(
        &self,
        region: &Region,
        reason: QuarantineReason,
        operation: TableGroupRegistryOperation,
        origin: TableGroupQuarantineOrigin,
    ) -> TableGroupStatus {
        let previous = self.status(region.get_id());
        let status = {
            let _write_guard = self.write_lock.lock();
            let existing = self.entry(region.get_id());
            let mirror = region
                .has_table_group()
                .then(|| TableGroupMirror::from_meta(region.get_table_group()))
                .or_else(|| existing.as_ref().and_then(|entry| entry.mirror));
            self.replace(TableGroupEntry {
                region_id: region.get_id(),
                mirror,
                snapshot: existing.as_ref().and_then(|entry| entry.snapshot.clone()),
                phase: TableGroupPhase::Quarantined,
                quarantine_reason: Some(reason),
                capacity: existing.as_ref().and_then(|entry| entry.capacity.clone()),
                capacity_invalidated_at: existing
                    .as_ref()
                    .and_then(|entry| entry.capacity_invalidated_at),
                locality_gate: existing
                    .as_ref()
                    .map(|entry| Arc::clone(&entry.locality_gate))
                    .unwrap_or_default(),
            })
            .status()
        };
        record_table_group_registry_publication(
            operation,
            TableGroupRegistryPhaseMetric::quarantined,
        );
        if is_new_quarantine(previous, reason) {
            record_table_group_quarantine(origin, quarantine_reason_metric(reason));
        }
        status
    }

    fn admit_growth_at(
        &self,
        region_id: u64,
        delta: CapacityDelta,
        now: Instant,
    ) -> Result<AdmissionDecision, RegistryError> {
        let result = (|| {
            let entry = self
                .entry(region_id)
                .ok_or(RegistryError::NotFound { region_id })?;
            if entry.phase != TableGroupPhase::Ready {
                return Err(RegistryError::NotReady {
                    region_id,
                    phase: entry.phase,
                });
            }
            let snapshot = entry.snapshot.as_ref().ok_or(RegistryError::NotReady {
                region_id,
                phase: entry.phase,
            })?;
            Ok(project_capacity(
                snapshot,
                entry.capacity.as_ref(),
                delta,
                now,
            ))
        })();
        if let Ok(decision) = &result {
            record_capacity_decision(decision);
        }
        result
    }

    fn capacity_diagnostics_at(&self, region_id: u64, now: Instant) -> Option<CapacityDiagnostics> {
        let entry = self.entry(region_id)?;
        let Some(sample) = entry.capacity.as_ref() else {
            return Some(CapacityDiagnostics {
                state: CapacityObservationState::Missing,
                age: None,
                max_age: None,
            });
        };
        Some(CapacityDiagnostics {
            state: if sample.is_fresh_at(now) {
                CapacityObservationState::Fresh
            } else {
                CapacityObservationState::Stale
            },
            age: Some(sample.age_at(now)),
            max_age: Some(sample.max_age),
        })
    }

    fn capacity_evidence_at(&self, region_id: u64, now: Instant) -> Option<CapacityEvidence> {
        let entry = self.entry(region_id)?;
        capacity_evidence(&entry, now)
    }

    fn catalog_transition_proof_at(
        &self,
        region_id: u64,
        delta: CapacityDelta,
        now: Instant,
    ) -> Result<CatalogTransitionProof, RegistryError> {
        if self.shutting_down.load(Ordering::Acquire) {
            return Err(RegistryError::Shutdown);
        }
        let entry = self
            .entry(region_id)
            .ok_or(RegistryError::NotFound { region_id })?;
        if entry.phase != TableGroupPhase::UpdatePending {
            return Err(RegistryError::NotReady {
                region_id,
                phase: entry.phase,
            });
        }
        let mirror = entry.mirror.ok_or(RegistryError::Validation {
            region_id,
            reason: QuarantineReason::MalformedMirror,
        })?;
        let snapshot = entry.snapshot.clone().ok_or(RegistryError::NotReady {
            region_id,
            phase: entry.phase,
        })?;
        validate_catalog_transition(mirror, &snapshot)
            .map_err(|reason| RegistryError::Validation { region_id, reason })?;

        let decision = project_capacity(&snapshot, entry.capacity.as_ref(), delta, now);
        record_capacity_decision(&decision);
        if decision != AdmissionDecision::Admit {
            return Err(RegistryError::CatalogTransitionCapacity {
                region_id,
                decision: catalog_transition_capacity_decision(&decision),
            });
        }
        let evidence =
            capacity_evidence(&entry, now).ok_or(RegistryError::CatalogTransitionCapacity {
                region_id,
                decision: CatalogTransitionCapacityDecision::Unknown,
            })?;
        if evidence.state != CapacityObservationState::Fresh {
            return Err(RegistryError::CatalogTransitionCapacity {
                region_id,
                decision: CatalogTransitionCapacityDecision::Unknown,
            });
        }

        let record = &snapshot.record;
        let operation = record.get_pending_operation();
        let operation_token_digest = operation_token_digest(operation.get_token());
        let base_metadata_version = operation.get_base_metadata_version();
        let target_metadata_version = operation.get_target_metadata_version();
        let active_membership_version = record.get_active_membership().get_version();
        let prepared_membership_version = record.get_prepared_membership().get_version();
        Ok(CatalogTransitionProof {
            snapshot,
            mirror,
            operation_token_digest,
            base_metadata_version,
            target_metadata_version,
            active_membership_version,
            prepared_membership_version,
            capacity_delta: delta,
            capacity_evidence: evidence,
            admission_decision: decision,
        })
    }

    fn observe_authority_with_facts(
        &self,
        region: &Region,
        shard: ShardFacts<'_>,
        record: TableGroup,
        require_applied: bool,
    ) -> Result<TableGroupStatus, RegistryError> {
        let region_id = region.get_id();
        let mut snapshot = match validate_authority(region, shard, record) {
            Ok(snapshot) => snapshot,
            Err(reason) => {
                let mirror = region
                    .has_table_group()
                    .then(|| TableGroupMirror::from_meta(region.get_table_group()));
                return self.quarantine(region_id, mirror, reason);
            }
        };
        let observed_mirror = region
            .has_table_group()
            .then(|| TableGroupMirror::from_meta(region.get_table_group()));
        if let Some(mirror) = observed_mirror {
            if let Err(reason) = validate_mirror(region, shard, mirror) {
                return self.quarantine(region_id, Some(mirror), reason);
            }
            if let Err(reason) = validate_mirror_identity(
                mirror,
                snapshot.keyspace_id,
                snapshot.table_group_id,
                snapshot.fragment_id,
            ) {
                return self.quarantine(region_id, Some(mirror), reason);
            }
            if require_applied && mirror.applied_metadata_version != snapshot.metadata_version {
                let reason = if snapshot.metadata_version < mirror.applied_metadata_version {
                    QuarantineReason::StaleMetadataVersion
                } else {
                    QuarantineReason::ConflictingMetadataVersion
                };
                return self.quarantine(region_id, Some(mirror), reason);
            }
        } else if require_applied {
            return self.quarantine(region_id, None, QuarantineReason::MalformedMirror);
        }

        let _write_guard = self.write_lock.lock();
        let existing = self.entry(region_id);
        if let Some(existing) = existing.as_ref() {
            if existing.phase == TableGroupPhase::Quarantined
                && !existing
                    .quarantine_reason
                    .is_some_and(QuarantineReason::is_refresh_recoverable)
            {
                return Err(RegistryError::Validation {
                    region_id,
                    reason: existing
                        .quarantine_reason
                        .unwrap_or(QuarantineReason::InvalidAuthority),
                });
            }
            if let Err(reason) = reconcile_snapshot(existing, &snapshot) {
                return self.quarantine_locked(
                    region_id,
                    observed_mirror.or(existing.mirror),
                    reason,
                );
            }
        }
        // An authority lookup can finish after its heartbeat's Region context
        // has been superseded by apply. Discovery must not let that stale
        // context roll the Registry's already-published durable mirror back.
        let mirror = if require_applied {
            observed_mirror
        } else {
            match (
                existing.as_ref().and_then(|entry| entry.mirror),
                observed_mirror,
            ) {
                (Some(current), None) => Some(current),
                (Some(current), Some(observed))
                    if observed.applied_metadata_version < current.applied_metadata_version =>
                {
                    Some(current)
                }
                (_, observed) => observed,
            }
        };
        if let Some(alias) = self.find_identity_alias(
            region_id,
            snapshot.keyspace_id,
            snapshot.table_group_id,
            snapshot.fragment_id,
        ) {
            self.quarantine_existing_locked(&alias, QuarantineReason::IdentityMismatch);
            return self.quarantine_locked(region_id, mirror, QuarantineReason::IdentityMismatch);
        }

        let phase = match mirror {
            None => TableGroupPhase::AttachPending,
            Some(mirror) if snapshot.metadata_version < mirror.applied_metadata_version => {
                return self.quarantine_locked(
                    region_id,
                    Some(mirror),
                    QuarantineReason::StaleMetadataVersion,
                );
            }
            Some(mirror) if snapshot.metadata_version > mirror.applied_metadata_version => {
                TableGroupPhase::UpdatePending
            }
            Some(_) if snapshot.state == TableGroupState::TableGroupStateActive => {
                TableGroupPhase::Ready
            }
            Some(_) => TableGroupPhase::MirrorOnly,
        };
        if let Some(existing) = existing.as_ref() {
            if existing.mirror == mirror
                && existing.phase == phase
                && existing
                    .snapshot
                    .as_ref()
                    .is_some_and(|current| current.record == snapshot.record)
            {
                return Ok(existing.status());
            }
        }
        snapshot.authority_generation = match existing
            .as_ref()
            .and_then(|entry| entry.snapshot.as_ref())
            .map_or(Some(1), |current| {
                current.authority_generation.checked_add(1)
            }) {
            Some(generation) => generation,
            None => {
                return self.quarantine_locked(
                    region_id,
                    mirror,
                    QuarantineReason::InvalidAuthority,
                );
            }
        };
        let capacity = existing.as_ref().and_then(|entry| entry.capacity.clone());
        let capacity_invalidated_at = existing
            .as_ref()
            .and_then(|entry| entry.capacity_invalidated_at);
        let entry = TableGroupEntry {
            region_id,
            mirror,
            snapshot: Some(Arc::new(snapshot)),
            phase,
            quarantine_reason: None,
            capacity,
            capacity_invalidated_at,
            locality_gate: existing
                .as_ref()
                .map(|entry| Arc::clone(&entry.locality_gate))
                .unwrap_or_default(),
        };
        Ok(self.replace(entry).status())
    }

    fn entry(&self, region_id: u64) -> Option<Arc<TableGroupEntry>> {
        self.entries.pin().get(&region_id).cloned()
    }

    fn replace(&self, entry: TableGroupEntry) -> Arc<TableGroupEntry> {
        let region_id = entry.region_id;
        let entry = Arc::new(entry);
        self.entries.pin().insert(region_id, entry.clone());
        entry
    }

    fn quarantine<T>(
        &self,
        region_id: u64,
        mirror: Option<TableGroupMirror>,
        reason: QuarantineReason,
    ) -> Result<T, RegistryError> {
        let _write_guard = self.write_lock.lock();
        self.quarantine_locked(region_id, mirror, reason)
    }

    fn quarantine_locked<T>(
        &self,
        region_id: u64,
        mirror: Option<TableGroupMirror>,
        reason: QuarantineReason,
    ) -> Result<T, RegistryError> {
        let existing = self.entry(region_id);
        self.replace(TableGroupEntry {
            region_id,
            mirror: existing.as_ref().and_then(|entry| entry.mirror).or(mirror),
            snapshot: existing.as_ref().and_then(|entry| entry.snapshot.clone()),
            phase: TableGroupPhase::Quarantined,
            quarantine_reason: Some(reason),
            capacity: existing.as_ref().and_then(|entry| entry.capacity.clone()),
            capacity_invalidated_at: existing
                .as_ref()
                .and_then(|entry| entry.capacity_invalidated_at),
            locality_gate: existing
                .as_ref()
                .map(|entry| Arc::clone(&entry.locality_gate))
                .unwrap_or_default(),
        });
        Err(RegistryError::Validation { region_id, reason })
    }

    fn quarantine_existing_locked(&self, entry: &TableGroupEntry, reason: QuarantineReason) {
        self.replace(TableGroupEntry {
            region_id: entry.region_id,
            mirror: entry.mirror,
            snapshot: entry.snapshot.clone(),
            phase: TableGroupPhase::Quarantined,
            quarantine_reason: Some(reason),
            capacity: entry.capacity.clone(),
            capacity_invalidated_at: entry.capacity_invalidated_at,
            locality_gate: Arc::clone(&entry.locality_gate),
        });
    }

    fn find_identity_alias(
        &self,
        region_id: u64,
        keyspace_id: u32,
        table_group_id: u64,
        fragment_id: u32,
    ) -> Option<Arc<TableGroupEntry>> {
        self.entries.pin().iter().find_map(|(candidate_id, entry)| {
            if *candidate_id == region_id {
                return None;
            }
            let identity = entry
                .mirror
                .map(|mirror| {
                    (
                        mirror.keyspace_id,
                        mirror.table_group_id,
                        mirror.fragment_id,
                    )
                })
                .or_else(|| {
                    entry.snapshot.as_ref().map(|snapshot| {
                        (
                            snapshot.keyspace_id,
                            snapshot.table_group_id,
                            snapshot.fragment_id,
                        )
                    })
                });
            (identity == Some((keyspace_id, table_group_id, fragment_id))).then(|| entry.clone())
        })
    }
}

fn record_recovery_result(
    previous: Option<TableGroupStatus>,
    result: &Result<Option<TableGroupStatus>, RegistryError>,
) {
    match result {
        Ok(Some(status)) => record_table_group_registry_publication(
            TableGroupRegistryOperation::recovery,
            registry_phase_metric(status.phase),
        ),
        Ok(None) => {}
        Err(RegistryError::Validation { reason, .. }) => {
            record_table_group_registry_publication(
                TableGroupRegistryOperation::recovery,
                TableGroupRegistryPhaseMetric::quarantined,
            );
            if is_new_quarantine(previous, *reason) {
                record_table_group_quarantine(
                    TableGroupQuarantineOrigin::recovery,
                    quarantine_reason_metric(*reason),
                );
            }
        }
        Err(_) => {}
    }
}

fn record_registry_result(
    previous: Option<TableGroupStatus>,
    operation: TableGroupRegistryOperation,
    quarantine_origin: TableGroupQuarantineOrigin,
    result: &Result<TableGroupStatus, RegistryError>,
) {
    match result {
        Ok(status) => {
            record_table_group_registry_publication(operation, registry_phase_metric(status.phase));
        }
        Err(RegistryError::Validation { reason, .. }) => {
            record_table_group_registry_publication(
                operation,
                TableGroupRegistryPhaseMetric::quarantined,
            );
            if is_new_quarantine(previous, *reason) {
                record_table_group_quarantine(quarantine_origin, quarantine_reason_metric(*reason));
            }
        }
        Err(_) => {}
    }
}

fn is_new_quarantine(previous: Option<TableGroupStatus>, reason: QuarantineReason) -> bool {
    previous.is_none_or(|status| {
        status.phase != TableGroupPhase::Quarantined || status.quarantine_reason != Some(reason)
    })
}

fn registry_phase_metric(phase: TableGroupPhase) -> TableGroupRegistryPhaseMetric {
    match phase {
        TableGroupPhase::AttachPending => TableGroupRegistryPhaseMetric::attach_pending,
        TableGroupPhase::MirrorOnly => TableGroupRegistryPhaseMetric::mirror_only,
        TableGroupPhase::UpdatePending => TableGroupRegistryPhaseMetric::update_pending,
        TableGroupPhase::Ready => TableGroupRegistryPhaseMetric::ready,
        TableGroupPhase::Quarantined => TableGroupRegistryPhaseMetric::quarantined,
    }
}

fn quarantine_reason_metric(reason: QuarantineReason) -> TableGroupQuarantineReasonMetric {
    match reason {
        QuarantineReason::MalformedMirror => TableGroupQuarantineReasonMetric::malformed_mirror,
        QuarantineReason::AuthorityMissing => TableGroupQuarantineReasonMetric::authority_missing,
        QuarantineReason::InvalidAuthority => TableGroupQuarantineReasonMetric::invalid_authority,
        QuarantineReason::IdentityMismatch => TableGroupQuarantineReasonMetric::identity_mismatch,
        QuarantineReason::RegionMismatch => TableGroupQuarantineReasonMetric::region_mismatch,
        QuarantineReason::FragmentMismatch => TableGroupQuarantineReasonMetric::fragment_mismatch,
        QuarantineReason::EpochMismatch => TableGroupQuarantineReasonMetric::epoch_mismatch,
        QuarantineReason::PeerConfigurationMismatch => {
            TableGroupQuarantineReasonMetric::peer_configuration_mismatch
        }
        QuarantineReason::ShardMismatch => TableGroupQuarantineReasonMetric::shard_mismatch,
        QuarantineReason::RangeMismatch => TableGroupQuarantineReasonMetric::range_mismatch,
        QuarantineReason::StaleMetadataVersion => {
            TableGroupQuarantineReasonMetric::stale_metadata_version
        }
        QuarantineReason::StaleStatusVersion => {
            TableGroupQuarantineReasonMetric::stale_status_version
        }
        QuarantineReason::ConflictingMetadataVersion => {
            TableGroupQuarantineReasonMetric::conflicting_metadata_version
        }
        QuarantineReason::ConflictingStatusVersion => {
            TableGroupQuarantineReasonMetric::conflicting_status_version
        }
        QuarantineReason::MirrorRemoved => TableGroupQuarantineReasonMetric::mirror_removed,
    }
}

fn record_capacity_decision(decision: &AdmissionDecision) {
    match decision {
        AdmissionDecision::Admit => {
            record_table_group_capacity_decision(TableGroupCapacityDecisionMetric::admit, &[]);
        }
        AdmissionDecision::Throttle { dimensions } => record_table_group_capacity_decision(
            TableGroupCapacityDecisionMetric::throttle,
            dimensions,
        ),
        AdmissionDecision::Reject { dimensions } => record_table_group_capacity_decision(
            TableGroupCapacityDecisionMetric::reject,
            dimensions,
        ),
        AdmissionDecision::Unknown { dimensions } => record_table_group_capacity_decision(
            TableGroupCapacityDecisionMetric::unknown,
            dimensions,
        ),
    }
}

/// Rejects a split using only the durable Region mirror. Committed preprocess
/// and apply paths use this guard without depending on volatile registry state.
pub(crate) fn ensure_mirrored_region_split_allowed(
    region: &Region,
    source: SplitSource,
) -> Result<(), RegistryError> {
    if region.has_table_group() {
        let reason = SplitRejectionReason::SplitRejectionReasonPolicyForbidsSplit;
        record_table_group_split_rejection(source, reason);
        return Err(RegistryError::SplitForbidden {
            region_id: region.get_id(),
            split_source: source,
            reason,
        });
    }
    Ok(())
}

/// Validates a committed Table Group snapshot and prepares its only durable CSE
/// observation. This function does not publish registry state or write storage.
pub(crate) fn prepare_table_group_update(
    region: &Region,
    shard_meta: &ShardMeta,
    live_shard: Option<&Shard>,
    record: TableGroup,
) -> Result<PreparedTableGroupUpdate, RegistryError> {
    prepare_table_group_update_with_facts(
        region,
        ShardFacts::from(shard_meta),
        live_shard.map(ShardFacts::from),
        record,
    )
}

/// Replays one preprocessed update without consulting mutable engine state.
/// Live Shard validation happens before persistence and again at publication.
pub(crate) fn prepare_table_group_update_for_apply(
    region: &Region,
    record: TableGroup,
) -> Result<PreparedTableGroupUpdate, RegistryError> {
    let keyspace_id = record.get_identity().get_keyspace_id();
    let start_key = decode_region_bound(region.get_start_key(), false).map_err(|reason| {
        RegistryError::Validation {
            region_id: region.get_id(),
            reason,
        }
    })?;
    let end_key = decode_region_bound(region.get_end_key(), true).map_err(|reason| {
        RegistryError::Validation {
            region_id: region.get_id(),
            reason,
        }
    })?;
    let shard = ShardFacts {
        id: region.get_id(),
        version: region.get_region_epoch().get_version(),
        keyspace_id,
        start_key: &start_key,
        end_key: &end_key,
    };
    prepare_table_group_update_with_facts(region, shard, None, record)
}

fn prepare_table_group_update_with_facts(
    region: &Region,
    shard: ShardFacts<'_>,
    live_shard: Option<ShardFacts<'_>>,
    record: TableGroup,
) -> Result<PreparedTableGroupUpdate, RegistryError> {
    let region_id = region.get_id();
    let snapshot = validate_authority(region, shard, record)
        .map_err(|reason| RegistryError::Validation { region_id, reason })?;
    if let Some(live_shard) = live_shard {
        validate_region_and_shard(region, live_shard, snapshot.keyspace_id)
            .map_err(|reason| RegistryError::Validation { region_id, reason })?;
    }

    let next_mirror = TableGroupMirror {
        keyspace_id: snapshot.keyspace_id,
        table_group_id: snapshot.table_group_id,
        applied_metadata_version: snapshot.metadata_version,
        fragment_id: snapshot.fragment_id,
    };
    let kind = if region.has_table_group() {
        let current = TableGroupMirror::from_meta(region.get_table_group());
        validate_mirror(region, shard, current)
            .map_err(|reason| RegistryError::Validation { region_id, reason })?;
        if let Err(reason) = validate_mirror_identity(
            current,
            next_mirror.keyspace_id,
            next_mirror.table_group_id,
            next_mirror.fragment_id,
        ) {
            return Err(RegistryError::Validation { region_id, reason });
        }
        match next_mirror
            .applied_metadata_version
            .cmp(&current.applied_metadata_version)
        {
            std::cmp::Ordering::Less => {
                return Err(RegistryError::Validation {
                    region_id,
                    reason: QuarantineReason::StaleMetadataVersion,
                });
            }
            std::cmp::Ordering::Equal => TableGroupUpdateKind::Replay,
            std::cmp::Ordering::Greater => TableGroupUpdateKind::Update,
        }
    } else {
        TableGroupUpdateKind::Attach
    };

    let mut next_region = region.clone();
    if kind != TableGroupUpdateKind::Replay {
        let mut mirror = TableGroupRegionMeta::default();
        mirror.set_keyspace_id(next_mirror.keyspace_id);
        mirror.set_table_group_id(next_mirror.table_group_id);
        mirror.set_applied_metadata_version(next_mirror.applied_metadata_version);
        mirror.set_fragment_id(next_mirror.fragment_id);
        next_region.set_table_group(mirror);
    }
    Ok(PreparedTableGroupUpdate { next_region, kind })
}

#[derive(Clone, Copy)]
struct ShardFacts<'a> {
    id: u64,
    version: u64,
    keyspace_id: u32,
    start_key: &'a [u8],
    end_key: &'a [u8],
}

impl<'a> From<&'a Shard> for ShardFacts<'a> {
    fn from(shard: &'a Shard) -> Self {
        Self {
            id: shard.id,
            version: shard.ver,
            keyspace_id: shard.range.keyspace_id,
            start_key: &shard.range.outer_start,
            end_key: &shard.range.outer_end,
        }
    }
}

impl<'a> From<&'a ShardMeta> for ShardFacts<'a> {
    fn from(shard: &'a ShardMeta) -> Self {
        Self {
            id: shard.id,
            version: shard.ver,
            keyspace_id: shard.range.keyspace_id,
            start_key: &shard.range.outer_start,
            end_key: &shard.range.outer_end,
        }
    }
}

#[derive(Clone, Copy)]
struct FragmentBindingFacts<'a> {
    fragment_id: u32,
    fragment_count: u32,
    key_layout: TableGroupKeyLayout,
    binding: &'a TableGroupRegionBinding,
}

fn validate_fragment_layout(record: &TableGroup) -> Result<(), QuarantineReason> {
    if !record.has_partitioning() {
        if !record.has_region_binding() || !record.get_fragment_bindings().is_empty() {
            return Err(QuarantineReason::InvalidAuthority);
        }
        return validate_region_binding(record.get_region_binding(), record.get_metadata_version());
    }
    if record.has_region_binding() {
        return Err(QuarantineReason::InvalidAuthority);
    }
    let partitioning = record.get_partitioning();
    let fragment_count = partitioning.get_partition_count();
    if fragment_count == 0
        || fragment_count as usize > MAX_TABLE_GROUP_FRAGMENTS
        || record.get_fragment_bindings().len() != fragment_count as usize
    {
        return Err(QuarantineReason::InvalidAuthority);
    }
    match partitioning.get_method() {
        TableGroupPartitionMethod::TableGroupPartitionMethodSingle
            if fragment_count == 1
                && partitioning.get_hash_algorithm()
                    == TableGroupHashAlgorithm::TableGroupHashAlgorithmUnspecified => {}
        TableGroupPartitionMethod::TableGroupPartitionMethodHash
            if fragment_count >= 2
                && partitioning.get_hash_algorithm()
                    == TableGroupHashAlgorithm::TableGroupHashAlgorithmModuloU64V1 => {}
        _ => return Err(QuarantineReason::InvalidAuthority),
    }

    let mut region_ids = HashSet::with_capacity(fragment_count as usize);
    let mut shard_ids = HashSet::with_capacity(fragment_count as usize);
    for (index, fragment) in record.get_fragment_bindings().iter().enumerate() {
        if fragment.get_fragment_id() != index as u32 || !fragment.has_region_binding() {
            return Err(QuarantineReason::InvalidAuthority);
        }
        let binding = fragment.get_region_binding();
        validate_region_binding(binding, record.get_metadata_version())?;
        if !region_ids.insert(binding.get_region_id()) || !shard_ids.insert(binding.get_shard_id())
        {
            return Err(QuarantineReason::InvalidAuthority);
        }
    }
    Ok(())
}

fn validate_region_binding(
    binding: &TableGroupRegionBinding,
    metadata_version: u64,
) -> Result<(), QuarantineReason> {
    if binding.get_region_id() == 0
        || binding.get_shard_id() == 0
        || !binding.has_region_epoch()
        || binding.get_region_epoch().get_version() == 0
        || binding.get_region_epoch().get_conf_ver() == 0
        || binding.get_applied_metadata_version() > metadata_version
    {
        return Err(QuarantineReason::InvalidAuthority);
    }
    Ok(())
}

fn fragment_binding_for_region<'a>(
    record: &'a TableGroup,
    region_id: u64,
) -> Option<FragmentBindingFacts<'a>> {
    if !record.has_partitioning() {
        let binding = record.get_region_binding();
        return (binding.get_region_id() == region_id).then_some(FragmentBindingFacts {
            fragment_id: 0,
            fragment_count: 1,
            key_layout: TableGroupKeyLayout::Legacy,
            binding,
        });
    }
    let fragment_count = record.get_partitioning().get_partition_count();
    record.get_fragment_bindings().iter().find_map(|fragment| {
        let binding = fragment.get_region_binding();
        (binding.get_region_id() == region_id).then_some(FragmentBindingFacts {
            fragment_id: fragment.get_fragment_id(),
            fragment_count,
            key_layout: TableGroupKeyLayout::Fragmented {
                fragment_id: fragment.get_fragment_id(),
            },
            binding,
        })
    })
}

fn fragment_binding(record: &TableGroup, fragment_id: u32) -> Option<FragmentBindingFacts<'_>> {
    if !record.has_partitioning() {
        return (fragment_id == 0).then_some(FragmentBindingFacts {
            fragment_id: 0,
            fragment_count: 1,
            key_layout: TableGroupKeyLayout::Legacy,
            binding: record.get_region_binding(),
        });
    }
    let fragment_count = record.get_partitioning().get_partition_count();
    record
        .get_fragment_bindings()
        .get(fragment_id as usize)
        .filter(|fragment| fragment.get_fragment_id() == fragment_id)
        .map(|fragment| FragmentBindingFacts {
            fragment_id,
            fragment_count,
            key_layout: TableGroupKeyLayout::Fragmented { fragment_id },
            binding: fragment.get_region_binding(),
        })
}

fn validate_fragment_region_range(
    region: &Region,
    shard: ShardFacts<'_>,
    keyspace_id: u32,
    table_group_id: u64,
    local: FragmentBindingFacts<'_>,
) -> Result<(), QuarantineReason> {
    let keyspace = match local.key_layout {
        TableGroupKeyLayout::Legacy => TableGroupKeyspace::legacy(keyspace_id, table_group_id),
        TableGroupKeyLayout::Fragmented { fragment_id } => {
            TableGroupKeyspace::fragmented(keyspace_id, table_group_id, fragment_id)
        }
    }
    .map_err(|_| QuarantineReason::InvalidAuthority)?;
    let expected = keyspace
        .fragment_region_range(local.fragment_count)
        .map_err(|_| QuarantineReason::InvalidAuthority)?;
    let region_start = decode_region_bound(region.get_start_key(), false)?;
    let region_end = decode_region_bound(region.get_end_key(), true)?;
    if region_start != expected.0
        || region_end != expected.1
        || shard.start_key != expected.0.as_slice()
        || shard.end_key != expected.1.as_slice()
    {
        return Err(QuarantineReason::RangeMismatch);
    }
    Ok(())
}

fn validate_mirror(
    region: &Region,
    shard: ShardFacts<'_>,
    mirror: TableGroupMirror,
) -> Result<(), QuarantineReason> {
    if mirror.table_group_id == 0
        || mirror.applied_metadata_version == 0
        || mirror.fragment_id as usize >= MAX_TABLE_GROUP_FRAGMENTS
    {
        return Err(QuarantineReason::MalformedMirror);
    }
    validate_region_and_shard(region, shard, mirror.keyspace_id)
}

fn validate_authority(
    region: &Region,
    shard: ShardFacts<'_>,
    record: TableGroup,
) -> Result<TableGroupSnapshot, QuarantineReason> {
    validate_authority_contents(&record)?;
    let identity = record.get_identity();
    let local = fragment_binding_for_region(&record, region.get_id())
        .ok_or(QuarantineReason::RegionMismatch)?;
    let binding = local.binding;
    if binding.get_shard_id() != region.get_id() {
        return Err(QuarantineReason::ShardMismatch);
    }
    if record.has_partitioning()
        && record.get_fragment_bindings().iter().any(|fragment| {
            fragment.get_region_binding().get_region_id()
                != fragment.get_region_binding().get_shard_id()
        })
    {
        return Err(QuarantineReason::InvalidAuthority);
    }
    let binding_epoch = binding.get_region_epoch();
    let region_epoch = region.get_region_epoch();
    if binding_epoch.get_version() != region_epoch.get_version() {
        return Err(QuarantineReason::EpochMismatch);
    }
    if binding_epoch.get_conf_ver() != region_epoch.get_conf_ver() {
        return Err(QuarantineReason::PeerConfigurationMismatch);
    }
    validate_region_and_shard(region, shard, identity.get_keyspace_id())?;
    validate_fragment_region_range(
        region,
        shard,
        identity.get_keyspace_id(),
        identity.get_table_group_id(),
        local,
    )?;
    if binding.get_shard_id() != shard.id {
        return Err(QuarantineReason::ShardMismatch);
    }

    let budget = record.get_capacity_budget();
    Ok(TableGroupSnapshot {
        keyspace_id: identity.get_keyspace_id(),
        table_group_id: identity.get_table_group_id(),
        metadata_version: record.get_metadata_version(),
        status_version: record.get_status_version(),
        state: record.get_state(),
        key_layout: local.key_layout,
        fragment_count: local.fragment_count,
        fragment_id: local.fragment_id,
        region_id: binding.get_region_id(),
        region_epoch: binding.get_region_epoch().clone(),
        region_start_key: region.get_start_key().to_vec(),
        region_end_key: region.get_end_key().to_vec(),
        shard_id: binding.get_shard_id(),
        shard_version: shard.version,
        shard_start_key: shard.start_key.to_vec(),
        shard_end_key: shard.end_key.to_vec(),
        authority_generation: 0,
        capacity_limits: capacity_budget_values(budget),
        capacity_action: budget.get_limit_action(),
        record,
    })
}

fn validate_catalog_transition(
    mirror: TableGroupMirror,
    snapshot: &TableGroupSnapshot,
) -> Result<(), QuarantineReason> {
    let record = &snapshot.record;
    if snapshot.authority_generation == 0
        || snapshot.state != TableGroupState::TableGroupStateUpdatingMembership
        || !record.has_pending_operation()
        || !record.has_prepared_membership()
    {
        return Err(QuarantineReason::InvalidAuthority);
    }
    let operation = record.get_pending_operation();
    let active = record.get_active_membership();
    let prepared = record.get_prepared_membership();
    let binding = fragment_binding(record, snapshot.fragment_id)
        .ok_or(QuarantineReason::InvalidAuthority)?
        .binding;
    if operation.get_kind() != TableGroupOperationKind::TableGroupOperationKindUpdateMembership
        || snapshot.fragment_id != 0
        || mirror.keyspace_id != snapshot.keyspace_id
        || mirror.table_group_id != snapshot.table_group_id
        || mirror.fragment_id != snapshot.fragment_id
        || mirror.applied_metadata_version != operation.get_base_metadata_version()
        || binding.get_applied_metadata_version() != mirror.applied_metadata_version
        || operation.get_target_metadata_version() != snapshot.metadata_version
        || operation.get_base_metadata_version().checked_add(1)
            != Some(operation.get_target_metadata_version())
        || active.get_version().checked_add(1) != Some(prepared.get_version())
        || snapshot.region_id == 0
        || snapshot.shard_id != snapshot.region_id
        || snapshot.shard_version != snapshot.region_epoch.get_version()
    {
        return Err(QuarantineReason::InvalidAuthority);
    }
    validate_membership(active)?;
    validate_membership(prepared)?;
    let region_start = decode_region_bound(&snapshot.region_start_key, false)?;
    let region_end = decode_region_bound(&snapshot.region_end_key, true)?;
    if snapshot.shard_start_key != region_start || snapshot.shard_end_key != region_end {
        return Err(QuarantineReason::RangeMismatch);
    }
    Ok(())
}

fn project_capacity(
    snapshot: &TableGroupSnapshot,
    sample: Option<&CapacitySample>,
    delta: CapacityDelta,
    now: Instant,
) -> AdmissionDecision {
    let Some(sample) = sample.filter(|sample| sample.is_fresh_at(now)) else {
        return AdmissionDecision::Unknown {
            dimensions: ALL_CAPACITY_DIMENSIONS.to_vec(),
        };
    };
    let usage = capacity_usage_values(&sample.usage);
    let delta = delta.values();
    let mut dimensions = Vec::with_capacity(MAX_CAPACITY_DIMENSIONS);
    for index in 0..MAX_CAPACITY_DIMENSIONS {
        if usage[index].saturating_add(delta[index]) >= snapshot.capacity_limits[index] {
            dimensions.push(ALL_CAPACITY_DIMENSIONS[index]);
        }
    }
    if dimensions.is_empty() {
        return AdmissionDecision::Admit;
    }
    match snapshot.capacity_action {
        CapacityLimitAction::CapacityLimitActionReject => AdmissionDecision::Reject { dimensions },
        CapacityLimitAction::CapacityLimitActionThrottle => {
            AdmissionDecision::Throttle { dimensions }
        }
        CapacityLimitAction::CapacityLimitActionUnspecified => unreachable!(),
    }
}

fn capacity_evidence(entry: &TableGroupEntry, now: Instant) -> Option<CapacityEvidence> {
    let sample = entry.capacity.as_ref()?;
    let values = capacity_usage_values(&sample.usage);
    Some(CapacityEvidence {
        state: if sample.is_fresh_at(now) {
            CapacityObservationState::Fresh
        } else {
            CapacityObservationState::Stale
        },
        age: sample.age_at(now),
        max_age: sample.max_age,
        data_bytes: values[0],
        write_bytes_per_second: values[1],
        requests_per_second: values[2],
        raft_log_bytes: values[3],
        snapshot_bytes: values[4],
        recovery_seconds: values[5],
    })
}

fn catalog_transition_capacity_decision(
    decision: &AdmissionDecision,
) -> CatalogTransitionCapacityDecision {
    match decision {
        AdmissionDecision::Unknown { .. } => CatalogTransitionCapacityDecision::Unknown,
        AdmissionDecision::Throttle { .. } => CatalogTransitionCapacityDecision::Throttle,
        AdmissionDecision::Reject { .. } => CatalogTransitionCapacityDecision::Reject,
        AdmissionDecision::Admit => unreachable!(),
    }
}

fn operation_token_digest(token: &[u8]) -> [u8; 32] {
    Sha256::digest(token).into()
}

fn validate_region_and_shard(
    region: &Region,
    shard: ShardFacts<'_>,
    keyspace_id: u32,
) -> Result<(), QuarantineReason> {
    if region.get_id() == 0 || !region.has_region_epoch() {
        return Err(QuarantineReason::RegionMismatch);
    }
    let epoch = region.get_region_epoch();
    if epoch.get_version() == 0 || epoch.get_conf_ver() == 0 {
        return Err(QuarantineReason::EpochMismatch);
    }
    if shard.id != region.get_id()
        || shard.version != epoch.get_version()
        || shard.keyspace_id != keyspace_id
    {
        return Err(QuarantineReason::ShardMismatch);
    }
    let region_start = decode_region_bound(region.get_start_key(), false)?;
    let region_end = decode_region_bound(region.get_end_key(), true)?;
    let keyspace_range = ApiV2::get_txn_keyspace_range(keyspace_id);
    if region_start >= region_end
        || region_start < keyspace_range.0
        || region_end > keyspace_range.1
    {
        return Err(QuarantineReason::RangeMismatch);
    }
    if shard.start_key != region_start || shard.end_key != region_end {
        return Err(QuarantineReason::RangeMismatch);
    }
    Ok(())
}

fn decode_region_bound(encoded: &[u8], end: bool) -> Result<Vec<u8>, QuarantineReason> {
    if encoded.is_empty() {
        return Ok(if end {
            RAW_INITIAL_END_KEY.to_vec()
        } else {
            Vec::new()
        });
    }
    let mut input = encoded;
    let decoded = decode_bytes(&mut input, false).map_err(|_| QuarantineReason::RangeMismatch)?;
    if !input.is_empty() {
        return Err(QuarantineReason::RangeMismatch);
    }
    Ok(decoded)
}

fn validate_authority_contents(record: &TableGroup) -> Result<(), QuarantineReason> {
    if !record.has_identity()
        || record.get_identity().get_table_group_id() == 0
        || record.get_metadata_version() == 0
        || record.get_status_version() == 0
    {
        return Err(QuarantineReason::InvalidAuthority);
    }
    validate_fragment_layout(record)?;
    if !record.has_split_policy()
        || record.get_split_policy().get_mode() != SplitPolicyMode::SplitPolicyModeForbid
    {
        return Err(QuarantineReason::InvalidAuthority);
    }
    validate_capacity_budget(record)?;
    validate_capacity_status(record)?;
    validate_placement(record)?;
    if !record.has_active_membership() {
        return Err(QuarantineReason::InvalidAuthority);
    }
    validate_membership(record.get_active_membership())?;

    match record.get_state() {
        TableGroupState::TableGroupStateCreating => {
            if !record.has_pending_operation()
                || record.get_pending_operation().get_kind()
                    != TableGroupOperationKind::TableGroupOperationKindCreate
                || record.has_prepared_membership()
            {
                return Err(QuarantineReason::InvalidAuthority);
            }
        }
        TableGroupState::TableGroupStateActive => {
            if record.has_pending_operation() || record.has_prepared_membership() {
                return Err(QuarantineReason::InvalidAuthority);
            }
        }
        TableGroupState::TableGroupStateUpdatingMembership => {
            if !record.has_pending_operation()
                || record.get_pending_operation().get_kind()
                    != TableGroupOperationKind::TableGroupOperationKindUpdateMembership
                || !record.has_prepared_membership()
            {
                return Err(QuarantineReason::InvalidAuthority);
            }
            validate_membership(record.get_prepared_membership())?;
            if record.get_active_membership().get_version().checked_add(1)
                != Some(record.get_prepared_membership().get_version())
            {
                return Err(QuarantineReason::InvalidAuthority);
            }
        }
        TableGroupState::TableGroupStateUnspecified
        | TableGroupState::TableGroupStateDeleting
        | TableGroupState::TableGroupStateTombstone => {
            return Err(QuarantineReason::InvalidAuthority);
        }
    }
    validate_pending_operation(record)
}

fn validate_pending_operation(record: &TableGroup) -> Result<(), QuarantineReason> {
    if !record.has_pending_operation() {
        return Ok(());
    }
    let operation = record.get_pending_operation();
    if operation.get_token().is_empty()
        || operation.get_token().len() > MAX_OPERATION_TOKEN_BYTES
        || operation.get_target_metadata_version() != record.get_metadata_version()
        || operation.get_base_metadata_version().checked_add(1)
            != Some(operation.get_target_metadata_version())
    {
        return Err(QuarantineReason::InvalidAuthority);
    }
    Ok(())
}

fn validate_membership(membership: &TableGroupMembership) -> Result<(), QuarantineReason> {
    if membership.get_version() == 0 || membership.get_members().len() > MAX_MEMBERSHIP_MEMBERS {
        return Err(QuarantineReason::InvalidAuthority);
    }
    let mut total_indexes = 0usize;
    let mut previous_member = None;
    for member in membership.get_members() {
        let identity = (member.get_table_id(), member.get_partition_id());
        if member.get_table_id() == 0
            || previous_member.is_some_and(|previous| identity <= previous)
        {
            return Err(QuarantineReason::InvalidAuthority);
        }
        previous_member = Some(identity);
        let mut previous_index = None;
        for &index_id in member.get_index_ids() {
            total_indexes += 1;
            if index_id == 0
                || total_indexes > MAX_MEMBERSHIP_INDEXES
                || previous_index.is_some_and(|previous| index_id <= previous)
            {
                return Err(QuarantineReason::InvalidAuthority);
            }
            previous_index = Some(index_id);
        }
    }
    Ok(())
}

fn validate_capacity_budget(record: &TableGroup) -> Result<(), QuarantineReason> {
    if !record.has_capacity_budget() {
        return Err(QuarantineReason::InvalidAuthority);
    }
    let budget = record.get_capacity_budget();
    if capacity_budget_values(budget).contains(&0)
        || !matches!(
            budget.get_limit_action(),
            CapacityLimitAction::CapacityLimitActionReject
                | CapacityLimitAction::CapacityLimitActionThrottle
        )
    {
        return Err(QuarantineReason::InvalidAuthority);
    }
    Ok(())
}

fn validate_capacity_status(record: &TableGroup) -> Result<(), QuarantineReason> {
    if !record.has_capacity_status() {
        return Err(QuarantineReason::InvalidAuthority);
    }
    let status = record.get_capacity_status();
    if !matches!(
        status.get_state(),
        CapacityState::CapacityStateHealthy
            | CapacityState::CapacityStateApproachingLimit
            | CapacityState::CapacityStateThrottled
            | CapacityState::CapacityStateExhausted
            | CapacityState::CapacityStateUnknown
    ) || status.get_limiting_dimensions().len() > MAX_CAPACITY_DIMENSIONS
    {
        return Err(QuarantineReason::InvalidAuthority);
    }
    let mut previous = None;
    for &dimension in status.get_limiting_dimensions() {
        if !ALL_CAPACITY_DIMENSIONS.contains(&dimension)
            || previous.is_some_and(|previous| dimension as i32 <= previous as i32)
        {
            return Err(QuarantineReason::InvalidAuthority);
        }
        previous = Some(dimension);
    }
    Ok(())
}

fn validate_placement(record: &TableGroup) -> Result<(), QuarantineReason> {
    if !record.has_placement_intent() {
        return Err(QuarantineReason::InvalidAuthority);
    }
    let intent = record.get_placement_intent();
    if intent.get_replica_count() == 0
        || intent.get_location_labels().len() > MAX_LOCATION_LABELS
        || intent.get_replica_constraints().len() > MAX_PLACEMENT_CONSTRAINTS
        || intent.get_leader_constraints().len()
            > MAX_PLACEMENT_CONSTRAINTS - intent.get_replica_constraints().len()
    {
        return Err(QuarantineReason::InvalidAuthority);
    }
    let mut labels = HashSet::with_capacity(intent.get_location_labels().len());
    for label in intent.get_location_labels() {
        validate_label(label)?;
        if !labels.insert(label.to_lowercase()) {
            return Err(QuarantineReason::InvalidAuthority);
        }
    }
    for constraint in intent
        .get_replica_constraints()
        .iter()
        .chain(intent.get_leader_constraints())
    {
        validate_constraint(constraint)?;
    }
    Ok(())
}

fn validate_constraint(constraint: &PlacementConstraint) -> Result<(), QuarantineReason> {
    validate_label(constraint.get_key())?;
    if constraint.get_values().len() > MAX_CONSTRAINT_VALUES {
        return Err(QuarantineReason::InvalidAuthority);
    }
    let mut values = HashSet::with_capacity(constraint.get_values().len());
    for value in constraint.get_values() {
        validate_label(value)?;
        if !values.insert(value) {
            return Err(QuarantineReason::InvalidAuthority);
        }
    }
    match constraint.get_operator() {
        PlacementConstraintOperator::PlacementConstraintOperatorIn
        | PlacementConstraintOperator::PlacementConstraintOperatorNotIn
            if !constraint.get_values().is_empty() => {}
        PlacementConstraintOperator::PlacementConstraintOperatorExists
        | PlacementConstraintOperator::PlacementConstraintOperatorNotExists
            if constraint.get_values().is_empty() => {}
        _ => return Err(QuarantineReason::InvalidAuthority),
    }
    Ok(())
}

fn validate_label(value: &str) -> Result<(), QuarantineReason> {
    if value.is_empty() || value.len() > MAX_LABEL_BYTES {
        return Err(QuarantineReason::InvalidAuthority);
    }
    Ok(())
}

fn reconcile_mirror(
    existing: &TableGroupEntry,
    incoming: TableGroupMirror,
) -> Result<(), QuarantineReason> {
    let Some(current) = existing.mirror else {
        return Ok(());
    };
    validate_mirror_identity(
        current,
        incoming.keyspace_id,
        incoming.table_group_id,
        incoming.fragment_id,
    )?;
    if incoming.applied_metadata_version < current.applied_metadata_version {
        return Err(QuarantineReason::StaleMetadataVersion);
    }
    Ok(())
}

fn validate_mirror_identity(
    mirror: TableGroupMirror,
    keyspace_id: u32,
    table_group_id: u64,
    fragment_id: u32,
) -> Result<(), QuarantineReason> {
    if mirror.keyspace_id != keyspace_id || mirror.table_group_id != table_group_id {
        return Err(QuarantineReason::IdentityMismatch);
    }
    if mirror.fragment_id != fragment_id {
        return Err(QuarantineReason::FragmentMismatch);
    }
    Ok(())
}

fn reconcile_snapshot(
    existing: &TableGroupEntry,
    incoming: &TableGroupSnapshot,
) -> Result<(), QuarantineReason> {
    let Some(current) = existing.snapshot.as_ref() else {
        return Ok(());
    };
    if current.keyspace_id != incoming.keyspace_id
        || current.table_group_id != incoming.table_group_id
        || current.region_id != incoming.region_id
        || current.shard_id != incoming.shard_id
    {
        return Err(QuarantineReason::IdentityMismatch);
    }
    if current.fragment_id != incoming.fragment_id {
        return Err(QuarantineReason::FragmentMismatch);
    }
    if incoming.metadata_version < current.metadata_version {
        return Err(QuarantineReason::StaleMetadataVersion);
    }
    if incoming.metadata_version == current.metadata_version
        && !same_metadata_fields(&current.record, &incoming.record)
    {
        return Err(QuarantineReason::ConflictingMetadataVersion);
    }
    if incoming.status_version < current.status_version {
        return Err(QuarantineReason::StaleStatusVersion);
    }
    if incoming.status_version == current.status_version
        && !same_status_fields(&current.record, &incoming.record)
    {
        return Err(QuarantineReason::ConflictingStatusVersion);
    }
    Ok(())
}

fn same_metadata_fields(left: &TableGroup, right: &TableGroup) -> bool {
    left.get_identity() == right.get_identity()
        && left.get_metadata_version() == right.get_metadata_version()
        && left.get_state() == right.get_state()
        && left.get_active_membership() == right.get_active_membership()
        && left.has_prepared_membership() == right.has_prepared_membership()
        && left.get_prepared_membership() == right.get_prepared_membership()
        && left.has_pending_operation() == right.has_pending_operation()
        && left.get_pending_operation() == right.get_pending_operation()
        && same_binding_metadata_fields(left, right)
        && left.get_split_policy() == right.get_split_policy()
        && left.get_capacity_budget() == right.get_capacity_budget()
        && left.get_placement_intent() == right.get_placement_intent()
}

fn same_binding_metadata_fields(left: &TableGroup, right: &TableGroup) -> bool {
    if left.has_partitioning() != right.has_partitioning()
        || left.get_partitioning() != right.get_partitioning()
        || left.has_region_binding() != right.has_region_binding()
    {
        return false;
    }
    if !left.has_partitioning() {
        return same_region_binding_metadata_fields(
            left.get_region_binding(),
            right.get_region_binding(),
        );
    }
    left.get_fragment_bindings().len() == right.get_fragment_bindings().len()
        && left
            .get_fragment_bindings()
            .iter()
            .zip(right.get_fragment_bindings())
            .all(|(left, right)| {
                left.get_fragment_id() == right.get_fragment_id()
                    && same_region_binding_metadata_fields(
                        left.get_region_binding(),
                        right.get_region_binding(),
                    )
            })
}

fn same_region_binding_metadata_fields(
    left: &TableGroupRegionBinding,
    right: &TableGroupRegionBinding,
) -> bool {
    left.get_region_id() == right.get_region_id()
        && left.get_region_epoch().get_version() == right.get_region_epoch().get_version()
        && left.get_shard_id() == right.get_shard_id()
}

fn same_status_fields(left: &TableGroup, right: &TableGroup) -> bool {
    left.get_status_version() == right.get_status_version()
        && same_binding_status_fields(left, right)
        && left.get_capacity_status() == right.get_capacity_status()
}

fn same_binding_status_fields(left: &TableGroup, right: &TableGroup) -> bool {
    if left.has_partitioning() != right.has_partitioning() {
        return false;
    }
    if !left.has_partitioning() {
        return same_region_binding_status_fields(
            left.get_region_binding(),
            right.get_region_binding(),
        );
    }
    left.get_fragment_bindings().len() == right.get_fragment_bindings().len()
        && left
            .get_fragment_bindings()
            .iter()
            .zip(right.get_fragment_bindings())
            .all(|(left, right)| {
                left.get_fragment_id() == right.get_fragment_id()
                    && same_region_binding_status_fields(
                        left.get_region_binding(),
                        right.get_region_binding(),
                    )
            })
}

fn same_region_binding_status_fields(
    left: &TableGroupRegionBinding,
    right: &TableGroupRegionBinding,
) -> bool {
    left.get_region_epoch().get_conf_ver() == right.get_region_epoch().get_conf_ver()
        && left.get_applied_metadata_version() == right.get_applied_metadata_version()
}

fn capacity_budget_values(budget: &CapacityBudget) -> [u64; MAX_CAPACITY_DIMENSIONS] {
    [
        budget.get_max_data_bytes(),
        budget.get_max_write_bytes_per_second(),
        budget.get_max_requests_per_second(),
        budget.get_max_raft_log_bytes(),
        budget.get_max_snapshot_bytes(),
        budget.get_max_recovery_seconds(),
    ]
}

fn capacity_usage_values(usage: &CapacityUsage) -> [u64; MAX_CAPACITY_DIMENSIONS] {
    [
        usage.get_data_bytes(),
        usage.get_write_bytes_per_second(),
        usage.get_requests_per_second(),
        usage.get_raft_log_bytes(),
        usage.get_snapshot_bytes(),
        usage.get_recovery_seconds(),
    ]
}

#[cfg(test)]
mod tests {
    use std::{sync::Barrier, thread};

    use kvengine::ShardRange;
    use kvproto::table_grouppb::{
        CapacityStatus, PlacementIntent, SplitPolicy, TableGroupFragmentBinding,
        TableGroupIdentity, TableGroupMember, TableGroupOperation, TableGroupPartitioning,
        TableGroupRegionBinding,
    };
    use tikv_util::codec::bytes::encode_bytes;

    use super::*;
    use crate::store::metrics::{
        TABLE_GROUP_CAPACITY_DECISION_TOTAL, TABLE_GROUP_QUARANTINE_TOTAL,
        TABLE_GROUP_REGISTRY_PUBLICATION_TOTAL, TABLE_GROUP_SPLIT_REJECTION_TOTAL,
    };

    const KEYSPACE_ID: u32 = 7;
    const REGION_ID: u64 = 42;
    const TABLE_GROUP_ID: u64 = 9001;
    const REGION_VERSION: u64 = 9;

    fn region_and_shard() -> (Region, ShardMeta) {
        let (start, end) = ApiV2::get_txn_keyspace_range(KEYSPACE_ID);
        let mut epoch = RegionEpoch::default();
        epoch.set_version(REGION_VERSION);
        epoch.set_conf_ver(3);

        let mut region = Region::default();
        region.set_id(REGION_ID);
        region.set_start_key(encode_bytes(&start));
        region.set_end_key(encode_bytes(&end));
        region.set_region_epoch(epoch);

        let mut shard = ShardMeta::default();
        shard.id = REGION_ID;
        shard.ver = REGION_VERSION;
        shard.range = ShardRange::new(&start, &end);
        (region, shard)
    }

    fn set_mirror(region: &mut Region, metadata_version: u64) {
        set_fragment_mirror(region, metadata_version, 0);
    }

    fn set_fragment_mirror(region: &mut Region, metadata_version: u64, fragment_id: u32) {
        let mut mirror = TableGroupRegionMeta::default();
        mirror.set_keyspace_id(KEYSPACE_ID);
        mirror.set_table_group_id(TABLE_GROUP_ID);
        mirror.set_applied_metadata_version(metadata_version);
        mirror.set_fragment_id(fragment_id);
        region.set_table_group(mirror);
    }

    fn fragment_region_and_shard(fragment_id: u32) -> (Region, ShardMeta) {
        let (start, end) = TableGroupKeyspace::fragmented(KEYSPACE_ID, TABLE_GROUP_ID, fragment_id)
            .unwrap()
            .fragment_region_range(9)
            .unwrap();
        let mut epoch = RegionEpoch::default();
        epoch.set_version(REGION_VERSION);
        epoch.set_conf_ver(3);
        let region_id = REGION_ID + u64::from(fragment_id);

        let mut region = Region::default();
        region.set_id(region_id);
        region.set_start_key(encode_bytes(&start));
        region.set_end_key(encode_bytes(&end));
        region.set_region_epoch(epoch);

        let mut shard = ShardMeta::default();
        shard.id = region_id;
        shard.ver = REGION_VERSION;
        shard.range = ShardRange::new(&start, &end);
        (region, shard)
    }

    fn table_group(
        region: &Region,
        metadata_version: u64,
        status_version: u64,
        state: TableGroupState,
        action: CapacityLimitAction,
    ) -> TableGroup {
        let mut identity = TableGroupIdentity::default();
        identity.set_keyspace_id(KEYSPACE_ID);
        identity.set_table_group_id(TABLE_GROUP_ID);

        let mut membership = TableGroupMembership::default();
        membership.set_version(1);

        let mut binding = TableGroupRegionBinding::default();
        binding.set_region_id(region.get_id());
        binding.set_region_epoch(region.get_region_epoch().clone());
        binding.set_shard_id(region.get_id());
        binding.set_applied_metadata_version(if state == TableGroupState::TableGroupStateActive {
            metadata_version
        } else {
            metadata_version.saturating_sub(1)
        });

        let mut split_policy = SplitPolicy::default();
        split_policy.set_mode(SplitPolicyMode::SplitPolicyModeForbid);

        let mut budget = CapacityBudget::default();
        budget.set_max_data_bytes(100);
        budget.set_max_write_bytes_per_second(100);
        budget.set_max_requests_per_second(100);
        budget.set_max_raft_log_bytes(100);
        budget.set_max_snapshot_bytes(100);
        budget.set_max_recovery_seconds(100);
        budget.set_limit_action(action);

        let mut capacity_status = CapacityStatus::default();
        capacity_status.set_state(CapacityState::CapacityStateHealthy);

        let mut placement = PlacementIntent::default();
        placement.set_replica_count(1);

        let mut group = TableGroup::default();
        group.set_identity(identity);
        group.set_metadata_version(metadata_version);
        group.set_status_version(status_version);
        group.set_state(state);
        group.set_active_membership(membership);
        group.set_region_binding(binding);
        group.set_split_policy(split_policy);
        group.set_capacity_budget(budget);
        group.set_capacity_status(capacity_status);
        group.set_placement_intent(placement);

        if state == TableGroupState::TableGroupStateCreating {
            let mut operation = TableGroupOperation::default();
            operation.set_token(b"create-token".to_vec());
            operation.set_kind(TableGroupOperationKind::TableGroupOperationKindCreate);
            operation.set_base_metadata_version(metadata_version - 1);
            operation.set_target_metadata_version(metadata_version);
            group.set_pending_operation(operation);
        } else if state == TableGroupState::TableGroupStateUpdatingMembership {
            let mut prepared = TableGroupMembership::default();
            prepared.set_version(2);
            let mut member = TableGroupMember::default();
            member.set_table_id(1001);
            member.mut_index_ids().extend([2001, 2002]);
            prepared.mut_members().push(member);
            group.set_prepared_membership(prepared);

            let mut operation = TableGroupOperation::default();
            operation.set_token(b"membership-token".to_vec());
            operation.set_kind(TableGroupOperationKind::TableGroupOperationKindUpdateMembership);
            operation.set_base_metadata_version(metadata_version - 1);
            operation.set_target_metadata_version(metadata_version);
            group.set_pending_operation(operation);
        }
        group
    }

    fn partitioned_table_group(
        metadata_version: u64,
        status_version: u64,
        state: TableGroupState,
    ) -> TableGroup {
        let (region, _) = fragment_region_and_shard(0);
        let mut group = table_group(
            &region,
            metadata_version,
            status_version,
            state,
            CapacityLimitAction::CapacityLimitActionReject,
        );
        group.clear_region_binding();

        let mut partitioning = TableGroupPartitioning::default();
        partitioning.set_method(TableGroupPartitionMethod::TableGroupPartitionMethodHash);
        partitioning.set_partition_count(9);
        partitioning
            .set_hash_algorithm(TableGroupHashAlgorithm::TableGroupHashAlgorithmModuloU64V1);
        group.set_partitioning(partitioning);
        let applied_metadata_version = if state == TableGroupState::TableGroupStateActive {
            metadata_version
        } else {
            metadata_version.saturating_sub(1)
        };
        let fragments = (0..9)
            .map(|fragment_id| {
                let (region, _) = fragment_region_and_shard(fragment_id);
                let mut binding = TableGroupRegionBinding::default();
                binding.set_region_id(region.get_id());
                binding.set_region_epoch(region.get_region_epoch().clone());
                binding.set_shard_id(region.get_id());
                binding.set_applied_metadata_version(applied_metadata_version);
                let mut fragment = TableGroupFragmentBinding::default();
                fragment.set_fragment_id(fragment_id);
                fragment.set_region_binding(binding);
                fragment
            })
            .collect::<Vec<_>>();
        group.set_fragment_bindings(fragments.into());
        group
    }

    fn ready_registry(
        action: CapacityLimitAction,
    ) -> (TableGroupRegistry, Region, ShardMeta, TableGroup) {
        let registry = TableGroupRegistry::new();
        let (mut region, shard) = region_and_shard();
        set_mirror(&mut region, 2);
        let group = table_group(
            &region,
            2,
            2,
            TableGroupState::TableGroupStateActive,
            action,
        );
        let status = registry
            .publish_applied_from_meta(&region, &shard, group.clone())
            .unwrap();
        assert_eq!(status.phase, TableGroupPhase::Ready);
        (registry, region, shard, group)
    }

    #[test]
    fn one_group_owns_nine_fragment_regions_and_restart_mirrors() {
        let registry = TableGroupRegistry::new();
        let group = partitioned_table_group(2, 2, TableGroupState::TableGroupStateActive);
        let mut regions = Vec::new();

        for fragment_id in 0..9 {
            let (mut region, shard) = fragment_region_and_shard(fragment_id);
            set_fragment_mirror(&mut region, 2, fragment_id);
            let recovered = registry
                .publish_recovered_from_meta(&region, &shard)
                .unwrap()
                .unwrap();
            assert_eq!(recovered.phase, TableGroupPhase::MirrorOnly);
            assert_eq!(recovered.mirror.unwrap().fragment_id(), fragment_id);
            regions.push((region, shard));
        }

        for (fragment_id, (region, shard)) in regions.iter().enumerate() {
            let status = registry
                .publish_applied_from_meta(region, shard, group.clone())
                .unwrap();
            assert_eq!(status.phase, TableGroupPhase::Ready);
            let snapshot = registry.snapshot(region.get_id()).unwrap();
            assert_eq!(snapshot.fragment_id(), fragment_id as u32);
            assert_eq!(snapshot.fragment_count(), 9);
            assert!(snapshot.is_fragmented());
            assert_eq!(snapshot.region_id(), region.get_id());
        }

        for routing_value in 0_u64..27 {
            let snapshot = registry
                .route_snapshot(KEYSPACE_ID, TABLE_GROUP_ID, routing_value)
                .unwrap();
            let fragment_id = routing_value as u32 % 9;
            assert_eq!(snapshot.fragment_id(), fragment_id);
            assert_eq!(snapshot.region_id(), REGION_ID + u64::from(fragment_id));
        }
    }

    #[test]
    fn partitioned_authority_rejects_missing_duplicate_and_wrong_fragment() {
        let (mut region, shard) = fragment_region_and_shard(4);
        set_fragment_mirror(&mut region, 2, 4);

        let mut missing = partitioned_table_group(2, 2, TableGroupState::TableGroupStateActive);
        missing.mut_fragment_bindings().pop();
        assert!(matches!(
            TableGroupRegistry::new().publish_applied_from_meta(&region, &shard, missing),
            Err(RegistryError::Validation {
                reason: QuarantineReason::InvalidAuthority,
                ..
            })
        ));

        let mut duplicate = partitioned_table_group(2, 2, TableGroupState::TableGroupStateActive);
        duplicate.mut_fragment_bindings()[8].set_fragment_id(7);
        assert!(matches!(
            TableGroupRegistry::new().publish_applied_from_meta(&region, &shard, duplicate),
            Err(RegistryError::Validation {
                reason: QuarantineReason::InvalidAuthority,
                ..
            })
        ));

        let group = partitioned_table_group(2, 2, TableGroupState::TableGroupStateActive);
        region.mut_table_group().set_fragment_id(5);
        assert!(matches!(
            TableGroupRegistry::new().publish_applied_from_meta(&region, &shard, group),
            Err(RegistryError::Validation {
                reason: QuarantineReason::FragmentMismatch,
                ..
            })
        ));

        let (mut region, shard) = fragment_region_and_shard(4);
        set_fragment_mirror(&mut region, 2, 4);
        region
            .mut_table_group()
            .set_table_group_id(TABLE_GROUP_ID + 1);
        let group = partitioned_table_group(2, 2, TableGroupState::TableGroupStateActive);
        assert!(matches!(
            TableGroupRegistry::new().publish_applied_from_meta(&region, &shard, group),
            Err(RegistryError::Validation {
                reason: QuarantineReason::IdentityMismatch,
                ..
            })
        ));
    }

    fn full_usage(value: u64) -> CapacityUsage {
        let mut usage = CapacityUsage::default();
        usage.set_data_bytes(value);
        usage.set_write_bytes_per_second(value);
        usage.set_requests_per_second(value);
        usage.set_raft_log_bytes(value);
        usage.set_snapshot_bytes(value);
        usage.set_recovery_seconds(value);
        usage
    }

    fn full_delta(value: u64) -> CapacityDelta {
        CapacityDelta {
            data_bytes: value,
            write_bytes_per_second: value,
            requests_per_second: value,
            raft_log_bytes: value,
            snapshot_bytes: value,
            recovery_seconds: value,
        }
    }

    #[test]
    fn metrics_cover_registry_split_capacity_and_quarantine_transitions() {
        let recovery_before = TABLE_GROUP_REGISTRY_PUBLICATION_TOTAL
            .recovery
            .mirror_only
            .get();
        let split_before = TABLE_GROUP_SPLIT_REJECTION_TOTAL
            .automatic_size
            .policy_forbids_split
            .get();
        let quarantine_before = TABLE_GROUP_QUARANTINE_TOTAL.apply.shard_mismatch.get();
        let ready_before = TABLE_GROUP_REGISTRY_PUBLICATION_TOTAL.apply.ready.get();
        let capacity_before = TABLE_GROUP_CAPACITY_DECISION_TOTAL.reject.data_bytes.get();

        let registry = TableGroupRegistry::new();
        let (mut region, shard) = region_and_shard();
        set_mirror(&mut region, 2);
        registry
            .publish_recovered_from_meta(&region, &shard)
            .unwrap();
        registry
            .ensure_split_allowed(&region, SplitSource::SplitSourceAutomaticSize)
            .unwrap_err();
        registry.quarantine_applied_region(&region, QuarantineReason::ShardMismatch);

        let (capacity_registry, ..) =
            ready_registry(CapacityLimitAction::CapacityLimitActionReject);
        capacity_registry
            .observe_capacity(
                REGION_ID,
                CapacitySample::new(full_usage(99), Instant::now(), Duration::from_secs(60)),
            )
            .unwrap();
        assert!(matches!(
            capacity_registry.admit_growth(REGION_ID, full_delta(1)),
            Ok(AdmissionDecision::Reject { .. })
        ));

        assert!(
            TABLE_GROUP_REGISTRY_PUBLICATION_TOTAL
                .recovery
                .mirror_only
                .get()
                > recovery_before
        );
        assert!(
            TABLE_GROUP_SPLIT_REJECTION_TOTAL
                .automatic_size
                .policy_forbids_split
                .get()
                > split_before
        );
        assert!(TABLE_GROUP_QUARANTINE_TOTAL.apply.shard_mismatch.get() > quarantine_before);
        assert!(TABLE_GROUP_REGISTRY_PUBLICATION_TOTAL.apply.ready.get() > ready_before);
        assert!(TABLE_GROUP_CAPACITY_DECISION_TOTAL.reject.data_bytes.get() > capacity_before);
    }

    #[test]
    fn committed_update_prepares_attach_update_and_idempotent_replay() {
        let (region, shard) = region_and_shard();
        let group_v2 = table_group(
            &region,
            2,
            2,
            TableGroupState::TableGroupStateActive,
            CapacityLimitAction::CapacityLimitActionReject,
        );
        let attach = prepare_table_group_update(&region, &shard, None, group_v2.clone()).unwrap();
        assert_eq!(attach.kind, TableGroupUpdateKind::Attach);
        assert!(attach.requires_persist());
        let attached_region = attach.next_region().clone();
        assert_eq!(
            attached_region
                .get_table_group()
                .get_applied_metadata_version(),
            2
        );

        let replay = prepare_table_group_update(&attached_region, &shard, None, group_v2).unwrap();
        assert_eq!(replay.kind, TableGroupUpdateKind::Replay);
        assert!(!replay.requires_persist());
        assert_eq!(replay.next_region(), &attached_region);

        let group_v3 = table_group(
            &region,
            3,
            3,
            TableGroupState::TableGroupStateActive,
            CapacityLimitAction::CapacityLimitActionReject,
        );
        let update = prepare_table_group_update(&attached_region, &shard, None, group_v3).unwrap();
        assert_eq!(update.kind, TableGroupUpdateKind::Update);
        assert!(update.requires_persist());
        assert_eq!(
            update
                .next_region()
                .get_table_group()
                .get_applied_metadata_version(),
            3
        );

        let stale = table_group(
            &region,
            1,
            1,
            TableGroupState::TableGroupStateActive,
            CapacityLimitAction::CapacityLimitActionReject,
        );
        assert!(matches!(
            prepare_table_group_update(update.next_region(), &shard, None, stale),
            Err(RegistryError::Validation {
                region_id: REGION_ID,
                reason: QuarantineReason::StaleMetadataVersion,
            })
        ));
    }

    #[test]
    fn recovered_mirror_is_protected_but_not_ready() {
        let registry = TableGroupRegistry::new();
        let (mut region, shard) = region_and_shard();
        assert_eq!(
            registry
                .publish_recovered_from_meta(&region, &shard)
                .unwrap(),
            None
        );
        registry
            .ensure_split_allowed(&region, SplitSource::SplitSourceAutomaticSize)
            .unwrap();

        set_mirror(&mut region, 2);
        let status = registry
            .publish_recovered_from_meta(&region, &shard)
            .unwrap()
            .unwrap();
        assert_eq!(status.phase, TableGroupPhase::MirrorOnly);
        assert!(matches!(
            registry.snapshot(REGION_ID),
            Err(RegistryError::NotReady {
                phase: TableGroupPhase::MirrorOnly,
                ..
            })
        ));
        assert!(matches!(
            registry.ensure_split_allowed(&region, SplitSource::SplitSourceAutomaticSize),
            Err(RegistryError::SplitForbidden {
                split_source: SplitSource::SplitSourceAutomaticSize,
                ..
            })
        ));
    }

    #[test]
    fn post_apply_quarantine_preserves_the_durable_mirror() {
        let registry = TableGroupRegistry::new();
        let (mut region, _) = region_and_shard();
        set_mirror(&mut region, 2);

        let status = registry.quarantine_applied_region(&region, QuarantineReason::ShardMismatch);
        assert_eq!(status.phase, TableGroupPhase::Quarantined);
        assert_eq!(
            status.quarantine_reason,
            Some(QuarantineReason::ShardMismatch)
        );
        assert_eq!(status.mirror.unwrap().applied_metadata_version(), 2);
        assert!(matches!(
            registry.ensure_split_allowed(&region, SplitSource::SplitSourceRecoveryReplay),
            Err(RegistryError::SplitForbidden { .. })
        ));
    }

    #[test]
    fn structural_quarantine_preserves_trusted_snapshot_and_is_sticky() {
        let (registry, region, shard, trusted) =
            ready_registry(CapacityLimitAction::CapacityLimitActionReject);
        let mut conflicting = trusted.clone();
        conflicting
            .mut_placement_intent()
            .set_replica_count(trusted.get_placement_intent().get_replica_count() + 1);

        for authority in [conflicting.clone(), conflicting, trusted] {
            assert!(matches!(
                registry.observe_authority_with_facts(
                    &region,
                    ShardFacts::from(&shard),
                    authority,
                    false,
                ),
                Err(RegistryError::Validation {
                    reason: QuarantineReason::ConflictingMetadataVersion,
                    ..
                })
            ));
            assert_eq!(
                registry.status(REGION_ID).unwrap().phase,
                TableGroupPhase::Quarantined
            );
        }
    }

    #[test]
    fn missing_authority_quarantine_recovers_after_matching_refresh() {
        let (registry, region, shard, trusted) =
            ready_registry(CapacityLimitAction::CapacityLimitActionReject);
        registry.quarantine_applied_region(&region, QuarantineReason::AuthorityMissing);
        assert!(!registry.is_ready(REGION_ID));

        let status = registry
            .publish_applied_from_meta(&region, &shard, trusted)
            .unwrap();
        assert_eq!(status.phase, TableGroupPhase::Ready);
    }

    #[test]
    fn shutdown_revokes_readiness_but_keeps_split_protection() {
        let registry = TableGroupRegistry::new();
        let (mut region, shard) = region_and_shard();
        set_mirror(&mut region, 2);
        let active = table_group(
            &region,
            2,
            2,
            TableGroupState::TableGroupStateActive,
            CapacityLimitAction::CapacityLimitActionReject,
        );
        registry
            .publish_applied_from_meta(&region, &shard, active)
            .unwrap();
        assert!(registry.is_ready(REGION_ID));

        registry.shutdown();
        assert!(!registry.is_ready(REGION_ID));
        assert!(matches!(
            registry.snapshot(REGION_ID),
            Err(RegistryError::Shutdown)
        ));
        assert!(matches!(
            registry.ensure_split_allowed(&region, SplitSource::SplitSourceManualRequest),
            Err(RegistryError::SplitForbidden { .. })
        ));
    }

    #[test]
    fn discovery_apply_and_hydration_follow_explicit_phases() {
        let registry = TableGroupRegistry::new();
        let (mut region, shard) = region_and_shard();
        let creating = table_group(
            &region,
            1,
            1,
            TableGroupState::TableGroupStateCreating,
            CapacityLimitAction::CapacityLimitActionReject,
        );
        let status = registry
            .observe_authority_with_facts(
                &region,
                ShardFacts::from(&shard),
                creating.clone(),
                false,
            )
            .unwrap();
        assert_eq!(status.phase, TableGroupPhase::AttachPending);
        registry
            .ensure_split_allowed(&region, SplitSource::SplitSourceManualRequest)
            .unwrap_err();

        set_mirror(&mut region, 1);
        let status = registry
            .publish_applied_from_meta(&region, &shard, creating)
            .unwrap();
        assert_eq!(status.phase, TableGroupPhase::MirrorOnly);

        let active = table_group(
            &region,
            2,
            2,
            TableGroupState::TableGroupStateActive,
            CapacityLimitAction::CapacityLimitActionReject,
        );
        let status = registry
            .observe_authority_with_facts(&region, ShardFacts::from(&shard), active.clone(), false)
            .unwrap();
        assert_eq!(status.phase, TableGroupPhase::UpdatePending);

        set_mirror(&mut region, 2);
        let status = registry
            .publish_applied_from_meta(&region, &shard, active.clone())
            .unwrap();
        assert_eq!(status.phase, TableGroupPhase::Ready);
        let first = registry.snapshot(REGION_ID).unwrap();
        registry
            .publish_applied_from_meta(&region, &shard, active)
            .unwrap();
        let replay = registry.snapshot(REGION_ID).unwrap();
        assert!(Arc::ptr_eq(&first, &replay));
    }

    #[test]
    fn stale_discovery_context_does_not_revoke_ready_authority() {
        let (registry, region, shard, active) =
            ready_registry(CapacityLimitAction::CapacityLimitActionReject);
        let ready_snapshot = registry.snapshot(REGION_ID).unwrap();
        let mut stale_region = region;
        set_mirror(&mut stale_region, 1);

        let status = registry
            .observe_authority_with_facts(&stale_region, ShardFacts::from(&shard), active, false)
            .unwrap();

        assert_eq!(status.phase, TableGroupPhase::Ready);
        assert_eq!(status.mirror.unwrap().applied_metadata_version(), 2);
        assert!(Arc::ptr_eq(
            &ready_snapshot,
            &registry.snapshot(REGION_ID).unwrap()
        ));
    }

    #[test]
    fn creating_authority_recovers_after_peer_configuration_catches_up() {
        let registry = TableGroupRegistry::new();
        let (mut region, shard) = region_and_shard();
        let creating = table_group(
            &region,
            1,
            1,
            TableGroupState::TableGroupStateCreating,
            CapacityLimitAction::CapacityLimitActionReject,
        );
        let status = registry
            .observe_authority_with_facts(
                &region,
                ShardFacts::from(&shard),
                creating.clone(),
                false,
            )
            .unwrap();
        assert_eq!(status.phase, TableGroupPhase::AttachPending);

        region.mut_region_epoch().set_conf_ver(5);
        assert!(matches!(
            registry.observe_authority_with_facts(
                &region,
                ShardFacts::from(&shard),
                creating,
                false,
            ),
            Err(RegistryError::Validation {
                reason: QuarantineReason::PeerConfigurationMismatch,
                ..
            })
        ));

        let caught_up = table_group(
            &region,
            1,
            2,
            TableGroupState::TableGroupStateCreating,
            CapacityLimitAction::CapacityLimitActionReject,
        );
        let status = registry
            .observe_authority_with_facts(
                &region,
                ShardFacts::from(&shard),
                caught_up.clone(),
                false,
            )
            .unwrap();
        assert_eq!(status.phase, TableGroupPhase::AttachPending);

        set_mirror(&mut region, 1);
        let status = registry
            .publish_applied_from_meta(&region, &shard, caught_up)
            .unwrap();
        assert_eq!(status.phase, TableGroupPhase::MirrorOnly);
    }

    #[test]
    fn prepared_transition_proof_holds_base_and_revalidates_generation_and_capacity() {
        let (registry, region, shard, _) =
            ready_registry(CapacityLimitAction::CapacityLimitActionReject);
        let observed_at = Instant::now();
        registry
            .observe_capacity(
                REGION_ID,
                CapacitySample::new(full_usage(1), observed_at, Duration::from_secs(60)),
            )
            .unwrap();

        let mut prepared = table_group(
            &region,
            3,
            3,
            TableGroupState::TableGroupStateUpdatingMembership,
            CapacityLimitAction::CapacityLimitActionReject,
        );
        let status = registry
            .observe_authority_with_facts(
                &region,
                ShardFacts::from(&shard),
                prepared.clone(),
                false,
            )
            .unwrap();
        assert_eq!(status.phase, TableGroupPhase::UpdatePending);
        assert_eq!(status.mirror.unwrap().applied_metadata_version(), 2);
        assert!(matches!(
            registry.snapshot(REGION_ID),
            Err(RegistryError::NotReady {
                phase: TableGroupPhase::UpdatePending,
                ..
            })
        ));
        drop(registry.acquire_local_transaction(REGION_ID).unwrap());

        let delta = full_delta(1);
        let proof = registry
            .catalog_transition_proof_at(REGION_ID, delta, observed_at)
            .unwrap();
        assert_eq!(proof.keyspace_id(), KEYSPACE_ID);
        assert_eq!(proof.table_group_id(), TABLE_GROUP_ID);
        assert_eq!(proof.region_id(), REGION_ID);
        assert_eq!(proof.region_epoch(), region.get_region_epoch());
        assert_eq!(
            proof.region_range(),
            (region.get_start_key(), region.get_end_key())
        );
        assert_eq!(proof.shard_identity(), (shard.id, shard.ver));
        assert_eq!(
            proof.shard_range(),
            (&shard.range.outer_start[..], &shard.range.outer_end[..])
        );
        assert_eq!(proof.base_mirror().applied_metadata_version(), 2);
        assert_eq!(proof.base_metadata_version(), 2);
        assert_eq!(proof.target_metadata_version(), 3);
        assert_eq!(proof.active_membership_version(), 1);
        assert_eq!(proof.prepared_membership_version(), 2);
        assert_eq!(proof.capacity_delta(), delta);
        assert_eq!(
            proof.capacity_evidence().state,
            CapacityObservationState::Fresh
        );
        assert_eq!(proof.admission_decision(), &AdmissionDecision::Admit);
        assert!(proof.matches_operation_token(b"membership-token"));
        assert!(!proof.matches_operation_token(b"stale-token"));
        assert!(!format!("{proof:?}").contains("membership-token"));
        let first_generation = proof.authority_generation();

        prepared.set_status_version(4);
        prepared
            .mut_capacity_status()
            .set_observed_at_unix_millis(123);
        registry
            .observe_authority_with_facts(&region, ShardFacts::from(&shard), prepared, false)
            .unwrap();
        let refreshed = registry
            .catalog_transition_proof_at(REGION_ID, delta, observed_at)
            .unwrap();
        assert_eq!(refreshed.authority_generation(), first_generation + 1);

        assert!(matches!(
            registry.catalog_transition_proof_at(REGION_ID, full_delta(99), observed_at),
            Err(RegistryError::CatalogTransitionCapacity {
                decision: CatalogTransitionCapacityDecision::Reject,
                ..
            })
        ));
        assert!(matches!(
            registry.catalog_transition_proof_at(
                REGION_ID,
                delta,
                observed_at + Duration::from_secs(61),
            ),
            Err(RegistryError::CatalogTransitionCapacity {
                decision: CatalogTransitionCapacityDecision::Unknown,
                ..
            })
        ));
    }

    #[test]
    fn prepared_transition_proof_requires_the_exact_reported_base_mirror() {
        let (registry, region, shard, _) =
            ready_registry(CapacityLimitAction::CapacityLimitActionReject);
        let observed_at = Instant::now();
        registry
            .observe_capacity(
                REGION_ID,
                CapacitySample::new(full_usage(1), observed_at, Duration::from_secs(60)),
            )
            .unwrap();
        let mut prepared = table_group(
            &region,
            3,
            3,
            TableGroupState::TableGroupStateUpdatingMembership,
            CapacityLimitAction::CapacityLimitActionReject,
        );
        prepared
            .mut_region_binding()
            .set_applied_metadata_version(1);
        registry
            .observe_authority_with_facts(&region, ShardFacts::from(&shard), prepared, false)
            .unwrap();

        assert!(matches!(
            registry.catalog_transition_proof_at(REGION_ID, full_delta(1), observed_at),
            Err(RegistryError::Validation {
                reason: QuarantineReason::InvalidAuthority,
                ..
            })
        ));
    }

    #[test]
    fn metadata_and_status_versions_are_independently_monotonic() {
        let (registry, region, shard, current) =
            ready_registry(CapacityLimitAction::CapacityLimitActionReject);
        let mut status_update = current.clone();
        status_update.set_status_version(3);
        status_update
            .mut_capacity_status()
            .set_observed_at_unix_millis(123);
        registry
            .publish_applied_from_meta(&region, &shard, status_update.clone())
            .unwrap();
        assert_eq!(registry.snapshot(REGION_ID).unwrap().status_version(), 3);

        let err = registry
            .publish_applied_from_meta(&region, &shard, current)
            .unwrap_err();
        assert!(matches!(
            err,
            RegistryError::Validation {
                reason: QuarantineReason::StaleStatusVersion,
                ..
            }
        ));

        let (registry, region, shard, mut conflict) =
            ready_registry(CapacityLimitAction::CapacityLimitActionReject);
        conflict.mut_capacity_budget().set_max_data_bytes(101);
        assert!(matches!(
            registry.publish_applied_from_meta(&region, &shard, conflict),
            Err(RegistryError::Validation {
                reason: QuarantineReason::ConflictingMetadataVersion,
                ..
            })
        ));

        let (registry, region, shard, mut conflict) =
            ready_registry(CapacityLimitAction::CapacityLimitActionReject);
        conflict
            .mut_capacity_status()
            .set_observed_at_unix_millis(1);
        assert!(matches!(
            registry.publish_applied_from_meta(&region, &shard, conflict),
            Err(RegistryError::Validation {
                reason: QuarantineReason::ConflictingStatusVersion,
                ..
            })
        ));
    }

    #[test]
    fn stale_and_higher_metadata_versions_fail_closed_or_wait_for_apply() {
        let (registry, region, shard, _) =
            ready_registry(CapacityLimitAction::CapacityLimitActionReject);
        let stale = table_group(
            &region,
            1,
            1,
            TableGroupState::TableGroupStateActive,
            CapacityLimitAction::CapacityLimitActionReject,
        );
        assert!(matches!(
            registry.publish_applied_from_meta(&region, &shard, stale),
            Err(RegistryError::Validation {
                reason: QuarantineReason::StaleMetadataVersion,
                ..
            })
        ));
        assert_eq!(
            registry.status(REGION_ID).unwrap().phase,
            TableGroupPhase::Quarantined
        );

        let (registry, mut region, shard, _) =
            ready_registry(CapacityLimitAction::CapacityLimitActionReject);
        let newer = table_group(
            &region,
            3,
            3,
            TableGroupState::TableGroupStateActive,
            CapacityLimitAction::CapacityLimitActionReject,
        );
        let status = registry
            .observe_authority_with_facts(&region, ShardFacts::from(&shard), newer.clone(), false)
            .unwrap();
        assert_eq!(status.phase, TableGroupPhase::UpdatePending);
        set_mirror(&mut region, 3);
        assert_eq!(
            registry
                .publish_applied_from_meta(&region, &shard, newer)
                .unwrap()
                .phase,
            TableGroupPhase::Ready
        );
    }

    #[test]
    fn malformed_mirror_and_shard_mismatch_quarantine_only_the_region() {
        let registry = TableGroupRegistry::new();
        let (mut region, shard) = region_and_shard();
        set_mirror(&mut region, 2);
        region.mut_table_group().set_table_group_id(0);
        assert!(matches!(
            registry.publish_recovered_from_meta(&region, &shard),
            Err(RegistryError::Validation {
                reason: QuarantineReason::MalformedMirror,
                ..
            })
        ));

        let other_registry = TableGroupRegistry::new();
        let (mut other_region, mut other_shard) = region_and_shard();
        set_mirror(&mut other_region, 2);
        other_shard.id += 1;
        assert!(matches!(
            other_registry.publish_recovered_from_meta(&other_region, &other_shard),
            Err(RegistryError::Validation {
                reason: QuarantineReason::ShardMismatch,
                ..
            })
        ));

        let (ordinary, _) = region_and_shard();
        other_registry
            .ensure_split_allowed(&ordinary, SplitSource::SplitSourceAutomaticLoad)
            .unwrap_err();
        let mut unrelated = ordinary;
        unrelated.set_id(REGION_ID + 1);
        other_registry
            .ensure_split_allowed(&unrelated, SplitSource::SplitSourceAutomaticLoad)
            .unwrap();
    }

    #[test]
    fn one_group_identity_cannot_alias_two_regions() {
        let (registry, _, mut shard, _) =
            ready_registry(CapacityLimitAction::CapacityLimitActionReject);
        let (mut alias, _) = region_and_shard();
        alias.set_id(REGION_ID + 1);
        shard.id = REGION_ID + 1;
        set_mirror(&mut alias, 2);
        let group = table_group(
            &alias,
            2,
            2,
            TableGroupState::TableGroupStateActive,
            CapacityLimitAction::CapacityLimitActionReject,
        );

        assert!(matches!(
            registry.publish_applied_from_meta(&alias, &shard, group),
            Err(RegistryError::Validation {
                reason: QuarantineReason::IdentityMismatch,
                ..
            })
        ));
        assert_eq!(
            registry.status(REGION_ID).unwrap().phase,
            TableGroupPhase::Quarantined
        );
        assert_eq!(
            registry.status(REGION_ID + 1).unwrap().phase,
            TableGroupPhase::Quarantined
        );
    }

    #[test]
    fn authority_bounds_are_checked_before_publication() {
        let registry = TableGroupRegistry::new();
        let (mut region, shard) = region_and_shard();
        set_mirror(&mut region, 2);
        let mut group = table_group(
            &region,
            2,
            2,
            TableGroupState::TableGroupStateActive,
            CapacityLimitAction::CapacityLimitActionReject,
        );
        for table_id in 1..=(MAX_MEMBERSHIP_MEMBERS as u64 + 1) {
            let mut member = TableGroupMember::default();
            member.set_table_id(table_id);
            group.mut_active_membership().mut_members().push(member);
        }
        assert!(matches!(
            registry.publish_applied_from_meta(&region, &shard, group),
            Err(RegistryError::Validation {
                reason: QuarantineReason::InvalidAuthority,
                ..
            })
        ));
    }

    #[test]
    fn capacity_is_fresh_saturating_and_reports_every_dimension() {
        let (registry, ..) = ready_registry(CapacityLimitAction::CapacityLimitActionReject);
        assert_eq!(
            registry
                .admit_growth(REGION_ID, CapacityDelta::default())
                .unwrap(),
            AdmissionDecision::Unknown {
                dimensions: ALL_CAPACITY_DIMENSIONS.to_vec()
            }
        );

        let now = Instant::now();
        registry
            .observe_capacity(
                REGION_ID,
                CapacitySample::new(full_usage(90), now, Duration::from_secs(1)),
            )
            .unwrap();
        assert_eq!(
            registry
                .admit_growth_at(REGION_ID, full_delta(9), now)
                .unwrap(),
            AdmissionDecision::Admit
        );
        assert_eq!(
            registry
                .admit_growth_at(REGION_ID, full_delta(10), now)
                .unwrap(),
            AdmissionDecision::Reject {
                dimensions: ALL_CAPACITY_DIMENSIONS.to_vec()
            }
        );

        registry
            .observe_capacity(
                REGION_ID,
                CapacitySample::new(full_usage(u64::MAX), now, Duration::from_secs(1)),
            )
            .unwrap();
        assert!(matches!(
            registry
                .admit_growth_at(REGION_ID, full_delta(u64::MAX), now)
                .unwrap(),
            AdmissionDecision::Reject { .. }
        ));

        let stale_observed_at = now + Duration::from_millis(1);
        registry
            .observe_capacity(
                REGION_ID,
                CapacitySample::new(full_usage(1), stale_observed_at, Duration::from_secs(1)),
            )
            .unwrap();
        assert!(matches!(
            registry
                .admit_growth_at(
                    REGION_ID,
                    CapacityDelta::default(),
                    stale_observed_at + Duration::from_secs(2),
                )
                .unwrap(),
            AdmissionDecision::Unknown { .. }
        ));
    }

    #[test]
    fn capacity_invalidation_preserves_registry_state_and_split_protection() {
        let (registry, region, ..) = ready_registry(CapacityLimitAction::CapacityLimitActionReject);
        let status = registry.status(REGION_ID).unwrap();
        let snapshot = registry.snapshot(REGION_ID).unwrap();
        let now = Instant::now();
        assert!(
            registry
                .observe_capacity(
                    REGION_ID,
                    CapacitySample::new(full_usage(1), now, Duration::from_secs(1)),
                )
                .unwrap()
        );
        assert_eq!(
            registry.capacity_diagnostics_at(REGION_ID, now),
            Some(CapacityDiagnostics {
                state: CapacityObservationState::Fresh,
                age: Some(Duration::ZERO),
                max_age: Some(Duration::from_secs(1)),
            })
        );

        assert!(registry.invalidate_capacity(REGION_ID));
        assert!(!registry.invalidate_capacity(REGION_ID));
        assert!(!registry.invalidate_capacity(REGION_ID + 1));
        assert!(
            !registry
                .observe_capacity(
                    REGION_ID,
                    CapacitySample::new(full_usage(1), now, Duration::from_secs(1)),
                )
                .unwrap()
        );
        assert_eq!(registry.status(REGION_ID), Some(status));
        assert!(Arc::ptr_eq(
            &snapshot,
            &registry.snapshot(REGION_ID).unwrap()
        ));
        assert_eq!(
            registry.capacity_diagnostics_at(REGION_ID, now),
            Some(CapacityDiagnostics {
                state: CapacityObservationState::Missing,
                age: None,
                max_age: None,
            })
        );
        assert!(matches!(
            registry.admit_growth_at(REGION_ID, CapacityDelta::default(), now),
            Ok(AdmissionDecision::Unknown { .. })
        ));
        assert!(matches!(
            registry.ensure_split_allowed(&region, SplitSource::SplitSourceManualRequest),
            Err(RegistryError::SplitForbidden { .. })
        ));

        let recovered_at = Instant::now() + Duration::from_secs(1);
        assert!(
            registry
                .observe_capacity(
                    REGION_ID,
                    CapacitySample::new(full_usage(1), recovered_at, Duration::from_secs(1)),
                )
                .unwrap()
        );
        registry.remove_region(REGION_ID);
        assert_eq!(registry.capacity_diagnostics_at(REGION_ID, now), None);
        assert!(matches!(
            registry.admit_growth_at(REGION_ID, CapacityDelta::default(), now),
            Err(RegistryError::NotFound { .. })
        ));
    }

    #[test]
    fn capacity_replacement_is_monotonic_and_diagnostics_are_bounded() {
        let (registry, ..) = ready_registry(CapacityLimitAction::CapacityLimitActionReject);
        let now = Instant::now();
        let max_age = Duration::from_secs(1);
        assert!(
            registry
                .observe_capacity(REGION_ID, CapacitySample::new(full_usage(1), now, max_age),)
                .unwrap()
        );
        assert!(
            !registry
                .observe_capacity(
                    REGION_ID,
                    CapacitySample::new(full_usage(99), now - Duration::from_millis(1), max_age,),
                )
                .unwrap()
        );
        assert_eq!(
            registry
                .admit_growth_at(REGION_ID, full_delta(1), now)
                .unwrap(),
            AdmissionDecision::Admit
        );

        let replacement_at = now + Duration::from_millis(1);
        assert!(
            registry
                .observe_capacity(
                    REGION_ID,
                    CapacitySample::new(full_usage(99), replacement_at, max_age),
                )
                .unwrap()
        );
        assert_eq!(
            registry
                .admit_growth_at(REGION_ID, full_delta(1), replacement_at)
                .unwrap(),
            AdmissionDecision::Reject {
                dimensions: ALL_CAPACITY_DIMENSIONS.to_vec()
            }
        );
        assert_eq!(
            registry
                .capacity_diagnostics_at(REGION_ID, replacement_at + Duration::from_millis(500),),
            Some(CapacityDiagnostics {
                state: CapacityObservationState::Fresh,
                age: Some(Duration::from_millis(500)),
                max_age: Some(max_age),
            })
        );
        assert_eq!(
            registry.capacity_evidence_at(REGION_ID, replacement_at + Duration::from_millis(500),),
            Some(CapacityEvidence {
                state: CapacityObservationState::Fresh,
                age: Duration::from_millis(500),
                max_age,
                data_bytes: 99,
                write_bytes_per_second: 99,
                requests_per_second: 99,
                raft_log_bytes: 99,
                snapshot_bytes: 99,
                recovery_seconds: 99,
            })
        );
        assert_eq!(
            registry.capacity_diagnostics_at(REGION_ID, replacement_at + Duration::from_secs(2),),
            Some(CapacityDiagnostics {
                state: CapacityObservationState::Stale,
                age: Some(Duration::from_secs(2)),
                max_age: Some(max_age),
            })
        );

        let zero_age_at = replacement_at + Duration::from_secs(3);
        assert!(
            registry
                .observe_capacity(
                    REGION_ID,
                    CapacitySample::new(full_usage(1), zero_age_at, Duration::ZERO),
                )
                .unwrap()
        );
        assert_eq!(
            registry.capacity_diagnostics_at(REGION_ID, zero_age_at),
            Some(CapacityDiagnostics {
                state: CapacityObservationState::Stale,
                age: Some(Duration::ZERO),
                max_age: Some(Duration::ZERO),
            })
        );
        assert!(matches!(
            registry.admit_growth_at(REGION_ID, CapacityDelta::default(), zero_age_at),
            Ok(AdmissionDecision::Unknown { .. })
        ));
    }

    #[test]
    fn throttle_action_and_capacity_updates_do_not_replace_authority_arc() {
        let (registry, ..) = ready_registry(CapacityLimitAction::CapacityLimitActionThrottle);
        let before = registry.snapshot(REGION_ID).unwrap();
        let now = Instant::now();
        registry
            .observe_capacity(
                REGION_ID,
                CapacitySample::new(full_usage(99), now, Duration::from_secs(1)),
            )
            .unwrap();
        let after = registry.snapshot(REGION_ID).unwrap();
        assert!(Arc::ptr_eq(&before, &after));
        assert!(matches!(
            registry
                .admit_growth_at(REGION_ID, full_delta(1), now)
                .unwrap(),
            AdmissionDecision::Throttle { .. }
        ));
    }

    #[test]
    fn active_local_transaction_fences_leader_transfer_until_release() {
        let (registry, ..) = ready_registry(CapacityLimitAction::CapacityLimitActionReject);
        let transaction = registry.acquire_local_transaction(REGION_ID).unwrap();

        // Entry replacement must retain the same Region gate while a local
        // transaction is active.
        registry
            .observe_capacity(
                REGION_ID,
                CapacitySample::new(full_usage(1), Instant::now(), Duration::from_secs(1)),
            )
            .unwrap();
        assert!(!registry.try_begin_leader_transfer(REGION_ID));

        drop(transaction);
        assert!(registry.try_begin_leader_transfer(REGION_ID));
        assert!(registry.try_begin_leader_transfer(REGION_ID));
        assert!(matches!(
            registry.acquire_local_transaction(REGION_ID),
            Err(RegistryError::LeaderTransferInProgress {
                region_id: REGION_ID
            })
        ));

        registry.finish_leader_transfer(REGION_ID);
        let transaction = registry.acquire_local_transaction(REGION_ID).unwrap();
        registry.remove_region(REGION_ID);
        drop(transaction);
    }

    #[test]
    fn ready_lookup_shares_one_arc_across_sixteen_readers() {
        let (registry, ..) = ready_registry(CapacityLimitAction::CapacityLimitActionReject);
        let expected = Arc::as_ptr(&registry.snapshot(REGION_ID).unwrap()) as usize;
        let barrier = Arc::new(Barrier::new(16));
        let mut readers = Vec::with_capacity(16);
        for _ in 0..16 {
            let registry = registry.clone();
            let barrier = barrier.clone();
            readers.push(thread::spawn(move || {
                for _ in 0..100 {
                    let _ = registry.snapshot(REGION_ID).unwrap();
                }
                barrier.wait();
                let mut latencies = Vec::with_capacity(2_000);
                for _ in 0..2_000 {
                    let started_at = Instant::now();
                    let snapshot = registry.snapshot(REGION_ID).unwrap();
                    latencies.push(started_at.elapsed());
                    assert_eq!(Arc::as_ptr(&snapshot) as usize, expected);
                }
                latencies
            }));
        }
        let mut latencies = Vec::with_capacity(16 * 2_000);
        for reader in readers {
            latencies.extend(reader.join().unwrap());
        }
        latencies.sort_unstable();
        let p99_index = (latencies.len() * 99).div_ceil(100) - 1;
        assert!(
            latencies[p99_index] <= Duration::from_micros(5),
            "ready lookup P99 {:?} exceeds 5us",
            latencies[p99_index]
        );
    }

    #[test]
    fn removal_clears_only_volatile_state() {
        let (registry, mut region, ..) =
            ready_registry(CapacityLimitAction::CapacityLimitActionReject);
        registry.remove_region(REGION_ID);
        assert_eq!(registry.status(REGION_ID), None);
        registry
            .ensure_split_allowed(&region, SplitSource::SplitSourceAdminCommand)
            .unwrap_err();
        region.clear_table_group();
        registry
            .ensure_split_allowed(&region, SplitSource::SplitSourceAdminCommand)
            .unwrap();
    }
}
