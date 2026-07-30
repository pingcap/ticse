// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Protocol-neutral Table Group membership coordination boundary.

use std::{
    collections::HashSet,
    convert::TryInto,
    error::Error as StdError,
    fmt::{self, Debug, Display, Formatter},
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
};

use futures::future::BoxFuture;

use super::metrics::record_membership_call;

const MAX_MEMBERSHIP_MEMBERS: usize = 1024;
const MAX_MEMBERSHIP_INDEXES: usize = 4096;
const MAX_MEMBERSHIP_FRAGMENTS: usize = 1024;
const MAX_LOCATION_LABELS: usize = 64;
const MAX_PLACEMENT_CONSTRAINTS: usize = 64;
const MAX_CONSTRAINT_VALUES: usize = 16;
const MAX_LABEL_BYTES: usize = 128;

/// Exact byte length of every U6 membership operation token.
pub const MEMBERSHIP_OPERATION_TOKEN_BYTES: usize = 32;

/// Stable failure classification for membership coordination.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum MembershipErrorKind {
    /// A locally constructed request violates the bounded contract.
    InvalidRequest,
    /// PD returned a structurally or semantically invalid snapshot.
    InvalidResponse,
    /// The requested Table Group does not exist.
    NotFound,
    /// Typed identity, state, version, token, or membership facts conflict.
    Conflict,
    /// Typed policy or capacity state rejected the operation.
    Rejected,
    /// A read-only call may be retried after typed transport recovery.
    RetryableTransport,
    /// A mutating call may have taken effect and requires exact reconciliation.
    AmbiguousTransport,
    /// A terminal transport or client configuration failure occurred.
    Transport,
}

/// A typed membership failure with redacted diagnostics and an optional source.
pub struct MembershipError {
    kind: MembershipErrorKind,
    source: Option<Box<dyn StdError + Send + Sync>>,
}

impl MembershipError {
    /// Creates one source-free typed failure.
    pub fn new(kind: MembershipErrorKind) -> Self {
        Self { kind, source: None }
    }

    /// Creates one typed failure while retaining its concrete source.
    pub fn with_source<E>(kind: MembershipErrorKind, source: E) -> Self
    where
        E: StdError + Send + Sync + 'static,
    {
        Self {
            kind,
            source: Some(Box::new(source)),
        }
    }

    /// Returns the stable machine-readable failure kind.
    pub fn kind(&self) -> MembershipErrorKind {
        self.kind
    }

    /// Returns whether the failed read-only call may be retried.
    pub fn is_retryable(&self) -> bool {
        self.kind == MembershipErrorKind::RetryableTransport
    }

    /// Returns whether an exact-token get or replay must resolve the outcome.
    pub fn is_ambiguous(&self) -> bool {
        self.kind == MembershipErrorKind::AmbiguousTransport
    }
}

impl Display for MembershipError {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        write!(
            formatter,
            "embedded SQL membership call failed: {:?}",
            self.kind
        )
    }
}

impl Debug for MembershipError {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        Display::fmt(self, formatter)
    }
}

impl StdError for MembershipError {
    fn source(&self) -> Option<&(dyn StdError + 'static)> {
        self.source
            .as_deref()
            .map(|source| source as &(dyn StdError + 'static))
    }
}

/// Result returned by the narrow membership API.
pub type MembershipResult<T> = std::result::Result<T, MembershipError>;

fn invalid_request<T>() -> MembershipResult<T> {
    Err(MembershipError::new(MembershipErrorKind::InvalidRequest))
}

fn invalid_response<T>() -> MembershipResult<T> {
    Err(MembershipError::new(MembershipErrorKind::InvalidResponse))
}

/// Stable Table Group identity without a protobuf dependency.
#[derive(Clone, Copy, Eq, PartialEq)]
pub struct MembershipIdentity {
    keyspace_id: u32,
    table_group_id: u64,
}

impl MembershipIdentity {
    /// Creates a complete identity. Keyspace zero is valid; group zero is not.
    pub fn new(keyspace_id: u32, table_group_id: u64) -> MembershipResult<Self> {
        if table_group_id == 0 {
            return invalid_request();
        }
        Ok(Self {
            keyspace_id,
            table_group_id,
        })
    }

    /// Returns the owning keyspace ID.
    pub fn keyspace_id(self) -> u32 {
        self.keyspace_id
    }

    /// Returns the stable Table Group ID.
    pub fn table_group_id(self) -> u64 {
        self.table_group_id
    }
}

impl Debug for MembershipIdentity {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        formatter.write_str("MembershipIdentity(<redacted>)")
    }
}

/// Opaque fixed-size token used for idempotent membership transitions.
#[derive(Clone, Eq, PartialEq)]
pub struct MembershipOperationToken([u8; MEMBERSHIP_OPERATION_TOKEN_BYTES]);

impl MembershipOperationToken {
    /// Creates a token from exactly 32 bytes.
    pub fn new(bytes: [u8; MEMBERSHIP_OPERATION_TOKEN_BYTES]) -> Self {
        Self(bytes)
    }

    /// Validates an externally supplied token before retaining it.
    pub fn from_slice(bytes: &[u8]) -> MembershipResult<Self> {
        let bytes = bytes
            .try_into()
            .map_err(|_| MembershipError::new(MembershipErrorKind::InvalidRequest))?;
        Ok(Self(bytes))
    }

    /// Returns the opaque bytes for the concrete transport adapter.
    pub fn as_bytes(&self) -> &[u8; MEMBERSHIP_OPERATION_TOKEN_BYTES] {
        &self.0
    }
}

impl Debug for MembershipOperationToken {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        formatter.write_str("MembershipOperationToken(<redacted>)")
    }
}

/// One canonical table or partition member and all its secondary indexes.
#[derive(Clone, Eq, PartialEq)]
pub struct MembershipMember {
    table_id: u64,
    partition_id: u64,
    secondary_index_ids: Vec<u64>,
}

impl MembershipMember {
    /// Creates one member with unique ascending non-zero secondary-index IDs.
    pub fn new(
        table_id: u64,
        partition_id: u64,
        secondary_index_ids: Vec<u64>,
    ) -> MembershipResult<Self> {
        if table_id == 0 || secondary_index_ids.len() > MAX_MEMBERSHIP_INDEXES {
            return invalid_request();
        }
        let mut previous = None;
        for &index_id in &secondary_index_ids {
            if index_id == 0 || previous.is_some_and(|previous| index_id <= previous) {
                return invalid_request();
            }
            previous = Some(index_id);
        }
        Ok(Self {
            table_id,
            partition_id,
            secondary_index_ids,
        })
    }

    /// Returns the logical table ID.
    pub fn table_id(&self) -> u64 {
        self.table_id
    }

    /// Returns zero for a non-partitioned table or its stable partition ID.
    pub fn partition_id(&self) -> u64 {
        self.partition_id
    }

    /// Returns the complete canonical secondary-index set.
    pub fn secondary_index_ids(&self) -> &[u64] {
        &self.secondary_index_ids
    }
}

impl Debug for MembershipMember {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        formatter.write_str("MembershipMember(<redacted>)")
    }
}

/// One complete canonical membership snapshot, never a patch.
#[derive(Clone, Eq, PartialEq)]
pub struct Membership {
    version: u64,
    members: Vec<MembershipMember>,
}

impl Membership {
    /// Creates one bounded membership ordered by table and partition ID.
    pub fn new(version: u64, members: Vec<MembershipMember>) -> MembershipResult<Self> {
        if version == 0 || members.len() > MAX_MEMBERSHIP_MEMBERS {
            return invalid_request();
        }
        let mut previous = None;
        let mut total_indexes = 0usize;
        for member in &members {
            let identity = (member.table_id, member.partition_id);
            if previous.is_some_and(|previous| identity <= previous) {
                return invalid_request();
            }
            previous = Some(identity);
            total_indexes = total_indexes
                .checked_add(member.secondary_index_ids.len())
                .ok_or_else(|| MembershipError::new(MembershipErrorKind::InvalidRequest))?;
            if total_indexes > MAX_MEMBERSHIP_INDEXES {
                return invalid_request();
            }
        }
        Ok(Self { version, members })
    }

    /// Returns the positive membership version.
    pub fn version(&self) -> u64 {
        self.version
    }

    /// Returns the complete canonical member set.
    pub fn members(&self) -> &[MembershipMember] {
        &self.members
    }
}

impl Debug for Membership {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        formatter.write_str("Membership(<redacted>)")
    }
}

/// Lifecycle states usable by the U6 catalog coordinator.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum MembershipState {
    /// The active membership is statement-visible.
    Active,
    /// One complete next membership is durably prepared.
    UpdatingMembership,
}

/// The sole in-flight operation accepted by the U6 membership API.
#[derive(Clone, Eq, PartialEq)]
pub struct PendingMembershipOperation {
    token: MembershipOperationToken,
    base_metadata_version: u64,
    target_metadata_version: u64,
}

impl PendingMembershipOperation {
    /// Creates an exact update-membership operation.
    pub fn new(
        token: MembershipOperationToken,
        base_metadata_version: u64,
        target_metadata_version: u64,
    ) -> MembershipResult<Self> {
        if base_metadata_version == 0
            || base_metadata_version.checked_add(1) != Some(target_metadata_version)
        {
            return invalid_request();
        }
        Ok(Self {
            token,
            base_metadata_version,
            target_metadata_version,
        })
    }

    /// Returns the opaque operation token.
    pub fn token(&self) -> &MembershipOperationToken {
        &self.token
    }

    /// Returns the active metadata version before prepare.
    pub fn base_metadata_version(&self) -> u64 {
        self.base_metadata_version
    }

    /// Returns the prepared metadata version.
    pub fn target_metadata_version(&self) -> u64 {
        self.target_metadata_version
    }
}

impl Debug for PendingMembershipOperation {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        formatter.write_str("PendingMembershipOperation(<redacted>)")
    }
}

/// Protocol-neutral Region/Raft/Shard binding.
#[derive(Clone, Copy, Eq, PartialEq)]
pub struct MembershipRegionBinding {
    region_id: u64,
    region_epoch_version: u64,
    region_epoch_conf_version: u64,
    shard_id: u64,
    applied_metadata_version: u64,
}

impl MembershipRegionBinding {
    /// Creates a complete one-Region/one-Shard binding.
    pub fn new(
        region_id: u64,
        region_epoch_version: u64,
        region_epoch_conf_version: u64,
        shard_id: u64,
        applied_metadata_version: u64,
    ) -> MembershipResult<Self> {
        if region_id == 0
            || region_epoch_version == 0
            || region_epoch_conf_version == 0
            || shard_id != region_id
        {
            return invalid_request();
        }
        Ok(Self {
            region_id,
            region_epoch_version,
            region_epoch_conf_version,
            shard_id,
            applied_metadata_version,
        })
    }

    /// Returns the bound Region/Raft Group ID.
    pub fn region_id(self) -> u64 {
        self.region_id
    }

    /// Returns the Region epoch version.
    pub fn region_epoch_version(self) -> u64 {
        self.region_epoch_version
    }

    /// Returns the Region epoch configuration version.
    pub fn region_epoch_conf_version(self) -> u64 {
        self.region_epoch_conf_version
    }

    /// Returns the bound CSE Shard ID.
    pub fn shard_id(self) -> u64 {
        self.shard_id
    }

    /// Returns the metadata version applied by the Region mirror.
    pub fn applied_metadata_version(self) -> u64 {
        self.applied_metadata_version
    }
}

impl Debug for MembershipRegionBinding {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        formatter.write_str("MembershipRegionBinding(<redacted>)")
    }
}

/// Protocol-neutral physical partition method and key-layout contract.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum MembershipPartitionMethod {
    /// One fragment with no routing hash.
    Single,
    /// Unsigned routing value modulo the fragment count.
    HashModuloU64V1,
}

/// Immutable fragment count and physical key-layout selection.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct MembershipPartitioning {
    method: MembershipPartitionMethod,
    fragment_count: u32,
    fragmented_key_layout: bool,
}

impl MembershipPartitioning {
    /// Normalizes an old one-Region authority to fragment zero while retaining
    /// the version-one physical key format.
    pub fn legacy_single() -> Self {
        Self {
            method: MembershipPartitionMethod::Single,
            fragment_count: 1,
            fragmented_key_layout: false,
        }
    }

    /// Creates a new-format single-fragment authority using version-two keys.
    pub fn fragmented_single() -> Self {
        Self {
            method: MembershipPartitionMethod::Single,
            fragment_count: 1,
            fragmented_key_layout: true,
        }
    }

    /// Creates the frozen modulo-u64-v1 hash contract.
    pub fn hash_modulo_u64_v1(fragment_count: u32) -> MembershipResult<Self> {
        if fragment_count < 2 || fragment_count as usize > MAX_MEMBERSHIP_FRAGMENTS {
            return invalid_request();
        }
        Ok(Self {
            method: MembershipPartitionMethod::HashModuloU64V1,
            fragment_count,
            fragmented_key_layout: true,
        })
    }

    /// Returns the immutable partition method.
    pub fn method(self) -> MembershipPartitionMethod {
        self.method
    }

    /// Returns the number of canonical zero-based fragments.
    pub fn fragment_count(self) -> u32 {
        self.fragment_count
    }

    /// Returns whether catalog and data keys use the fragment-first format.
    pub fn uses_fragmented_key_layout(self) -> bool {
        self.fragmented_key_layout
    }

    /// Maps one unsigned routing value to a canonical fragment.
    pub fn route_fragment(self, routing_value: u64) -> u32 {
        match self.method {
            MembershipPartitionMethod::Single => 0,
            MembershipPartitionMethod::HashModuloU64V1 => {
                (routing_value % u64::from(self.fragment_count)) as u32
            }
        }
    }
}

/// One canonical fragment and its exact Region/Raft/Shard binding.
#[derive(Clone, Copy, Eq, PartialEq)]
pub struct MembershipFragmentBinding {
    fragment_id: u32,
    region_binding: MembershipRegionBinding,
}

impl MembershipFragmentBinding {
    /// Creates one binding. Canonical ordering is validated by the snapshot.
    pub fn new(fragment_id: u32, region_binding: MembershipRegionBinding) -> Self {
        Self {
            fragment_id,
            region_binding,
        }
    }

    /// Returns the zero-based fragment ID.
    pub fn fragment_id(self) -> u32 {
        self.fragment_id
    }

    /// Returns the exact Region/Raft/Shard binding.
    pub fn region_binding(self) -> MembershipRegionBinding {
        self.region_binding
    }
}

impl Debug for MembershipFragmentBinding {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        formatter.write_str("MembershipFragmentBinding(<redacted>)")
    }
}

/// Configured action when any capacity limit is reached.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum MembershipCapacityAction {
    /// Reject the operation.
    Reject,
    /// Admit only through the existing throttle policy.
    Throttle,
}

/// Current capacity status of the unsplittable Region.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum MembershipCapacityState {
    /// All observed dimensions are healthy.
    Healthy,
    /// At least one dimension is approaching its configured limit.
    ApproachingLimit,
    /// Growth is currently throttled.
    Throttled,
    /// Growth is currently rejected.
    Exhausted,
    /// A complete fresh observation is unavailable.
    Unknown,
}

/// Fixed capacity dimensions in authority order.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub enum MembershipCapacityDimension {
    /// Persisted user and index bytes.
    DataBytes,
    /// Logical write bytes per second.
    WriteBytesPerSecond,
    /// Logical requests per second.
    RequestsPerSecond,
    /// Retained Raft log bytes.
    RaftLogBytes,
    /// Snapshot bytes.
    SnapshotBytes,
    /// Projected recovery seconds.
    RecoverySeconds,
}

/// Complete finite capacity policy and observed status.
#[derive(Clone, Eq, PartialEq)]
pub struct MembershipCapacity {
    limits: [u64; 6],
    action: MembershipCapacityAction,
    state: MembershipCapacityState,
    usage: [u64; 6],
    limiting_dimensions: Vec<MembershipCapacityDimension>,
    observed_at_unix_millis: u64,
}

impl MembershipCapacity {
    /// Creates one complete bounded capacity projection.
    pub fn new(
        limits: [u64; 6],
        action: MembershipCapacityAction,
        state: MembershipCapacityState,
        usage: [u64; 6],
        limiting_dimensions: Vec<MembershipCapacityDimension>,
        observed_at_unix_millis: u64,
    ) -> MembershipResult<Self> {
        if limits.contains(&0) || limiting_dimensions.len() > 6 {
            return invalid_request();
        }
        let mut previous = None;
        for &dimension in &limiting_dimensions {
            if previous.is_some_and(|previous| dimension <= previous) {
                return invalid_request();
            }
            previous = Some(dimension);
        }
        Ok(Self {
            limits,
            action,
            state,
            usage,
            limiting_dimensions,
            observed_at_unix_millis,
        })
    }

    /// Returns the six finite capacity limits in authority order.
    pub fn limits(&self) -> &[u64; 6] {
        &self.limits
    }

    /// Returns the configured limit action.
    pub fn action(&self) -> MembershipCapacityAction {
        self.action
    }

    /// Returns the observed capacity state.
    pub fn state(&self) -> MembershipCapacityState {
        self.state
    }

    /// Returns the six observed usage values in authority order.
    pub fn usage(&self) -> &[u64; 6] {
        &self.usage
    }

    /// Returns every unique ascending limiting dimension.
    pub fn limiting_dimensions(&self) -> &[MembershipCapacityDimension] {
        &self.limiting_dimensions
    }

    /// Returns the authority observation wall-clock timestamp.
    pub fn observed_at_unix_millis(&self) -> u64 {
        self.observed_at_unix_millis
    }
}

impl Debug for MembershipCapacity {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        formatter.write_str("MembershipCapacity(<redacted>)")
    }
}

/// Supported placement predicate operators.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum MembershipPlacementOperator {
    /// Label value is in the configured set.
    In,
    /// Label value is not in the configured set.
    NotIn,
    /// Label key exists.
    Exists,
    /// Label key does not exist.
    NotExists,
}

/// One bounded placement constraint.
#[derive(Clone, Eq, PartialEq)]
pub struct MembershipPlacementConstraint {
    key: String,
    operator: MembershipPlacementOperator,
    values: Vec<String>,
}

impl MembershipPlacementConstraint {
    /// Creates one valid placement constraint.
    pub fn new(
        key: String,
        operator: MembershipPlacementOperator,
        values: Vec<String>,
    ) -> MembershipResult<Self> {
        validate_label(&key)?;
        if values.len() > MAX_CONSTRAINT_VALUES {
            return invalid_request();
        }
        let mut unique = HashSet::with_capacity(values.len());
        for value in &values {
            validate_label(value)?;
            if !unique.insert(value.as_str()) {
                return invalid_request();
            }
        }
        let valid_values = match operator {
            MembershipPlacementOperator::In | MembershipPlacementOperator::NotIn => {
                !values.is_empty()
            }
            MembershipPlacementOperator::Exists | MembershipPlacementOperator::NotExists => {
                values.is_empty()
            }
        };
        if !valid_values {
            return invalid_request();
        }
        Ok(Self {
            key,
            operator,
            values,
        })
    }

    /// Returns the bounded placement label key.
    pub fn key(&self) -> &str {
        &self.key
    }

    /// Returns the constraint operator.
    pub fn operator(&self) -> MembershipPlacementOperator {
        self.operator
    }

    /// Returns the bounded unique value set.
    pub fn values(&self) -> &[String] {
        &self.values
    }
}

impl Debug for MembershipPlacementConstraint {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        formatter.write_str("MembershipPlacementConstraint(<redacted>)")
    }
}

fn validate_label(value: &str) -> MembershipResult<()> {
    if value.is_empty() || value.len() > MAX_LABEL_BYTES {
        return invalid_request();
    }
    Ok(())
}

/// Complete bounded placement intent.
#[derive(Clone, Eq, PartialEq)]
pub struct MembershipPlacement {
    replica_count: u32,
    location_labels: Vec<String>,
    replica_constraints: Vec<MembershipPlacementConstraint>,
    leader_constraints: Vec<MembershipPlacementConstraint>,
}

impl MembershipPlacement {
    /// Creates one complete placement projection.
    pub fn new(
        replica_count: u32,
        location_labels: Vec<String>,
        replica_constraints: Vec<MembershipPlacementConstraint>,
        leader_constraints: Vec<MembershipPlacementConstraint>,
    ) -> MembershipResult<Self> {
        let total_constraints = replica_constraints
            .len()
            .checked_add(leader_constraints.len())
            .ok_or_else(|| MembershipError::new(MembershipErrorKind::InvalidRequest))?;
        if replica_count == 0
            || location_labels.len() > MAX_LOCATION_LABELS
            || total_constraints > MAX_PLACEMENT_CONSTRAINTS
        {
            return invalid_request();
        }
        let mut unique = HashSet::with_capacity(location_labels.len());
        for label in &location_labels {
            validate_label(label)?;
            if !unique.insert(label.to_ascii_lowercase()) {
                return invalid_request();
            }
        }
        Ok(Self {
            replica_count,
            location_labels,
            replica_constraints,
            leader_constraints,
        })
    }

    /// Returns the desired replica count.
    pub fn replica_count(&self) -> u32 {
        self.replica_count
    }

    /// Returns ordered unique failure-domain labels.
    pub fn location_labels(&self) -> &[String] {
        &self.location_labels
    }

    /// Returns constraints applied to every replica.
    pub fn replica_constraints(&self) -> &[MembershipPlacementConstraint] {
        &self.replica_constraints
    }

    /// Returns constraints additionally applied to the leader.
    pub fn leader_constraints(&self) -> &[MembershipPlacementConstraint] {
        &self.leader_constraints
    }
}

impl Debug for MembershipPlacement {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        formatter.write_str("MembershipPlacement(<redacted>)")
    }
}

/// Complete policy facts that must remain valid across membership changes.
#[derive(Clone, Eq, PartialEq)]
pub struct MembershipPolicy {
    capacity: MembershipCapacity,
    placement: MembershipPlacement,
}

impl MembershipPolicy {
    /// Creates a policy only when every split path is forbidden.
    pub fn new(
        split_forbidden: bool,
        capacity: MembershipCapacity,
        placement: MembershipPlacement,
    ) -> MembershipResult<Self> {
        if !split_forbidden {
            return invalid_request();
        }
        Ok(Self {
            capacity,
            placement,
        })
    }

    /// Returns the complete capacity projection.
    pub fn capacity(&self) -> &MembershipCapacity {
        &self.capacity
    }

    /// Returns the complete placement projection.
    pub fn placement(&self) -> &MembershipPlacement {
        &self.placement
    }
}

impl Debug for MembershipPolicy {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        formatter.write_str("MembershipPolicy(<redacted>)")
    }
}

/// Complete validated protocol-neutral projection of one PD authority record.
#[derive(Clone, Eq, PartialEq)]
pub struct MembershipSnapshot {
    identity: MembershipIdentity,
    metadata_version: u64,
    status_version: u64,
    state: MembershipState,
    active_membership: Membership,
    prepared_membership: Option<Membership>,
    pending_operation: Option<PendingMembershipOperation>,
    partitioning: MembershipPartitioning,
    fragment_bindings: Vec<MembershipFragmentBinding>,
    policy: MembershipPolicy,
}

impl MembershipSnapshot {
    /// Validates and constructs one complete authority snapshot.
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        identity: MembershipIdentity,
        metadata_version: u64,
        status_version: u64,
        state: MembershipState,
        active_membership: Membership,
        prepared_membership: Option<Membership>,
        pending_operation: Option<PendingMembershipOperation>,
        region_binding: MembershipRegionBinding,
        policy: MembershipPolicy,
    ) -> MembershipResult<Self> {
        Self::new_partitioned(
            identity,
            metadata_version,
            status_version,
            state,
            active_membership,
            prepared_membership,
            pending_operation,
            MembershipPartitioning::legacy_single(),
            vec![MembershipFragmentBinding::new(0, region_binding)],
            policy,
        )
    }

    /// Validates and constructs a complete fragment-aware authority snapshot.
    #[allow(clippy::too_many_arguments)]
    pub fn new_partitioned(
        identity: MembershipIdentity,
        metadata_version: u64,
        status_version: u64,
        state: MembershipState,
        active_membership: Membership,
        prepared_membership: Option<Membership>,
        pending_operation: Option<PendingMembershipOperation>,
        partitioning: MembershipPartitioning,
        fragment_bindings: Vec<MembershipFragmentBinding>,
        policy: MembershipPolicy,
    ) -> MembershipResult<Self> {
        if metadata_version == 0
            || status_version == 0
            || partitioning.fragment_count == 0
            || partitioning.fragment_count as usize > MAX_MEMBERSHIP_FRAGMENTS
            || fragment_bindings.len() != partitioning.fragment_count as usize
        {
            return invalid_request();
        }
        let mut region_ids = HashSet::with_capacity(fragment_bindings.len());
        let mut shard_ids = HashSet::with_capacity(fragment_bindings.len());
        for (index, fragment) in fragment_bindings.iter().enumerate() {
            if fragment.fragment_id != index as u32
                || fragment.region_binding.applied_metadata_version > metadata_version
                || !region_ids.insert(fragment.region_binding.region_id)
                || !shard_ids.insert(fragment.region_binding.shard_id)
            {
                return invalid_request();
            }
        }
        match state {
            MembershipState::Active => {
                if prepared_membership.is_some() || pending_operation.is_some() {
                    return invalid_request();
                }
            }
            MembershipState::UpdatingMembership => {
                let (Some(prepared), Some(operation)) =
                    (prepared_membership.as_ref(), pending_operation.as_ref())
                else {
                    return invalid_request();
                };
                if active_membership.version.checked_add(1) != Some(prepared.version)
                    || operation.target_metadata_version != metadata_version
                {
                    return invalid_request();
                }
            }
        }
        Ok(Self {
            identity,
            metadata_version,
            status_version,
            state,
            active_membership,
            prepared_membership,
            pending_operation,
            partitioning,
            fragment_bindings,
            policy,
        })
    }

    /// Returns the stable identity.
    pub fn identity(&self) -> MembershipIdentity {
        self.identity
    }

    /// Returns the authority metadata version.
    pub fn metadata_version(&self) -> u64 {
        self.metadata_version
    }

    /// Returns the independently advancing observed-status version.
    pub fn status_version(&self) -> u64 {
        self.status_version
    }

    /// Returns the validated lifecycle state.
    pub fn state(&self) -> MembershipState {
        self.state
    }

    /// Returns the complete active membership.
    pub fn active_membership(&self) -> &Membership {
        &self.active_membership
    }

    /// Returns the complete prepared membership while updating.
    pub fn prepared_membership(&self) -> Option<&Membership> {
        self.prepared_membership.as_ref()
    }

    /// Returns the exact pending operation while updating.
    pub fn pending_operation(&self) -> Option<&PendingMembershipOperation> {
        self.pending_operation.as_ref()
    }

    /// Returns the catalog-owning fragment-zero Region/Raft/Shard binding.
    ///
    /// This preserves the old catalog API while making the ownership rule
    /// explicit for a fragment-aware group.
    pub fn region_binding(&self) -> MembershipRegionBinding {
        self.fragment_bindings[0].region_binding
    }

    /// Returns the immutable partitioning and key-layout contract.
    pub fn partitioning(&self) -> MembershipPartitioning {
        self.partitioning
    }

    /// Returns every canonical binding ordered by fragment ID.
    pub fn fragment_bindings(&self) -> &[MembershipFragmentBinding] {
        &self.fragment_bindings
    }

    /// Returns one exact fragment binding.
    pub fn fragment_binding(&self, fragment_id: u32) -> Option<MembershipRegionBinding> {
        self.fragment_bindings
            .get(fragment_id as usize)
            .filter(|binding| binding.fragment_id == fragment_id)
            .map(|binding| binding.region_binding)
    }

    /// Maps one routing value to its exact fragment binding.
    pub fn route_binding(&self, routing_value: u64) -> (u32, MembershipRegionBinding) {
        let fragment_id = self.partitioning.route_fragment(routing_value);
        (
            fragment_id,
            self.fragment_bindings[fragment_id as usize].region_binding,
        )
    }

    /// Returns the validated split, capacity, and placement policy facts.
    pub fn policy(&self) -> &MembershipPolicy {
        &self.policy
    }
}

impl Debug for MembershipSnapshot {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        formatter.write_str("MembershipSnapshot(<redacted>)")
    }
}

/// Typed current-authority lookup request.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct GetMembershipRequest {
    identity: MembershipIdentity,
}

impl GetMembershipRequest {
    /// Creates one exact identity lookup.
    pub fn new(identity: MembershipIdentity) -> Self {
        Self { identity }
    }

    /// Returns the requested identity.
    pub fn identity(&self) -> MembershipIdentity {
        self.identity
    }
}

/// Typed current-authority lookup response.
#[derive(Clone, Eq, PartialEq)]
pub struct GetMembershipResponse {
    snapshot: Option<MembershipSnapshot>,
}

impl GetMembershipResponse {
    /// Validates the optional response identity.
    pub fn validate(
        request: &GetMembershipRequest,
        snapshot: Option<MembershipSnapshot>,
    ) -> MembershipResult<Self> {
        if snapshot
            .as_ref()
            .is_some_and(|snapshot| snapshot.identity != request.identity)
        {
            return invalid_response();
        }
        Ok(Self { snapshot })
    }

    /// Returns the current snapshot or `None` when the group is absent.
    pub fn snapshot(&self) -> Option<&MembershipSnapshot> {
        self.snapshot.as_ref()
    }

    /// Consumes the response and returns its optional snapshot.
    pub fn into_snapshot(self) -> Option<MembershipSnapshot> {
        self.snapshot
    }
}

impl Debug for GetMembershipResponse {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        formatter.write_str("GetMembershipResponse(<redacted>)")
    }
}

/// Typed request to durably prepare one complete next membership.
#[derive(Clone, Eq, PartialEq)]
pub struct PrepareMembershipRequest {
    identity: MembershipIdentity,
    expected_metadata_version: u64,
    active_membership: Membership,
    proposed_membership: Membership,
    operation_token: MembershipOperationToken,
}

impl PrepareMembershipRequest {
    /// Creates a request only for one consecutive complete membership.
    pub fn new(
        identity: MembershipIdentity,
        expected_metadata_version: u64,
        active_membership: Membership,
        proposed_membership: Membership,
        operation_token: MembershipOperationToken,
    ) -> MembershipResult<Self> {
        if expected_metadata_version == 0
            || expected_metadata_version.checked_add(2).is_none()
            || active_membership.version.checked_add(1) != Some(proposed_membership.version)
        {
            return invalid_request();
        }
        Ok(Self {
            identity,
            expected_metadata_version,
            active_membership,
            proposed_membership,
            operation_token,
        })
    }

    /// Returns the exact identity.
    pub fn identity(&self) -> MembershipIdentity {
        self.identity
    }

    /// Returns the active metadata CAS version.
    pub fn expected_metadata_version(&self) -> u64 {
        self.expected_metadata_version
    }

    /// Returns the expected complete base membership.
    pub fn active_membership(&self) -> &Membership {
        &self.active_membership
    }

    /// Returns the complete proposed membership.
    pub fn proposed_membership(&self) -> &Membership {
        &self.proposed_membership
    }

    /// Returns the fixed idempotency token.
    pub fn operation_token(&self) -> &MembershipOperationToken {
        &self.operation_token
    }
}

impl Debug for PrepareMembershipRequest {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        formatter.write_str("PrepareMembershipRequest(<redacted>)")
    }
}

/// Exact durable outcome returned by a prepare or its idempotent replay.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum PrepareMembershipOutcome {
    /// The target membership is prepared and not active.
    Prepared,
    /// The exact token was already committed.
    Committed,
    /// The exact token was already aborted.
    Aborted,
}

/// Typed validated prepare response.
#[derive(Clone, Eq, PartialEq)]
pub struct PrepareMembershipResponse {
    outcome: PrepareMembershipOutcome,
    snapshot: MembershipSnapshot,
}

impl PrepareMembershipResponse {
    /// Validates a normal prepare response or exact terminal replay.
    pub fn validate(
        request: &PrepareMembershipRequest,
        snapshot: MembershipSnapshot,
    ) -> MembershipResult<Self> {
        if snapshot.identity != request.identity {
            return invalid_response();
        }
        let prepared_metadata_version = request.expected_metadata_version + 1;
        let finalized_metadata_version = request.expected_metadata_version + 2;
        let outcome = match snapshot.state {
            MembershipState::UpdatingMembership
                if snapshot.metadata_version == prepared_metadata_version
                    && snapshot.active_membership == request.active_membership
                    && snapshot.prepared_membership.as_ref()
                        == Some(&request.proposed_membership)
                    && snapshot
                        .pending_operation
                        .as_ref()
                        .is_some_and(|operation| {
                            operation.token == request.operation_token
                                && operation.base_metadata_version
                                    == request.expected_metadata_version
                                && operation.target_metadata_version == prepared_metadata_version
                        }) =>
            {
                PrepareMembershipOutcome::Prepared
            }
            MembershipState::Active
                if snapshot.metadata_version == finalized_metadata_version
                    && snapshot.active_membership == request.proposed_membership =>
            {
                PrepareMembershipOutcome::Committed
            }
            MembershipState::Active
                if snapshot.metadata_version == finalized_metadata_version
                    && snapshot.active_membership == request.active_membership =>
            {
                PrepareMembershipOutcome::Aborted
            }
            _ => return invalid_response(),
        };
        Ok(Self { outcome, snapshot })
    }

    /// Returns the exact durable outcome.
    pub fn outcome(&self) -> PrepareMembershipOutcome {
        self.outcome
    }

    /// Returns the complete validated authority snapshot.
    pub fn snapshot(&self) -> &MembershipSnapshot {
        &self.snapshot
    }
}

impl Debug for PrepareMembershipResponse {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("PrepareMembershipResponse")
            .field("outcome", &self.outcome)
            .field("snapshot", &"<redacted>")
            .finish()
    }
}

macro_rules! finalization_types {
    ($request:ident, $response:ident, $expected:ident) => {
        /// Typed request for one exact prepared-membership finalization.
        #[derive(Clone, Eq, PartialEq)]
        pub struct $request {
            identity: MembershipIdentity,
            expected_metadata_version: u64,
            active_membership: Membership,
            proposed_membership: Membership,
            operation_token: MembershipOperationToken,
        }

        impl $request {
            /// Creates one complete exact-token finalization request.
            pub fn new(
                identity: MembershipIdentity,
                expected_metadata_version: u64,
                active_membership: Membership,
                proposed_membership: Membership,
                operation_token: MembershipOperationToken,
            ) -> MembershipResult<Self> {
                if expected_metadata_version == 0
                    || expected_metadata_version.checked_add(1).is_none()
                    || active_membership.version.checked_add(1) != Some(proposed_membership.version)
                {
                    return invalid_request();
                }
                Ok(Self {
                    identity,
                    expected_metadata_version,
                    active_membership,
                    proposed_membership,
                    operation_token,
                })
            }

            /// Returns the exact identity.
            pub fn identity(&self) -> MembershipIdentity {
                self.identity
            }

            /// Returns the prepared metadata CAS version.
            pub fn expected_metadata_version(&self) -> u64 {
                self.expected_metadata_version
            }

            /// Returns the complete base membership.
            pub fn active_membership(&self) -> &Membership {
                &self.active_membership
            }

            /// Returns the complete prepared membership.
            pub fn proposed_membership(&self) -> &Membership {
                &self.proposed_membership
            }

            /// Returns the fixed idempotency token.
            pub fn operation_token(&self) -> &MembershipOperationToken {
                &self.operation_token
            }
        }

        impl Debug for $request {
            fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
                formatter.write_str(concat!(stringify!($request), "(<redacted>)"))
            }
        }

        /// Typed validated finalization response.
        #[derive(Clone, Eq, PartialEq)]
        pub struct $response {
            snapshot: MembershipSnapshot,
        }

        impl $response {
            /// Validates the exact terminal active snapshot.
            pub fn validate(
                request: &$request,
                snapshot: MembershipSnapshot,
            ) -> MembershipResult<Self> {
                if snapshot.identity != request.identity
                    || snapshot.metadata_version != request.expected_metadata_version + 1
                    || snapshot.state != MembershipState::Active
                    || snapshot.active_membership != request.$expected
                {
                    return invalid_response();
                }
                Ok(Self { snapshot })
            }

            /// Returns the complete validated active snapshot.
            pub fn snapshot(&self) -> &MembershipSnapshot {
                &self.snapshot
            }
        }

        impl Debug for $response {
            fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
                formatter.write_str(concat!(stringify!($response), "(<redacted>)"))
            }
        }
    };
}

finalization_types!(
    CommitMembershipRequest,
    CommitMembershipResponse,
    proposed_membership
);
finalization_types!(
    AbortMembershipRequest,
    AbortMembershipResponse,
    active_membership
);

/// Fixed membership call operation used by bounded metrics.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum MembershipCallOperation {
    /// Current-authority lookup.
    Get,
    /// Prepare one complete next membership.
    Prepare,
    /// Publish the exact prepared membership.
    Commit,
    /// Discard the exact prepared membership.
    Abort,
}

/// Fixed membership call outcome used by bounded metrics.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum MembershipCallOutcome {
    /// A complete response passed validation.
    Success,
    /// The requested identity is absent.
    NotFound,
    /// Typed semantic facts conflict.
    Conflict,
    /// Typed policy rejected the operation.
    Rejected,
    /// A request or response violated the local contract.
    Invalid,
    /// A read call may be retried.
    Retryable,
    /// A mutation requires exact-token reconciliation.
    Ambiguous,
    /// A terminal transport failure occurred.
    Transport,
}

impl From<MembershipErrorKind> for MembershipCallOutcome {
    fn from(kind: MembershipErrorKind) -> Self {
        match kind {
            MembershipErrorKind::NotFound => Self::NotFound,
            MembershipErrorKind::Conflict => Self::Conflict,
            MembershipErrorKind::Rejected => Self::Rejected,
            MembershipErrorKind::InvalidRequest | MembershipErrorKind::InvalidResponse => {
                Self::Invalid
            }
            MembershipErrorKind::RetryableTransport => Self::Retryable,
            MembershipErrorKind::AmbiguousTransport => Self::Ambiguous,
            MembershipErrorKind::Transport => Self::Transport,
        }
    }
}

/// Fixed-cardinality membership call counts for test and gate evidence.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct MembershipCallCounts {
    /// GET calls made to the concrete adapter.
    pub get: u64,
    /// PREPARE calls made to the concrete adapter.
    pub prepare: u64,
    /// COMMIT calls made to the concrete adapter.
    pub commit: u64,
    /// ABORT calls made to the concrete adapter.
    pub abort: u64,
    /// Calls with complete validated success responses.
    pub success: u64,
    /// GET calls which found no group.
    pub not_found: u64,
    /// Typed semantic conflicts.
    pub conflict: u64,
    /// Typed policy rejections.
    pub rejected: u64,
    /// Invalid local requests or authority responses.
    pub invalid: u64,
    /// Retryable read-only transport failures.
    pub retryable: u64,
    /// Ambiguous mutating transport failures.
    pub ambiguous: u64,
    /// Terminal transport failures.
    pub transport: u64,
}

/// Process-scoped recorder shared by one concrete membership adapter.
#[derive(Default)]
pub struct MembershipCallMetrics {
    get: AtomicU64,
    prepare: AtomicU64,
    commit: AtomicU64,
    abort: AtomicU64,
    success: AtomicU64,
    not_found: AtomicU64,
    conflict: AtomicU64,
    rejected: AtomicU64,
    invalid: AtomicU64,
    retryable: AtomicU64,
    ambiguous: AtomicU64,
    transport: AtomicU64,
}

impl MembershipCallMetrics {
    /// Records one completed adapter call with fixed dimensions.
    pub fn record(&self, operation: MembershipCallOperation, outcome: MembershipCallOutcome) {
        match operation {
            MembershipCallOperation::Get => &self.get,
            MembershipCallOperation::Prepare => &self.prepare,
            MembershipCallOperation::Commit => &self.commit,
            MembershipCallOperation::Abort => &self.abort,
        }
        .fetch_add(1, Ordering::Relaxed);
        match outcome {
            MembershipCallOutcome::Success => &self.success,
            MembershipCallOutcome::NotFound => &self.not_found,
            MembershipCallOutcome::Conflict => &self.conflict,
            MembershipCallOutcome::Rejected => &self.rejected,
            MembershipCallOutcome::Invalid => &self.invalid,
            MembershipCallOutcome::Retryable => &self.retryable,
            MembershipCallOutcome::Ambiguous => &self.ambiguous,
            MembershipCallOutcome::Transport => &self.transport,
        }
        .fetch_add(1, Ordering::Relaxed);
        record_membership_call(operation, outcome);
    }

    /// Returns one bounded copyable evidence snapshot.
    pub fn snapshot(&self) -> MembershipCallCounts {
        MembershipCallCounts {
            get: self.get.load(Ordering::Relaxed),
            prepare: self.prepare.load(Ordering::Relaxed),
            commit: self.commit.load(Ordering::Relaxed),
            abort: self.abort.load(Ordering::Relaxed),
            success: self.success.load(Ordering::Relaxed),
            not_found: self.not_found.load(Ordering::Relaxed),
            conflict: self.conflict.load(Ordering::Relaxed),
            rejected: self.rejected.load(Ordering::Relaxed),
            invalid: self.invalid.load(Ordering::Relaxed),
            retryable: self.retryable.load(Ordering::Relaxed),
            ambiguous: self.ambiguous.load(Ordering::Relaxed),
            transport: self.transport.load(Ordering::Relaxed),
        }
    }
}

impl Debug for MembershipCallMetrics {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        formatter.write_str("MembershipCallMetrics(<redacted>)")
    }
}

/// Object-safe Table Group membership capability consumed by catalog runtime.
pub trait MembershipApi: Send + Sync {
    /// Loads the current authority snapshot by complete identity.
    fn get(
        &self,
        request: GetMembershipRequest,
    ) -> BoxFuture<'_, MembershipResult<GetMembershipResponse>>;

    /// Durably prepares one complete next membership.
    fn prepare(
        &self,
        request: PrepareMembershipRequest,
    ) -> BoxFuture<'_, MembershipResult<PrepareMembershipResponse>>;

    /// Publishes the exact prepared membership.
    fn commit(
        &self,
        request: CommitMembershipRequest,
    ) -> BoxFuture<'_, MembershipResult<CommitMembershipResponse>>;

    /// Discards the exact prepared membership.
    fn abort(
        &self,
        request: AbortMembershipRequest,
    ) -> BoxFuture<'_, MembershipResult<AbortMembershipResponse>>;

    /// Returns fixed-cardinality call evidence.
    fn call_counts(&self) -> MembershipCallCounts;
}

/// Shared object-safe membership capability.
pub type MembershipApiHandle = Arc<dyn MembershipApi>;

#[cfg(test)]
mod tests {
    use std::io;

    use super::*;

    fn identity() -> MembershipIdentity {
        MembershipIdentity::new(7, 11).unwrap()
    }

    fn membership(version: u64, table_id: u64) -> Membership {
        Membership::new(
            version,
            vec![MembershipMember::new(table_id, 0, vec![table_id + 100]).unwrap()],
        )
        .unwrap()
    }

    fn policy() -> MembershipPolicy {
        MembershipPolicy::new(
            true,
            MembershipCapacity::new(
                [1; 6],
                MembershipCapacityAction::Reject,
                MembershipCapacityState::Healthy,
                [0; 6],
                vec![],
                1,
            )
            .unwrap(),
            MembershipPlacement::new(1, vec![], vec![], vec![]).unwrap(),
        )
        .unwrap()
    }

    fn snapshot(
        metadata_version: u64,
        state: MembershipState,
        active: Membership,
        prepared: Option<Membership>,
        operation: Option<PendingMembershipOperation>,
    ) -> MembershipSnapshot {
        MembershipSnapshot::new(
            identity(),
            metadata_version,
            1,
            state,
            active,
            prepared,
            operation,
            MembershipRegionBinding::new(99, 1, 1, 99, 2).unwrap(),
            policy(),
        )
        .unwrap()
    }

    #[test]
    fn membership_and_policy_inputs_are_strictly_bounded_and_canonical() {
        assert_eq!(
            MembershipIdentity::new(0, 0).unwrap_err().kind(),
            MembershipErrorKind::InvalidRequest
        );
        MembershipOperationToken::from_slice(&[1; 31]).unwrap_err();
        MembershipMember::new(1, 0, vec![3, 2]).unwrap_err();

        let members = vec![
            MembershipMember::new(2, 0, vec![]).unwrap(),
            MembershipMember::new(1, 0, vec![]).unwrap(),
        ];
        Membership::new(1, members).unwrap_err();
        MembershipCapacity::new(
            [1; 6],
            MembershipCapacityAction::Reject,
            MembershipCapacityState::Healthy,
            [0; 6],
            vec![
                MembershipCapacityDimension::RecoverySeconds,
                MembershipCapacityDimension::DataBytes,
            ],
            0,
        )
        .unwrap_err();
        MembershipPlacement::new(1, vec!["Zone".into(), "zone".into()], vec![], vec![])
            .unwrap_err();
        MembershipPlacementConstraint::new(
            "zone".into(),
            MembershipPlacementOperator::Exists,
            vec!["a".into()],
        )
        .unwrap_err();
    }

    #[test]
    fn partitioned_snapshot_requires_complete_unique_canonical_bindings() {
        let partitioning = MembershipPartitioning::hash_modulo_u64_v1(9).unwrap();
        let bindings = (0..9)
            .map(|fragment_id| {
                MembershipFragmentBinding::new(
                    fragment_id,
                    MembershipRegionBinding::new(
                        100 + u64::from(fragment_id),
                        1,
                        1,
                        100 + u64::from(fragment_id),
                        2,
                    )
                    .unwrap(),
                )
            })
            .collect::<Vec<_>>();
        let snapshot = MembershipSnapshot::new_partitioned(
            identity(),
            2,
            1,
            MembershipState::Active,
            membership(1, 100),
            None,
            None,
            partitioning,
            bindings.clone(),
            policy(),
        )
        .unwrap();
        assert_eq!(snapshot.region_binding().region_id(), 100);
        assert_eq!(snapshot.route_binding(13).0, 4);
        assert_eq!(snapshot.route_binding(13).1.region_id(), 104);

        let mut missing = bindings.clone();
        missing.pop();
        MembershipSnapshot::new_partitioned(
            identity(),
            2,
            1,
            MembershipState::Active,
            membership(1, 100),
            None,
            None,
            partitioning,
            missing,
            policy(),
        )
        .unwrap_err();

        let mut duplicate = bindings;
        duplicate[8] = MembershipFragmentBinding::new(8, duplicate[7].region_binding());
        MembershipSnapshot::new_partitioned(
            identity(),
            2,
            1,
            MembershipState::Active,
            membership(1, 100),
            None,
            None,
            partitioning,
            duplicate,
            policy(),
        )
        .unwrap_err();
    }

    #[test]
    fn response_validation_accepts_only_exact_prepare_commit_and_abort_states() {
        let active = membership(1, 100);
        let proposed = membership(2, 101);
        let token = MembershipOperationToken::new([7; 32]);
        let prepare = PrepareMembershipRequest::new(
            identity(),
            2,
            active.clone(),
            proposed.clone(),
            token.clone(),
        )
        .unwrap();
        let pending = PendingMembershipOperation::new(token.clone(), 2, 3).unwrap();
        let prepared = snapshot(
            3,
            MembershipState::UpdatingMembership,
            active.clone(),
            Some(proposed.clone()),
            Some(pending),
        );
        assert_eq!(
            PrepareMembershipResponse::validate(&prepare, prepared)
                .unwrap()
                .outcome(),
            PrepareMembershipOutcome::Prepared
        );
        assert_eq!(
            PrepareMembershipResponse::validate(
                &prepare,
                snapshot(4, MembershipState::Active, proposed.clone(), None, None),
            )
            .unwrap()
            .outcome(),
            PrepareMembershipOutcome::Committed
        );
        assert_eq!(
            PrepareMembershipResponse::validate(
                &prepare,
                snapshot(4, MembershipState::Active, active.clone(), None, None),
            )
            .unwrap()
            .outcome(),
            PrepareMembershipOutcome::Aborted
        );

        let commit = CommitMembershipRequest::new(
            identity(),
            3,
            active.clone(),
            proposed.clone(),
            token.clone(),
        )
        .unwrap();
        CommitMembershipResponse::validate(
            &commit,
            snapshot(4, MembershipState::Active, proposed.clone(), None, None),
        )
        .unwrap();
        CommitMembershipResponse::validate(
            &commit,
            snapshot(4, MembershipState::Active, active.clone(), None, None),
        )
        .unwrap_err();

        let abort =
            AbortMembershipRequest::new(identity(), 3, active.clone(), proposed, token).unwrap();
        AbortMembershipResponse::validate(
            &abort,
            snapshot(4, MembershipState::Active, active, None, None),
        )
        .unwrap();
    }

    #[test]
    fn errors_metrics_and_diagnostics_are_typed_bounded_and_redacted() {
        let error = MembershipError::with_source(
            MembershipErrorKind::AmbiguousTransport,
            io::Error::other("operation-token-and-identity-secret"),
        );
        assert!(error.is_ambiguous());
        assert!(!error.is_retryable());
        assert!(error.source().is_some());
        assert!(
            !error
                .to_string()
                .contains("operation-token-and-identity-secret")
        );
        assert!(!format!("{error:?}").contains("operation-token-and-identity-secret"));

        let metrics = MembershipCallMetrics::default();
        metrics.record(MembershipCallOperation::Get, MembershipCallOutcome::Success);
        metrics.record(
            MembershipCallOperation::Commit,
            MembershipCallOutcome::Ambiguous,
        );
        assert_eq!(
            metrics.snapshot(),
            MembershipCallCounts {
                get: 1,
                commit: 1,
                success: 1,
                ambiguous: 1,
                ..MembershipCallCounts::default()
            }
        );

        let token = MembershipOperationToken::new([42; 32]);
        let active = membership(1, 100);
        let proposed = membership(2, 101);
        let request =
            PrepareMembershipRequest::new(identity(), 2, active, proposed, token).unwrap();
        for diagnostic in [
            format!("{:?}", identity()),
            format!("{:?}", request.operation_token()),
            format!("{request:?}"),
            format!("{:?}", policy()),
        ] {
            for forbidden in ["7", "11", "42", "100", "101"] {
                assert!(!diagnostic.contains(forbidden));
            }
        }
    }
}
