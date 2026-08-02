// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{collections::HashSet, convert::TryFrom, fmt, sync::Arc};

use kvproto::{
    kvrpcpb::{Context, IsolationLevel},
    metapb::RegionEpoch,
};
use rfstore::store::table_group::{CatalogTransitionProof, TableGroupSnapshot};
use txn_types::{Key, TimeStamp, Value};

const MAX_CATALOG_TRANSITION_TOKEN_BYTES: usize = 64;
const MAX_PESSIMISTIC_LOCK_KEYS: usize = 4_096;
const MAX_PESSIMISTIC_LOCK_KEY_BYTES: u64 = 64 * 1024 * 1024;
const MAX_PESSIMISTIC_LOCK_RESULT_BYTES: u64 = 64 * 1024 * 1024;

/// Process-scoped local transaction runtime state.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(u8)]
pub enum RuntimeState {
    Disabled,
    Starting,
    Running,
    ShuttingDown,
    Stopped,
}

impl RuntimeState {
    pub(super) fn from_u8(state: u8) -> Self {
        match state {
            state if state == Self::Disabled as u8 => Self::Disabled,
            state if state == Self::Starting as u8 => Self::Starting,
            state if state == Self::Running as u8 => Self::Running,
            state if state == Self::ShuttingDown as u8 => Self::ShuttingDown,
            state if state == Self::Stopped as u8 => Self::Stopped,
            _ => unreachable!("local transaction runtime stores only RuntimeState values"),
        }
    }
}

/// Single-owner transaction lifecycle state.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum TransactionState {
    Active,
    Committing,
    RollingBack,
    Committed,
    RolledBack,
    Undetermined,
}

/// Transaction concurrency and lock behavior.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum TransactionMode {
    Optimistic,
    Pessimistic,
}

/// A fixed operation class used by state errors and bounded metrics.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum TransactionOperation {
    ValidateLocality,
    Get,
    Scan,
    PessimisticLock,
    Mutate,
    Savepoint,
    Commit,
    Rollback,
}

/// One encoded key and its requested pessimistic-lock behavior.
#[derive(Clone, Eq, PartialEq)]
pub struct PessimisticLockIntent {
    pub(super) key: Key,
    pub(super) should_not_exist: bool,
    pub(super) need_value: bool,
}

impl PessimisticLockIntent {
    /// Constructs one intent. Insert validation and current-value retrieval are
    /// mutually exclusive because they describe absent and existing keys.
    pub fn new(
        key: Key,
        should_not_exist: bool,
        need_value: bool,
    ) -> std::result::Result<Self, PessimisticLockValidation> {
        if should_not_exist && need_value {
            return Err(PessimisticLockValidation::ConflictingIntent);
        }
        Ok(Self {
            key,
            should_not_exist,
            need_value,
        })
    }

    /// Constructs the legacy lock-only intent used by callers that need no
    /// current value and do not require an absent key.
    pub fn lock_only(key: Key) -> Self {
        Self {
            key,
            should_not_exist: false,
            need_value: false,
        }
    }

    pub fn should_not_exist(&self) -> bool {
        self.should_not_exist
    }

    pub fn need_value(&self) -> bool {
        self.need_value
    }
}

impl fmt::Debug for PessimisticLockIntent {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("PessimisticLockIntent")
            .field("key", &"<redacted>")
            .field("should_not_exist", &self.should_not_exist)
            .field("need_value", &self.need_value)
            .finish()
    }
}

/// One bounded pessimistic-lock request for encoded keys in the pinned Region.
#[derive(Clone, Eq, PartialEq)]
pub struct PessimisticLockRequest {
    pub(super) intents: Vec<PessimisticLockIntent>,
    pub(super) primary_key: Key,
    pub(super) for_update_ts: TimeStamp,
    pub(super) lock_ttl_millis: u64,
    pub(super) wait_timeout_millis: Option<u64>,
    pub(super) lock_only_if_exists: bool,
}

impl PessimisticLockRequest {
    /// Creates a request whose keys use legacy lock-only semantics. Runtime
    /// validation preserves the existing no-value caller contract.
    pub fn new(
        keys: Vec<Key>,
        primary_key: Key,
        for_update_ts: TimeStamp,
        lock_ttl_millis: u64,
        wait_timeout_millis: Option<u64>,
    ) -> Self {
        Self {
            intents: keys
                .into_iter()
                .map(PessimisticLockIntent::lock_only)
                .collect(),
            primary_key,
            for_update_ts,
            lock_ttl_millis,
            wait_timeout_millis,
            lock_only_if_exists: false,
        }
    }

    /// Creates a checked request with one result position per ordered intent.
    pub fn with_intents(
        intents: Vec<PessimisticLockIntent>,
        primary_key: Key,
        for_update_ts: TimeStamp,
        lock_ttl_millis: u64,
        wait_timeout_millis: Option<u64>,
    ) -> std::result::Result<Self, PessimisticLockValidation> {
        Self::with_limits(
            intents,
            primary_key,
            for_update_ts,
            lock_ttl_millis,
            wait_timeout_millis,
            false,
            MAX_PESSIMISTIC_LOCK_KEYS,
            MAX_PESSIMISTIC_LOCK_KEY_BYTES,
        )
    }

    /// Creates a checked current-value request that leaves absent keys
    /// unlocked. Every intent must request the current value of an existing
    /// key; Storage still returns one ordered result position per intent.
    pub fn with_existing_intents(
        intents: Vec<PessimisticLockIntent>,
        primary_key: Key,
        for_update_ts: TimeStamp,
        lock_ttl_millis: u64,
        wait_timeout_millis: Option<u64>,
    ) -> std::result::Result<Self, PessimisticLockValidation> {
        Self::with_limits(
            intents,
            primary_key,
            for_update_ts,
            lock_ttl_millis,
            wait_timeout_millis,
            true,
            MAX_PESSIMISTIC_LOCK_KEYS,
            MAX_PESSIMISTIC_LOCK_KEY_BYTES,
        )
    }

    fn with_limits(
        intents: Vec<PessimisticLockIntent>,
        primary_key: Key,
        for_update_ts: TimeStamp,
        lock_ttl_millis: u64,
        wait_timeout_millis: Option<u64>,
        lock_only_if_exists: bool,
        maximum_keys: usize,
        maximum_key_bytes: u64,
    ) -> std::result::Result<Self, PessimisticLockValidation> {
        if intents.is_empty() {
            return Err(PessimisticLockValidation::EmptyKeys);
        }
        if intents.len() > maximum_keys {
            return Err(PessimisticLockValidation::RequestCount);
        }
        if lock_only_if_exists
            && intents
                .iter()
                .any(|intent| intent.should_not_exist || !intent.need_value)
        {
            return Err(PessimisticLockValidation::ConflictingIntent);
        }
        let mut distinct_keys = HashSet::with_capacity(intents.len());
        for intent in &intents {
            if !distinct_keys.insert(&intent.key) {
                return Err(PessimisticLockValidation::DuplicateIntent);
            }
        }
        let key_bytes = intents.iter().try_fold(0_u64, |total, intent| {
            let key_bytes = u64::try_from(intent.key.len())
                .map_err(|_| PessimisticLockValidation::RequestBytes)?;
            total
                .checked_add(key_bytes)
                .ok_or(PessimisticLockValidation::RequestBytes)
        })?;
        if key_bytes > maximum_key_bytes {
            return Err(PessimisticLockValidation::RequestBytes);
        }
        Ok(Self {
            intents,
            primary_key,
            for_update_ts,
            lock_ttl_millis,
            wait_timeout_millis,
            lock_only_if_exists,
        })
    }

    pub fn key_count(&self) -> usize {
        self.intents.len()
    }

    pub fn for_update_ts(&self) -> TimeStamp {
        self.for_update_ts
    }

    pub fn lock_ttl_millis(&self) -> u64 {
        self.lock_ttl_millis
    }

    pub fn wait_timeout_millis(&self) -> Option<u64> {
        self.wait_timeout_millis
    }

    /// Returns whether Storage must leave absent keys unlocked.
    pub fn lock_only_if_exists(&self) -> bool {
        self.lock_only_if_exists
    }

    #[cfg(test)]
    pub(crate) fn encoded_keys_for_test(&self) -> Vec<Vec<u8>> {
        self.intents
            .iter()
            .map(|intent| intent.key.as_encoded().to_vec())
            .collect()
    }

    #[cfg(test)]
    pub(crate) fn encoded_intents_for_test(&self) -> Vec<(Vec<u8>, bool, bool)> {
        self.intents
            .iter()
            .map(|intent| {
                (
                    intent.key.as_encoded().to_vec(),
                    intent.should_not_exist,
                    intent.need_value,
                )
            })
            .collect()
    }

    #[cfg(test)]
    pub(crate) fn primary_key_for_test(&self) -> &Key {
        &self.primary_key
    }
}

impl fmt::Debug for PessimisticLockRequest {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let should_not_exist = self
            .intents
            .iter()
            .filter(|intent| intent.should_not_exist)
            .count();
        let need_value = self
            .intents
            .iter()
            .filter(|intent| intent.need_value)
            .count();
        formatter
            .debug_struct("PessimisticLockRequest")
            .field("intents", &"<redacted>")
            .field("primary_key", &"<redacted>")
            .field("key_count", &self.intents.len())
            .field("should_not_exist", &should_not_exist)
            .field("need_value", &need_value)
            .field("for_update_ts", &self.for_update_ts)
            .field("lock_ttl_millis", &self.lock_ttl_millis)
            .field("wait_timeout_millis", &self.wait_timeout_millis)
            .field("lock_only_if_exists", &self.lock_only_if_exists)
            .finish()
    }
}

/// A complete ordered pessimistic-lock result with bounded owned values.
#[derive(Clone, Eq, PartialEq)]
pub struct PessimisticLockBatchResult {
    values: Vec<Option<Value>>,
    retained_value_bytes: u64,
    for_update_ts: TimeStamp,
}

impl PessimisticLockBatchResult {
    /// Validates one result position per intent before exposing any value to a
    /// caller. Non-value intents cannot carry a value.
    pub(super) fn new(
        intents: &[PessimisticLockIntent],
        values: Vec<Option<Value>>,
        maximum_value_bytes: u64,
        for_update_ts: TimeStamp,
    ) -> std::result::Result<Self, PessimisticLockValidation> {
        if intents.len() != values.len() || values.len() > MAX_PESSIMISTIC_LOCK_KEYS {
            return Err(PessimisticLockValidation::ResultCount);
        }
        let maximum_value_bytes = maximum_value_bytes.min(MAX_PESSIMISTIC_LOCK_RESULT_BYTES);
        let mut retained_value_bytes = 0_u64;
        for (intent, value) in intents.iter().zip(&values) {
            if !intent.need_value && value.is_some() {
                return Err(PessimisticLockValidation::ResultKind);
            }
            if let Some(value) = value {
                let value_bytes = u64::try_from(value.len())
                    .map_err(|_| PessimisticLockValidation::ResultBytes)?;
                retained_value_bytes = retained_value_bytes
                    .checked_add(value_bytes)
                    .ok_or(PessimisticLockValidation::ResultBytes)?;
                if retained_value_bytes > maximum_value_bytes {
                    return Err(PessimisticLockValidation::ResultBytes);
                }
            }
        }
        Ok(Self {
            values,
            retained_value_bytes,
            for_update_ts,
        })
    }

    pub fn len(&self) -> usize {
        self.values.len()
    }

    pub fn is_empty(&self) -> bool {
        self.values.is_empty()
    }

    pub fn retained_value_bytes(&self) -> u64 {
        self.retained_value_bytes
    }

    /// Returns the timestamp at which Storage evaluated this successful lock
    /// batch. A caller must carry it into later lock requests in the same
    /// pessimistic transaction.
    pub fn for_update_ts(&self) -> TimeStamp {
        self.for_update_ts
    }

    pub fn values(&self) -> &[Option<Value>] {
        &self.values
    }

    pub fn into_values(self) -> Vec<Option<Value>> {
        self.values
    }

    #[cfg(test)]
    pub(crate) fn for_test(
        request: &PessimisticLockRequest,
        values: Vec<Option<Value>>,
        maximum_value_bytes: u64,
    ) -> std::result::Result<Self, PessimisticLockValidation> {
        Self::new(
            &request.intents,
            values,
            maximum_value_bytes,
            request.for_update_ts,
        )
    }

    #[cfg(test)]
    pub(crate) fn for_test_with_for_update_ts(
        request: &PessimisticLockRequest,
        values: Vec<Option<Value>>,
        maximum_value_bytes: u64,
        for_update_ts: TimeStamp,
    ) -> std::result::Result<Self, PessimisticLockValidation> {
        Self::new(&request.intents, values, maximum_value_bytes, for_update_ts)
    }
}

impl fmt::Debug for PessimisticLockBatchResult {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let value_count = self.values.iter().filter(|value| value.is_some()).count();
        formatter
            .debug_struct("PessimisticLockBatchResult")
            .field("values", &"<redacted>")
            .field("result_count", &self.values.len())
            .field("value_count", &value_count)
            .field("retained_value_bytes", &self.retained_value_bytes)
            .field("for_update_ts", &self.for_update_ts)
            .finish()
    }
}

/// One local transaction begin request without scheduler or Raft controls.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct BeginRequest {
    region_id: u64,
    route: Option<BeginTableGroupRoute>,
    mode: TransactionMode,
    isolation_level: IsolationLevel,
}

/// One bounded logical Table Group route selected before transaction begin.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct BeginTableGroupRoute {
    keyspace_id: u32,
    table_group_id: u64,
    routing_value: u64,
}

impl BeginTableGroupRoute {
    pub fn keyspace_id(self) -> u32 {
        self.keyspace_id
    }

    pub fn table_group_id(self) -> u64 {
        self.table_group_id
    }

    pub fn routing_value(self) -> u64 {
        self.routing_value
    }
}

/// Fixed reason a catalog-transition request cannot be constructed.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CatalogTransitionRequestValidation {
    Region,
    OperationToken,
    MetadataVersions,
    MembershipVersions,
}

/// One bounded request for the exact PREPARED catalog transition capability.
#[derive(Clone, Eq, PartialEq)]
pub struct CatalogTransitionRequest {
    region_id: u64,
    operation_token: Vec<u8>,
    base_metadata_version: u64,
    target_metadata_version: u64,
    active_membership_version: u64,
    target_membership_version: u64,
    mode: TransactionMode,
}

impl CatalogTransitionRequest {
    /// Constructs a request only for positive, consecutive metadata and
    /// membership versions and one bounded opaque operation token.
    pub fn new(
        region_id: u64,
        operation_token: Vec<u8>,
        base_metadata_version: u64,
        target_metadata_version: u64,
        active_membership_version: u64,
        target_membership_version: u64,
        mode: TransactionMode,
    ) -> std::result::Result<Self, CatalogTransitionRequestValidation> {
        if region_id == 0 {
            return Err(CatalogTransitionRequestValidation::Region);
        }
        if operation_token.is_empty() || operation_token.len() > MAX_CATALOG_TRANSITION_TOKEN_BYTES
        {
            return Err(CatalogTransitionRequestValidation::OperationToken);
        }
        if base_metadata_version == 0
            || base_metadata_version.checked_add(1) != Some(target_metadata_version)
        {
            return Err(CatalogTransitionRequestValidation::MetadataVersions);
        }
        if active_membership_version == 0
            || active_membership_version.checked_add(1) != Some(target_membership_version)
        {
            return Err(CatalogTransitionRequestValidation::MembershipVersions);
        }
        Ok(Self {
            region_id,
            operation_token,
            base_metadata_version,
            target_metadata_version,
            active_membership_version,
            target_membership_version,
            mode,
        })
    }

    pub fn region_id(&self) -> u64 {
        self.region_id
    }

    pub fn base_metadata_version(&self) -> u64 {
        self.base_metadata_version
    }

    pub fn target_metadata_version(&self) -> u64 {
        self.target_metadata_version
    }

    pub fn active_membership_version(&self) -> u64 {
        self.active_membership_version
    }

    pub fn target_membership_version(&self) -> u64 {
        self.target_membership_version
    }

    pub fn mode(&self) -> TransactionMode {
        self.mode
    }

    pub(super) fn operation_token(&self) -> &[u8] {
        &self.operation_token
    }
}

impl fmt::Debug for CatalogTransitionRequest {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("CatalogTransitionRequest")
            .field("identity", &"<redacted>")
            .field("operation_token", &"<redacted>")
            .field("base_metadata_version", &self.base_metadata_version)
            .field("target_metadata_version", &self.target_metadata_version)
            .field("active_membership_version", &self.active_membership_version)
            .field("target_membership_version", &self.target_membership_version)
            .field("mode", &self.mode)
            .finish()
    }
}

impl BeginRequest {
    /// Creates a request for one known Table Group Region.
    pub fn new(region_id: u64, mode: TransactionMode, isolation_level: IsolationLevel) -> Self {
        Self {
            region_id,
            route: None,
            mode,
            isolation_level,
        }
    }

    /// Creates a request resolved from one Table Group routing value.
    pub fn routed(
        keyspace_id: u32,
        table_group_id: u64,
        routing_value: u64,
        mode: TransactionMode,
        isolation_level: IsolationLevel,
    ) -> Self {
        Self {
            region_id: 0,
            route: Some(BeginTableGroupRoute {
                keyspace_id,
                table_group_id,
                routing_value,
            }),
            mode,
            isolation_level,
        }
    }

    pub fn region_id(self) -> u64 {
        self.region_id
    }

    pub fn table_group_route(self) -> Option<BeginTableGroupRoute> {
        self.route
    }

    pub fn mode(self) -> TransactionMode {
        self.mode
    }

    pub fn isolation_level(self) -> IsolationLevel {
        self.isolation_level
    }
}

/// One bounded encoded scan request with an exclusive end key.
#[derive(Clone, Eq, PartialEq)]
pub struct ScanRequest {
    pub start_key: Key,
    pub end_key: Key,
    pub limit: usize,
    pub reverse: bool,
}

impl fmt::Debug for ScanRequest {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ScanRequest")
            .field("start_key", &"<redacted>")
            .field("end_key", &"<redacted>")
            .field("limit", &self.limit)
            .field("reverse", &self.reverse)
            .finish()
    }
}

/// Immutable Table Group identity exposed without Registry ownership.
#[derive(Clone, Copy, Eq, PartialEq)]
pub struct LocalTableGroupIdentity {
    keyspace_id: u32,
    table_group_id: u64,
    fragment_id: u32,
    region_id: u64,
}

impl LocalTableGroupIdentity {
    pub(crate) fn new(
        keyspace_id: u32,
        table_group_id: u64,
        fragment_id: u32,
        region_id: u64,
    ) -> Option<Self> {
        (table_group_id != 0 && region_id != 0).then_some(Self {
            keyspace_id,
            table_group_id,
            fragment_id,
            region_id,
        })
    }

    /// Returns the owning keyspace identifier.
    pub fn keyspace_id(self) -> u32 {
        self.keyspace_id
    }

    /// Returns the stable Table Group identifier.
    pub fn table_group_id(self) -> u64 {
        self.table_group_id
    }

    /// Returns the zero-based fragment owned by the Region.
    pub fn fragment_id(self) -> u32 {
        self.fragment_id
    }

    /// Returns the bound Region and Raft Group identifier.
    pub fn region_id(self) -> u64 {
        self.region_id
    }
}

impl fmt::Debug for LocalTableGroupIdentity {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("LocalTableGroupIdentity(<redacted>)")
    }
}

/// Bounded Table Group facts exposed to a transaction consumer.
#[derive(Clone, PartialEq)]
pub struct PinnedTableGroup {
    pub(super) keyspace_id: u32,
    pub(super) table_group_id: u64,
    pub(super) fragment_id: u32,
    pub(super) fragmented_key_layout: bool,
    pub(super) metadata_version: u64,
    pub(super) region_id: u64,
    pub(super) region_epoch: RegionEpoch,
    pub(super) shard_id: u64,
    pub(super) shard_version: u64,
    pub(super) authority_generation: u64,
}

impl PinnedTableGroup {
    pub(super) fn from_ready(snapshot: &TableGroupSnapshot) -> Self {
        Self {
            keyspace_id: snapshot.keyspace_id(),
            table_group_id: snapshot.table_group_id(),
            fragment_id: snapshot.fragment_id(),
            fragmented_key_layout: snapshot.is_fragmented(),
            metadata_version: snapshot.metadata_version(),
            region_id: snapshot.region_id(),
            region_epoch: snapshot.region_epoch().clone(),
            shard_id: snapshot.shard_id(),
            shard_version: snapshot.shard_version(),
            authority_generation: snapshot.authority_generation(),
        }
    }

    pub(super) fn from_transition(proof: &CatalogTransitionProof) -> Self {
        let (shard_id, shard_version) = proof.shard_identity();
        Self {
            keyspace_id: proof.keyspace_id(),
            table_group_id: proof.table_group_id(),
            fragment_id: proof.fragment_id(),
            fragmented_key_layout: proof.is_fragmented(),
            metadata_version: proof.base_metadata_version(),
            region_id: proof.region_id(),
            region_epoch: proof.region_epoch().clone(),
            shard_id,
            shard_version,
            authority_generation: proof.authority_generation(),
        }
    }

    #[cfg(test)]
    pub(crate) fn for_test(
        keyspace_id: u32,
        table_group_id: u64,
        metadata_version: u64,
        region_id: u64,
    ) -> Self {
        let mut region_epoch = RegionEpoch::default();
        region_epoch.set_version(1);
        region_epoch.set_conf_ver(1);
        Self {
            keyspace_id,
            table_group_id,
            fragment_id: 0,
            fragmented_key_layout: false,
            metadata_version,
            region_id,
            region_epoch,
            shard_id: region_id,
            shard_version: 1,
            authority_generation: 1,
        }
    }

    #[cfg(test)]
    pub(crate) fn for_fragment_test(
        keyspace_id: u32,
        table_group_id: u64,
        fragment_id: u32,
        metadata_version: u64,
        region_id: u64,
    ) -> Self {
        let mut group = Self::for_test(keyspace_id, table_group_id, metadata_version, region_id);
        group.fragment_id = fragment_id;
        group.fragmented_key_layout = true;
        group
    }

    pub fn keyspace_id(&self) -> u32 {
        self.keyspace_id
    }

    pub fn table_group_id(&self) -> u64 {
        self.table_group_id
    }

    /// Returns the zero-based fragment pinned to this transaction.
    pub fn fragment_id(&self) -> u32 {
        self.fragment_id
    }

    /// Returns whether keys use the version-two fragment-first layout.
    pub fn uses_fragmented_key_layout(&self) -> bool {
        self.fragmented_key_layout
    }

    pub fn metadata_version(&self) -> u64 {
        self.metadata_version
    }

    pub fn region_id(&self) -> u64 {
        self.region_id
    }

    pub fn region_epoch(&self) -> &RegionEpoch {
        &self.region_epoch
    }

    pub fn shard_id(&self) -> u64 {
        self.shard_id
    }

    pub fn shard_version(&self) -> u64 {
        self.shard_version
    }

    pub fn authority_generation(&self) -> u64 {
        self.authority_generation
    }
}

impl fmt::Debug for PinnedTableGroup {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("PinnedTableGroup")
            .field("identity", &"<redacted>")
            .field("metadata_version", &self.metadata_version)
            .field("authority_generation", &self.authority_generation)
            .finish()
    }
}

/// An immutable proof that one Ready Table Group Region is locally led.
#[derive(Clone)]
pub struct RegionPin {
    pub(super) snapshot: Arc<TableGroupSnapshot>,
    pub(super) group: PinnedTableGroup,
    pub(super) region_id: u64,
    pub(super) region_epoch: RegionEpoch,
    pub(super) start_key: Vec<u8>,
    pub(super) end_key: Vec<u8>,
    pub(super) keyspace_id: u32,
    pub(super) local_store_id: u64,
    pub(super) leader_peer_id: u64,
    pub(super) context: Context,
}

impl RegionPin {
    pub fn group(&self) -> &PinnedTableGroup {
        &self.group
    }

    pub fn region_id(&self) -> u64 {
        self.region_id
    }

    pub fn region_epoch(&self) -> &RegionEpoch {
        &self.region_epoch
    }

    pub fn keyspace_id(&self) -> u32 {
        self.keyspace_id
    }

    pub fn local_store_id(&self) -> u64 {
        self.local_store_id
    }

    pub fn leader_peer_id(&self) -> u64 {
        self.leader_peer_id
    }
}

/// An immutable exact PREPARED proof combined with current local Leader facts.
#[derive(Clone)]
pub struct CatalogTransitionPin {
    pub(super) group: PinnedTableGroup,
    pub(super) region_epoch: RegionEpoch,
    pub(super) start_key: Vec<u8>,
    pub(super) end_key: Vec<u8>,
    pub(super) local_store_id: u64,
    pub(super) leader_peer_id: u64,
    pub(super) context: Context,
    pub(super) operation_token_digest: [u8; 32],
    pub(super) target_metadata_version: u64,
    pub(super) active_membership_version: u64,
    pub(super) target_membership_version: u64,
}

impl CatalogTransitionPin {
    pub fn group(&self) -> &PinnedTableGroup {
        &self.group
    }

    pub fn region_id(&self) -> u64 {
        self.group.region_id
    }

    pub fn local_store_id(&self) -> u64 {
        self.local_store_id
    }

    pub fn leader_peer_id(&self) -> u64 {
        self.leader_peer_id
    }

    pub fn target_metadata_version(&self) -> u64 {
        self.target_metadata_version
    }

    pub fn active_membership_version(&self) -> u64 {
        self.active_membership_version
    }

    pub fn target_membership_version(&self) -> u64 {
        self.target_membership_version
    }
}

impl fmt::Debug for CatalogTransitionPin {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("CatalogTransitionPin")
            .field("identity", &"<redacted>")
            .field("operation_token", &"<redacted>")
            .field("base_metadata_version", &self.group.metadata_version)
            .field("target_metadata_version", &self.target_metadata_version)
            .field("active_membership_version", &self.active_membership_version)
            .field("target_membership_version", &self.target_membership_version)
            .field("authority_generation", &self.group.authority_generation)
            .finish()
    }
}

/// Kind of globally allocated local lease.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum LeaseKind {
    Timestamp,
    ObjectId,
}

/// Installed lease totals after complete atomic prefetch.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct LeaseBudget {
    pub timestamp_values: u64,
    pub object_ids: u64,
}

/// One start timestamp and the upper bound of its immutable PD batch.
///
/// The ordinary path uses the batch bound as its 1PC ceiling. The explicitly
/// opted-in local-ownership prototype allocates its exact commit timestamp
/// later from the same monotonic batch cursor.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct LeaseGrant {
    start_ts: TimeStamp,
    max_commit_ts: TimeStamp,
    generation: u64,
}

impl LeaseGrant {
    pub(super) fn new(start_ts: TimeStamp, max_commit_ts: TimeStamp, generation: u64) -> Self {
        Self {
            start_ts,
            max_commit_ts,
            generation,
        }
    }

    pub fn start_ts(self) -> TimeStamp {
        self.start_ts
    }

    pub fn max_commit_ts(self) -> TimeStamp {
        self.max_commit_ts
    }

    pub fn generation(self) -> u64 {
        self.generation
    }
}

/// Fixed reason why a PD lease response cannot be installed.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum LeaseValidation {
    Count,
    Endpoint,
    Underflow,
    Overflow,
    NonMonotonic,
}

/// Opaque generation returned when measurement begins.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct MeasurementEpoch(pub(super) u64);

impl MeasurementEpoch {
    pub fn generation(self) -> u64 {
        self.0
    }
}

/// Opaque mutation journal boundary.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct Savepoint(pub(super) u64);

/// Successful transaction result class.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CommitKind {
    ReadOnly,
    OnePhase,
}

/// Bounded locality status observed after an apply-complete commit.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum PostApplyPinStatus {
    Current,
    Stale(PinMismatch),
    Unavailable,
}

/// One immutable successful commit result.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct CommitResult {
    kind: CommitKind,
    commit_ts: Option<TimeStamp>,
    participant_count: u32,
    applied: bool,
    post_apply_pin: PostApplyPinStatus,
}

impl CommitResult {
    pub(super) fn read_only() -> Self {
        Self {
            kind: CommitKind::ReadOnly,
            commit_ts: None,
            participant_count: 0,
            applied: false,
            post_apply_pin: PostApplyPinStatus::Current,
        }
    }

    #[cfg(test)]
    pub(crate) fn read_only_for_test() -> Self {
        Self::read_only()
    }

    pub(super) fn one_phase(
        commit_ts: TimeStamp,
        post_apply_pin: PostApplyPinStatus,
    ) -> Option<Self> {
        (!commit_ts.is_zero()).then_some(Self {
            kind: CommitKind::OnePhase,
            commit_ts: Some(commit_ts),
            participant_count: 1,
            applied: true,
            post_apply_pin,
        })
    }

    pub fn kind(self) -> CommitKind {
        self.kind
    }

    pub fn commit_ts(self) -> Option<TimeStamp> {
        self.commit_ts
    }

    pub fn participant_count(self) -> u32 {
        self.participant_count
    }

    pub fn used_one_pc(self) -> bool {
        self.kind == CommitKind::OnePhase
    }

    pub fn applied(self) -> bool {
        self.applied
    }

    pub fn post_apply_pin(self) -> PostApplyPinStatus {
        self.post_apply_pin
    }
}

/// Bounded aggregate evidence without group, Region, key, or transaction IDs.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct EvidenceSnapshot {
    pub measurement_generation: u64,
    pub measurement_valid: bool,
    pub transactions_begun: u64,
    pub transactions_committed: u64,
    pub transactions_rolled_back: u64,
    pub one_pc_commits: u64,
    pub two_pc_commits: u64,
    pub participant_total: u64,
    pub non_raft_internal_rpcs: u64,
    pub lease_refills: u64,
    pub errors: u64,
    pub retained_samples: usize,
}

/// Bounded runtime shutdown result.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct ShutdownReport {
    pub drained_callbacks: usize,
    pub undetermined_callbacks: usize,
}

/// Why immutable Region pin revalidation failed.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum PinMismatch {
    Authority,
    MetadataVersion,
    RegionEpoch,
    RegionRange,
    LeaderRole,
    LeaderPeer,
    Store,
    Keyspace,
    TransitionOperation,
    MembershipVersion,
    AuthorityGeneration,
}

/// Fail-closed capacity result class.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CapacityFailure {
    Unknown,
    Throttle,
    Reject,
}

/// Configured retained-resource boundary.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum LimitKind {
    ConcurrentTransactions,
    ConcurrentOperations,
    MutationCount,
    MutationBytes,
    PessimisticLockCount,
    PessimisticLockBytes,
    KeyBytes,
    ValueBytes,
    ScanKeys,
    ScanBytes,
    Savepoints,
    PendingCallbacks,
    EvidenceSamples,
}

/// Fixed reason a pessimistic-lock request or callback is invalid.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum PessimisticLockValidation {
    EmptyKeys,
    ConflictingIntent,
    DuplicateIntent,
    RequestCount,
    RequestBytes,
    LockSetMismatch,
    ForUpdateTimestamp,
    LockTtl,
    WaitTimeout,
    PrimaryKeyEncoding,
    PrimaryKeyMismatch,
    ResultCount,
    ResultKind,
    ResultBytes,
}

/// Invalid process-local runtime dependency.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ConfigurationError {
    MissingLocalStore,
    MissingRecoveryThroughput,
    InvalidLimits,
    UnsupportedApiVersion,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn begin_request_preserves_region_and_table_group_route_contracts() {
        let legacy = BeginRequest::new(42, TransactionMode::Optimistic, IsolationLevel::Si);
        assert_eq!(legacy.region_id(), 42);
        assert_eq!(legacy.table_group_route(), None);

        let routed = BeginRequest::routed(
            7,
            99,
            u64::MAX,
            TransactionMode::Pessimistic,
            IsolationLevel::Si,
        );
        assert_eq!(routed.region_id(), 0);
        let route = routed.table_group_route().unwrap();
        assert_eq!(route.keyspace_id(), 7);
        assert_eq!(route.table_group_id(), 99);
        assert_eq!(route.routing_value(), u64::MAX);
        assert_eq!(routed.mode(), TransactionMode::Pessimistic);
        assert_eq!(routed.isolation_level(), IsolationLevel::Si);
    }

    #[test]
    fn pessimistic_lock_request_is_checked_and_redacted() {
        let key = Key::from_raw(b"sensitive-lock-key");
        let current_value = PessimisticLockIntent::new(key.clone(), false, true).unwrap();
        let insert =
            PessimisticLockIntent::new(Key::from_raw(b"sensitive-insert-key"), true, false)
                .unwrap();
        assert!(current_value.need_value());
        assert!(insert.should_not_exist());
        assert_eq!(
            PessimisticLockIntent::new(key.clone(), true, true),
            Err(PessimisticLockValidation::ConflictingIntent)
        );

        let request = PessimisticLockRequest::with_intents(
            vec![current_value.clone(), insert],
            key.clone(),
            TimeStamp::new(2),
            3_000,
            Some(1_000),
        )
        .unwrap();
        assert_eq!(request.key_count(), 2);
        let debug = format!("{request:?}");
        assert!(!debug.contains("sensitive-lock-key"));
        assert!(debug.contains("need_value: 1"));
        assert!(debug.contains("should_not_exist: 1"));
        assert!(!request.lock_only_if_exists());

        let existing = PessimisticLockRequest::with_existing_intents(
            vec![current_value],
            key,
            TimeStamp::new(2),
            3_000,
            Some(1_000),
        )
        .unwrap();
        assert!(existing.lock_only_if_exists());
        assert_eq!(
            PessimisticLockRequest::with_existing_intents(
                vec![PessimisticLockIntent::lock_only(Key::from_raw(
                    b"lock-only"
                ))],
                Key::from_raw(b"primary"),
                TimeStamp::new(2),
                3_000,
                None,
            ),
            Err(PessimisticLockValidation::ConflictingIntent)
        );

        assert_eq!(
            PessimisticLockRequest::with_intents(
                Vec::new(),
                Key::from_raw(b"primary"),
                TimeStamp::new(2),
                3_000,
                None,
            ),
            Err(PessimisticLockValidation::EmptyKeys)
        );
        assert_eq!(
            PessimisticLockRequest::with_intents(
                vec![
                    PessimisticLockIntent::lock_only(Key::from_raw(b"k"));
                    MAX_PESSIMISTIC_LOCK_KEYS + 1
                ],
                Key::from_raw(b"primary"),
                TimeStamp::new(2),
                3_000,
                None,
            ),
            Err(PessimisticLockValidation::RequestCount)
        );
        assert_eq!(
            PessimisticLockRequest::with_limits(
                vec![PessimisticLockIntent::lock_only(Key::from_raw(
                    b"too-large"
                ))],
                Key::from_raw(b"primary"),
                TimeStamp::new(2),
                3_000,
                None,
                false,
                1,
                1,
            ),
            Err(PessimisticLockValidation::RequestBytes)
        );
        assert_eq!(
            PessimisticLockRequest::with_intents(
                vec![
                    PessimisticLockIntent::lock_only(Key::from_raw(b"duplicate")),
                    PessimisticLockIntent::lock_only(Key::from_raw(b"duplicate")),
                ],
                Key::from_raw(b"primary"),
                TimeStamp::new(2),
                3_000,
                None,
            ),
            Err(PessimisticLockValidation::DuplicateIntent)
        );
    }

    #[test]
    fn pessimistic_lock_result_is_ordered_bounded_and_redacted() {
        let intents = vec![
            PessimisticLockIntent::new(Key::from_raw(b"current"), false, true).unwrap(),
            PessimisticLockIntent::lock_only(Key::from_raw(b"lock-only")),
        ];
        let result = PessimisticLockBatchResult::new(
            &intents,
            vec![Some(b"sensitive-current-value".to_vec()), None],
            128,
            TimeStamp::new(7),
        )
        .unwrap();
        assert_eq!(result.len(), 2);
        assert_eq!(result.retained_value_bytes(), 23);
        assert_eq!(result.for_update_ts(), TimeStamp::new(7));
        assert_eq!(
            result.values()[0].as_deref(),
            Some(&b"sensitive-current-value"[..])
        );
        assert!(!format!("{result:?}").contains("sensitive-current-value"));

        assert_eq!(
            PessimisticLockBatchResult::new(&intents, vec![None], 128, TimeStamp::new(7)),
            Err(PessimisticLockValidation::ResultCount)
        );
        assert_eq!(
            PessimisticLockBatchResult::new(
                &intents,
                vec![Some(b"value".to_vec()), Some(b"unexpected".to_vec())],
                128,
                TimeStamp::new(7),
            ),
            Err(PessimisticLockValidation::ResultKind)
        );
        assert_eq!(
            PessimisticLockBatchResult::new(
                &intents,
                vec![Some(vec![0; 129]), None],
                128,
                TimeStamp::new(7),
            ),
            Err(PessimisticLockValidation::ResultBytes)
        );
    }

    #[test]
    fn commit_results_encode_success_invariants() {
        let read_only = CommitResult::read_only();
        assert_eq!(read_only.kind(), CommitKind::ReadOnly);
        assert_eq!(read_only.participant_count(), 0);
        assert!(!read_only.used_one_pc());
        assert!(!read_only.applied());

        assert!(CommitResult::one_phase(TimeStamp::zero(), PostApplyPinStatus::Current).is_none());
        let one_phase = CommitResult::one_phase(
            TimeStamp::new(42),
            PostApplyPinStatus::Stale(PinMismatch::RegionEpoch),
        )
        .unwrap();
        assert_eq!(one_phase.commit_ts(), Some(TimeStamp::new(42)));
        assert_eq!(one_phase.participant_count(), 1);
        assert!(one_phase.used_one_pc());
        assert!(one_phase.applied());
        assert_eq!(
            one_phase.post_apply_pin(),
            PostApplyPinStatus::Stale(PinMismatch::RegionEpoch)
        );
    }

    #[test]
    fn catalog_transition_request_is_bounded_consecutive_and_redacted() {
        let request = CatalogTransitionRequest::new(
            42,
            b"sensitive-operation-token".to_vec(),
            7,
            8,
            3,
            4,
            TransactionMode::Optimistic,
        )
        .unwrap();
        assert_eq!(request.region_id(), 42);
        assert_eq!(request.target_metadata_version(), 8);
        assert_eq!(request.target_membership_version(), 4);
        assert!(!format!("{request:?}").contains("sensitive-operation-token"));

        assert_eq!(
            CatalogTransitionRequest::new(42, Vec::new(), 7, 8, 3, 4, TransactionMode::Optimistic,),
            Err(CatalogTransitionRequestValidation::OperationToken)
        );
        assert_eq!(
            CatalogTransitionRequest::new(
                42,
                vec![0; MAX_CATALOG_TRANSITION_TOKEN_BYTES + 1],
                7,
                8,
                3,
                4,
                TransactionMode::Optimistic,
            ),
            Err(CatalogTransitionRequestValidation::OperationToken)
        );
        assert_eq!(
            CatalogTransitionRequest::new(42, vec![1], 7, 9, 3, 4, TransactionMode::Optimistic,),
            Err(CatalogTransitionRequestValidation::MetadataVersions)
        );
        assert_eq!(
            CatalogTransitionRequest::new(42, vec![1], 7, 8, 3, 5, TransactionMode::Optimistic,),
            Err(CatalogTransitionRequestValidation::MembershipVersions)
        );
    }
}
