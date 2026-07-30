// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use api_version::ApiV2;
use kvproto::{
    kvrpcpb::{ApiVersion, Context},
    metapb::{Peer, Region},
};
use raftstore::coprocessor::{RegionInfo, RegionInfoProvider};
use rfstore::store::table_group::{
    CatalogTransitionCapacityDecision, CatalogTransitionProof, RegistryError, TableGroupRegistry,
    TableGroupSnapshot,
};
use txn_types::Key;

use super::{
    BeginRequest, CatalogTransitionPin, CatalogTransitionRequest, Error, PinMismatch,
    PinnedTableGroup, RegionPin, Result, ScanRequest,
};
use crate::storage::table_group_codec::{KeyFamily, TableGroupKeyCodec};

pub(super) fn create_region_pin<R: RegionInfoProvider>(
    registry: &TableGroupRegistry,
    region_info: &R,
    local_store_id: u64,
    request: BeginRequest,
) -> Result<RegionPin> {
    let snapshot = match request.table_group_route() {
        Some(route) => registry
            .route_snapshot(
                route.keyspace_id(),
                route.table_group_id(),
                route.routing_value(),
            )
            .map_err(Error::from)?,
        None => registry
            .snapshot(request.region_id())
            .map_err(Error::from)?,
    };
    let region_id = snapshot.region_id();
    let current = region_info
        .find_region_by_id(region_id)
        .ok_or(Error::RegionUnavailable)?;
    let leader =
        current_region_leader(&snapshot, &current, local_store_id).map_err(|mismatch| {
            if matches!(
                mismatch,
                PinMismatch::LeaderRole | PinMismatch::LeaderPeer | PinMismatch::Store
            ) {
                Error::NotLocalLeader
            } else {
                Error::StalePin { mismatch }
            }
        })?;
    validate_region_keyspace_range(&snapshot, &current.region)
        .map_err(|mismatch| Error::StalePin { mismatch })?;

    let mut context = Context::default();
    context.set_region_id(current.region.get_id());
    context.set_region_epoch(current.region.get_region_epoch().clone());
    context.set_peer(leader.clone());
    context.set_isolation_level(request.isolation_level());
    context.set_api_version(ApiVersion::V2);
    context.set_keyspace_id(snapshot.keyspace_id());

    let group = PinnedTableGroup::from_ready(&snapshot);
    Ok(RegionPin {
        snapshot,
        group,
        region_id: current.region.get_id(),
        region_epoch: current.region.get_region_epoch().clone(),
        start_key: current.region.get_start_key().to_vec(),
        end_key: current.region.get_end_key().to_vec(),
        keyspace_id: context.get_keyspace_id(),
        local_store_id,
        leader_peer_id: leader.get_id(),
        context,
    })
}

pub(super) fn create_catalog_transition_pin<R: RegionInfoProvider>(
    registry: &TableGroupRegistry,
    region_info: &R,
    local_store_id: u64,
    request: &CatalogTransitionRequest,
) -> Result<CatalogTransitionPin> {
    let proof = transition_proof(registry, request.region_id(), Default::default())?;
    validate_transition_request(request, &proof)?;
    let current = region_info
        .find_region_by_id(request.region_id())
        .ok_or(Error::RegionUnavailable)?;
    let leader =
        validate_transition_region(&proof, &current, local_store_id).map_err(|mismatch| {
            if matches!(
                mismatch,
                PinMismatch::LeaderRole | PinMismatch::LeaderPeer | PinMismatch::Store
            ) {
                Error::NotLocalLeader
            } else {
                Error::StalePin { mismatch }
            }
        })?;
    let (start_key, end_key) = proof.region_range();
    let pin = CatalogTransitionPin {
        group: PinnedTableGroup::from_transition(&proof),
        region_epoch: proof.region_epoch().clone(),
        start_key: start_key.to_vec(),
        end_key: end_key.to_vec(),
        local_store_id,
        leader_peer_id: leader.get_id(),
        context: transition_context(&proof, leader),
        operation_token_digest: proof.operation_token_digest(),
        target_metadata_version: proof.target_metadata_version(),
        active_membership_version: proof.active_membership_version(),
        target_membership_version: proof.prepared_membership_version(),
    };
    revalidate_catalog_transition_pin(
        registry,
        region_info,
        local_store_id,
        &pin,
        Default::default(),
    )?;
    Ok(pin)
}

pub(super) enum TransactionPin {
    Ready(RegionPin),
    CatalogTransition(CatalogTransitionPin),
}

impl TransactionPin {
    pub(super) fn group(&self) -> &PinnedTableGroup {
        match self {
            Self::Ready(pin) => pin.group(),
            Self::CatalogTransition(pin) => pin.group(),
        }
    }

    pub(super) fn region_id(&self) -> u64 {
        self.group().region_id()
    }

    pub(super) fn context(&self) -> kvproto::kvrpcpb::Context {
        match self {
            Self::Ready(pin) => pin.context(),
            Self::CatalogTransition(pin) => pin.context.clone(),
        }
    }

    pub(super) fn is_catalog_transition(&self) -> bool {
        matches!(self, Self::CatalogTransition(_))
    }

    pub(super) fn validate_key(&self, key: &Key) -> Result<()> {
        match self {
            Self::Ready(pin) => pin.validate_key(key),
            Self::CatalogTransition(pin) => pin.validate_catalog_key(key),
        }
    }

    pub(super) fn validate_scan(&self, request: &ScanRequest) -> Result<()> {
        match self {
            Self::Ready(pin) => pin.validate_scan(request),
            Self::CatalogTransition(pin) => pin.validate_catalog_scan(request),
        }
    }

    pub(super) fn revalidate<R: RegionInfoProvider>(
        &self,
        registry: &TableGroupRegistry,
        region_info: &R,
        local_store_id: u64,
        delta: rfstore::store::table_group::CapacityDelta,
    ) -> Result<()> {
        match self {
            Self::Ready(pin) => revalidate_region_pin(registry, region_info, local_store_id, pin),
            Self::CatalogTransition(pin) => {
                revalidate_catalog_transition_pin(registry, region_info, local_store_id, pin, delta)
            }
        }
    }
}

fn transition_proof(
    registry: &TableGroupRegistry,
    region_id: u64,
    delta: rfstore::store::table_group::CapacityDelta,
) -> Result<CatalogTransitionProof> {
    registry
        .catalog_transition_proof(region_id, delta)
        .map_err(map_transition_registry_error)
}

fn map_transition_registry_error(error: RegistryError) -> Error {
    match error {
        RegistryError::CatalogTransitionCapacity { decision, .. } => Error::Capacity {
            failure: match decision {
                CatalogTransitionCapacityDecision::Unknown => super::CapacityFailure::Unknown,
                CatalogTransitionCapacityDecision::Throttle => super::CapacityFailure::Throttle,
                CatalogTransitionCapacityDecision::Reject => super::CapacityFailure::Reject,
            },
        },
        error => Error::from(error),
    }
}

fn validate_transition_request(
    request: &CatalogTransitionRequest,
    proof: &CatalogTransitionProof,
) -> Result<()> {
    if proof.region_id() != request.region_id()
        || proof.keyspace_id() == 0
        || proof.table_group_id() == 0
        || proof.fragment_id() != 0
    {
        return Err(Error::StalePin {
            mismatch: PinMismatch::Authority,
        });
    }
    if !proof.matches_operation_token(request.operation_token()) {
        return Err(Error::StalePin {
            mismatch: PinMismatch::TransitionOperation,
        });
    }
    if proof.base_metadata_version() != request.base_metadata_version()
        || proof.target_metadata_version() != request.target_metadata_version()
    {
        return Err(Error::StalePin {
            mismatch: PinMismatch::MetadataVersion,
        });
    }
    if proof.active_membership_version() != request.active_membership_version()
        || proof.prepared_membership_version() != request.target_membership_version()
    {
        return Err(Error::StalePin {
            mismatch: PinMismatch::MembershipVersion,
        });
    }
    if proof.base_mirror().applied_metadata_version() != request.base_metadata_version() {
        return Err(Error::StalePin {
            mismatch: PinMismatch::MetadataVersion,
        });
    }
    Ok(())
}

fn validate_transition_region<'a>(
    proof: &CatalogTransitionProof,
    current: &'a RegionInfo,
    local_store_id: u64,
) -> std::result::Result<&'a Peer, PinMismatch> {
    if current.region.get_id() != proof.region_id() {
        return Err(PinMismatch::Authority);
    }
    if current.region.get_region_epoch() != proof.region_epoch() {
        return Err(PinMismatch::RegionEpoch);
    }
    let (start_key, end_key) = proof.region_range();
    if current.region.get_start_key() != start_key || current.region.get_end_key() != end_key {
        return Err(PinMismatch::RegionRange);
    }
    let mirror = current.region.get_table_group();
    if !current.region.has_table_group() || mirror.get_table_group_id() != proof.table_group_id() {
        return Err(PinMismatch::Authority);
    }
    if mirror.get_fragment_id() != proof.fragment_id() {
        return Err(PinMismatch::Authority);
    }
    if mirror.get_keyspace_id() != proof.keyspace_id() {
        return Err(PinMismatch::Keyspace);
    }
    if mirror.get_applied_metadata_version() != proof.base_metadata_version() {
        return Err(PinMismatch::MetadataVersion);
    }
    if !current.is_leader() {
        return Err(PinMismatch::LeaderRole);
    }
    let leader = current.leader_peer().ok_or(PinMismatch::LeaderPeer)?;
    if leader.get_store_id() != local_store_id {
        return Err(PinMismatch::Store);
    }
    Ok(leader)
}

fn transition_context(proof: &CatalogTransitionProof, leader: &Peer) -> kvproto::kvrpcpb::Context {
    let mut context = kvproto::kvrpcpb::Context::default();
    context.set_region_id(proof.region_id());
    context.set_region_epoch(proof.region_epoch().clone());
    context.set_peer(leader.clone());
    context.set_isolation_level(kvproto::kvrpcpb::IsolationLevel::Si);
    context.set_api_version(kvproto::kvrpcpb::ApiVersion::V2);
    context.set_keyspace_id(proof.keyspace_id());
    context
}

fn revalidate_catalog_transition_pin<R: RegionInfoProvider>(
    registry: &TableGroupRegistry,
    region_info: &R,
    local_store_id: u64,
    pin: &CatalogTransitionPin,
    delta: rfstore::store::table_group::CapacityDelta,
) -> Result<()> {
    let proof = transition_proof(registry, pin.region_id(), delta)?;
    compare_catalog_transition_proof(pin, &proof)
        .map_err(|mismatch| Error::StalePin { mismatch })?;
    let current = region_info
        .find_region_by_id(pin.region_id())
        .ok_or(Error::RegionUnavailable)?;
    let leader = validate_transition_region(&proof, &current, local_store_id)
        .map_err(|mismatch| Error::StalePin { mismatch })?;
    if leader.get_id() != pin.leader_peer_id {
        return Err(Error::StalePin {
            mismatch: PinMismatch::LeaderPeer,
        });
    }
    if leader.get_store_id() != pin.local_store_id {
        return Err(Error::StalePin {
            mismatch: PinMismatch::Store,
        });
    }
    Ok(())
}

fn compare_catalog_transition_proof(
    pin: &CatalogTransitionPin,
    proof: &CatalogTransitionProof,
) -> std::result::Result<(), PinMismatch> {
    if proof.table_group_id() != pin.group.table_group_id
        || proof.fragment_id() != pin.group.fragment_id
        || proof.is_fragmented() != pin.group.fragmented_key_layout
        || proof.region_id() != pin.group.region_id
        || proof.shard_identity().0 != pin.group.shard_id
    {
        return Err(PinMismatch::Authority);
    }
    if proof.keyspace_id() != pin.group.keyspace_id {
        return Err(PinMismatch::Keyspace);
    }
    if proof.region_epoch() != &pin.region_epoch
        || proof.shard_identity().1 != pin.group.shard_version
    {
        return Err(PinMismatch::RegionEpoch);
    }
    if proof.region_range() != (pin.start_key.as_slice(), pin.end_key.as_slice()) {
        return Err(PinMismatch::RegionRange);
    }
    if proof.base_metadata_version() != pin.group.metadata_version
        || proof.target_metadata_version() != pin.target_metadata_version
    {
        return Err(PinMismatch::MetadataVersion);
    }
    if proof.active_membership_version() != pin.active_membership_version
        || proof.prepared_membership_version() != pin.target_membership_version
    {
        return Err(PinMismatch::MembershipVersion);
    }
    if proof.authority_generation() != pin.group.authority_generation {
        return Err(PinMismatch::AuthorityGeneration);
    }
    if proof.operation_token_digest() != pin.operation_token_digest {
        return Err(PinMismatch::TransitionOperation);
    }
    Ok(())
}

pub(super) fn revalidate_region_pin<R: RegionInfoProvider>(
    registry: &TableGroupRegistry,
    region_info: &R,
    local_store_id: u64,
    pin: &RegionPin,
) -> Result<()> {
    let snapshot = registry.snapshot(pin.region_id).map_err(Error::from)?;
    compare_snapshot(pin, &snapshot).map_err(|mismatch| Error::StalePin { mismatch })?;
    let current = region_info
        .find_region_by_id(pin.region_id)
        .ok_or(Error::RegionUnavailable)?;
    let leader = current_region_leader(&snapshot, &current, local_store_id)
        .map_err(|mismatch| Error::StalePin { mismatch })?;
    if current.region.get_region_epoch() != &pin.region_epoch {
        return Err(Error::StalePin {
            mismatch: PinMismatch::RegionEpoch,
        });
    }
    if current.region.get_start_key() != pin.start_key
        || current.region.get_end_key() != pin.end_key
    {
        return Err(Error::StalePin {
            mismatch: PinMismatch::RegionRange,
        });
    }
    if leader.get_id() != pin.leader_peer_id {
        return Err(Error::StalePin {
            mismatch: PinMismatch::LeaderPeer,
        });
    }
    if leader.get_store_id() != pin.local_store_id {
        return Err(Error::StalePin {
            mismatch: PinMismatch::Store,
        });
    }
    Ok(())
}

impl RegionPin {
    pub(super) fn context(&self) -> Context {
        self.context.clone()
    }

    pub(super) fn validate_key(&self, key: &Key) -> Result<()> {
        if key_in_pin(self, key) {
            Ok(())
        } else {
            Err(Error::KeyOutsideRegion)
        }
    }

    pub(super) fn validate_scan(&self, request: &ScanRequest) -> Result<()> {
        let start = request.start_key.as_encoded();
        let end = request.end_key.as_encoded();
        if start.is_empty()
            || end.is_empty()
            || start >= end
            || !key_in_pin(self, &request.start_key)
            || !exclusive_end_in_pin(self, &request.end_key)
        {
            return Err(Error::InvalidRange);
        }
        Ok(())
    }
}

impl CatalogTransitionPin {
    fn validate_catalog_key(&self, key: &Key) -> Result<()> {
        let codec = catalog_codec(&self.group)?;
        if !key_in_bounds(&self.start_key, &self.end_key, key) {
            return Err(Error::KeyOutsideRegion);
        }
        let owner = codec
            .decode_owner(key)
            .map_err(|_| Error::CatalogKeyRequired)?;
        if owner.family() != KeyFamily::Catalog {
            return Err(Error::CatalogKeyRequired);
        }
        Ok(())
    }

    fn validate_catalog_scan(&self, request: &ScanRequest) -> Result<()> {
        let codec = catalog_codec(&self.group)?;
        let range = codec
            .catalog_range()
            .map_err(|_| Error::CatalogKeyRequired)?;
        let start = request.start_key.as_encoded();
        let end = request.end_key.as_encoded();
        let catalog_start = range.start().as_encoded();
        let catalog_end = range.end().as_encoded();
        if start != catalog_start {
            let owner = codec
                .decode_owner(&request.start_key)
                .map_err(|_| Error::CatalogKeyRequired)?;
            if owner.family() != KeyFamily::Catalog {
                return Err(Error::CatalogKeyRequired);
            }
        }
        if end != catalog_end {
            let owner = codec
                .decode_owner(&request.end_key)
                .map_err(|_| Error::CatalogKeyRequired)?;
            if owner.family() != KeyFamily::Catalog {
                return Err(Error::CatalogKeyRequired);
            }
        }
        if start.is_empty()
            || end.is_empty()
            || start >= end
            || !key_in_bounds(&self.start_key, &self.end_key, &request.start_key)
            || !exclusive_end_in_bounds(&self.start_key, &self.end_key, &request.end_key)
            || start < catalog_start
            || end > catalog_end
        {
            return Err(Error::InvalidRange);
        }
        Ok(())
    }
}

fn compare_snapshot(
    pin: &RegionPin,
    current: &TableGroupSnapshot,
) -> std::result::Result<(), PinMismatch> {
    if current.table_group_id() != pin.snapshot.table_group_id()
        || current.fragment_id() != pin.snapshot.fragment_id()
        || current.is_fragmented() != pin.snapshot.is_fragmented()
        || current.region_id() != pin.snapshot.region_id()
        || current.shard_id() != pin.snapshot.shard_id()
    {
        return Err(PinMismatch::Authority);
    }
    if current.keyspace_id() != pin.keyspace_id {
        return Err(PinMismatch::Keyspace);
    }
    if current.metadata_version() != pin.snapshot.metadata_version() {
        return Err(PinMismatch::MetadataVersion);
    }
    if current.region_epoch() != &pin.region_epoch {
        return Err(PinMismatch::RegionEpoch);
    }
    Ok(())
}

fn current_region_leader<'a>(
    snapshot: &TableGroupSnapshot,
    current: &'a RegionInfo,
    local_store_id: u64,
) -> std::result::Result<&'a Peer, PinMismatch> {
    validate_region_identity(snapshot, &current.region)?;
    if !current.is_leader() {
        return Err(PinMismatch::LeaderRole);
    }
    let leader = current.leader_peer().ok_or(PinMismatch::LeaderPeer)?;
    if leader.get_store_id() != local_store_id {
        return Err(PinMismatch::Store);
    }
    Ok(leader)
}

fn validate_region_identity(
    snapshot: &TableGroupSnapshot,
    region: &Region,
) -> std::result::Result<(), PinMismatch> {
    if region.get_id() != snapshot.region_id() || snapshot.shard_id() != snapshot.region_id() {
        return Err(PinMismatch::Authority);
    }
    if !region.has_table_group()
        || region.get_table_group().get_table_group_id() != snapshot.table_group_id()
    {
        return Err(PinMismatch::Authority);
    }
    let mirror = region.get_table_group();
    if mirror.get_fragment_id() != snapshot.fragment_id() {
        return Err(PinMismatch::Authority);
    }
    if mirror.get_keyspace_id() != snapshot.keyspace_id() {
        return Err(PinMismatch::Keyspace);
    }
    if mirror.get_applied_metadata_version() != snapshot.metadata_version() {
        return Err(PinMismatch::MetadataVersion);
    }
    if region.get_region_epoch() != snapshot.region_epoch() {
        return Err(PinMismatch::RegionEpoch);
    }

    Ok(())
}

fn validate_region_keyspace_range(
    snapshot: &TableGroupSnapshot,
    region: &Region,
) -> std::result::Result<(), PinMismatch> {
    if region.get_start_key() != snapshot.region_start_key()
        || region.get_end_key() != snapshot.region_end_key()
    {
        return Err(PinMismatch::RegionRange);
    }
    Ok(())
}

fn catalog_codec(group: &PinnedTableGroup) -> Result<TableGroupKeyCodec> {
    if group.fragment_id != 0 {
        return Err(Error::CatalogKeyRequired);
    }
    let codec = if group.fragmented_key_layout {
        TableGroupKeyCodec::for_fragment(group.keyspace_id, group.table_group_id, group.fragment_id)
    } else {
        TableGroupKeyCodec::new(group.keyspace_id, group.table_group_id)
    };
    codec.map_err(|_| Error::CatalogKeyRequired)
}

fn key_in_pin(pin: &RegionPin, key: &Key) -> bool {
    key_in_bounds(&pin.start_key, &pin.end_key, key)
        && ApiV2::get_u32_keyspace_id_by_key(key.as_encoded()) == Some(pin.keyspace_id)
}

fn exclusive_end_in_pin(pin: &RegionPin, key: &Key) -> bool {
    exclusive_end_in_bounds(&pin.start_key, &pin.end_key, key)
        && (ApiV2::get_u32_keyspace_id_by_key(key.as_encoded()) == Some(pin.keyspace_id)
            || key.as_encoded().as_slice() == pin.end_key)
}

fn key_in_bounds(start_key: &[u8], end_key: &[u8], key: &Key) -> bool {
    let encoded = key.as_encoded().as_slice();
    !encoded.is_empty() && encoded >= start_key && (end_key.is_empty() || encoded < end_key)
}

fn exclusive_end_in_bounds(start_key: &[u8], end_key: &[u8], key: &Key) -> bool {
    let encoded = key.as_encoded().as_slice();
    !encoded.is_empty() && encoded > start_key && (end_key.is_empty() || encoded <= end_key)
}

#[cfg(test)]
mod tests {
    use std::{
        sync::{Arc, Barrier, Mutex},
        thread,
        time::{Duration, Instant},
    };

    use kvengine::{ShardMeta, ShardRange};
    use kvproto::{
        metapb::{RegionEpoch, TableGroupRegionMeta},
        table_grouppb::{
            CapacityBudget, CapacityLimitAction, CapacityState, CapacityStatus, PlacementIntent,
            SplitPolicy, SplitPolicyMode, TableGroup, TableGroupIdentity, TableGroupMembership,
            TableGroupRegionBinding, TableGroupState,
        },
    };
    use raft::StateRole;

    use super::*;
    use crate::storage::local_txn::TransactionMode;

    const KEYSPACE_ID: u32 = 7;
    const REGION_ID: u64 = 42;
    const TABLE_GROUP_ID: u64 = 9001;
    const REGION_VERSION: u64 = 9;
    const LOCAL_STORE_ID: u64 = 11;
    const LEADER_PEER_ID: u64 = 101;

    #[derive(Clone)]
    struct TestRegionInfoProvider {
        current: Arc<Mutex<Option<RegionInfo>>>,
    }

    impl TestRegionInfoProvider {
        fn new(current: Option<RegionInfo>) -> Self {
            Self {
                current: Arc::new(Mutex::new(current)),
            }
        }

        fn set(&self, current: Option<RegionInfo>) {
            *self.current.lock().unwrap() = current;
        }
    }

    impl RegionInfoProvider for TestRegionInfoProvider {
        fn find_region_by_id(&self, region_id: u64) -> Option<RegionInfo> {
            self.current
                .lock()
                .unwrap()
                .as_ref()
                .filter(|current| current.region.get_id() == region_id)
                .cloned()
        }
    }

    #[derive(Clone)]
    struct ImmutableRegionInfoProvider(Arc<RegionInfo>);

    impl RegionInfoProvider for ImmutableRegionInfoProvider {
        fn find_region_by_id(&self, region_id: u64) -> Option<RegionInfo> {
            (self.0.region.get_id() == region_id).then(|| (*self.0).clone())
        }
    }

    fn region_and_shard() -> (Region, ShardMeta) {
        let (start, end) = ApiV2::get_txn_keyspace_range(KEYSPACE_ID);
        let mut epoch = RegionEpoch::default();
        epoch.set_version(REGION_VERSION);
        epoch.set_conf_ver(3);

        let mut peer = Peer::default();
        peer.set_id(LEADER_PEER_ID);
        peer.set_store_id(LOCAL_STORE_ID);

        let mut region = Region::default();
        region.set_id(REGION_ID);
        region.set_start_key(Key::from_raw(&start).into_encoded());
        region.set_end_key(Key::from_raw(&end).into_encoded());
        region.set_region_epoch(epoch);
        region.mut_peers().push(peer);

        let mut shard = ShardMeta::default();
        shard.id = REGION_ID;
        shard.ver = REGION_VERSION;
        shard.range = ShardRange::new(&start, &end);
        (region, shard)
    }

    fn set_mirror(region: &mut Region, keyspace_id: u32, group_id: u64, version: u64) {
        let mut mirror = TableGroupRegionMeta::default();
        mirror.set_keyspace_id(keyspace_id);
        mirror.set_table_group_id(group_id);
        mirror.set_applied_metadata_version(version);
        region.set_table_group(mirror);
    }

    fn table_group(region: &Region, metadata_version: u64) -> TableGroup {
        let mut identity = TableGroupIdentity::default();
        identity.set_keyspace_id(KEYSPACE_ID);
        identity.set_table_group_id(TABLE_GROUP_ID);

        let mut membership = TableGroupMembership::default();
        membership.set_version(1);

        let mut binding = TableGroupRegionBinding::default();
        binding.set_region_id(REGION_ID);
        binding.set_region_epoch(region.get_region_epoch().clone());
        binding.set_shard_id(REGION_ID);
        binding.set_applied_metadata_version(metadata_version.saturating_sub(1));

        let mut policy = SplitPolicy::default();
        policy.set_mode(SplitPolicyMode::SplitPolicyModeForbid);

        let mut budget = CapacityBudget::default();
        budget.set_max_data_bytes(100);
        budget.set_max_write_bytes_per_second(100);
        budget.set_max_requests_per_second(100);
        budget.set_max_raft_log_bytes(100);
        budget.set_max_snapshot_bytes(100);
        budget.set_max_recovery_seconds(100);
        budget.set_limit_action(CapacityLimitAction::CapacityLimitActionReject);

        let mut status = CapacityStatus::default();
        status.set_state(CapacityState::CapacityStateHealthy);

        let mut placement = PlacementIntent::default();
        placement.set_replica_count(1);

        let mut group = TableGroup::default();
        group.set_identity(identity);
        group.set_metadata_version(metadata_version);
        group.set_status_version(metadata_version);
        group.set_state(TableGroupState::TableGroupStateActive);
        group.set_active_membership(membership);
        group.set_region_binding(binding);
        group.set_split_policy(policy);
        group.set_capacity_budget(budget);
        group.set_capacity_status(status);
        group.set_placement_intent(placement);
        group
    }

    fn fixture() -> (
        TableGroupRegistry,
        TestRegionInfoProvider,
        Region,
        ShardMeta,
    ) {
        let registry = TableGroupRegistry::new();
        let (mut region, shard) = region_and_shard();
        set_mirror(&mut region, KEYSPACE_ID, TABLE_GROUP_ID, 2);
        registry
            .publish_applied_from_meta(&region, &shard, table_group(&region, 2))
            .unwrap();
        let current = RegionInfo::new(region.clone(), StateRole::Leader, LEADER_PEER_ID);
        (
            registry,
            TestRegionInfoProvider::new(Some(current)),
            region,
            shard,
        )
    }

    fn begin_request() -> BeginRequest {
        BeginRequest::new(
            REGION_ID,
            TransactionMode::Optimistic,
            kvproto::kvrpcpb::IsolationLevel::Si,
        )
    }

    fn key(keyspace_id: u32, suffix: &[u8]) -> Key {
        let mut raw = ApiV2::get_txn_keyspace_prefix(keyspace_id);
        raw.extend_from_slice(suffix);
        Key::from_raw(&raw)
    }

    fn assert_mismatch(result: Result<()>, mismatch: PinMismatch) {
        assert!(matches!(
            result,
            Err(Error::StalePin { mismatch: actual }) if actual == mismatch
        ));
    }

    #[test]
    fn pin_builds_exact_context_and_validates_keys_and_ranges() {
        let (registry, provider, region, _) = fixture();
        let pin = create_region_pin(&registry, &provider, LOCAL_STORE_ID, begin_request()).unwrap();

        assert_eq!(pin.region_id(), REGION_ID);
        assert_eq!(pin.keyspace_id(), KEYSPACE_ID);
        assert_eq!(pin.local_store_id(), LOCAL_STORE_ID);
        assert_eq!(pin.leader_peer_id(), LEADER_PEER_ID);
        let context = pin.context();
        assert_eq!(context.get_region_id(), REGION_ID);
        assert_eq!(context.get_region_epoch(), region.get_region_epoch());
        assert_eq!(context.get_peer().get_id(), LEADER_PEER_ID);
        assert_eq!(context.get_peer().get_store_id(), LOCAL_STORE_ID);
        assert_eq!(context.get_api_version(), ApiVersion::V2);
        assert_eq!(context.get_keyspace_id(), KEYSPACE_ID);
        assert_eq!(
            context.get_isolation_level(),
            kvproto::kvrpcpb::IsolationLevel::Si
        );

        pin.validate_key(&key(KEYSPACE_ID, b"a")).unwrap();
        let _ = pin.validate_key(&key(KEYSPACE_ID + 1, b"a")).unwrap_err();
        let _ = pin
            .validate_key(&Key::from_encoded(Vec::new()))
            .unwrap_err();

        pin.validate_scan(&ScanRequest {
            start_key: key(KEYSPACE_ID, b"a"),
            end_key: key(KEYSPACE_ID, b"z"),
            limit: 1,
            reverse: false,
        })
        .unwrap();
        pin.validate_scan(&ScanRequest {
            start_key: key(KEYSPACE_ID, b"a"),
            end_key: Key::from_encoded(region.get_end_key().to_vec()),
            limit: 1,
            reverse: false,
        })
        .unwrap();
        let _ = pin
            .validate_scan(&ScanRequest {
                start_key: key(KEYSPACE_ID, b"z"),
                end_key: key(KEYSPACE_ID, b"a"),
                limit: 1,
                reverse: false,
            })
            .unwrap_err();
        let _ = pin
            .validate_scan(&ScanRequest {
                start_key: key(KEYSPACE_ID, b"a"),
                end_key: key(KEYSPACE_ID + 1, b"a"),
                limit: 1,
                reverse: false,
            })
            .unwrap_err();
    }

    #[test]
    fn pin_creation_fails_closed_for_missing_or_nonlocal_facts() {
        let (registry, provider, region, _) = fixture();
        provider.set(None);
        assert!(matches!(
            create_region_pin(&registry, &provider, LOCAL_STORE_ID, begin_request()),
            Err(Error::RegionUnavailable)
        ));

        provider.set(Some(RegionInfo::new(
            region.clone(),
            StateRole::Follower,
            LEADER_PEER_ID,
        )));
        assert!(matches!(
            create_region_pin(&registry, &provider, LOCAL_STORE_ID, begin_request()),
            Err(Error::NotLocalLeader)
        ));

        provider.set(Some(RegionInfo::new(
            region.clone(),
            StateRole::Leader,
            LEADER_PEER_ID + 1,
        )));
        assert!(matches!(
            create_region_pin(&registry, &provider, LOCAL_STORE_ID, begin_request()),
            Err(Error::NotLocalLeader)
        ));

        let empty = TableGroupRegistry::new();
        assert!(matches!(
            create_region_pin(&empty, &provider, LOCAL_STORE_ID, begin_request()),
            Err(Error::Registry { .. })
        ));
    }

    #[test]
    fn revalidation_detects_every_region_and_leader_transition() {
        let (registry, provider, region, _) = fixture();
        let pin = create_region_pin(&registry, &provider, LOCAL_STORE_ID, begin_request()).unwrap();

        provider.set(Some(RegionInfo::new(
            region.clone(),
            StateRole::Follower,
            LEADER_PEER_ID,
        )));
        assert_mismatch(
            revalidate_region_pin(&registry, &provider, LOCAL_STORE_ID, &pin),
            PinMismatch::LeaderRole,
        );

        let mut changed = region.clone();
        let mut replacement = Peer::default();
        replacement.set_id(LEADER_PEER_ID + 1);
        replacement.set_store_id(LOCAL_STORE_ID);
        changed.mut_peers().push(replacement);
        provider.set(Some(RegionInfo::new(
            changed,
            StateRole::Leader,
            LEADER_PEER_ID + 1,
        )));
        assert_mismatch(
            revalidate_region_pin(&registry, &provider, LOCAL_STORE_ID, &pin),
            PinMismatch::LeaderPeer,
        );

        let mut changed = region.clone();
        changed.mut_peers()[0].set_store_id(LOCAL_STORE_ID + 1);
        provider.set(Some(RegionInfo::new(
            changed,
            StateRole::Leader,
            LEADER_PEER_ID,
        )));
        assert_mismatch(
            revalidate_region_pin(&registry, &provider, LOCAL_STORE_ID, &pin),
            PinMismatch::Store,
        );

        let mut changed = region.clone();
        changed.mut_region_epoch().set_conf_ver(4);
        provider.set(Some(RegionInfo::new(
            changed,
            StateRole::Leader,
            LEADER_PEER_ID,
        )));
        assert_mismatch(
            revalidate_region_pin(&registry, &provider, LOCAL_STORE_ID, &pin),
            PinMismatch::RegionEpoch,
        );

        let mut changed = region.clone();
        changed.set_start_key(Key::from_raw(b"different").into_encoded());
        provider.set(Some(RegionInfo::new(
            changed,
            StateRole::Leader,
            LEADER_PEER_ID,
        )));
        assert_mismatch(
            revalidate_region_pin(&registry, &provider, LOCAL_STORE_ID, &pin),
            PinMismatch::RegionRange,
        );

        let mut changed = region.clone();
        set_mirror(&mut changed, KEYSPACE_ID, TABLE_GROUP_ID + 1, 2);
        provider.set(Some(RegionInfo::new(
            changed,
            StateRole::Leader,
            LEADER_PEER_ID,
        )));
        assert_mismatch(
            revalidate_region_pin(&registry, &provider, LOCAL_STORE_ID, &pin),
            PinMismatch::Authority,
        );

        let mut changed = region.clone();
        set_mirror(&mut changed, KEYSPACE_ID + 1, TABLE_GROUP_ID, 2);
        provider.set(Some(RegionInfo::new(
            changed,
            StateRole::Leader,
            LEADER_PEER_ID,
        )));
        assert_mismatch(
            revalidate_region_pin(&registry, &provider, LOCAL_STORE_ID, &pin),
            PinMismatch::Keyspace,
        );

        let mut changed = region;
        set_mirror(&mut changed, KEYSPACE_ID, TABLE_GROUP_ID, 3);
        provider.set(Some(RegionInfo::new(
            changed,
            StateRole::Leader,
            LEADER_PEER_ID,
        )));
        assert_mismatch(
            revalidate_region_pin(&registry, &provider, LOCAL_STORE_ID, &pin),
            PinMismatch::MetadataVersion,
        );
    }

    #[test]
    fn catalog_transition_pin_accepts_only_catalog_family_and_range() {
        let (_, _, region, shard) = fixture();
        let mut pin = CatalogTransitionPin {
            group: PinnedTableGroup {
                keyspace_id: KEYSPACE_ID,
                table_group_id: TABLE_GROUP_ID,
                fragment_id: 0,
                fragmented_key_layout: false,
                metadata_version: 2,
                region_id: REGION_ID,
                region_epoch: region.get_region_epoch().clone(),
                shard_id: shard.id,
                shard_version: shard.ver,
                authority_generation: 7,
            },
            region_epoch: region.get_region_epoch().clone(),
            start_key: region.get_start_key().to_vec(),
            end_key: region.get_end_key().to_vec(),
            local_store_id: LOCAL_STORE_ID,
            leader_peer_id: LEADER_PEER_ID,
            context: Context::default(),
            operation_token_digest: [9; 32],
            target_metadata_version: 3,
            active_membership_version: 1,
            target_membership_version: 2,
        };
        assert_eq!(pin.group().metadata_version(), 2);
        assert_eq!(pin.target_metadata_version(), 3);
        assert_eq!(pin.target_membership_version(), 2);
        assert!(!format!("{pin:?}").contains("membership-token"));

        let codec = TableGroupKeyCodec::new(KEYSPACE_ID, TABLE_GROUP_ID).unwrap();
        let catalog = codec.catalog_root_key().unwrap();
        pin.validate_catalog_key(&catalog).unwrap();
        let row = codec.row_key(1001, 0, b"row").unwrap();
        assert!(matches!(
            pin.validate_catalog_key(&row),
            Err(Error::CatalogKeyRequired)
        ));
        let range = codec.catalog_range().unwrap();
        pin.validate_catalog_scan(&ScanRequest {
            start_key: range.start().clone(),
            end_key: range.end().clone(),
            limit: 4,
            reverse: false,
        })
        .unwrap();
        assert!(matches!(
            pin.validate_catalog_scan(&ScanRequest {
                start_key: row,
                end_key: range.end().clone(),
                limit: 4,
                reverse: false,
            }),
            Err(Error::CatalogKeyRequired)
        ));

        pin.group.fragmented_key_layout = true;
        let fragmented_codec =
            TableGroupKeyCodec::for_fragment(KEYSPACE_ID, TABLE_GROUP_ID, 0).unwrap();
        let fragmented_region = fragmented_codec.fragment_region_range(9).unwrap();
        pin.start_key = fragmented_region.start().as_encoded().to_vec();
        pin.end_key = fragmented_region.end().as_encoded().to_vec();
        pin.validate_catalog_key(&fragmented_codec.catalog_root_key().unwrap())
            .unwrap();
        assert!(matches!(
            pin.validate_catalog_key(&catalog),
            Err(Error::CatalogKeyRequired)
        ));
    }

    #[test]
    fn metadata_transition_invalidates_without_refreshing_pin() {
        let (registry, provider, mut region, shard) = fixture();
        let pin = create_region_pin(&registry, &provider, LOCAL_STORE_ID, begin_request()).unwrap();

        set_mirror(&mut region, KEYSPACE_ID, TABLE_GROUP_ID, 3);
        registry
            .publish_applied_from_meta(&region, &shard, table_group(&region, 3))
            .unwrap();
        provider.set(Some(RegionInfo::new(
            region,
            StateRole::Leader,
            LEADER_PEER_ID,
        )));

        assert_mismatch(
            revalidate_region_pin(&registry, &provider, LOCAL_STORE_ID, &pin),
            PinMismatch::MetadataVersion,
        );
        assert_eq!(pin.group().metadata_version(), 2);
    }

    #[test]
    fn complete_pin_creation_meets_sixteen_reader_p99() {
        const READERS: usize = 16;
        const WARMUP_PINS_PER_READER: usize = 128;
        const MEASURED_PINS_PER_READER: usize = 2_000;

        let (registry, provider, ..) = fixture();
        let current = provider.current.lock().unwrap().clone().unwrap();
        let provider = ImmutableRegionInfoProvider(Arc::new(current));
        let barrier = Arc::new(Barrier::new(READERS));
        let handles = (0..READERS)
            .map(|_| {
                let registry = registry.clone();
                let provider = provider.clone();
                let barrier = barrier.clone();
                thread::spawn(move || {
                    for _ in 0..WARMUP_PINS_PER_READER {
                        create_region_pin(&registry, &provider, LOCAL_STORE_ID, begin_request())
                            .unwrap();
                    }
                    barrier.wait();
                    let mut latencies = Vec::with_capacity(MEASURED_PINS_PER_READER);
                    for _ in 0..MEASURED_PINS_PER_READER {
                        let started = Instant::now();
                        let pin = create_region_pin(
                            &registry,
                            &provider,
                            LOCAL_STORE_ID,
                            begin_request(),
                        )
                        .unwrap();
                        latencies.push(started.elapsed());
                        assert_eq!(pin.region_id(), REGION_ID);
                    }
                    latencies
                })
            })
            .collect::<Vec<_>>();
        let mut latencies = Vec::with_capacity(READERS * MEASURED_PINS_PER_READER);
        for handle in handles {
            latencies.extend(handle.join().unwrap());
        }
        latencies.sort_unstable();
        let p99_index = (latencies.len() * 99).div_ceil(100) - 1;
        eprintln!(
            "complete Region pin P99 with {READERS} readers: {:?}",
            latencies[p99_index]
        );
        assert!(
            latencies[p99_index] <= Duration::from_micros(20),
            "complete Region pin P99 {:?} exceeds 20us",
            latencies[p99_index]
        );
    }
}
