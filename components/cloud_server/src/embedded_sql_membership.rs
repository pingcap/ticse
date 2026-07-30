// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Concrete PD adapter for the protocol-neutral embedded SQL membership API.

use std::sync::Arc;

use futures::future::BoxFuture;
use kvproto::table_grouppb::{
    self, CapacityDimension, CapacityLimitAction, CapacityState, PlacementConstraintOperator,
    SplitPolicyMode, TableGroup, TableGroupErrorCode, TableGroupHashAlgorithm,
    TableGroupOperationKind, TableGroupPartitionMethod, TableGroupState,
};
use pd_client::{Error as PdError, PdClient};
use tikv::embedded_sql::{
    AbortMembershipRequest, AbortMembershipResponse, CommitMembershipRequest,
    CommitMembershipResponse, GetMembershipRequest, GetMembershipResponse, Membership,
    MembershipApi, MembershipCallCounts, MembershipCallMetrics, MembershipCallOperation,
    MembershipCallOutcome, MembershipCapacity, MembershipCapacityAction,
    MembershipCapacityDimension, MembershipCapacityState, MembershipError, MembershipErrorKind,
    MembershipFragmentBinding, MembershipIdentity, MembershipMember, MembershipOperationToken,
    MembershipPartitioning, MembershipPlacement, MembershipPlacementConstraint,
    MembershipPlacementOperator, MembershipPolicy, MembershipRegionBinding, MembershipResult,
    MembershipSnapshot, MembershipState, PendingMembershipOperation, PrepareMembershipRequest,
    PrepareMembershipResponse,
};

/// Concrete adapter around the process-owned PD client.
pub(crate) struct PdMembershipApi {
    pd_client: Arc<dyn PdClient>,
    metrics: MembershipCallMetrics,
}

impl PdMembershipApi {
    pub(crate) fn new(pd_client: Arc<dyn PdClient>) -> Self {
        Self {
            pd_client,
            metrics: MembershipCallMetrics::default(),
        }
    }
}

impl MembershipApi for PdMembershipApi {
    fn get(
        &self,
        request: GetMembershipRequest,
    ) -> BoxFuture<'_, MembershipResult<GetMembershipResponse>> {
        Box::pin(async move {
            let result = match self
                .pd_client
                .get_table_group(encode_identity(request.identity()))
                .await
            {
                Ok(group) => project_optional_group(group)
                    .and_then(|snapshot| GetMembershipResponse::validate(&request, snapshot)),
                Err(error) => Err(map_pd_error(error, false)),
            };
            let outcome = match &result {
                Ok(response) if response.snapshot().is_none() => MembershipCallOutcome::NotFound,
                Ok(_) => MembershipCallOutcome::Success,
                Err(error) => error.kind().into(),
            };
            self.metrics.record(MembershipCallOperation::Get, outcome);
            result
        })
    }

    fn prepare(
        &self,
        request: PrepareMembershipRequest,
    ) -> BoxFuture<'_, MembershipResult<PrepareMembershipResponse>> {
        Box::pin(async move {
            let result = match self
                .pd_client
                .prepare_table_group_membership(
                    encode_identity(request.identity()),
                    request.expected_metadata_version(),
                    encode_membership(request.proposed_membership()),
                    request.operation_token().as_bytes().to_vec(),
                )
                .await
            {
                Ok(group) => project_group(group)
                    .and_then(|snapshot| PrepareMembershipResponse::validate(&request, snapshot)),
                Err(error) => Err(map_pd_error(error, true)),
            };
            self.metrics
                .record(MembershipCallOperation::Prepare, call_outcome(&result));
            result
        })
    }

    fn commit(
        &self,
        request: CommitMembershipRequest,
    ) -> BoxFuture<'_, MembershipResult<CommitMembershipResponse>> {
        Box::pin(async move {
            let result = match self
                .pd_client
                .commit_table_group_membership(
                    encode_identity(request.identity()),
                    request.expected_metadata_version(),
                    request.proposed_membership().version(),
                    request.operation_token().as_bytes().to_vec(),
                )
                .await
            {
                Ok(group) => project_group(group)
                    .and_then(|snapshot| CommitMembershipResponse::validate(&request, snapshot)),
                Err(error) => Err(map_pd_error(error, true)),
            };
            self.metrics
                .record(MembershipCallOperation::Commit, call_outcome(&result));
            result
        })
    }

    fn abort(
        &self,
        request: AbortMembershipRequest,
    ) -> BoxFuture<'_, MembershipResult<AbortMembershipResponse>> {
        Box::pin(async move {
            let result = match self
                .pd_client
                .abort_table_group_membership(
                    encode_identity(request.identity()),
                    request.expected_metadata_version(),
                    request.proposed_membership().version(),
                    request.operation_token().as_bytes().to_vec(),
                )
                .await
            {
                Ok(group) => project_group(group)
                    .and_then(|snapshot| AbortMembershipResponse::validate(&request, snapshot)),
                Err(error) => Err(map_pd_error(error, true)),
            };
            self.metrics
                .record(MembershipCallOperation::Abort, call_outcome(&result));
            result
        })
    }

    fn call_counts(&self) -> MembershipCallCounts {
        self.metrics.snapshot()
    }
}

fn call_outcome<T>(result: &MembershipResult<T>) -> MembershipCallOutcome {
    match result {
        Ok(_) => MembershipCallOutcome::Success,
        Err(error) => error.kind().into(),
    }
}

fn encode_identity(identity: MembershipIdentity) -> table_grouppb::TableGroupIdentity {
    let mut encoded = table_grouppb::TableGroupIdentity::default();
    encoded.set_keyspace_id(identity.keyspace_id());
    encoded.set_table_group_id(identity.table_group_id());
    encoded
}

fn encode_membership(membership: &Membership) -> table_grouppb::TableGroupMembership {
    let mut encoded = table_grouppb::TableGroupMembership::default();
    encoded.set_version(membership.version());
    encoded.set_members(
        membership
            .members()
            .iter()
            .map(|member| {
                let mut encoded = table_grouppb::TableGroupMember::default();
                encoded.set_table_id(member.table_id());
                encoded.set_partition_id(member.partition_id());
                encoded.set_index_ids(member.secondary_index_ids().to_vec());
                encoded
            })
            .collect::<Vec<_>>()
            .into(),
    );
    encoded
}

fn project_optional_group(
    group: Option<TableGroup>,
) -> MembershipResult<Option<MembershipSnapshot>> {
    group.map(project_group).transpose()
}

fn project_group(group: TableGroup) -> MembershipResult<MembershipSnapshot> {
    if !group.has_identity()
        || !group.has_active_membership()
        || !group.has_split_policy()
        || !group.has_capacity_budget()
        || !group.has_capacity_status()
        || !group.has_placement_intent()
    {
        return invalid_response();
    }

    let identity = response_value(MembershipIdentity::new(
        group.get_identity().get_keyspace_id(),
        group.get_identity().get_table_group_id(),
    ))?;
    let state = match group.get_state() {
        TableGroupState::TableGroupStateActive => MembershipState::Active,
        TableGroupState::TableGroupStateUpdatingMembership => MembershipState::UpdatingMembership,
        TableGroupState::TableGroupStateUnspecified
        | TableGroupState::TableGroupStateCreating
        | TableGroupState::TableGroupStateDeleting
        | TableGroupState::TableGroupStateTombstone => return invalid_response(),
    };
    let active_membership = project_membership(group.get_active_membership())?;
    let prepared_membership = group
        .has_prepared_membership()
        .then(|| project_membership(group.get_prepared_membership()))
        .transpose()?;
    let pending_operation = group
        .has_pending_operation()
        .then(|| project_operation(group.get_pending_operation()))
        .transpose()?;
    let split_forbidden =
        group.get_split_policy().get_mode() == SplitPolicyMode::SplitPolicyModeForbid;
    let policy = response_value(MembershipPolicy::new(
        split_forbidden,
        project_capacity(&group)?,
        project_placement(&group)?,
    ))?;

    if !group.has_partitioning() {
        if !group.has_region_binding() || !group.get_fragment_bindings().is_empty() {
            return invalid_response();
        }
        let region_binding = project_region_binding(group.get_region_binding())?;
        return response_value(MembershipSnapshot::new(
            identity,
            group.get_metadata_version(),
            group.get_status_version(),
            state,
            active_membership,
            prepared_membership,
            pending_operation,
            region_binding,
            policy,
        ));
    }
    if group.has_region_binding() || group.get_fragment_bindings().is_empty() {
        return invalid_response();
    }
    let partitioning = project_partitioning(group.get_partitioning())?;
    let fragment_bindings = group
        .get_fragment_bindings()
        .iter()
        .map(|fragment| {
            if !fragment.has_region_binding() {
                return invalid_response();
            }
            Ok(MembershipFragmentBinding::new(
                fragment.get_fragment_id(),
                project_region_binding(fragment.get_region_binding())?,
            ))
        })
        .collect::<MembershipResult<Vec<_>>>()?;
    response_value(MembershipSnapshot::new_partitioned(
        identity,
        group.get_metadata_version(),
        group.get_status_version(),
        state,
        active_membership,
        prepared_membership,
        pending_operation,
        partitioning,
        fragment_bindings,
        policy,
    ))
}

fn project_region_binding(
    binding: &table_grouppb::TableGroupRegionBinding,
) -> MembershipResult<MembershipRegionBinding> {
    if !binding.has_region_epoch() {
        return invalid_response();
    }
    response_value(MembershipRegionBinding::new(
        binding.get_region_id(),
        binding.get_region_epoch().get_version(),
        binding.get_region_epoch().get_conf_ver(),
        binding.get_shard_id(),
        binding.get_applied_metadata_version(),
    ))
}

fn project_partitioning(
    partitioning: &table_grouppb::TableGroupPartitioning,
) -> MembershipResult<MembershipPartitioning> {
    match (
        partitioning.get_method(),
        partitioning.get_partition_count(),
        partitioning.get_hash_algorithm(),
    ) {
        (
            TableGroupPartitionMethod::TableGroupPartitionMethodSingle,
            1,
            TableGroupHashAlgorithm::TableGroupHashAlgorithmUnspecified,
        ) => Ok(MembershipPartitioning::fragmented_single()),
        (
            TableGroupPartitionMethod::TableGroupPartitionMethodHash,
            fragment_count,
            TableGroupHashAlgorithm::TableGroupHashAlgorithmModuloU64V1,
        ) => response_value(MembershipPartitioning::hash_modulo_u64_v1(fragment_count)),
        _ => invalid_response(),
    }
}

fn project_membership(
    membership: &table_grouppb::TableGroupMembership,
) -> MembershipResult<Membership> {
    let members = membership
        .get_members()
        .iter()
        .map(|member| {
            response_value(MembershipMember::new(
                member.get_table_id(),
                member.get_partition_id(),
                member.get_index_ids().to_vec(),
            ))
        })
        .collect::<MembershipResult<Vec<_>>>()?;
    response_value(Membership::new(membership.get_version(), members))
}

fn project_operation(
    operation: &table_grouppb::TableGroupOperation,
) -> MembershipResult<PendingMembershipOperation> {
    if operation.get_kind() != TableGroupOperationKind::TableGroupOperationKindUpdateMembership {
        return invalid_response();
    }
    let token = response_value(MembershipOperationToken::from_slice(operation.get_token()))?;
    response_value(PendingMembershipOperation::new(
        token,
        operation.get_base_metadata_version(),
        operation.get_target_metadata_version(),
    ))
}

fn project_capacity(group: &TableGroup) -> MembershipResult<MembershipCapacity> {
    let budget = group.get_capacity_budget();
    let action = match budget.get_limit_action() {
        CapacityLimitAction::CapacityLimitActionReject => MembershipCapacityAction::Reject,
        CapacityLimitAction::CapacityLimitActionThrottle => MembershipCapacityAction::Throttle,
        CapacityLimitAction::CapacityLimitActionUnspecified => return invalid_response(),
    };
    let status = group.get_capacity_status();
    let state = match status.get_state() {
        CapacityState::CapacityStateHealthy => MembershipCapacityState::Healthy,
        CapacityState::CapacityStateApproachingLimit => MembershipCapacityState::ApproachingLimit,
        CapacityState::CapacityStateThrottled => MembershipCapacityState::Throttled,
        CapacityState::CapacityStateExhausted => MembershipCapacityState::Exhausted,
        CapacityState::CapacityStateUnknown => MembershipCapacityState::Unknown,
        CapacityState::CapacityStateUnspecified => return invalid_response(),
    };
    let limiting_dimensions = status
        .get_limiting_dimensions()
        .iter()
        .map(|dimension| match dimension {
            CapacityDimension::CapacityDimensionDataBytes => {
                Ok(MembershipCapacityDimension::DataBytes)
            }
            CapacityDimension::CapacityDimensionWriteBytesPerSecond => {
                Ok(MembershipCapacityDimension::WriteBytesPerSecond)
            }
            CapacityDimension::CapacityDimensionRequestsPerSecond => {
                Ok(MembershipCapacityDimension::RequestsPerSecond)
            }
            CapacityDimension::CapacityDimensionRaftLogBytes => {
                Ok(MembershipCapacityDimension::RaftLogBytes)
            }
            CapacityDimension::CapacityDimensionSnapshotBytes => {
                Ok(MembershipCapacityDimension::SnapshotBytes)
            }
            CapacityDimension::CapacityDimensionRecoverySeconds => {
                Ok(MembershipCapacityDimension::RecoverySeconds)
            }
            CapacityDimension::CapacityDimensionUnspecified => invalid_response(),
        })
        .collect::<MembershipResult<Vec<_>>>()?;
    let usage = status.get_usage();
    response_value(MembershipCapacity::new(
        [
            budget.get_max_data_bytes(),
            budget.get_max_write_bytes_per_second(),
            budget.get_max_requests_per_second(),
            budget.get_max_raft_log_bytes(),
            budget.get_max_snapshot_bytes(),
            budget.get_max_recovery_seconds(),
        ],
        action,
        state,
        [
            usage.get_data_bytes(),
            usage.get_write_bytes_per_second(),
            usage.get_requests_per_second(),
            usage.get_raft_log_bytes(),
            usage.get_snapshot_bytes(),
            usage.get_recovery_seconds(),
        ],
        limiting_dimensions,
        status.get_observed_at_unix_millis(),
    ))
}

fn project_placement(group: &TableGroup) -> MembershipResult<MembershipPlacement> {
    let placement = group.get_placement_intent();
    let replica_constraints = placement
        .get_replica_constraints()
        .iter()
        .map(project_placement_constraint)
        .collect::<MembershipResult<Vec<_>>>()?;
    let leader_constraints = placement
        .get_leader_constraints()
        .iter()
        .map(project_placement_constraint)
        .collect::<MembershipResult<Vec<_>>>()?;
    response_value(MembershipPlacement::new(
        placement.get_replica_count(),
        placement.get_location_labels().to_vec(),
        replica_constraints,
        leader_constraints,
    ))
}

fn project_placement_constraint(
    constraint: &table_grouppb::PlacementConstraint,
) -> MembershipResult<MembershipPlacementConstraint> {
    let operator = match constraint.get_operator() {
        PlacementConstraintOperator::PlacementConstraintOperatorIn => {
            MembershipPlacementOperator::In
        }
        PlacementConstraintOperator::PlacementConstraintOperatorNotIn => {
            MembershipPlacementOperator::NotIn
        }
        PlacementConstraintOperator::PlacementConstraintOperatorExists => {
            MembershipPlacementOperator::Exists
        }
        PlacementConstraintOperator::PlacementConstraintOperatorNotExists => {
            MembershipPlacementOperator::NotExists
        }
        PlacementConstraintOperator::PlacementConstraintOperatorUnspecified => {
            return invalid_response();
        }
    };
    response_value(MembershipPlacementConstraint::new(
        constraint.get_key().to_owned(),
        operator,
        constraint.get_values().to_vec(),
    ))
}

fn response_value<T>(result: MembershipResult<T>) -> MembershipResult<T> {
    result.map_err(|_| MembershipError::new(MembershipErrorKind::InvalidResponse))
}

fn invalid_response<T>() -> MembershipResult<T> {
    Err(MembershipError::new(MembershipErrorKind::InvalidResponse))
}

fn map_pd_error(error: PdError, mutation: bool) -> MembershipError {
    let kind = if let Some(detail) = error.table_group_detail() {
        match detail.get_code() {
            TableGroupErrorCode::TableGroupErrorCodeNotFound => MembershipErrorKind::NotFound,
            TableGroupErrorCode::TableGroupErrorCodeAlreadyExists
            | TableGroupErrorCode::TableGroupErrorCodeStaleMetadataVersion
            | TableGroupErrorCode::TableGroupErrorCodeOperationConflict
            | TableGroupErrorCode::TableGroupErrorCodeInvalidState
            | TableGroupErrorCode::TableGroupErrorCodeKeyspaceMismatch
            | TableGroupErrorCode::TableGroupErrorCodeRegionMismatch
            | TableGroupErrorCode::TableGroupErrorCodeEpochMismatch
            | TableGroupErrorCode::TableGroupErrorCodeMembershipConflict => {
                MembershipErrorKind::Conflict
            }
            TableGroupErrorCode::TableGroupErrorCodeSplitForbidden
            | TableGroupErrorCode::TableGroupErrorCodeCapacityExceeded
            | TableGroupErrorCode::TableGroupErrorCodeCapacityUnknown => {
                MembershipErrorKind::Rejected
            }
            TableGroupErrorCode::TableGroupErrorCodeInvalidArgument => {
                MembershipErrorKind::InvalidRequest
            }
            TableGroupErrorCode::TableGroupErrorCodeInternal if mutation => {
                MembershipErrorKind::AmbiguousTransport
            }
            TableGroupErrorCode::TableGroupErrorCodeInternal => {
                MembershipErrorKind::RetryableTransport
            }
            TableGroupErrorCode::TableGroupErrorCodeOk
            | TableGroupErrorCode::TableGroupErrorCodeUnknown => {
                MembershipErrorKind::InvalidResponse
            }
        }
    } else if error.retryable() {
        if mutation {
            MembershipErrorKind::AmbiguousTransport
        } else {
            MembershipErrorKind::RetryableTransport
        }
    } else {
        MembershipErrorKind::Transport
    };
    MembershipError::with_source(kind, error)
}

#[cfg(test)]
mod tests {
    use std::{
        collections::VecDeque,
        sync::{Arc, Mutex},
    };

    use futures::{FutureExt, executor::block_on, future};
    use kvproto::{metapb::RegionEpoch, table_grouppb::TableGroupError};
    use pd_client::{PdFuture, errors::TableGroupErrorDetail};
    use security::GetSecurityManager;

    use super::*;

    struct MockPdClient {
        get: Mutex<VecDeque<pd_client::Result<Option<TableGroup>>>>,
        prepare: Mutex<VecDeque<pd_client::Result<TableGroup>>>,
        commit: Mutex<VecDeque<pd_client::Result<TableGroup>>>,
        abort: Mutex<VecDeque<pd_client::Result<TableGroup>>>,
    }

    impl MockPdClient {
        fn new() -> Self {
            Self {
                get: Mutex::new(VecDeque::new()),
                prepare: Mutex::new(VecDeque::new()),
                commit: Mutex::new(VecDeque::new()),
                abort: Mutex::new(VecDeque::new()),
            }
        }
    }

    impl GetSecurityManager for MockPdClient {}

    impl PdClient for MockPdClient {
        fn get_table_group(
            &self,
            _: table_grouppb::TableGroupIdentity,
        ) -> PdFuture<Option<TableGroup>> {
            future::ready(self.get.lock().unwrap().pop_front().unwrap()).boxed()
        }

        fn prepare_table_group_membership(
            &self,
            _: table_grouppb::TableGroupIdentity,
            _: u64,
            _: table_grouppb::TableGroupMembership,
            _: Vec<u8>,
        ) -> PdFuture<TableGroup> {
            future::ready(self.prepare.lock().unwrap().pop_front().unwrap()).boxed()
        }

        fn commit_table_group_membership(
            &self,
            _: table_grouppb::TableGroupIdentity,
            _: u64,
            _: u64,
            _: Vec<u8>,
        ) -> PdFuture<TableGroup> {
            future::ready(self.commit.lock().unwrap().pop_front().unwrap()).boxed()
        }

        fn abort_table_group_membership(
            &self,
            _: table_grouppb::TableGroupIdentity,
            _: u64,
            _: u64,
            _: Vec<u8>,
        ) -> PdFuture<TableGroup> {
            future::ready(self.abort.lock().unwrap().pop_front().unwrap()).boxed()
        }
    }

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

    fn encoded_membership(version: u64, table_id: u64) -> table_grouppb::TableGroupMembership {
        encode_membership(&membership(version, table_id))
    }

    fn active_group(
        metadata_version: u64,
        membership: table_grouppb::TableGroupMembership,
    ) -> TableGroup {
        let mut identity = table_grouppb::TableGroupIdentity::default();
        identity.set_keyspace_id(7);
        identity.set_table_group_id(11);

        let mut epoch = RegionEpoch::default();
        epoch.set_version(1);
        epoch.set_conf_ver(1);
        let mut binding = table_grouppb::TableGroupRegionBinding::default();
        binding.set_region_id(99);
        binding.set_region_epoch(epoch);
        binding.set_shard_id(99);
        binding.set_applied_metadata_version(2);

        let mut split_policy = table_grouppb::SplitPolicy::default();
        split_policy.set_mode(SplitPolicyMode::SplitPolicyModeForbid);
        let mut budget = table_grouppb::CapacityBudget::default();
        budget.set_max_data_bytes(1);
        budget.set_max_write_bytes_per_second(1);
        budget.set_max_requests_per_second(1);
        budget.set_max_raft_log_bytes(1);
        budget.set_max_snapshot_bytes(1);
        budget.set_max_recovery_seconds(1);
        budget.set_limit_action(CapacityLimitAction::CapacityLimitActionReject);
        let mut capacity = table_grouppb::CapacityStatus::default();
        capacity.set_state(CapacityState::CapacityStateHealthy);
        capacity.set_observed_at_unix_millis(1);
        let mut placement = table_grouppb::PlacementIntent::default();
        placement.set_replica_count(1);

        let mut group = TableGroup::default();
        group.set_identity(identity);
        group.set_metadata_version(metadata_version);
        group.set_status_version(1);
        group.set_state(TableGroupState::TableGroupStateActive);
        group.set_active_membership(membership);
        group.set_region_binding(binding);
        group.set_split_policy(split_policy);
        group.set_capacity_budget(budget);
        group.set_capacity_status(capacity);
        group.set_placement_intent(placement);
        group
    }

    fn prepared_group(token: &[u8]) -> TableGroup {
        let mut group = active_group(3, encoded_membership(1, 100));
        group.set_state(TableGroupState::TableGroupStateUpdatingMembership);
        group.set_prepared_membership(encoded_membership(2, 101));
        let mut operation = table_grouppb::TableGroupOperation::default();
        operation.set_token(token.to_vec());
        operation.set_kind(TableGroupOperationKind::TableGroupOperationKindUpdateMembership);
        operation.set_base_metadata_version(2);
        operation.set_target_metadata_version(3);
        group.set_pending_operation(operation);
        group
    }

    fn partitioned_active_group() -> TableGroup {
        let mut group = active_group(2, encoded_membership(1, 100));
        group.clear_region_binding();

        let mut partitioning = table_grouppb::TableGroupPartitioning::default();
        partitioning.set_method(TableGroupPartitionMethod::TableGroupPartitionMethodHash);
        partitioning.set_partition_count(9);
        partitioning
            .set_hash_algorithm(TableGroupHashAlgorithm::TableGroupHashAlgorithmModuloU64V1);
        group.set_partitioning(partitioning);

        let fragments = (0..9)
            .map(|fragment_id| {
                let mut epoch = RegionEpoch::default();
                epoch.set_version(1);
                epoch.set_conf_ver(1);
                let mut binding = table_grouppb::TableGroupRegionBinding::default();
                binding.set_region_id(99 + u64::from(fragment_id));
                binding.set_region_epoch(epoch);
                binding.set_shard_id(99 + u64::from(fragment_id));
                binding.set_applied_metadata_version(2);
                let mut fragment = table_grouppb::TableGroupFragmentBinding::default();
                fragment.set_fragment_id(fragment_id);
                fragment.set_region_binding(binding);
                fragment
            })
            .collect::<Vec<_>>();
        group.set_fragment_bindings(fragments.into());
        group
    }

    fn prepare_request(token: MembershipOperationToken) -> PrepareMembershipRequest {
        PrepareMembershipRequest::new(identity(), 2, membership(1, 100), membership(2, 101), token)
            .unwrap()
    }

    #[test]
    fn adapter_projects_and_revalidates_get_prepare_commit_and_abort() {
        let pd = Arc::new(MockPdClient::new());
        pd.get
            .lock()
            .unwrap()
            .push_back(Ok(Some(active_group(2, encoded_membership(1, 100)))));
        let token = MembershipOperationToken::new([7; 32]);
        pd.prepare
            .lock()
            .unwrap()
            .push_back(Ok(prepared_group(token.as_bytes())));
        pd.commit
            .lock()
            .unwrap()
            .push_back(Ok(active_group(4, encoded_membership(2, 101))));
        pd.abort
            .lock()
            .unwrap()
            .push_back(Ok(active_group(4, encoded_membership(1, 100))));
        let adapter = PdMembershipApi::new(pd);

        assert!(
            block_on(adapter.get(GetMembershipRequest::new(identity())))
                .unwrap()
                .snapshot()
                .is_some()
        );
        assert_eq!(
            block_on(adapter.prepare(prepare_request(token.clone())))
                .unwrap()
                .snapshot()
                .state(),
            MembershipState::UpdatingMembership
        );
        let commit = CommitMembershipRequest::new(
            identity(),
            3,
            membership(1, 100),
            membership(2, 101),
            token.clone(),
        )
        .unwrap();
        assert_eq!(
            block_on(adapter.commit(commit))
                .unwrap()
                .snapshot()
                .active_membership()
                .version(),
            2
        );
        let abort = AbortMembershipRequest::new(
            identity(),
            3,
            membership(1, 100),
            membership(2, 101),
            token,
        )
        .unwrap();
        assert_eq!(
            block_on(adapter.abort(abort))
                .unwrap()
                .snapshot()
                .active_membership()
                .version(),
            1
        );
        assert_eq!(
            adapter.call_counts(),
            MembershipCallCounts {
                get: 1,
                prepare: 1,
                commit: 1,
                abort: 1,
                success: 4,
                ..MembershipCallCounts::default()
            }
        );
    }

    #[test]
    fn adapter_projects_one_group_with_nine_canonical_fragments() {
        let snapshot = project_group(partitioned_active_group()).unwrap();
        assert_eq!(
            snapshot.partitioning().method(),
            tikv::embedded_sql::MembershipPartitionMethod::HashModuloU64V1
        );
        assert_eq!(snapshot.partitioning().fragment_count(), 9);
        assert!(snapshot.partitioning().uses_fragmented_key_layout());
        assert_eq!(snapshot.fragment_bindings().len(), 9);
        assert_eq!(snapshot.region_binding().region_id(), 99);
        let (fragment_id, binding) = snapshot.route_binding(13);
        assert_eq!(fragment_id, 4);
        assert_eq!(binding.region_id(), 103);

        let mut duplicate = partitioned_active_group();
        duplicate.mut_fragment_bindings()[8].set_fragment_id(7);
        assert_eq!(
            project_group(duplicate).unwrap_err().kind(),
            MembershipErrorKind::InvalidResponse
        );
    }

    #[test]
    fn adapter_classifies_read_retry_mutation_ambiguity_and_semantic_conflict() {
        let pd = Arc::new(MockPdClient::new());
        pd.get.lock().unwrap().push_back(Err(PdError::ChannelDrop));
        pd.commit
            .lock()
            .unwrap()
            .push_back(Err(PdError::ChannelDrop));
        let mut detail = TableGroupError::default();
        detail.set_code(TableGroupErrorCode::TableGroupErrorCodeStaleMetadataVersion);
        detail.set_message("identity-and-token-secret".into());
        pd.prepare
            .lock()
            .unwrap()
            .push_back(Err(PdError::TableGroup(TableGroupErrorDetail::new(detail))));
        let adapter = PdMembershipApi::new(pd);
        let token = MembershipOperationToken::new([9; 32]);

        let read_error = block_on(adapter.get(GetMembershipRequest::new(identity()))).unwrap_err();
        assert_eq!(read_error.kind(), MembershipErrorKind::RetryableTransport);
        assert!(read_error.is_retryable());
        let commit_error = block_on(
            adapter.commit(
                CommitMembershipRequest::new(
                    identity(),
                    3,
                    membership(1, 100),
                    membership(2, 101),
                    token.clone(),
                )
                .unwrap(),
            ),
        )
        .unwrap_err();
        assert_eq!(commit_error.kind(), MembershipErrorKind::AmbiguousTransport);
        assert!(commit_error.is_ambiguous());
        let conflict = block_on(adapter.prepare(prepare_request(token))).unwrap_err();
        assert_eq!(conflict.kind(), MembershipErrorKind::Conflict);
        assert!(!conflict.to_string().contains("identity-and-token-secret"));
        assert_eq!(
            adapter.call_counts(),
            MembershipCallCounts {
                get: 1,
                prepare: 1,
                commit: 1,
                conflict: 1,
                retryable: 1,
                ambiguous: 1,
                ..MembershipCallCounts::default()
            }
        );
    }

    #[test]
    fn malformed_or_mismatched_pd_success_is_invalid_and_redacted() {
        let pd = Arc::new(MockPdClient::new());
        let mut malformed = active_group(2, encoded_membership(1, 100));
        malformed.mut_identity().set_table_group_id(12);
        pd.get.lock().unwrap().push_back(Ok(Some(malformed)));
        let adapter = PdMembershipApi::new(pd);

        let error = block_on(adapter.get(GetMembershipRequest::new(identity()))).unwrap_err();
        assert_eq!(error.kind(), MembershipErrorKind::InvalidResponse);
        assert_eq!(adapter.call_counts().invalid, 1);
        for diagnostic in [format!("{adapter:?}"), format!("{error:?}")] {
            for forbidden in ["7", "11", "12", "99", "100"] {
                assert!(!diagnostic.contains(forbidden));
            }
        }
    }

    impl std::fmt::Debug for PdMembershipApi {
        fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            formatter.write_str("PdMembershipApi(<redacted>)")
        }
    }
}
