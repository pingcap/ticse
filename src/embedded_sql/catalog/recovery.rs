// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Deterministic startup recovery for the private U6 TPCC catalog.

use std::{
    convert::TryFrom,
    fmt::{self, Debug, Formatter},
    sync::Arc,
    time::Duration,
};

use futures::future::BoxFuture;
use kvproto::kvrpcpb::IsolationLevel;
use rfstore::store::table_group::RegistryError;
use tokio::time::{Instant, sleep, timeout_at};

use super::{
    records::{
        CatalogCounts, CatalogRoot, CatalogVersions, CatalogVisibility, DdlOperationRecord,
        DdlOperationState, MAX_CATALOG_RECORDS, TableBundle, public_manifest_digest,
        validate_catalog_state,
    },
    snapshot::{
        CatalogRecords, CatalogSnapshotBuilder, CatalogSnapshotHolder, decode_catalog_records,
    },
};
use crate::{
    embedded_sql::{
        bootstrap::{
            CatalogBootstrapErrorKind, CatalogBootstrapReaderHandle, CatalogBootstrapRequest,
        },
        error::{Error, Result},
        membership::{
            AbortMembershipRequest, GetMembershipRequest, Membership, MembershipApiHandle,
            MembershipError, MembershipErrorKind, MembershipIdentity, MembershipMember,
            MembershipSnapshot, MembershipState,
        },
        metrics::EMBEDDED_SQL_TPCC_OPERATIONS_TOTAL,
        types::{CatalogErrorKind, ErrorClass, RecoveryErrorKind},
    },
    storage::{
        local_txn::{
            BeginRequest, CatalogTransitionRequest, CommitKind, LocalTableGroupIdentity,
            LocalTransaction, LocalTransactionHandle, PostApplyPinStatus, ScanRequest,
            TransactionMode,
        },
        table_group_codec::{TableGroupKeyCodec, encode_catalog_record},
    },
};

const RETRY_INTERVAL: Duration = Duration::from_millis(10);
const CATALOG_SCAN_LIMIT: usize = MAX_CATALOG_RECORDS + 1;

#[derive(Clone, Eq, PartialEq)]
enum RecoveryMutation {
    PutRoot(CatalogRoot),
    PutTable(TableBundle),
    PutOperation(DdlOperationRecord),
    DeleteTable(u64),
    DeleteOperation([u8; 32]),
}

impl Debug for RecoveryMutation {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        formatter.write_str("RecoveryMutation(<redacted>)")
    }
}

enum RecoveryPhaseError {
    Retryable,
    Undetermined,
    Conflict,
    CorruptCatalog,
    ShuttingDown,
}

type RecoveryPhaseResult<T> = std::result::Result<T, RecoveryPhaseError>;

trait RecoveryBackend: Send + Sync {
    fn load<'a>(
        &'a self,
        membership: &'a MembershipSnapshot,
        transition: Option<&'a CatalogTransitionRequest>,
    ) -> BoxFuture<'a, RecoveryPhaseResult<CatalogRecords>>;

    fn write<'a>(
        &'a self,
        membership: &'a MembershipSnapshot,
        transition: Option<&'a CatalogTransitionRequest>,
        mutations: Vec<RecoveryMutation>,
    ) -> BoxFuture<'a, RecoveryPhaseResult<()>>;

    fn publish<'a>(
        &'a self,
        membership: &'a MembershipSnapshot,
    ) -> BoxFuture<'a, RecoveryPhaseResult<()>>;
}

struct U4RecoveryBackend {
    identity: MembershipIdentity,
    local_transactions: LocalTransactionHandle,
    snapshot_builder: CatalogSnapshotBuilder,
    holder: Arc<CatalogSnapshotHolder>,
}

impl U4RecoveryBackend {
    async fn begin(
        &self,
        membership: &MembershipSnapshot,
        transition: Option<&CatalogTransitionRequest>,
    ) -> RecoveryPhaseResult<Box<dyn LocalTransaction>> {
        if membership.identity() != self.identity {
            return Err(RecoveryPhaseError::Conflict);
        }
        let transaction = match transition {
            Some(request) => {
                self.local_transactions
                    .begin_catalog_transition(request.clone())
                    .await
            }
            None => {
                if membership.state() != MembershipState::Active
                    || membership.region_binding().applied_metadata_version()
                        != membership.metadata_version()
                {
                    return Err(RecoveryPhaseError::Retryable);
                }
                self.local_transactions
                    .begin(BeginRequest::new(
                        membership.region_binding().region_id(),
                        TransactionMode::Optimistic,
                        IsolationLevel::Si,
                    ))
                    .await
            }
        }
        .map_err(classify_local_transaction_error)?;

        if transition.is_none() && !active_pin_matches(transaction.as_ref(), membership) {
            transaction
                .rollback()
                .await
                .map_err(classify_local_transaction_error)?;
            return Err(RecoveryPhaseError::Retryable);
        }
        Ok(transaction)
    }

    fn codec(&self, membership: &MembershipSnapshot) -> RecoveryPhaseResult<TableGroupKeyCodec> {
        if membership.identity() != self.identity {
            return Err(RecoveryPhaseError::Conflict);
        }
        let codec = if membership.partitioning().uses_fragmented_key_layout() {
            TableGroupKeyCodec::for_fragment(
                self.identity.keyspace_id(),
                self.identity.table_group_id(),
                0,
            )
        } else {
            TableGroupKeyCodec::new(self.identity.keyspace_id(), self.identity.table_group_id())
        };
        codec.map_err(|_| RecoveryPhaseError::CorruptCatalog)
    }
}

impl RecoveryBackend for U4RecoveryBackend {
    fn load<'a>(
        &'a self,
        membership: &'a MembershipSnapshot,
        transition: Option<&'a CatalogTransitionRequest>,
    ) -> BoxFuture<'a, RecoveryPhaseResult<CatalogRecords>> {
        Box::pin(async move {
            let mut transaction = self.begin(membership, transition).await?;
            let codec = self.codec(membership)?;
            let range = codec
                .catalog_range()
                .map_err(|_| RecoveryPhaseError::CorruptCatalog)?;
            let rows = match transaction
                .scan(ScanRequest {
                    start_key: range.start().clone(),
                    end_key: range.end().clone(),
                    limit: CATALOG_SCAN_LIMIT,
                    reverse: false,
                })
                .await
            {
                Ok(rows) => rows,
                Err(error) => {
                    transaction
                        .rollback()
                        .await
                        .map_err(classify_local_transaction_error)?;
                    return Err(classify_local_transaction_error(error));
                }
            };
            let records = match decode_catalog_records(codec, rows) {
                Ok(records) => records,
                Err(error) => {
                    transaction
                        .rollback()
                        .await
                        .map_err(classify_local_transaction_error)?;
                    return Err(classify_embedded_error(error));
                }
            };
            let result = transaction
                .commit()
                .await
                .map_err(classify_local_transaction_error)?;
            if result.kind() != CommitKind::ReadOnly
                || result.participant_count() != 0
                || result.applied()
                || result.post_apply_pin() != PostApplyPinStatus::Current
            {
                return Err(RecoveryPhaseError::Conflict);
            }
            Ok(records)
        })
    }

    fn write<'a>(
        &'a self,
        membership: &'a MembershipSnapshot,
        transition: Option<&'a CatalogTransitionRequest>,
        mutations: Vec<RecoveryMutation>,
    ) -> BoxFuture<'a, RecoveryPhaseResult<()>> {
        Box::pin(async move {
            let transaction = self.begin(membership, transition).await?;
            let codec = self.codec(membership)?;
            apply_recovery_mutations(transaction, codec, mutations).await
        })
    }

    fn publish<'a>(
        &'a self,
        membership: &'a MembershipSnapshot,
    ) -> BoxFuture<'a, RecoveryPhaseResult<()>> {
        Box::pin(async move {
            match self
                .snapshot_builder
                .build_from_membership(membership)
                .await
                .map_err(classify_embedded_error)?
            {
                Some(snapshot) => self
                    .holder
                    .publish(snapshot)
                    .map_err(classify_embedded_error)?,
                None => self.holder.clear(),
            }
            Ok(())
        })
    }
}

/// One bounded deterministic startup recovery attempt.
pub(crate) struct CatalogRecovery {
    identity: MembershipIdentity,
    membership: MembershipApiHandle,
    backend: Arc<dyn RecoveryBackend>,
    remote: Option<RemoteCatalogBootstrap>,
    timeout: Duration,
}

struct RemoteCatalogBootstrap {
    reader: CatalogBootstrapReaderHandle,
    holder: Arc<CatalogSnapshotHolder>,
    fragment_id: u32,
    region_id: u64,
}

impl CatalogRecovery {
    pub(crate) fn new(
        identity: MembershipIdentity,
        local_identity: LocalTableGroupIdentity,
        membership: MembershipApiHandle,
        local_transactions: LocalTransactionHandle,
        bootstrap_reader: Option<CatalogBootstrapReaderHandle>,
        holder: Arc<CatalogSnapshotHolder>,
        timeout: Duration,
    ) -> Result<Self> {
        if identity.keyspace_id() != local_identity.keyspace_id()
            || identity.table_group_id() != local_identity.table_group_id()
        {
            return Err(recovery_error(RecoveryErrorKind::Conflict));
        }
        let remote = if local_identity.fragment_id() == 0 {
            None
        } else {
            Some(RemoteCatalogBootstrap {
                reader: bootstrap_reader.ok_or_else(|| Error::Catalog {
                    kind: CatalogErrorKind::NotReady,
                })?,
                holder: Arc::clone(&holder),
                fragment_id: local_identity.fragment_id(),
                region_id: local_identity.region_id(),
            })
        };
        let backend = Arc::new(U4RecoveryBackend {
            identity,
            snapshot_builder: CatalogSnapshotBuilder::new(Arc::clone(&local_transactions)),
            local_transactions,
            holder,
        });
        Ok(Self {
            identity,
            membership,
            backend,
            remote,
            timeout,
        })
    }

    #[cfg(test)]
    fn with_backend(
        identity: MembershipIdentity,
        membership: MembershipApiHandle,
        backend: Arc<dyn RecoveryBackend>,
        timeout: Duration,
    ) -> Self {
        Self {
            identity,
            membership,
            backend,
            remote: None,
            timeout,
        }
    }

    pub(crate) async fn recover(&self) -> Result<()> {
        let deadline = Instant::now() + self.timeout;
        let result = self.recover_until(deadline).await;
        record_recovery(&result);
        result
    }

    async fn recover_until(&self, deadline: Instant) -> Result<()> {
        if let Some(remote) = self.remote.as_ref() {
            return self.recover_remote(remote, deadline).await;
        }
        let membership = self.get_membership(deadline).await?;
        match membership.state() {
            MembershipState::UpdatingMembership => {
                self.recover_prepared(membership, deadline).await
            }
            MembershipState::Active => self.recover_active(membership, deadline).await,
        }
    }

    async fn recover_remote(
        &self,
        remote: &RemoteCatalogBootstrap,
        deadline: Instant,
    ) -> Result<()> {
        loop {
            let membership = self.get_membership(deadline).await?;
            if membership.identity() != self.identity {
                return Err(recovery_error(RecoveryErrorKind::Conflict));
            }
            let local_binding = membership
                .fragment_binding(remote.fragment_id)
                .ok_or_else(|| recovery_error(RecoveryErrorKind::Conflict))?;
            if local_binding.region_id() != remote.region_id {
                return Err(recovery_error(RecoveryErrorKind::Conflict));
            }
            if membership.state() == MembershipState::UpdatingMembership
                || membership.region_binding().applied_metadata_version()
                    != membership.metadata_version()
                || local_binding.applied_metadata_version() != membership.metadata_version()
            {
                sleep_for_retry(deadline).await?;
                continue;
            }

            let codec = if membership.partitioning().uses_fragmented_key_layout() {
                TableGroupKeyCodec::for_fragment(
                    self.identity.keyspace_id(),
                    self.identity.table_group_id(),
                    0,
                )
            } else {
                TableGroupKeyCodec::new(self.identity.keyspace_id(), self.identity.table_group_id())
            }
            .map_err(|_| recovery_error(RecoveryErrorKind::CorruptCatalog))?;
            let range = codec
                .catalog_range()
                .map_err(|_| recovery_error(RecoveryErrorKind::CorruptCatalog))?;
            let request = CatalogBootstrapRequest::new(
                range
                    .start()
                    .to_raw()
                    .map_err(|_| recovery_error(RecoveryErrorKind::CorruptCatalog))?,
                range
                    .end()
                    .to_raw()
                    .map_err(|_| recovery_error(RecoveryErrorKind::CorruptCatalog))?,
                u32::try_from(CATALOG_SCAN_LIMIT)
                    .map_err(|_| recovery_error(RecoveryErrorKind::CorruptCatalog))?,
            )
            .ok_or_else(|| recovery_error(RecoveryErrorKind::CorruptCatalog))?;
            let rows = match timeout_at(deadline, remote.reader.read(request))
                .await
                .map_err(|_| recovery_error(RecoveryErrorKind::DeadlineExceeded))?
            {
                Ok(rows) => rows
                    .into_iter()
                    .map(|row| row.into_parts())
                    .collect::<Vec<_>>(),
                Err(error) if error.kind() == CatalogBootstrapErrorKind::Retryable => {
                    sleep_for_retry(deadline).await?;
                    continue;
                }
                Err(_) => return Err(recovery_error(RecoveryErrorKind::CorruptCatalog)),
            };
            let snapshot = match CatalogSnapshotBuilder::build_from_bootstrap(&membership, rows) {
                Ok(snapshot) => snapshot,
                Err(Error::Catalog {
                    kind: CatalogErrorKind::MissingRecord | CatalogErrorKind::VersionConflict,
                }) => {
                    sleep_for_retry(deadline).await?;
                    continue;
                }
                Err(error) => return Err(map_phase_error(classify_embedded_error(error))),
            };

            let observed = self.get_membership(deadline).await?;
            if !same_active_catalog_authority(&membership, &observed) {
                sleep_for_retry(deadline).await?;
                continue;
            }
            match snapshot {
                Some(snapshot) => remote
                    .holder
                    .publish(snapshot)
                    .map_err(classify_embedded_error)
                    .map_err(map_phase_error)?,
                None => remote.holder.clear(),
            }
            return Ok(());
        }
    }

    async fn recover_prepared(
        &self,
        prepared: MembershipSnapshot,
        deadline: Instant,
    ) -> Result<()> {
        let transition = prepared_transition_request(&prepared)?;
        let records = self
            .load_records(&prepared, Some(&transition), deadline)
            .await?;
        validate_prepared_base(&records, &prepared)?;
        let final_metadata = prepared
            .metadata_version()
            .checked_add(1)
            .ok_or_else(|| recovery_error(RecoveryErrorKind::Conflict))?;

        let staged = staged_operation(&records);
        if let Some((operation, table)) = staged.as_ref() {
            validate_prepared_stage(&prepared, operation, table, &records)?;
        } else if records
            .tables
            .iter()
            .any(|table| table.visibility() == CatalogVisibility::Staged)
            || records.operation.as_ref().is_some_and(|operation| {
                matches!(
                    operation.state(),
                    DdlOperationState::Staged | DdlOperationState::NeedsRestartRecovery
                )
            })
        {
            return Err(recovery_error(RecoveryErrorKind::Conflict));
        }

        // Persist the complete local rollback before asking PD to abort. This
        // makes both sides of the abort boundary replayable: PREPARED can
        // repeat the abort from the advanced root, while ACTIVE can publish it.
        if !records.is_empty() {
            let root = records
                .root
                .as_ref()
                .ok_or_else(|| recovery_error(RecoveryErrorKind::CorruptCatalog))?;
            if root.versions().metadata != final_metadata {
                let updated = root_with_metadata(root, final_metadata)?;
                let mut mutations = Vec::with_capacity(3);
                let mut final_records = records.clone();
                if let Some((operation, table)) = staged.as_ref() {
                    mutations.push(RecoveryMutation::DeleteTable(table.table_id()));
                    final_records
                        .tables
                        .retain(|candidate| candidate.table_id() != table.table_id());
                    mutations.push(RecoveryMutation::DeleteOperation(
                        operation.operation_digest(),
                    ));
                } else if let Some(operation) = records.operation.as_ref() {
                    mutations.push(RecoveryMutation::DeleteOperation(
                        operation.operation_digest(),
                    ));
                }
                final_records.operation = None;
                final_records.root = Some(updated.clone());
                mutations.push(RecoveryMutation::PutRoot(updated));
                validate_records(&final_records)?;
                self.write_records(&prepared, Some(&transition), mutations, deadline)
                    .await?;
            }
        }

        let active = self.abort_prepared(&prepared, deadline).await?;
        let active = self
            .wait_active_applied(
                active,
                prepared.active_membership(),
                final_metadata,
                deadline,
            )
            .await?;
        self.publish(&active, deadline).await
    }

    async fn recover_active(&self, active: MembershipSnapshot, deadline: Instant) -> Result<()> {
        let active = self
            .wait_active_applied(
                active.clone(),
                active.active_membership(),
                active.metadata_version(),
                deadline,
            )
            .await?;
        let records = self.load_records(&active, None, deadline).await?;
        if records.is_empty() {
            if !active.active_membership().members().is_empty() {
                return Err(recovery_error(RecoveryErrorKind::Conflict));
            }
            return self.publish(&active, deadline).await;
        }

        match records.operation.as_ref().map(DdlOperationRecord::state) {
            Some(DdlOperationState::Staged) => {
                self.recover_active_staged(active, records, deadline).await
            }
            Some(DdlOperationState::Aborted) => {
                self.recover_active_aborted(active, records, deadline).await
            }
            Some(DdlOperationState::NeedsRestartRecovery) => {
                Err(recovery_error(RecoveryErrorKind::Conflict))
            }
            Some(DdlOperationState::Public) | None => {
                validate_active_public(&records, &active)?;
                self.publish(&active, deadline).await
            }
        }
    }

    async fn recover_active_staged(
        &self,
        active: MembershipSnapshot,
        records: CatalogRecords,
        deadline: Instant,
    ) -> Result<()> {
        let (operation, staged) = staged_operation(&records)
            .ok_or_else(|| recovery_error(RecoveryErrorKind::CorruptCatalog))?;
        let base_membership = public_membership(&records, operation.base_versions().membership)?;
        let target_membership = membership_with_staged(
            &base_membership,
            &staged,
            operation.target_versions().membership,
        )?;

        if active.metadata_version() == operation.target_versions().metadata
            && active.active_membership() == &target_membership
        {
            let (root, public, public_operation, final_records) =
                public_recovery_records(&records, &operation, &staged)?;
            self.write_records(
                &active,
                None,
                vec![
                    RecoveryMutation::PutTable(public),
                    RecoveryMutation::PutRoot(root),
                    RecoveryMutation::PutOperation(public_operation),
                ],
                deadline,
            )
            .await?;
            validate_records(&final_records)?;
            self.publish(&active, deadline).await
        } else if active.metadata_version() == operation.target_versions().metadata
            && active.active_membership() == &base_membership
        {
            let root = records
                .root
                .as_ref()
                .ok_or_else(|| recovery_error(RecoveryErrorKind::CorruptCatalog))?;
            let updated = root_with_metadata(root, active.metadata_version())?;
            let mut final_records = records.clone();
            final_records
                .tables
                .retain(|table| table.table_id() != staged.table_id());
            final_records.operation = None;
            final_records.root = Some(updated.clone());
            validate_records(&final_records)?;
            self.write_records(
                &active,
                None,
                vec![
                    RecoveryMutation::DeleteTable(staged.table_id()),
                    RecoveryMutation::DeleteOperation(operation.operation_digest()),
                    RecoveryMutation::PutRoot(updated),
                ],
                deadline,
            )
            .await?;
            self.publish(&active, deadline).await
        } else {
            Err(recovery_error(RecoveryErrorKind::Conflict))
        }
    }

    async fn recover_active_aborted(
        &self,
        active: MembershipSnapshot,
        records: CatalogRecords,
        deadline: Instant,
    ) -> Result<()> {
        let operation = records
            .operation
            .as_ref()
            .ok_or_else(|| recovery_error(RecoveryErrorKind::CorruptCatalog))?;
        let base_membership = public_membership(&records, operation.base_versions().membership)?;
        if active.active_membership() != &base_membership {
            return Err(recovery_error(RecoveryErrorKind::Conflict));
        }
        let root = records
            .root
            .as_ref()
            .ok_or_else(|| recovery_error(RecoveryErrorKind::CorruptCatalog))?;
        if active.metadata_version() == root.versions().metadata {
            validate_active_public(&records, &active)?;
            return self.publish(&active, deadline).await;
        }
        if active.metadata_version() != operation.target_versions().metadata {
            return Err(recovery_error(RecoveryErrorKind::Conflict));
        }

        let updated = root_with_metadata(root, active.metadata_version())?;
        let mut final_records = records.clone();
        final_records.root = Some(updated.clone());
        final_records.operation = None;
        validate_records(&final_records)?;
        self.write_records(
            &active,
            None,
            vec![
                RecoveryMutation::PutRoot(updated),
                RecoveryMutation::DeleteOperation(operation.operation_digest()),
            ],
            deadline,
        )
        .await?;
        self.publish(&active, deadline).await
    }

    async fn get_membership(&self, deadline: Instant) -> Result<MembershipSnapshot> {
        loop {
            let response = timeout_at(
                deadline,
                self.membership
                    .get(GetMembershipRequest::new(self.identity)),
            )
            .await
            .map_err(|_| recovery_error(RecoveryErrorKind::DeadlineExceeded))?;
            match response {
                Ok(response) => {
                    return response
                        .into_snapshot()
                        .ok_or_else(|| recovery_error(RecoveryErrorKind::Conflict));
                }
                Err(error) if error.is_retryable() => sleep_for_retry(deadline).await?,
                Err(error) => return Err(classify_membership_error(error, false)),
            }
        }
    }

    async fn abort_prepared(
        &self,
        prepared: &MembershipSnapshot,
        deadline: Instant,
    ) -> Result<MembershipSnapshot> {
        let pending = prepared
            .pending_operation()
            .ok_or_else(|| recovery_error(RecoveryErrorKind::Conflict))?;
        let proposed = prepared
            .prepared_membership()
            .ok_or_else(|| recovery_error(RecoveryErrorKind::Conflict))?;
        let request = AbortMembershipRequest::new(
            self.identity,
            prepared.metadata_version(),
            prepared.active_membership().clone(),
            proposed.clone(),
            pending.token().clone(),
        )
        .map_err(|_| recovery_error(RecoveryErrorKind::Conflict))?;
        let final_metadata = request
            .expected_metadata_version()
            .checked_add(1)
            .ok_or_else(|| recovery_error(RecoveryErrorKind::Conflict))?;

        loop {
            let response = timeout_at(deadline, self.membership.abort(request.clone()))
                .await
                .map_err(|_| recovery_error(RecoveryErrorKind::Undetermined))?;
            match response {
                Ok(response) => return Ok(response.snapshot().clone()),
                Err(error) if error.is_ambiguous() || error.is_retryable() => {
                    let Some(observed) = self.reconcile_abort(prepared, deadline).await? else {
                        sleep_for_retry(deadline).await?;
                        continue;
                    };
                    if observed.metadata_version() == final_metadata {
                        return Ok(observed);
                    }
                    return Err(recovery_error(RecoveryErrorKind::Conflict));
                }
                Err(error) => return Err(classify_membership_error(error, true)),
            }
        }
    }

    async fn reconcile_abort(
        &self,
        prepared: &MembershipSnapshot,
        deadline: Instant,
    ) -> Result<Option<MembershipSnapshot>> {
        loop {
            let response = timeout_at(
                deadline,
                self.membership
                    .get(GetMembershipRequest::new(self.identity)),
            )
            .await
            .map_err(|_| recovery_error(RecoveryErrorKind::Undetermined))?;
            match response {
                Ok(response) => {
                    let observed = response
                        .into_snapshot()
                        .ok_or_else(|| recovery_error(RecoveryErrorKind::Conflict))?;
                    if prepared_authority_matches(&observed, prepared) {
                        return Ok(None);
                    }
                    if observed.state() == MembershipState::Active
                        && observed.active_membership() == prepared.active_membership()
                    {
                        return Ok(Some(observed));
                    }
                    return Err(recovery_error(RecoveryErrorKind::Conflict));
                }
                Err(error) if error.is_retryable() => {
                    sleep_for_retry(deadline)
                        .await
                        .map_err(|_| recovery_error(RecoveryErrorKind::Undetermined))?;
                }
                Err(error) => return Err(classify_membership_error(error, true)),
            }
        }
    }

    async fn wait_active_applied(
        &self,
        initial: MembershipSnapshot,
        expected_membership: &Membership,
        expected_metadata: u64,
        deadline: Instant,
    ) -> Result<MembershipSnapshot> {
        let mut snapshot = initial;
        loop {
            if snapshot.identity() != self.identity
                || snapshot.state() != MembershipState::Active
                || snapshot.metadata_version() != expected_metadata
                || snapshot.active_membership() != expected_membership
            {
                return Err(recovery_error(RecoveryErrorKind::Conflict));
            }
            if snapshot.region_binding().applied_metadata_version() == expected_metadata {
                return Ok(snapshot);
            }
            sleep_for_retry(deadline).await?;
            snapshot = self.get_membership(deadline).await?;
        }
    }

    async fn load_records(
        &self,
        membership: &MembershipSnapshot,
        transition: Option<&CatalogTransitionRequest>,
        deadline: Instant,
    ) -> Result<CatalogRecords> {
        loop {
            let result = timeout_at(deadline, self.backend.load(membership, transition))
                .await
                .map_err(|_| recovery_error(RecoveryErrorKind::DeadlineExceeded))?;
            match result {
                Ok(records) => return Ok(records),
                Err(RecoveryPhaseError::Retryable) => sleep_for_retry(deadline).await?,
                Err(error) => return Err(map_phase_error(error)),
            }
        }
    }

    async fn write_records(
        &self,
        membership: &MembershipSnapshot,
        transition: Option<&CatalogTransitionRequest>,
        mutations: Vec<RecoveryMutation>,
        deadline: Instant,
    ) -> Result<()> {
        loop {
            let result = timeout_at(
                deadline,
                self.backend
                    .write(membership, transition, mutations.clone()),
            )
            .await
            .map_err(|_| recovery_error(RecoveryErrorKind::Undetermined))?;
            match result {
                Ok(()) => return Ok(()),
                Err(RecoveryPhaseError::Retryable) => sleep_for_retry(deadline).await?,
                Err(error) => return Err(map_phase_error(error)),
            }
        }
    }

    async fn publish(&self, membership: &MembershipSnapshot, deadline: Instant) -> Result<()> {
        loop {
            let result = timeout_at(deadline, self.backend.publish(membership))
                .await
                .map_err(|_| recovery_error(RecoveryErrorKind::DeadlineExceeded))?;
            match result {
                Ok(()) => return Ok(()),
                Err(RecoveryPhaseError::Retryable) => sleep_for_retry(deadline).await?,
                Err(error) => return Err(map_phase_error(error)),
            }
        }
    }
}

impl Debug for CatalogRecovery {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        formatter.write_str("CatalogRecovery(<redacted>)")
    }
}

fn validate_prepared_base(records: &CatalogRecords, membership: &MembershipSnapshot) -> Result<()> {
    if membership.state() != MembershipState::UpdatingMembership {
        return Err(recovery_error(RecoveryErrorKind::Conflict));
    }
    let pending = membership
        .pending_operation()
        .ok_or_else(|| recovery_error(RecoveryErrorKind::Conflict))?;
    if records.is_empty() {
        return if membership.active_membership().members().is_empty() {
            Ok(())
        } else {
            Err(recovery_error(RecoveryErrorKind::Conflict))
        };
    }
    let root = records
        .root
        .as_ref()
        .ok_or_else(|| recovery_error(RecoveryErrorKind::CorruptCatalog))?;
    let final_metadata = membership
        .metadata_version()
        .checked_add(1)
        .ok_or_else(|| recovery_error(RecoveryErrorKind::Conflict))?;
    if !matches!(
        root.versions().metadata,
        metadata if metadata == pending.base_metadata_version() || metadata == final_metadata
    ) || root.versions().membership != membership.active_membership().version()
        || &public_membership(records, root.versions().membership)?
            != membership.active_membership()
    {
        return Err(recovery_error(RecoveryErrorKind::Conflict));
    }
    Ok(())
}

fn validate_prepared_stage(
    membership: &MembershipSnapshot,
    operation: &DdlOperationRecord,
    staged: &TableBundle,
    records: &CatalogRecords,
) -> Result<()> {
    let pending = membership
        .pending_operation()
        .ok_or_else(|| recovery_error(RecoveryErrorKind::Conflict))?;
    let proposed = membership
        .prepared_membership()
        .ok_or_else(|| recovery_error(RecoveryErrorKind::Conflict))?;
    let target = operation.target_versions();
    let final_metadata = membership
        .metadata_version()
        .checked_add(1)
        .ok_or_else(|| recovery_error(RecoveryErrorKind::Conflict))?;
    if operation.operation_token() != pending.token().as_bytes()
        || operation.base_versions().metadata != pending.base_metadata_version()
        || target.metadata != final_metadata
        || target.membership != proposed.version()
        || membership_with_staged(membership.active_membership(), staged, target.membership)?
            != *proposed
        || public_membership(records, operation.base_versions().membership)?
            != *membership.active_membership()
    {
        return Err(recovery_error(RecoveryErrorKind::Conflict));
    }
    Ok(())
}

fn validate_active_public(records: &CatalogRecords, membership: &MembershipSnapshot) -> Result<()> {
    let root = records
        .root
        .as_ref()
        .ok_or_else(|| recovery_error(RecoveryErrorKind::CorruptCatalog))?;
    if records
        .tables
        .iter()
        .any(|table| table.visibility() != CatalogVisibility::Public)
        || root.versions().metadata != membership.metadata_version()
        || root.versions().membership != membership.active_membership().version()
        || public_membership(records, root.versions().membership)?
            != *membership.active_membership()
    {
        return Err(recovery_error(RecoveryErrorKind::Conflict));
    }
    Ok(())
}

fn staged_operation(records: &CatalogRecords) -> Option<(DdlOperationRecord, TableBundle)> {
    let operation = records
        .operation
        .as_ref()
        .filter(|operation| operation.state() == DdlOperationState::Staged)?;
    let table = records
        .tables
        .iter()
        .find(|table| table.visibility() == CatalogVisibility::Staged)?;
    Some((operation.clone(), table.clone()))
}

fn public_recovery_records(
    records: &CatalogRecords,
    operation: &DdlOperationRecord,
    staged: &TableBundle,
) -> Result<(CatalogRoot, TableBundle, DdlOperationRecord, CatalogRecords)> {
    let database = records
        .database
        .as_ref()
        .ok_or_else(|| recovery_error(RecoveryErrorKind::CorruptCatalog))?;
    let public = staged
        .clone()
        .into_public()
        .map_err(|_| recovery_error(RecoveryErrorKind::CorruptCatalog))?;
    let public_operation = operation
        .clone()
        .into_state(DdlOperationState::Public)
        .map_err(|_| recovery_error(RecoveryErrorKind::CorruptCatalog))?;
    let mut tables = records
        .tables
        .iter()
        .filter(|table| table.table_id() != staged.table_id())
        .cloned()
        .collect::<Vec<_>>();
    tables.push(public.clone());
    tables.sort_by_key(TableBundle::table_id);
    let root = CatalogRoot::new(
        operation.target_versions(),
        CatalogCounts {
            databases: 1,
            tables: u16::try_from(tables.len())
                .map_err(|_| recovery_error(RecoveryErrorKind::CorruptCatalog))?,
            secondary_indexes: u16::try_from(
                tables
                    .iter()
                    .map(|table| table.secondary_index_ids().count())
                    .sum::<usize>(),
            )
            .map_err(|_| recovery_error(RecoveryErrorKind::CorruptCatalog))?,
        },
        public_manifest_digest(database, &tables)
            .map_err(|_| recovery_error(RecoveryErrorKind::CorruptCatalog))?,
    )
    .map_err(|_| recovery_error(RecoveryErrorKind::CorruptCatalog))?;
    let final_records = CatalogRecords {
        root: Some(root.clone()),
        database: Some(database.clone()),
        tables,
        operation: Some(public_operation.clone()),
    };
    Ok((root, public, public_operation, final_records))
}

fn public_membership(records: &CatalogRecords, version: u64) -> Result<Membership> {
    let mut members = records
        .tables
        .iter()
        .filter(|table| table.visibility() == CatalogVisibility::Public)
        .map(|table| {
            MembershipMember::new(
                table.table_id(),
                table.partition_id(),
                table.secondary_index_ids().collect(),
            )
            .map_err(|_| recovery_error(RecoveryErrorKind::CorruptCatalog))
        })
        .collect::<Result<Vec<_>>>()?;
    members.sort_by_key(|member| (member.table_id(), member.partition_id()));
    Membership::new(version, members).map_err(|_| recovery_error(RecoveryErrorKind::CorruptCatalog))
}

fn membership_with_staged(
    base: &Membership,
    staged: &TableBundle,
    version: u64,
) -> Result<Membership> {
    let mut members = base.members().to_vec();
    members.push(
        MembershipMember::new(
            staged.table_id(),
            staged.partition_id(),
            staged.secondary_index_ids().collect(),
        )
        .map_err(|_| recovery_error(RecoveryErrorKind::CorruptCatalog))?,
    );
    members.sort_by_key(|member| (member.table_id(), member.partition_id()));
    Membership::new(version, members).map_err(|_| recovery_error(RecoveryErrorKind::CorruptCatalog))
}

fn root_with_metadata(root: &CatalogRoot, metadata: u64) -> Result<CatalogRoot> {
    let versions = root.versions();
    CatalogRoot::new(
        CatalogVersions {
            schema: versions.schema,
            membership: versions.membership,
            metadata,
        },
        root.counts(),
        root.public_manifest(),
    )
    .map_err(|_| recovery_error(RecoveryErrorKind::CorruptCatalog))
}

fn validate_records(records: &CatalogRecords) -> Result<()> {
    if records.is_empty() {
        return Ok(());
    }
    validate_catalog_state(
        records
            .root
            .as_ref()
            .ok_or_else(|| recovery_error(RecoveryErrorKind::CorruptCatalog))?,
        records
            .database
            .as_ref()
            .ok_or_else(|| recovery_error(RecoveryErrorKind::CorruptCatalog))?,
        &records.tables,
        records.operation.as_ref(),
    )
    .map_err(|_| recovery_error(RecoveryErrorKind::CorruptCatalog))
}

fn prepared_transition_request(
    membership: &MembershipSnapshot,
) -> Result<CatalogTransitionRequest> {
    let pending = membership
        .pending_operation()
        .ok_or_else(|| recovery_error(RecoveryErrorKind::Conflict))?;
    let proposed = membership
        .prepared_membership()
        .ok_or_else(|| recovery_error(RecoveryErrorKind::Conflict))?;
    CatalogTransitionRequest::new(
        membership.region_binding().region_id(),
        pending.token().as_bytes().to_vec(),
        pending.base_metadata_version(),
        pending.target_metadata_version(),
        membership.active_membership().version(),
        proposed.version(),
        TransactionMode::Optimistic,
    )
    .map_err(|_| recovery_error(RecoveryErrorKind::Conflict))
}

fn prepared_authority_matches(
    observed: &MembershipSnapshot,
    expected: &MembershipSnapshot,
) -> bool {
    same_physical_layout(observed, expected)
        && observed.identity() == expected.identity()
        && observed.state() == MembershipState::UpdatingMembership
        && observed.metadata_version() == expected.metadata_version()
        && observed.active_membership() == expected.active_membership()
        && observed.prepared_membership() == expected.prepared_membership()
        && observed.pending_operation() == expected.pending_operation()
        && observed.region_binding().region_id() == expected.region_binding().region_id()
        && observed.region_binding().region_epoch_version()
            == expected.region_binding().region_epoch_version()
        && observed.region_binding().region_epoch_conf_version()
            == expected.region_binding().region_epoch_conf_version()
        && observed.region_binding().shard_id() == expected.region_binding().shard_id()
}

fn active_pin_matches(transaction: &dyn LocalTransaction, membership: &MembershipSnapshot) -> bool {
    let group = transaction.group();
    let identity = membership.identity();
    let binding = membership.region_binding();
    group.keyspace_id() == identity.keyspace_id()
        && group.table_group_id() == identity.table_group_id()
        && group.fragment_id() == 0
        && group.uses_fragmented_key_layout()
            == membership.partitioning().uses_fragmented_key_layout()
        && group.metadata_version() == membership.metadata_version()
        && group.region_id() == binding.region_id()
        && group.region_epoch().get_version() == binding.region_epoch_version()
        && group.region_epoch().get_conf_ver() == binding.region_epoch_conf_version()
        && group.shard_id() == binding.shard_id()
        && group.shard_version() == binding.region_epoch_version()
}

fn same_physical_layout(left: &MembershipSnapshot, right: &MembershipSnapshot) -> bool {
    left.partitioning() == right.partitioning()
        && left.fragment_bindings().len() == right.fragment_bindings().len()
        && left
            .fragment_bindings()
            .iter()
            .zip(right.fragment_bindings())
            .all(|(left, right)| {
                let left_binding = left.region_binding();
                let right_binding = right.region_binding();
                left.fragment_id() == right.fragment_id()
                    && left_binding.region_id() == right_binding.region_id()
                    && left_binding.region_epoch_version() == right_binding.region_epoch_version()
                    && left_binding.region_epoch_conf_version()
                        == right_binding.region_epoch_conf_version()
                    && left_binding.shard_id() == right_binding.shard_id()
            })
}

fn same_active_catalog_authority(left: &MembershipSnapshot, right: &MembershipSnapshot) -> bool {
    same_physical_layout(left, right)
        && left.identity() == right.identity()
        && left.state() == MembershipState::Active
        && right.state() == MembershipState::Active
        && left.metadata_version() == right.metadata_version()
        && left.active_membership() == right.active_membership()
        && left
            .fragment_bindings()
            .iter()
            .zip(right.fragment_bindings())
            .all(|(left, right)| {
                left.region_binding().applied_metadata_version()
                    == right.region_binding().applied_metadata_version()
            })
}

async fn apply_recovery_mutations(
    mut transaction: Box<dyn LocalTransaction>,
    codec: TableGroupKeyCodec,
    mutations: Vec<RecoveryMutation>,
) -> RecoveryPhaseResult<()> {
    for mutation in mutations {
        if let Err(error) = apply_recovery_mutation(transaction.as_mut(), codec, mutation) {
            return rollback_after_write_error(transaction, error).await;
        }
    }

    let result = transaction
        .commit()
        .await
        .map_err(classify_local_transaction_error)?;
    if result.kind() != CommitKind::OnePhase
        || result.participant_count() != 1
        || !result.applied()
        || result.post_apply_pin() != PostApplyPinStatus::Current
    {
        return Err(RecoveryPhaseError::Conflict);
    }
    Ok(())
}

fn apply_recovery_mutation(
    transaction: &mut dyn LocalTransaction,
    codec: TableGroupKeyCodec,
    mutation: RecoveryMutation,
) -> RecoveryPhaseResult<()> {
    let result = match mutation {
        RecoveryMutation::PutRoot(record) => transaction.put(
            record
                .key(codec)
                .map_err(|_| RecoveryPhaseError::CorruptCatalog)?,
            encode_catalog_record(&record).map_err(|_| RecoveryPhaseError::CorruptCatalog)?,
        ),
        RecoveryMutation::PutTable(record) => transaction.put(
            record
                .key(codec)
                .map_err(|_| RecoveryPhaseError::CorruptCatalog)?,
            encode_catalog_record(&record).map_err(|_| RecoveryPhaseError::CorruptCatalog)?,
        ),
        RecoveryMutation::PutOperation(record) => transaction.put(
            record
                .key(codec)
                .map_err(|_| RecoveryPhaseError::CorruptCatalog)?,
            encode_catalog_record(&record).map_err(|_| RecoveryPhaseError::CorruptCatalog)?,
        ),
        RecoveryMutation::DeleteTable(table_id) => transaction.delete(
            codec
                .catalog_table_bundle_key(table_id)
                .map_err(|_| RecoveryPhaseError::CorruptCatalog)?,
        ),
        RecoveryMutation::DeleteOperation(operation_digest) => transaction.delete(
            codec
                .catalog_ddl_operation_key(&operation_digest)
                .map_err(|_| RecoveryPhaseError::CorruptCatalog)?,
        ),
    };
    result.map_err(classify_local_transaction_error)
}

async fn rollback_after_write_error(
    transaction: Box<dyn LocalTransaction>,
    original: RecoveryPhaseError,
) -> RecoveryPhaseResult<()> {
    match transaction.rollback().await {
        Ok(()) => Err(original),
        Err(error) => Err(classify_local_transaction_error(error)),
    }
}

fn classify_local_transaction_error(error: crate::storage::local_txn::Error) -> RecoveryPhaseError {
    if error.is_undetermined() {
        return RecoveryPhaseError::Undetermined;
    }
    match error {
        crate::storage::local_txn::Error::NotReady { .. }
        | crate::storage::local_txn::Error::RegionUnavailable
        | crate::storage::local_txn::Error::NotLocalLeader
        | crate::storage::local_txn::Error::StalePin { .. }
        | crate::storage::local_txn::Error::Capacity { .. } => RecoveryPhaseError::Retryable,
        crate::storage::local_txn::Error::Registry { source } => match source {
            RegistryError::NotFound { .. }
            | RegistryError::RouteNotFound { .. }
            | RegistryError::NotReady { .. }
            | RegistryError::LeaderTransferInProgress { .. }
            | RegistryError::CatalogTransitionCapacity { .. } => RecoveryPhaseError::Retryable,
            RegistryError::Shutdown => RecoveryPhaseError::ShuttingDown,
            RegistryError::Validation { .. }
            | RegistryError::SplitForbidden { .. }
            | RegistryError::LocalTransactionGuardExhausted { .. } => RecoveryPhaseError::Conflict,
        },
        crate::storage::local_txn::Error::ShuttingDown => RecoveryPhaseError::ShuttingDown,
        _ => RecoveryPhaseError::Conflict,
    }
}

fn classify_embedded_error(error: Error) -> RecoveryPhaseError {
    match error {
        Error::LocalTransaction { source } => classify_local_transaction_error(*source),
        Error::Catalog {
            kind:
                CatalogErrorKind::CorruptRecord
                | CatalogErrorKind::MissingRecord
                | CatalogErrorKind::ResourceLimit,
        } => RecoveryPhaseError::CorruptCatalog,
        Error::Catalog {
            kind:
                CatalogErrorKind::NotReady
                | CatalogErrorKind::UnknownDatabase
                | CatalogErrorKind::NoDatabaseSelected
                | CatalogErrorKind::VersionConflict,
        } => RecoveryPhaseError::Conflict,
        Error::ShuttingDown => RecoveryPhaseError::ShuttingDown,
        _ if error.class() == ErrorClass::Undetermined => RecoveryPhaseError::Undetermined,
        _ => RecoveryPhaseError::Conflict,
    }
}

fn classify_membership_error(error: MembershipError, mutation_may_have_run: bool) -> Error {
    match error.kind() {
        MembershipErrorKind::RetryableTransport
        | MembershipErrorKind::AmbiguousTransport
        | MembershipErrorKind::Transport
            if mutation_may_have_run =>
        {
            recovery_error(RecoveryErrorKind::Undetermined)
        }
        MembershipErrorKind::RetryableTransport | MembershipErrorKind::Transport => {
            recovery_error(RecoveryErrorKind::DeadlineExceeded)
        }
        MembershipErrorKind::InvalidRequest
        | MembershipErrorKind::InvalidResponse
        | MembershipErrorKind::NotFound
        | MembershipErrorKind::Conflict
        | MembershipErrorKind::Rejected
        | MembershipErrorKind::AmbiguousTransport => recovery_error(RecoveryErrorKind::Conflict),
    }
}

fn map_phase_error(error: RecoveryPhaseError) -> Error {
    recovery_error(match error {
        RecoveryPhaseError::Retryable => RecoveryErrorKind::DeadlineExceeded,
        RecoveryPhaseError::Undetermined => RecoveryErrorKind::Undetermined,
        RecoveryPhaseError::Conflict => RecoveryErrorKind::Conflict,
        RecoveryPhaseError::CorruptCatalog => RecoveryErrorKind::CorruptCatalog,
        RecoveryPhaseError::ShuttingDown => RecoveryErrorKind::ShuttingDown,
    })
}

async fn sleep_for_retry(deadline: Instant) -> Result<()> {
    if Instant::now() >= deadline {
        return Err(recovery_error(RecoveryErrorKind::DeadlineExceeded));
    }
    sleep(RETRY_INTERVAL.min(deadline.saturating_duration_since(Instant::now()))).await;
    Ok(())
}

fn recovery_error(kind: RecoveryErrorKind) -> Error {
    Error::Recovery { kind }
}

fn record_recovery(result: &Result<()>) {
    let outcome = match result {
        Ok(()) => &EMBEDDED_SQL_TPCC_OPERATIONS_TOTAL.catalog_recovery.success,
        Err(error) => match error.class() {
            ErrorClass::ResourceLimit => {
                &EMBEDDED_SQL_TPCC_OPERATIONS_TOTAL
                    .catalog_recovery
                    .resource_limit
            }
            ErrorClass::Undetermined => {
                &EMBEDDED_SQL_TPCC_OPERATIONS_TOTAL
                    .catalog_recovery
                    .undetermined
            }
            ErrorClass::Transport => &EMBEDDED_SQL_TPCC_OPERATIONS_TOTAL.catalog_recovery.deadline,
            ErrorClass::Shutdown => &EMBEDDED_SQL_TPCC_OPERATIONS_TOTAL.catalog_recovery.shutdown,
            ErrorClass::Configuration => {
                &EMBEDDED_SQL_TPCC_OPERATIONS_TOTAL.catalog_recovery.conflict
            }
            _ => &EMBEDDED_SQL_TPCC_OPERATIONS_TOTAL.catalog_recovery.invalid,
        },
    };
    outcome.inc();
}

#[cfg(test)]
mod tests {
    use std::{
        collections::VecDeque,
        sync::{
            Mutex,
            atomic::{AtomicU64, Ordering},
        },
    };

    use futures::future;

    use super::*;
    use crate::embedded_sql::{
        CatalogBootstrapError, CatalogBootstrapReader, CatalogBootstrapRow,
        membership::{
            AbortMembershipResponse, CommitMembershipRequest, CommitMembershipResponse,
            GetMembershipResponse, MembershipApi, MembershipCallCounts, MembershipCapacity,
            MembershipCapacityAction, MembershipCapacityState, MembershipFragmentBinding,
            MembershipOperationToken, MembershipPartitioning, MembershipPlacement,
            MembershipPolicy, MembershipRegionBinding, MembershipResult,
            PendingMembershipOperation, PrepareMembershipRequest, PrepareMembershipResponse,
        },
        tpcc::schema::table_schema,
    };
    const KEYSPACE_ID: u32 = 7;
    const TABLE_GROUP_ID: u64 = 9;
    const REGION_ID: u64 = 11;

    fn identity() -> MembershipIdentity {
        MembershipIdentity::new(KEYSPACE_ID, TABLE_GROUP_ID).unwrap()
    }

    fn policy() -> MembershipPolicy {
        MembershipPolicy::new(
            true,
            MembershipCapacity::new(
                [u64::MAX; 6],
                MembershipCapacityAction::Reject,
                MembershipCapacityState::Healthy,
                [0; 6],
                Vec::new(),
                1,
            )
            .unwrap(),
            MembershipPlacement::new(1, Vec::new(), Vec::new(), Vec::new()).unwrap(),
        )
        .unwrap()
    }

    fn membership_snapshot(
        metadata: u64,
        applied: u64,
        state: MembershipState,
        active: Membership,
        prepared: Option<Membership>,
        pending: Option<PendingMembershipOperation>,
    ) -> MembershipSnapshot {
        MembershipSnapshot::new(
            identity(),
            metadata,
            metadata,
            state,
            active,
            prepared,
            pending,
            MembershipRegionBinding::new(REGION_ID, 2, 3, REGION_ID, applied).unwrap(),
            policy(),
        )
        .unwrap()
    }

    fn empty_membership(version: u64) -> Membership {
        Membership::new(version, Vec::new()).unwrap()
    }

    fn database_records(versions: CatalogVersions) -> CatalogRecords {
        let database = super::super::records::DatabaseDescriptor::new(1, versions.schema).unwrap();
        let root = CatalogRoot::new(
            versions,
            CatalogCounts {
                databases: 1,
                tables: 0,
                secondary_indexes: 0,
            },
            public_manifest_digest(&database, &[]).unwrap(),
        )
        .unwrap();
        CatalogRecords {
            root: Some(root),
            database: Some(database),
            tables: Vec::new(),
            operation: None,
        }
    }

    fn staged_records() -> (CatalogRecords, Membership, Membership) {
        let base_versions = CatalogVersions {
            schema: 1,
            membership: 1,
            metadata: 1,
        };
        let target_versions = base_versions.checked_table_transition_target().unwrap();
        let mut records = database_records(base_versions);
        let template = table_schema("history").unwrap();
        let ids = super::super::records::TableObjectIds {
            table_id: 10,
            column_ids: (20..20 + template.columns.len() as u64).collect(),
            secondary_index_ids: vec![100, 101],
        };
        let operation = DdlOperationRecord::new_staged(
            [7; 32],
            template.ddl_digest(),
            1,
            &ids,
            base_versions,
            target_versions,
        )
        .unwrap();
        let staged = TableBundle::from_template(
            template,
            1,
            ids,
            target_versions,
            super::super::records::TableVisibility::Staged {
                operation_digest: operation.operation_digest(),
            },
        )
        .unwrap();
        records.tables.push(staged.clone());
        records.operation = Some(operation);
        validate_records(&records).unwrap();
        let base = empty_membership(1);
        let target = membership_with_staged(&base, &staged, 2).unwrap();
        (records, base, target)
    }

    fn prepared_snapshot(base: Membership, target: Membership) -> MembershipSnapshot {
        membership_snapshot(
            2,
            1,
            MembershipState::UpdatingMembership,
            base,
            Some(target),
            Some(
                PendingMembershipOperation::new(MembershipOperationToken::new([7; 32]), 1, 2)
                    .unwrap(),
            ),
        )
    }

    fn active_snapshot(metadata: u64, membership: Membership) -> MembershipSnapshot {
        membership_snapshot(
            metadata,
            metadata,
            MembershipState::Active,
            membership,
            None,
            None,
        )
    }

    fn partitioned_snapshot(
        metadata: u64,
        applied: u64,
        state: MembershipState,
        active: Membership,
        prepared: Option<Membership>,
        pending: Option<PendingMembershipOperation>,
    ) -> MembershipSnapshot {
        MembershipSnapshot::new_partitioned(
            identity(),
            metadata,
            metadata,
            state,
            active,
            prepared,
            pending,
            MembershipPartitioning::hash_modulo_u64_v1(2).unwrap(),
            vec![
                MembershipFragmentBinding::new(
                    0,
                    MembershipRegionBinding::new(REGION_ID, 2, 3, REGION_ID, applied).unwrap(),
                ),
                MembershipFragmentBinding::new(
                    1,
                    MembershipRegionBinding::new(REGION_ID + 1, 2, 3, REGION_ID + 1, applied)
                        .unwrap(),
                ),
            ],
            policy(),
        )
        .unwrap()
    }

    fn bootstrap_rows(records: &CatalogRecords) -> Vec<CatalogBootstrapRow> {
        let codec = TableGroupKeyCodec::for_fragment(KEYSPACE_ID, TABLE_GROUP_ID, 0).unwrap();
        let mut rows = Vec::new();
        if let Some(root) = records.root.as_ref() {
            rows.push(CatalogBootstrapRow::new(
                codec.catalog_root_key().unwrap().into_raw().unwrap(),
                encode_catalog_record(root).unwrap(),
            ));
        }
        if let Some(database) = records.database.as_ref() {
            rows.push(CatalogBootstrapRow::new(
                codec
                    .catalog_database_key(database.object_id())
                    .unwrap()
                    .into_raw()
                    .unwrap(),
                encode_catalog_record(database).unwrap(),
            ));
        }
        rows
    }

    struct FakeBootstrapReader {
        reads: AtomicU64,
        results: Mutex<VecDeque<Vec<CatalogBootstrapRow>>>,
    }

    impl FakeBootstrapReader {
        fn new(results: Vec<Vec<CatalogBootstrapRow>>) -> Arc<Self> {
            Arc::new(Self {
                reads: AtomicU64::new(0),
                results: Mutex::new(results.into()),
            })
        }
    }

    impl CatalogBootstrapReader for FakeBootstrapReader {
        fn read(
            &self,
            _request: CatalogBootstrapRequest,
        ) -> BoxFuture<'_, std::result::Result<Vec<CatalogBootstrapRow>, CatalogBootstrapError>>
        {
            self.reads.fetch_add(1, Ordering::Relaxed);
            Box::pin(future::ready(Ok(self
                .results
                .lock()
                .unwrap()
                .pop_front()
                .unwrap())))
        }
    }

    struct SequencedMembershipApi {
        snapshots: Mutex<VecDeque<MembershipSnapshot>>,
        current: Mutex<MembershipSnapshot>,
        gets: AtomicU64,
    }

    impl SequencedMembershipApi {
        fn new(snapshots: Vec<MembershipSnapshot>) -> Arc<Self> {
            let current = snapshots.last().unwrap().clone();
            Arc::new(Self {
                snapshots: Mutex::new(snapshots.into()),
                current: Mutex::new(current),
                gets: AtomicU64::new(0),
            })
        }
    }

    impl MembershipApi for SequencedMembershipApi {
        fn get(
            &self,
            request: GetMembershipRequest,
        ) -> BoxFuture<'_, MembershipResult<GetMembershipResponse>> {
            self.gets.fetch_add(1, Ordering::Relaxed);
            let snapshot = self
                .snapshots
                .lock()
                .unwrap()
                .pop_front()
                .unwrap_or_else(|| self.current.lock().unwrap().clone());
            *self.current.lock().unwrap() = snapshot.clone();
            Box::pin(future::ready(GetMembershipResponse::validate(
                &request,
                Some(snapshot),
            )))
        }

        fn prepare(
            &self,
            _request: PrepareMembershipRequest,
        ) -> BoxFuture<'_, MembershipResult<PrepareMembershipResponse>> {
            panic!("remote recovery must not prepare membership")
        }

        fn commit(
            &self,
            _request: CommitMembershipRequest,
        ) -> BoxFuture<'_, MembershipResult<CommitMembershipResponse>> {
            panic!("remote recovery must not commit membership")
        }

        fn abort(
            &self,
            _request: AbortMembershipRequest,
        ) -> BoxFuture<'_, MembershipResult<AbortMembershipResponse>> {
            panic!("remote recovery must not abort membership")
        }

        fn call_counts(&self) -> MembershipCallCounts {
            MembershipCallCounts {
                get: self.gets.load(Ordering::Relaxed),
                success: self.gets.load(Ordering::Relaxed),
                ..MembershipCallCounts::default()
            }
        }
    }

    struct FakeMembershipApi {
        state: Mutex<MembershipSnapshot>,
        events: Arc<Mutex<Vec<&'static str>>>,
        get_calls: AtomicU64,
        abort_calls: AtomicU64,
    }

    impl FakeMembershipApi {
        fn new(state: MembershipSnapshot, events: Arc<Mutex<Vec<&'static str>>>) -> Arc<Self> {
            Arc::new(Self {
                state: Mutex::new(state),
                events,
                get_calls: AtomicU64::new(0),
                abort_calls: AtomicU64::new(0),
            })
        }
    }

    impl MembershipApi for FakeMembershipApi {
        fn get(
            &self,
            request: GetMembershipRequest,
        ) -> BoxFuture<'_, MembershipResult<GetMembershipResponse>> {
            self.events.lock().unwrap().push("membership.get");
            self.get_calls.fetch_add(1, Ordering::Relaxed);
            Box::pin(future::ready(GetMembershipResponse::validate(
                &request,
                Some(self.state.lock().unwrap().clone()),
            )))
        }

        fn prepare(
            &self,
            _request: PrepareMembershipRequest,
        ) -> BoxFuture<'_, MembershipResult<PrepareMembershipResponse>> {
            panic!("recovery must not prepare membership")
        }

        fn commit(
            &self,
            _request: CommitMembershipRequest,
        ) -> BoxFuture<'_, MembershipResult<CommitMembershipResponse>> {
            panic!("recovery must not commit membership")
        }

        fn abort(
            &self,
            request: AbortMembershipRequest,
        ) -> BoxFuture<'_, MembershipResult<AbortMembershipResponse>> {
            self.events.lock().unwrap().push("membership.abort");
            self.abort_calls.fetch_add(1, Ordering::Relaxed);
            let current = self.state.lock().unwrap().clone();
            assert_eq!(current.state(), MembershipState::UpdatingMembership);
            let final_metadata = request.expected_metadata_version().checked_add(1).unwrap();
            let snapshot = active_snapshot(final_metadata, request.active_membership().clone());
            *self.state.lock().unwrap() = snapshot.clone();
            Box::pin(future::ready(AbortMembershipResponse::validate(
                &request, snapshot,
            )))
        }

        fn call_counts(&self) -> MembershipCallCounts {
            MembershipCallCounts {
                get: self.get_calls.load(Ordering::Relaxed),
                abort: self.abort_calls.load(Ordering::Relaxed),
                success: self.get_calls.load(Ordering::Relaxed)
                    + self.abort_calls.load(Ordering::Relaxed),
                ..MembershipCallCounts::default()
            }
        }
    }

    struct FakeRecoveryBackend {
        records: Mutex<CatalogRecords>,
        events: Arc<Mutex<Vec<&'static str>>>,
        write_results: Mutex<VecDeque<RecoveryPhaseResult<()>>>,
    }

    impl FakeRecoveryBackend {
        fn new(records: CatalogRecords, events: Arc<Mutex<Vec<&'static str>>>) -> Arc<Self> {
            Arc::new(Self {
                records: Mutex::new(records),
                events,
                write_results: Mutex::new(VecDeque::new()),
            })
        }

        fn with_write_result(self: Arc<Self>, result: RecoveryPhaseResult<()>) -> Arc<Self> {
            self.write_results.lock().unwrap().push_back(result);
            self
        }

        fn apply_mutations(
            records: &mut CatalogRecords,
            mutations: Vec<RecoveryMutation>,
        ) -> RecoveryPhaseResult<()> {
            for mutation in mutations {
                match mutation {
                    RecoveryMutation::PutRoot(root) => records.root = Some(root),
                    RecoveryMutation::PutTable(table) => {
                        if let Some(existing) = records
                            .tables
                            .iter_mut()
                            .find(|existing| existing.table_id() == table.table_id())
                        {
                            *existing = table;
                        } else {
                            records.tables.push(table);
                            records.tables.sort_by_key(TableBundle::table_id);
                        }
                    }
                    RecoveryMutation::PutOperation(operation) => {
                        records.operation = Some(operation)
                    }
                    RecoveryMutation::DeleteTable(table_id) => {
                        records.tables.retain(|table| table.table_id() != table_id)
                    }
                    RecoveryMutation::DeleteOperation(operation_digest) => {
                        if records.operation.as_ref().is_some_and(|operation| {
                            operation.operation_digest() == operation_digest
                        }) {
                            records.operation = None;
                        }
                    }
                }
            }
            validate_records(records).map_err(|_| RecoveryPhaseError::CorruptCatalog)
        }
    }

    impl RecoveryBackend for FakeRecoveryBackend {
        fn load<'a>(
            &'a self,
            _membership: &'a MembershipSnapshot,
            transition: Option<&'a CatalogTransitionRequest>,
        ) -> BoxFuture<'a, RecoveryPhaseResult<CatalogRecords>> {
            self.events.lock().unwrap().push(if transition.is_some() {
                "catalog.load.transition"
            } else {
                "catalog.load.active"
            });
            Box::pin(future::ready(Ok(self.records.lock().unwrap().clone())))
        }

        fn write<'a>(
            &'a self,
            _membership: &'a MembershipSnapshot,
            transition: Option<&'a CatalogTransitionRequest>,
            mutations: Vec<RecoveryMutation>,
        ) -> BoxFuture<'a, RecoveryPhaseResult<()>> {
            self.events.lock().unwrap().push(if transition.is_some() {
                "catalog.write.transition"
            } else {
                "catalog.write.active"
            });
            if let Some(result) = self.write_results.lock().unwrap().pop_front() {
                return Box::pin(future::ready(result));
            }
            let result = Self::apply_mutations(&mut self.records.lock().unwrap(), mutations);
            Box::pin(future::ready(result))
        }

        fn publish<'a>(
            &'a self,
            _membership: &'a MembershipSnapshot,
        ) -> BoxFuture<'a, RecoveryPhaseResult<()>> {
            self.events.lock().unwrap().push("catalog.publish");
            Box::pin(future::ready(Ok(())))
        }
    }

    fn recovery(
        membership: Arc<FakeMembershipApi>,
        backend: Arc<FakeRecoveryBackend>,
    ) -> CatalogRecovery {
        CatalogRecovery::with_backend(identity(), membership, backend, Duration::from_secs(1))
    }

    #[tokio::test]
    async fn active_empty_catalog_publishes_without_mutation() {
        let events = Arc::new(Mutex::new(Vec::new()));
        let membership =
            FakeMembershipApi::new(active_snapshot(1, empty_membership(1)), Arc::clone(&events));
        let backend = FakeRecoveryBackend::new(CatalogRecords::default(), Arc::clone(&events));

        recovery(membership, backend).recover().await.unwrap();
        assert_eq!(
            *events.lock().unwrap(),
            vec!["membership.get", "catalog.load.active", "catalog.publish"]
        );
    }

    #[tokio::test]
    async fn nonzero_fragment_bootstraps_public_catalog_without_mutation() {
        let versions = CatalogVersions {
            schema: 1,
            membership: 1,
            metadata: 1,
        };
        let snapshot = partitioned_snapshot(
            1,
            1,
            MembershipState::Active,
            empty_membership(1),
            None,
            None,
        );
        let membership = SequencedMembershipApi::new(vec![snapshot.clone(), snapshot]);
        let reader = FakeBootstrapReader::new(vec![bootstrap_rows(&database_records(versions))]);
        let holder = Arc::new(CatalogSnapshotHolder::default());
        let backend =
            FakeRecoveryBackend::new(CatalogRecords::default(), Arc::new(Mutex::new(Vec::new())));
        let recovery = CatalogRecovery {
            identity: identity(),
            membership: membership.clone(),
            backend,
            remote: Some(RemoteCatalogBootstrap {
                reader: reader.clone(),
                holder: holder.clone(),
                fragment_id: 1,
                region_id: REGION_ID + 1,
            }),
            timeout: Duration::from_secs(1),
        };

        recovery.recover().await.unwrap();

        assert_eq!(reader.reads.load(Ordering::Relaxed), 1);
        assert_eq!(membership.gets.load(Ordering::Relaxed), 2);
        assert!(holder.load().is_some());
        assert_eq!(holder.publication_count(), 1);
    }

    #[tokio::test]
    async fn nonzero_fragment_rescans_after_authority_changes() {
        let version_one = CatalogVersions {
            schema: 1,
            membership: 1,
            metadata: 1,
        };
        let version_two = CatalogVersions {
            schema: 1,
            membership: 1,
            metadata: 2,
        };
        let first = partitioned_snapshot(
            1,
            1,
            MembershipState::Active,
            empty_membership(1),
            None,
            None,
        );
        let second = partitioned_snapshot(
            2,
            2,
            MembershipState::Active,
            empty_membership(1),
            None,
            None,
        );
        let membership =
            SequencedMembershipApi::new(vec![first, second.clone(), second.clone(), second]);
        let reader = FakeBootstrapReader::new(vec![
            bootstrap_rows(&database_records(version_one)),
            bootstrap_rows(&database_records(version_two)),
        ]);
        let holder = Arc::new(CatalogSnapshotHolder::default());
        let backend =
            FakeRecoveryBackend::new(CatalogRecords::default(), Arc::new(Mutex::new(Vec::new())));
        let recovery = CatalogRecovery {
            identity: identity(),
            membership: membership.clone(),
            backend,
            remote: Some(RemoteCatalogBootstrap {
                reader: reader.clone(),
                holder: holder.clone(),
                fragment_id: 1,
                region_id: REGION_ID + 1,
            }),
            timeout: Duration::from_secs(1),
        };

        recovery.recover().await.unwrap();

        assert_eq!(reader.reads.load(Ordering::Relaxed), 2);
        assert_eq!(membership.gets.load(Ordering::Relaxed), 4);
        assert_eq!(holder.publication_count(), 1);
        assert_eq!(holder.load().unwrap().versions(), version_two);
    }

    #[tokio::test]
    async fn nonzero_fragment_waits_for_prepared_authority_without_mutation() {
        let base = empty_membership(1);
        let target = empty_membership(2);
        let prepared = partitioned_snapshot(
            2,
            1,
            MembershipState::UpdatingMembership,
            base,
            Some(target.clone()),
            Some(
                PendingMembershipOperation::new(MembershipOperationToken::new([7; 32]), 1, 2)
                    .unwrap(),
            ),
        );
        let active = partitioned_snapshot(2, 2, MembershipState::Active, target, None, None);
        let membership = SequencedMembershipApi::new(vec![prepared, active.clone(), active]);
        let reader = FakeBootstrapReader::new(vec![Vec::new()]);
        let holder = Arc::new(CatalogSnapshotHolder::default());
        let backend =
            FakeRecoveryBackend::new(CatalogRecords::default(), Arc::new(Mutex::new(Vec::new())));
        let recovery = CatalogRecovery {
            identity: identity(),
            membership: membership.clone(),
            backend,
            remote: Some(RemoteCatalogBootstrap {
                reader: reader.clone(),
                holder,
                fragment_id: 1,
                region_id: REGION_ID + 1,
            }),
            timeout: Duration::from_secs(1),
        };

        recovery.recover().await.unwrap();

        assert_eq!(membership.gets.load(Ordering::Relaxed), 3);
        assert_eq!(reader.reads.load(Ordering::Relaxed), 1);
    }

    #[tokio::test]
    async fn active_public_catalog_replays_without_mutation() {
        let events = Arc::new(Mutex::new(Vec::new()));
        let records = database_records(CatalogVersions {
            schema: 1,
            membership: 1,
            metadata: 1,
        });
        let membership =
            FakeMembershipApi::new(active_snapshot(1, empty_membership(1)), Arc::clone(&events));
        let backend = FakeRecoveryBackend::new(records, Arc::clone(&events));

        recovery(membership, backend).recover().await.unwrap();
        assert_eq!(
            *events.lock().unwrap(),
            vec!["membership.get", "catalog.load.active", "catalog.publish"]
        );
    }

    #[tokio::test]
    async fn prepared_without_stage_advances_root_before_abort() {
        let events = Arc::new(Mutex::new(Vec::new()));
        let records = database_records(CatalogVersions {
            schema: 1,
            membership: 1,
            metadata: 1,
        });
        let base = empty_membership(1);
        let target =
            Membership::new(2, vec![MembershipMember::new(10, 0, Vec::new()).unwrap()]).unwrap();
        let membership =
            FakeMembershipApi::new(prepared_snapshot(base, target), Arc::clone(&events));
        let backend = FakeRecoveryBackend::new(records, Arc::clone(&events));

        recovery(Arc::clone(&membership), Arc::clone(&backend))
            .recover()
            .await
            .unwrap();
        assert_eq!(membership.call_counts().abort, 1);
        assert_eq!(
            backend
                .records
                .lock()
                .unwrap()
                .root
                .as_ref()
                .unwrap()
                .versions()
                .metadata,
            3
        );
        assert_eq!(
            *events.lock().unwrap(),
            vec![
                "membership.get",
                "catalog.load.transition",
                "catalog.write.transition",
                "membership.abort",
                "catalog.publish",
            ]
        );
    }

    #[tokio::test]
    async fn prepared_with_stage_removes_local_state_before_abort() {
        let events = Arc::new(Mutex::new(Vec::new()));
        let (records, base, target) = staged_records();
        let membership =
            FakeMembershipApi::new(prepared_snapshot(base, target), Arc::clone(&events));
        let backend = FakeRecoveryBackend::new(records, Arc::clone(&events));

        recovery(Arc::clone(&membership), Arc::clone(&backend))
            .recover()
            .await
            .unwrap();
        let final_records = backend.records.lock().unwrap();
        assert!(final_records.tables.is_empty());
        assert!(final_records.operation.is_none());
        assert_eq!(final_records.root.as_ref().unwrap().versions().metadata, 3);
        assert_eq!(
            *events.lock().unwrap(),
            vec![
                "membership.get",
                "catalog.load.transition",
                "catalog.write.transition",
                "membership.abort",
                "catalog.publish",
            ]
        );
    }

    #[tokio::test]
    async fn prepared_rollback_marker_replays_abort_without_another_write() {
        let events = Arc::new(Mutex::new(Vec::new()));
        let records = database_records(CatalogVersions {
            schema: 1,
            membership: 1,
            metadata: 3,
        });
        let base = empty_membership(1);
        let target =
            Membership::new(2, vec![MembershipMember::new(10, 0, Vec::new()).unwrap()]).unwrap();
        let membership =
            FakeMembershipApi::new(prepared_snapshot(base, target), Arc::clone(&events));
        let backend = FakeRecoveryBackend::new(records, Arc::clone(&events));

        recovery(Arc::clone(&membership), Arc::clone(&backend))
            .recover()
            .await
            .unwrap();

        assert_eq!(membership.call_counts().abort, 1);
        assert_eq!(
            backend
                .records
                .lock()
                .unwrap()
                .root
                .as_ref()
                .unwrap()
                .versions()
                .metadata,
            3
        );
        assert_eq!(
            *events.lock().unwrap(),
            vec![
                "membership.get",
                "catalog.load.transition",
                "membership.abort",
                "catalog.publish",
            ]
        );
    }

    #[tokio::test]
    async fn active_after_abort_publishes_persisted_rollback_marker() {
        let events = Arc::new(Mutex::new(Vec::new()));
        let records = database_records(CatalogVersions {
            schema: 1,
            membership: 1,
            metadata: 3,
        });
        let membership =
            FakeMembershipApi::new(active_snapshot(3, empty_membership(1)), Arc::clone(&events));
        let backend = FakeRecoveryBackend::new(records, Arc::clone(&events));

        recovery(membership, backend).recover().await.unwrap();

        assert_eq!(
            *events.lock().unwrap(),
            vec!["membership.get", "catalog.load.active", "catalog.publish"]
        );
    }

    #[tokio::test]
    async fn prepared_metadata_overflow_fails_before_write_or_abort() {
        let events = Arc::new(Mutex::new(Vec::new()));
        let base_metadata = u64::MAX - 1;
        let records = database_records(CatalogVersions {
            schema: 1,
            membership: 1,
            metadata: base_metadata,
        });
        let base = empty_membership(1);
        let target = empty_membership(2);
        let prepared = membership_snapshot(
            u64::MAX,
            base_metadata,
            MembershipState::UpdatingMembership,
            base,
            Some(target),
            Some(
                PendingMembershipOperation::new(
                    MembershipOperationToken::new([7; 32]),
                    base_metadata,
                    u64::MAX,
                )
                .unwrap(),
            ),
        );
        let membership = FakeMembershipApi::new(prepared, Arc::clone(&events));
        let backend = FakeRecoveryBackend::new(records, Arc::clone(&events));

        let error = recovery(Arc::clone(&membership), backend)
            .recover()
            .await
            .unwrap_err();
        assert!(matches!(
            error,
            Error::Recovery {
                kind: RecoveryErrorKind::Conflict
            }
        ));
        assert_eq!(membership.call_counts().abort, 0);
        assert_eq!(
            *events.lock().unwrap(),
            vec!["membership.get", "catalog.load.transition"]
        );
    }

    #[tokio::test]
    async fn active_target_with_stage_recovers_forward_to_public() {
        let events = Arc::new(Mutex::new(Vec::new()));
        let (records, _base, target) = staged_records();
        let membership = FakeMembershipApi::new(active_snapshot(3, target), Arc::clone(&events));
        let backend = FakeRecoveryBackend::new(records, Arc::clone(&events));

        recovery(membership, Arc::clone(&backend))
            .recover()
            .await
            .unwrap();
        let final_records = backend.records.lock().unwrap();
        assert_eq!(
            final_records.tables[0].visibility(),
            CatalogVisibility::Public
        );
        assert_eq!(
            final_records.operation.as_ref().unwrap().state(),
            DdlOperationState::Public
        );
        assert_eq!(final_records.root.as_ref().unwrap().versions().metadata, 3);
        assert_eq!(
            *events.lock().unwrap(),
            vec![
                "membership.get",
                "catalog.load.active",
                "catalog.write.active",
                "catalog.publish",
            ]
        );
    }

    #[tokio::test]
    async fn active_target_with_public_catalog_is_completed_replay() {
        let events = Arc::new(Mutex::new(Vec::new()));
        let (records, _base, target) = staged_records();
        let operation = records.operation.as_ref().unwrap().clone();
        let staged = records.tables[0].clone();
        let (_, _, _, records) = public_recovery_records(&records, &operation, &staged).unwrap();
        let membership = FakeMembershipApi::new(active_snapshot(3, target), Arc::clone(&events));
        let backend = FakeRecoveryBackend::new(records, Arc::clone(&events));

        recovery(membership, backend).recover().await.unwrap();
        assert_eq!(
            *events.lock().unwrap(),
            vec!["membership.get", "catalog.load.active", "catalog.publish"]
        );
    }

    #[tokio::test]
    async fn active_base_orphan_stage_is_removed_and_metadata_is_caught_up() {
        let events = Arc::new(Mutex::new(Vec::new()));
        let (records, base, _target) = staged_records();
        let membership = FakeMembershipApi::new(active_snapshot(3, base), Arc::clone(&events));
        let backend = FakeRecoveryBackend::new(records, Arc::clone(&events));

        recovery(membership, Arc::clone(&backend))
            .recover()
            .await
            .unwrap();
        let final_records = backend.records.lock().unwrap();
        assert!(final_records.tables.is_empty());
        assert!(final_records.operation.is_none());
        assert_eq!(final_records.root.as_ref().unwrap().versions().metadata, 3);
        assert_eq!(
            *events.lock().unwrap(),
            vec![
                "membership.get",
                "catalog.load.active",
                "catalog.write.active",
                "catalog.publish",
            ]
        );
    }

    #[tokio::test]
    async fn active_base_aborted_tombstone_is_removed_during_metadata_catch_up() {
        let events = Arc::new(Mutex::new(Vec::new()));
        let (mut records, base, _target) = staged_records();
        records.tables.clear();
        let operation = records
            .operation
            .take()
            .unwrap()
            .into_state(DdlOperationState::Aborted)
            .unwrap();
        records.operation = Some(operation);
        validate_records(&records).unwrap();
        let membership = FakeMembershipApi::new(active_snapshot(3, base), Arc::clone(&events));
        let backend = FakeRecoveryBackend::new(records, Arc::clone(&events));

        recovery(membership, Arc::clone(&backend))
            .recover()
            .await
            .unwrap();
        let final_records = backend.records.lock().unwrap();
        assert!(final_records.tables.is_empty());
        assert!(final_records.operation.is_none());
        assert_eq!(final_records.root.as_ref().unwrap().versions().metadata, 3);
        assert_eq!(
            *events.lock().unwrap(),
            vec![
                "membership.get",
                "catalog.load.active",
                "catalog.write.active",
                "catalog.publish",
            ]
        );
    }

    #[tokio::test]
    async fn conflicting_active_membership_fails_closed_without_write_or_publish() {
        let events = Arc::new(Mutex::new(Vec::new()));
        let records = database_records(CatalogVersions {
            schema: 1,
            membership: 1,
            metadata: 1,
        });
        let conflicting =
            Membership::new(1, vec![MembershipMember::new(99, 0, Vec::new()).unwrap()]).unwrap();
        let membership =
            FakeMembershipApi::new(active_snapshot(1, conflicting), Arc::clone(&events));
        let backend = FakeRecoveryBackend::new(records, Arc::clone(&events));

        let error = recovery(membership, backend).recover().await.unwrap_err();
        assert!(matches!(
            error,
            Error::Recovery {
                kind: RecoveryErrorKind::Conflict
            }
        ));
        assert_eq!(
            *events.lock().unwrap(),
            vec!["membership.get", "catalog.load.active"]
        );
    }

    #[tokio::test]
    async fn undetermined_prepared_cleanup_forbids_abort_and_publication() {
        let events = Arc::new(Mutex::new(Vec::new()));
        let (records, base, target) = staged_records();
        let membership =
            FakeMembershipApi::new(prepared_snapshot(base, target), Arc::clone(&events));
        let backend = FakeRecoveryBackend::new(records, Arc::clone(&events))
            .with_write_result(Err(RecoveryPhaseError::Undetermined));

        let error = recovery(Arc::clone(&membership), backend)
            .recover()
            .await
            .unwrap_err();
        assert!(matches!(
            error,
            Error::Recovery {
                kind: RecoveryErrorKind::Undetermined
            }
        ));
        assert_eq!(membership.call_counts().abort, 0);
        assert_eq!(
            *events.lock().unwrap(),
            vec![
                "membership.get",
                "catalog.load.transition",
                "catalog.write.transition",
            ]
        );
    }

    #[test]
    fn recovery_diagnostics_redact_catalog_and_authority_data() {
        let events = Arc::new(Mutex::new(Vec::new()));
        let membership =
            FakeMembershipApi::new(active_snapshot(1, empty_membership(1)), Arc::clone(&events));
        let backend = FakeRecoveryBackend::new(CatalogRecords::default(), events);
        let recovery = recovery(membership, backend);

        assert_eq!(format!("{recovery:?}"), "CatalogRecovery(<redacted>)");
        assert_eq!(
            format!("{:?}", RecoveryMutation::DeleteTable(42)),
            "RecoveryMutation(<redacted>)"
        );
    }

    #[test]
    fn recovery_error_classification_preserves_shutdown_and_mutation_ambiguity() {
        assert!(matches!(
            classify_local_transaction_error(crate::storage::local_txn::Error::Registry {
                source: RegistryError::NotFound { region_id: 1 },
            }),
            RecoveryPhaseError::Retryable
        ));
        assert!(matches!(
            classify_local_transaction_error(crate::storage::local_txn::Error::Registry {
                source: RegistryError::LeaderTransferInProgress { region_id: 1 },
            }),
            RecoveryPhaseError::Retryable
        ));
        assert!(matches!(
            classify_local_transaction_error(crate::storage::local_txn::Error::Registry {
                source: RegistryError::Shutdown,
            }),
            RecoveryPhaseError::ShuttingDown
        ));
        assert!(matches!(
            classify_membership_error(MembershipError::new(MembershipErrorKind::Transport), true,),
            Error::Recovery {
                kind: RecoveryErrorKind::Undetermined
            }
        ));
        assert!(matches!(
            classify_membership_error(MembershipError::new(MembershipErrorKind::Transport), false,),
            Error::Recovery {
                kind: RecoveryErrorKind::DeadlineExceeded
            }
        ));
    }
}
