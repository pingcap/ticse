// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Validated immutable publication for the private U6 TPCC catalog.

#[cfg(test)]
use std::convert::TryFrom;
use std::{
    fmt::{self, Debug, Formatter},
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
};

use arc_swap::ArcSwapOption;
use futures::future::BoxFuture;
use kvproto::{kvrpcpb::IsolationLevel, metapb::RegionEpoch};
use txn_types::{Key, KvPair};

#[cfg(test)]
use super::records::{CatalogCounts, TableObjectIds, TableVisibility, public_manifest_digest};
use super::{
    super::{
        error::{Error, Result},
        membership::{MembershipSnapshot, MembershipState},
        types::CatalogErrorKind,
    },
    records::{
        CatalogRoot, CatalogVersions, CatalogVisibility, DatabaseDescriptor, DdlOperationRecord,
        DdlOperationState, MAX_CATALOG_RECORDS, TableBundle, validate_catalog_input_limits,
        validate_catalog_state,
    },
};
use crate::storage::{
    local_txn::{
        BeginRequest, CommitKind, LocalTransaction, LocalTransactionHandle, PinnedTableGroup,
        PostApplyPinStatus, ScanRequest, TransactionMode,
    },
    table_group_codec::{
        CatalogKey, Error as CodecError, KeyOwnerKind, TableGroupKeyCodec, decode_catalog_record,
    },
};

const CATALOG_SCAN_LIMIT: usize = MAX_CATALOG_RECORDS + 1;

#[derive(Clone, Default, Eq, PartialEq)]
pub(super) struct CatalogRecords {
    pub(super) root: Option<CatalogRoot>,
    pub(super) database: Option<DatabaseDescriptor>,
    pub(super) tables: Vec<TableBundle>,
    pub(super) operation: Option<DdlOperationRecord>,
}

impl CatalogRecords {
    pub(super) fn is_empty(&self) -> bool {
        self.root.is_none()
            && self.database.is_none()
            && self.tables.is_empty()
            && self.operation.is_none()
    }
}

impl Debug for CatalogRecords {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        formatter.write_str("CatalogRecords(<redacted>)")
    }
}

#[derive(Clone, Eq, PartialEq)]
struct CatalogMember {
    table_id: u64,
    partition_id: u64,
    secondary_index_ids: Vec<u64>,
}

impl Debug for CatalogMember {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        formatter.write_str("CatalogMember(<redacted>)")
    }
}

/// Immutable U3 facts against which one durable catalog is validated.
#[derive(Clone, PartialEq)]
pub(crate) struct CatalogAuthority {
    keyspace_id: u32,
    table_group_id: u64,
    fragment_id: u32,
    fragmented_key_layout: bool,
    metadata_version: u64,
    membership_version: u64,
    region_id: u64,
    region_epoch: RegionEpoch,
    shard_id: u64,
    shard_version: u64,
    authority_generation: u64,
    members: Vec<CatalogMember>,
}

impl CatalogAuthority {
    fn codec(&self) -> Result<TableGroupKeyCodec> {
        catalog_codec(
            self.keyspace_id,
            self.table_group_id,
            self.fragment_id,
            self.fragmented_key_layout,
        )
    }

    #[cfg(test)]
    fn matches_group(&self, group: &PinnedTableGroup) -> bool {
        // Status-only authority refreshes advance the Registry generation
        // without changing the catalog metadata guarded below. The local
        // transaction runtime revalidates its live generation independently.
        self.keyspace_id == group.keyspace_id()
            && self.table_group_id == group.table_group_id()
            && self.fragment_id == group.fragment_id()
            && self.fragmented_key_layout == group.uses_fragmented_key_layout()
            && self.metadata_version == group.metadata_version()
            && self.region_id == group.region_id()
            && self.region_epoch == *group.region_epoch()
            && self.shard_id == group.shard_id()
            && self.shard_version == group.shard_version()
    }

    fn matches_data_group(&self, group: &PinnedTableGroup) -> bool {
        self.keyspace_id == group.keyspace_id()
            && self.table_group_id == group.table_group_id()
            && self.fragmented_key_layout == group.uses_fragmented_key_layout()
            && self.metadata_version == group.metadata_version()
    }

    fn from_membership(snapshot: &MembershipSnapshot, pin: &CatalogPin) -> Result<Self> {
        let identity = snapshot.identity();
        let binding = snapshot.region_binding();
        if snapshot.state() != MembershipState::Active
            || snapshot.metadata_version() != binding.applied_metadata_version()
            || identity.keyspace_id() != pin.keyspace_id
            || identity.table_group_id() != pin.table_group_id
            || pin.fragment_id != 0
            || pin.fragmented_key_layout != snapshot.partitioning().uses_fragmented_key_layout()
            || snapshot.metadata_version() != pin.metadata_version
            || binding.region_id() != pin.region_id
            || binding.region_epoch_version() != pin.region_epoch.get_version()
            || binding.region_epoch_conf_version() != pin.region_epoch.get_conf_ver()
            || binding.shard_id() != pin.shard_id
            || pin.shard_version != pin.region_epoch.get_version()
        {
            return Err(catalog_error(CatalogErrorKind::VersionConflict));
        }
        let members = snapshot
            .active_membership()
            .members()
            .iter()
            .map(|member| CatalogMember {
                table_id: member.table_id(),
                partition_id: member.partition_id(),
                secondary_index_ids: member.secondary_index_ids().to_vec(),
            })
            .collect();
        Ok(Self {
            keyspace_id: identity.keyspace_id(),
            table_group_id: identity.table_group_id(),
            fragment_id: 0,
            fragmented_key_layout: snapshot.partitioning().uses_fragmented_key_layout(),
            metadata_version: snapshot.metadata_version(),
            membership_version: snapshot.active_membership().version(),
            region_id: binding.region_id(),
            region_epoch: pin.region_epoch.clone(),
            shard_id: binding.shard_id(),
            shard_version: pin.shard_version,
            authority_generation: pin.authority_generation,
            members,
        })
    }

    fn from_bootstrap_membership(snapshot: &MembershipSnapshot) -> Result<Self> {
        let identity = snapshot.identity();
        let binding = snapshot.region_binding();
        if snapshot.state() != MembershipState::Active
            || snapshot.metadata_version() != binding.applied_metadata_version()
        {
            return Err(catalog_error(CatalogErrorKind::VersionConflict));
        }
        let mut region_epoch = RegionEpoch::default();
        region_epoch.set_version(binding.region_epoch_version());
        region_epoch.set_conf_ver(binding.region_epoch_conf_version());
        let members = snapshot
            .active_membership()
            .members()
            .iter()
            .map(|member| CatalogMember {
                table_id: member.table_id(),
                partition_id: member.partition_id(),
                secondary_index_ids: member.secondary_index_ids().to_vec(),
            })
            .collect();
        Ok(Self {
            keyspace_id: identity.keyspace_id(),
            table_group_id: identity.table_group_id(),
            fragment_id: 0,
            fragmented_key_layout: snapshot.partitioning().uses_fragmented_key_layout(),
            metadata_version: snapshot.metadata_version(),
            membership_version: snapshot.active_membership().version(),
            region_id: binding.region_id(),
            region_epoch,
            shard_id: binding.shard_id(),
            shard_version: binding.region_epoch_version(),
            // Remote bootstrap snapshots are compared to local execution pins
            // only through matches_data_group, which deliberately excludes the
            // Registry-local authority generation.
            authority_generation: 0,
            members,
        })
    }
}

impl Debug for CatalogAuthority {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        formatter.write_str("CatalogAuthority(<redacted>)")
    }
}

/// Stable catalog and placement facts retained by prepared statements.
///
/// Status-only authority generations are intentionally excluded. U4 validates
/// the live authority generation independently, while this identity prevents
/// one SQL transaction from mixing catalog, Region, or Shard versions.
#[derive(Clone, PartialEq)]
pub(crate) struct CatalogIdentity {
    keyspace_id: u32,
    table_group_id: u64,
    fragment_id: u32,
    fragmented_key_layout: bool,
    versions: CatalogVersions,
    public_manifest: [u8; 32],
    database_id: u64,
    region_id: u64,
    region_epoch: RegionEpoch,
    shard_id: u64,
    shard_version: u64,
}

impl Debug for CatalogIdentity {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        formatter.write_str("CatalogIdentity(<redacted>)")
    }
}

#[derive(Clone, PartialEq)]
struct CatalogPin {
    keyspace_id: u32,
    table_group_id: u64,
    fragment_id: u32,
    fragmented_key_layout: bool,
    metadata_version: u64,
    region_id: u64,
    region_epoch: RegionEpoch,
    shard_id: u64,
    shard_version: u64,
    authority_generation: u64,
}

impl CatalogPin {
    fn from_transaction(transaction: &dyn LocalTransaction) -> Self {
        let group = transaction.group();
        Self {
            keyspace_id: group.keyspace_id(),
            table_group_id: group.table_group_id(),
            fragment_id: group.fragment_id(),
            fragmented_key_layout: group.uses_fragmented_key_layout(),
            metadata_version: group.metadata_version(),
            region_id: group.region_id(),
            region_epoch: group.region_epoch().clone(),
            shard_id: group.shard_id(),
            shard_version: group.shard_version(),
            authority_generation: group.authority_generation(),
        }
    }

    #[cfg(test)]
    fn matches(&self, authority: &CatalogAuthority) -> bool {
        self.keyspace_id == authority.keyspace_id
            && self.table_group_id == authority.table_group_id
            && self.fragment_id == authority.fragment_id
            && self.fragmented_key_layout == authority.fragmented_key_layout
            && self.metadata_version == authority.metadata_version
            && self.region_id == authority.region_id
            && self.region_epoch == authority.region_epoch
            && self.shard_id == authority.shard_id
            && self.shard_version == authority.shard_version
            && self.authority_generation == authority.authority_generation
    }
}

impl Debug for CatalogPin {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        formatter.write_str("CatalogPin(<redacted>)")
    }
}

trait CatalogReadTransaction: Send {
    fn pin(&self) -> &CatalogPin;

    fn scan(&mut self, request: ScanRequest) -> BoxFuture<'_, Result<Vec<KvPair>>>;

    fn commit(self: Box<Self>) -> BoxFuture<'static, Result<()>>;

    fn rollback(self: Box<Self>) -> BoxFuture<'static, Result<()>>;
}

trait CatalogReadApi: Send + Sync {
    fn begin(&self, region_id: u64) -> BoxFuture<'_, Result<Box<dyn CatalogReadTransaction>>>;
}

struct U4CatalogReadApi {
    handle: LocalTransactionHandle,
}

struct U4CatalogReadTransaction {
    transaction: Box<dyn LocalTransaction>,
    pin: CatalogPin,
}

impl CatalogReadApi for U4CatalogReadApi {
    fn begin(&self, region_id: u64) -> BoxFuture<'_, Result<Box<dyn CatalogReadTransaction>>> {
        Box::pin(async move {
            let transaction = self
                .handle
                .begin(BeginRequest::new(
                    region_id,
                    TransactionMode::Optimistic,
                    IsolationLevel::Si,
                ))
                .await
                .map_err(Error::from)?;
            let pin = CatalogPin::from_transaction(transaction.as_ref());
            Ok(Box::new(U4CatalogReadTransaction { transaction, pin })
                as Box<dyn CatalogReadTransaction>)
        })
    }
}

impl CatalogReadTransaction for U4CatalogReadTransaction {
    fn pin(&self) -> &CatalogPin {
        &self.pin
    }

    fn scan(&mut self, request: ScanRequest) -> BoxFuture<'_, Result<Vec<KvPair>>> {
        Box::pin(async move { self.transaction.scan(request).await.map_err(Error::from) })
    }

    fn commit(self: Box<Self>) -> BoxFuture<'static, Result<()>> {
        let Self { transaction, .. } = *self;
        Box::pin(async move {
            let result = transaction.commit().await.map_err(Error::from)?;
            if result.kind() != CommitKind::ReadOnly
                || result.participant_count() != 0
                || result.applied()
                || result.post_apply_pin() != PostApplyPinStatus::Current
            {
                return Err(Error::LocalTransactionInvariant);
            }
            Ok(())
        })
    }

    fn rollback(self: Box<Self>) -> BoxFuture<'static, Result<()>> {
        let Self { transaction, .. } = *self;
        Box::pin(async move { transaction.rollback().await.map_err(Error::from) })
    }
}

/// Builds one complete candidate before exposing any catalog pointer.
pub(crate) struct CatalogSnapshotBuilder {
    api: Arc<dyn CatalogReadApi>,
}

impl CatalogSnapshotBuilder {
    pub(crate) fn new(handle: LocalTransactionHandle) -> Self {
        Self {
            api: Arc::new(U4CatalogReadApi { handle }),
        }
    }

    #[cfg(test)]
    fn with_api(api: Arc<dyn CatalogReadApi>) -> Self {
        Self { api }
    }

    #[cfg(test)]
    pub(crate) async fn build(
        &self,
        authority: &CatalogAuthority,
    ) -> Result<Option<Arc<CatalogSnapshot>>> {
        let transaction = self.api.begin(authority.region_id).await?;
        if !transaction.pin().matches(authority) {
            transaction.rollback().await?;
            return Err(catalog_error(CatalogErrorKind::VersionConflict));
        }
        self.build_with_transaction(authority.clone(), transaction)
            .await
    }

    pub(crate) async fn build_from_membership(
        &self,
        membership: &MembershipSnapshot,
    ) -> Result<Option<Arc<CatalogSnapshot>>> {
        let binding = membership.region_binding();
        let transaction = self.api.begin(binding.region_id()).await?;
        let authority = match CatalogAuthority::from_membership(membership, transaction.pin()) {
            Ok(authority) => authority,
            Err(error) => {
                transaction.rollback().await?;
                return Err(error);
            }
        };
        self.build_with_transaction(authority, transaction).await
    }

    pub(crate) fn build_from_bootstrap(
        membership: &MembershipSnapshot,
        rows: Vec<KvPair>,
    ) -> Result<Option<Arc<CatalogSnapshot>>> {
        let authority = CatalogAuthority::from_bootstrap_membership(membership)?;
        let codec = authority.codec()?;
        decode_snapshot(codec, &authority, rows).map(|snapshot| snapshot.map(Arc::new))
    }

    async fn build_with_transaction(
        &self,
        authority: CatalogAuthority,
        mut transaction: Box<dyn CatalogReadTransaction>,
    ) -> Result<Option<Arc<CatalogSnapshot>>> {
        let codec = authority.codec()?;
        let range = codec.catalog_range().map_err(map_codec_error)?;
        let result = transaction
            .scan(ScanRequest {
                start_key: range.start().clone(),
                end_key: range.end().clone(),
                limit: CATALOG_SCAN_LIMIT,
                reverse: false,
            })
            .await
            .and_then(|rows| decode_snapshot(codec, &authority, rows));

        match result {
            Ok(snapshot) => {
                transaction.commit().await?;
                Ok(snapshot.map(Arc::new))
            }
            Err(error) => {
                transaction.rollback().await?;
                Err(error)
            }
        }
    }
}

impl Debug for CatalogSnapshotBuilder {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        formatter.write_str("CatalogSnapshotBuilder(<redacted>)")
    }
}

/// One complete immutable catalog version retained by statement readers.
pub(crate) struct CatalogSnapshot {
    root: CatalogRoot,
    database: DatabaseDescriptor,
    tables: Vec<TableBundle>,
    operation: Option<DdlOperationRecord>,
    authority: CatalogAuthority,
}

impl CatalogSnapshot {
    pub(super) fn root(&self) -> &CatalogRoot {
        &self.root
    }

    pub(crate) fn versions(&self) -> CatalogVersions {
        self.root.versions()
    }

    pub(crate) fn database(&self) -> &DatabaseDescriptor {
        &self.database
    }

    pub(crate) fn tables(&self) -> &[TableBundle] {
        &self.tables
    }

    pub(crate) fn table_by_name(&self, name: &str) -> Option<&TableBundle> {
        self.tables.iter().find(|table| table.name() == name)
    }

    pub(crate) fn table_by_id(&self, table_id: u64) -> Option<&TableBundle> {
        self.tables
            .binary_search_by_key(&table_id, TableBundle::table_id)
            .ok()
            .map(|index| &self.tables[index])
    }

    /// Returns the complete immutable identity required to compare prepared
    /// plans and transaction-local catalog state.
    pub(crate) fn identity(&self) -> CatalogIdentity {
        CatalogIdentity {
            keyspace_id: self.authority.keyspace_id,
            table_group_id: self.authority.table_group_id,
            fragment_id: self.authority.fragment_id,
            fragmented_key_layout: self.authority.fragmented_key_layout,
            versions: self.versions(),
            public_manifest: self.root.public_manifest(),
            database_id: self.database.object_id(),
            region_id: self.authority.region_id,
            region_epoch: self.authority.region_epoch.clone(),
            shard_id: self.authority.shard_id,
            shard_version: self.authority.shard_version,
        }
    }

    /// Confirms that a table bundle is one exact member of this snapshot's
    /// authoritative Table Group membership.
    pub(crate) fn contains_table_member(&self, table: &TableBundle) -> bool {
        self.authority.members.iter().any(|member| {
            member.table_id == table.table_id()
                && member.partition_id == table.partition_id()
                && member
                    .secondary_index_ids
                    .iter()
                    .copied()
                    .eq(table.secondary_index_ids())
        })
    }

    pub(crate) fn codec(&self) -> Result<TableGroupKeyCodec> {
        self.authority.codec()
    }

    #[cfg(test)]
    pub(crate) fn matches_group(&self, group: &PinnedTableGroup) -> bool {
        self.authority.matches_group(group)
    }

    pub(crate) fn matches_data_group(&self, group: &PinnedTableGroup) -> bool {
        self.authority.matches_data_group(group)
    }

    pub(crate) fn data_codec(&self, group: &PinnedTableGroup) -> Result<TableGroupKeyCodec> {
        if !self.matches_data_group(group) {
            return Err(catalog_error(CatalogErrorKind::VersionConflict));
        }
        let codec = if group.uses_fragmented_key_layout() {
            TableGroupKeyCodec::for_fragment(
                group.keyspace_id(),
                group.table_group_id(),
                group.fragment_id(),
            )
        } else {
            TableGroupKeyCodec::new(group.keyspace_id(), group.table_group_id())
        };
        codec.map_err(map_codec_error)
    }

    pub(crate) fn table_group_route(&self) -> (u32, u64, bool) {
        (
            self.authority.keyspace_id,
            self.authority.table_group_id,
            self.authority.fragmented_key_layout,
        )
    }

    #[cfg(test)]
    pub(crate) fn for_test() -> Arc<Self> {
        Self::for_test_with_tables(&[])
    }

    #[cfg(test)]
    pub(crate) fn for_test_with_tables(
        templates: &[&'static crate::embedded_sql::tpcc::schema::TableSchema],
    ) -> Arc<Self> {
        let versions = CatalogVersions {
            schema: 1,
            membership: 1,
            metadata: 1,
        };
        Self::for_test_with_table_versions(templates, &vec![versions; templates.len()], versions)
    }

    #[cfg(test)]
    pub(crate) fn for_test_with_fragmented_tables(
        templates: &[&'static crate::embedded_sql::tpcc::schema::TableSchema],
    ) -> Arc<Self> {
        let mut snapshot = Arc::try_unwrap(Self::for_test_with_tables(templates))
            .expect("test catalog snapshot has one owner");
        snapshot.authority.fragmented_key_layout = true;
        Arc::new(snapshot)
    }

    #[cfg(test)]
    pub(crate) fn for_test_with_sequential_table_versions(
        templates: &[&'static crate::embedded_sql::tpcc::schema::TableSchema],
    ) -> Arc<Self> {
        let mut root_versions = CatalogVersions {
            schema: 1,
            membership: 1,
            metadata: 1,
        };
        let table_versions = templates
            .iter()
            .map(|_| {
                root_versions = root_versions.checked_table_transition_target().unwrap();
                root_versions
            })
            .collect::<Vec<_>>();
        Self::for_test_with_table_versions(templates, &table_versions, root_versions)
    }

    #[cfg(test)]
    fn for_test_with_table_versions(
        templates: &[&'static crate::embedded_sql::tpcc::schema::TableSchema],
        table_versions: &[CatalogVersions],
        root_versions: CatalogVersions,
    ) -> Arc<Self> {
        assert_eq!(templates.len(), table_versions.len());
        let database_name = templates
            .first()
            .map(|template| template.database_name)
            .unwrap_or(crate::embedded_sql::tpcc::schema::TPCC_DATABASE_NAME);
        assert!(
            templates
                .iter()
                .all(|template| template.database_name == database_name)
        );
        let database = DatabaseDescriptor::new_named(1, 1, database_name).unwrap();
        let mut next_object_id = 2_u64;
        let mut members = Vec::with_capacity(templates.len());
        let tables = templates
            .iter()
            .zip(table_versions)
            .map(|(template, versions)| {
                let table_id = next_object_id;
                next_object_id += 1;
                let column_ids = (0..template.columns.len())
                    .map(|_| {
                        let object_id = next_object_id;
                        next_object_id += 1;
                        object_id
                    })
                    .collect::<Vec<_>>();
                let secondary_index_ids = (0..template.secondary_indexes.len())
                    .map(|_| {
                        let object_id = next_object_id;
                        next_object_id += 1;
                        object_id
                    })
                    .collect::<Vec<_>>();
                members.push(CatalogMember {
                    table_id,
                    partition_id: template.partition_id,
                    secondary_index_ids: secondary_index_ids.clone(),
                });
                TableBundle::from_template(
                    template,
                    database.object_id(),
                    TableObjectIds {
                        table_id,
                        column_ids,
                        secondary_index_ids,
                    },
                    *versions,
                    TableVisibility::Public,
                )
                .unwrap()
            })
            .collect::<Vec<_>>();
        let root = CatalogRoot::new(
            root_versions,
            CatalogCounts {
                databases: 1,
                tables: u16::try_from(tables.len()).unwrap(),
                secondary_indexes: u16::try_from(
                    tables
                        .iter()
                        .map(|table| table.secondary_index_ids().count())
                        .sum::<usize>(),
                )
                .unwrap(),
            },
            public_manifest_digest(&database, &tables).unwrap(),
        )
        .unwrap();
        let mut region_epoch = RegionEpoch::default();
        region_epoch.set_version(1);
        region_epoch.set_conf_ver(1);
        Arc::new(Self {
            root,
            database,
            tables,
            operation: None,
            authority: CatalogAuthority {
                keyspace_id: 1,
                table_group_id: 1,
                fragment_id: 0,
                fragmented_key_layout: false,
                metadata_version: root_versions.metadata,
                membership_version: root_versions.membership,
                region_id: 1,
                region_epoch,
                shard_id: 1,
                shard_version: 1,
                authority_generation: 1,
                members,
            },
        })
    }

    pub(crate) fn operation(&self) -> Option<&DdlOperationRecord> {
        self.operation.as_ref()
    }
}

impl Debug for CatalogSnapshot {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        formatter.write_str("CatalogSnapshot(<redacted>)")
    }
}

/// Lock-free holder for the one catalog version currently visible to SQL.
#[derive(Default)]
pub(crate) struct CatalogSnapshotHolder {
    current: ArcSwapOption<CatalogSnapshot>,
    publications: AtomicU64,
    invalid_evidence: AtomicBool,
}

impl CatalogSnapshotHolder {
    pub(crate) fn load(&self) -> Option<Arc<CatalogSnapshot>> {
        self.current.load_full()
    }

    pub(crate) fn publish(&self, snapshot: Arc<CatalogSnapshot>) -> Result<()> {
        if self.current.load_full().is_some_and(|current| {
            let previous = current.versions();
            let next = snapshot.versions();
            next.schema <= previous.schema
                || next.membership <= previous.membership
                || next.metadata <= previous.metadata
        }) {
            return Err(catalog_error(CatalogErrorKind::VersionConflict));
        }
        self.current.store(Some(snapshot));
        if self
            .publications
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |value| {
                value.checked_add(1)
            })
            .is_err()
        {
            self.invalid_evidence.store(true, Ordering::Release);
        }
        Ok(())
    }

    pub(crate) fn clear(&self) {
        self.current.store(None);
    }

    pub(crate) fn publication_count(&self) -> u64 {
        self.publications.load(Ordering::Relaxed)
    }

    pub(crate) fn has_invalid_evidence(&self) -> bool {
        self.invalid_evidence.load(Ordering::Acquire)
    }
}

impl Debug for CatalogSnapshotHolder {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        formatter.write_str("CatalogSnapshotHolder(<redacted>)")
    }
}

fn decode_snapshot(
    codec: TableGroupKeyCodec,
    authority: &CatalogAuthority,
    rows: Vec<KvPair>,
) -> Result<Option<CatalogSnapshot>> {
    let records = decode_catalog_records(codec, rows)?;
    if records.is_empty() {
        return if authority.members.is_empty() {
            Ok(None)
        } else {
            Err(catalog_error(CatalogErrorKind::VersionConflict))
        };
    }
    let CatalogRecords {
        root,
        database,
        tables,
        operation,
    } = records;
    let root = root.ok_or_else(|| catalog_error(CatalogErrorKind::MissingRecord))?;
    let database = database.ok_or_else(|| catalog_error(CatalogErrorKind::MissingRecord))?;
    if tables
        .iter()
        .any(|table| table.visibility() != CatalogVisibility::Public)
        || operation.as_ref().is_some_and(|record| {
            !matches!(
                record.state(),
                DdlOperationState::Public | DdlOperationState::Aborted
            )
        })
    {
        return Err(catalog_error(CatalogErrorKind::VersionConflict));
    }
    validate_authority(&root, &tables, authority)?;

    Ok(Some(CatalogSnapshot {
        root,
        database,
        tables,
        operation,
        authority: authority.clone(),
    }))
}

pub(super) fn decode_catalog_records(
    codec: TableGroupKeyCodec,
    rows: Vec<KvPair>,
) -> Result<CatalogRecords> {
    if rows.len() > MAX_CATALOG_RECORDS {
        return Err(catalog_error(CatalogErrorKind::ResourceLimit));
    }
    if rows.is_empty() {
        return Ok(CatalogRecords::default());
    }
    if !rows.windows(2).all(|pair| pair[0].0 < pair[1].0) {
        return Err(catalog_error(CatalogErrorKind::CorruptRecord));
    }
    let values = rows
        .iter()
        .map(|(_, value)| value.as_slice())
        .collect::<Vec<_>>();
    validate_catalog_input_limits(&values).map_err(map_codec_error)?;

    let mut root = None;
    let mut database = None;
    let mut tables = Vec::new();
    let mut operation = None;
    for (raw_key, value) in rows {
        let key = Key::from_raw(&raw_key);
        let owner = codec.decode_owner(&key).map_err(map_codec_error)?;
        match owner.kind() {
            KeyOwnerKind::Catalog(CatalogKey::Root) => {
                replace_once(
                    &mut root,
                    decode_catalog_record::<CatalogRoot>(&value).map_err(map_codec_error)?,
                )?;
            }
            KeyOwnerKind::Catalog(CatalogKey::Database { object_id }) => {
                let descriptor =
                    decode_catalog_record::<DatabaseDescriptor>(&value).map_err(map_codec_error)?;
                if descriptor.object_id() != *object_id {
                    return Err(catalog_error(CatalogErrorKind::CorruptRecord));
                }
                replace_once(&mut database, descriptor)?;
            }
            KeyOwnerKind::Catalog(CatalogKey::TableBundle { table_id }) => {
                let table =
                    decode_catalog_record::<TableBundle>(&value).map_err(map_codec_error)?;
                if table.table_id() != *table_id {
                    return Err(catalog_error(CatalogErrorKind::CorruptRecord));
                }
                tables.push(table);
            }
            KeyOwnerKind::Catalog(CatalogKey::DdlOperation { operation_digest }) => {
                let record =
                    decode_catalog_record::<DdlOperationRecord>(&value).map_err(map_codec_error)?;
                if record.operation_digest() != *operation_digest {
                    return Err(catalog_error(CatalogErrorKind::CorruptRecord));
                }
                replace_once(&mut operation, record)?;
            }
            KeyOwnerKind::Row { .. } | KeyOwnerKind::SecondaryIndex { .. } => {
                return Err(catalog_error(CatalogErrorKind::CorruptRecord));
            }
        }
    }

    let root = root.ok_or_else(|| catalog_error(CatalogErrorKind::MissingRecord))?;
    let database = database.ok_or_else(|| catalog_error(CatalogErrorKind::MissingRecord))?;
    validate_catalog_state(&root, &database, &tables, operation.as_ref())
        .map_err(map_codec_error)?;

    Ok(CatalogRecords {
        root: Some(root),
        database: Some(database),
        tables,
        operation,
    })
}

fn validate_authority(
    root: &CatalogRoot,
    tables: &[TableBundle],
    authority: &CatalogAuthority,
) -> Result<()> {
    if root.versions().metadata != authority.metadata_version
        || root.versions().membership != authority.membership_version
    {
        return Err(catalog_error(CatalogErrorKind::VersionConflict));
    }
    let members = tables
        .iter()
        .map(|table| CatalogMember {
            table_id: table.table_id(),
            partition_id: table.partition_id(),
            secondary_index_ids: table.secondary_index_ids().collect(),
        })
        .collect::<Vec<_>>();
    if members != authority.members {
        return Err(catalog_error(CatalogErrorKind::VersionConflict));
    }
    Ok(())
}

fn replace_once<T>(slot: &mut Option<T>, value: T) -> Result<()> {
    if slot.replace(value).is_some() {
        return Err(catalog_error(CatalogErrorKind::CorruptRecord));
    }
    Ok(())
}

fn catalog_codec(
    keyspace_id: u32,
    table_group_id: u64,
    fragment_id: u32,
    fragmented_key_layout: bool,
) -> Result<TableGroupKeyCodec> {
    if fragment_id != 0 {
        return Err(catalog_error(CatalogErrorKind::VersionConflict));
    }
    let codec = if fragmented_key_layout {
        TableGroupKeyCodec::for_fragment(keyspace_id, table_group_id, fragment_id)
    } else {
        TableGroupKeyCodec::new(keyspace_id, table_group_id)
    };
    codec.map_err(map_codec_error)
}

pub(super) fn map_codec_error(error: CodecError) -> Error {
    let kind = match error {
        CodecError::ValueTooLong | CodecError::KeyTooLong | CodecError::EncodedLengthOverflow => {
            CatalogErrorKind::ResourceLimit
        }
        CodecError::CatalogVersionMismatch
        | CodecError::InvalidSchemaVersion
        | CodecError::SchemaVersionMismatch => CatalogErrorKind::VersionConflict,
        _ => CatalogErrorKind::CorruptRecord,
    };
    catalog_error(kind)
}

fn catalog_error(kind: CatalogErrorKind) -> Error {
    Error::Catalog { kind }
}

#[cfg(test)]
mod tests {
    use std::{
        collections::VecDeque,
        sync::{
            Barrier, Mutex,
            atomic::{AtomicUsize, Ordering},
        },
        thread,
        time::{Duration, Instant},
    };

    use futures::{executor::block_on, future};

    use super::*;
    use crate::{
        embedded_sql::tpcc::schema::{TPCC_DATABASE_NAME, TPCC_TABLES, TableSchema},
        storage::table_group_codec::encode_catalog_record,
    };

    const KEYSPACE_ID: u32 = 7;
    const TABLE_GROUP_ID: u64 = 9;
    const REGION_ID: u64 = 11;

    #[derive(Clone, Copy)]
    enum FinishBehavior {
        Success,
        InvalidCommit,
    }

    struct FakeReadApi {
        transactions: Mutex<VecDeque<FakeReadTransaction>>,
    }

    struct FakeReadTransaction {
        pin: CatalogPin,
        rows: Vec<KvPair>,
        scans: Arc<Mutex<Vec<ScanRequest>>>,
        commits: Arc<AtomicUsize>,
        rollbacks: Arc<AtomicUsize>,
        finish: FinishBehavior,
    }

    impl CatalogReadApi for FakeReadApi {
        fn begin(&self, _region_id: u64) -> BoxFuture<'_, Result<Box<dyn CatalogReadTransaction>>> {
            let transaction = self.transactions.lock().unwrap().pop_front().unwrap();
            Box::pin(future::ready(Ok(
                Box::new(transaction) as Box<dyn CatalogReadTransaction>
            )))
        }
    }

    impl CatalogReadTransaction for FakeReadTransaction {
        fn pin(&self) -> &CatalogPin {
            &self.pin
        }

        fn scan(&mut self, request: ScanRequest) -> BoxFuture<'_, Result<Vec<KvPair>>> {
            self.scans.lock().unwrap().push(request);
            Box::pin(future::ready(Ok(self.rows.clone())))
        }

        fn commit(self: Box<Self>) -> BoxFuture<'static, Result<()>> {
            self.commits.fetch_add(1, Ordering::Relaxed);
            Box::pin(future::ready(match self.finish {
                FinishBehavior::Success => Ok(()),
                FinishBehavior::InvalidCommit => Err(Error::LocalTransactionInvariant),
            }))
        }

        fn rollback(self: Box<Self>) -> BoxFuture<'static, Result<()>> {
            self.rollbacks.fetch_add(1, Ordering::Relaxed);
            Box::pin(future::ready(Ok(())))
        }
    }

    fn versions(value: u64) -> CatalogVersions {
        CatalogVersions {
            schema: value,
            membership: value,
            metadata: value,
        }
    }

    fn object_ids(template: TableSchema, first: u64) -> super::super::records::TableObjectIds {
        let column_start = first + 1;
        let column_end = column_start + template.columns.len() as u64;
        let index_end = column_end + template.secondary_indexes.len() as u64;
        super::super::records::TableObjectIds {
            table_id: first,
            column_ids: (column_start..column_end).collect(),
            secondary_index_ids: (column_end..index_end).collect(),
        }
    }

    fn public_bundle(name: &str, first_id: u64, version: u64) -> TableBundle {
        let template = TPCC_TABLES
            .iter()
            .find(|candidate| candidate.name == name)
            .unwrap();
        TableBundle::from_template(
            template,
            1,
            object_ids(*template, first_id),
            versions(version),
            super::super::records::TableVisibility::Public,
        )
        .unwrap()
    }

    fn authority(version: u64, tables: &[TableBundle]) -> CatalogAuthority {
        let mut epoch = RegionEpoch::default();
        epoch.set_version(5);
        epoch.set_conf_ver(6);
        CatalogAuthority {
            keyspace_id: KEYSPACE_ID,
            table_group_id: TABLE_GROUP_ID,
            fragment_id: 0,
            fragmented_key_layout: false,
            metadata_version: version,
            membership_version: version,
            region_id: REGION_ID,
            region_epoch: epoch,
            shard_id: REGION_ID,
            shard_version: 5,
            authority_generation: 8,
            members: tables
                .iter()
                .map(|table| CatalogMember {
                    table_id: table.table_id(),
                    partition_id: table.partition_id(),
                    secondary_index_ids: table.secondary_index_ids().collect(),
                })
                .collect(),
        }
    }

    fn pin(authority: &CatalogAuthority) -> CatalogPin {
        CatalogPin {
            keyspace_id: authority.keyspace_id,
            table_group_id: authority.table_group_id,
            fragment_id: authority.fragment_id,
            fragmented_key_layout: authority.fragmented_key_layout,
            metadata_version: authority.metadata_version,
            region_id: authority.region_id,
            region_epoch: authority.region_epoch.clone(),
            shard_id: authority.shard_id,
            shard_version: authority.shard_version,
            authority_generation: authority.authority_generation,
        }
    }

    fn rows(version: u64, tables: &[TableBundle]) -> Vec<KvPair> {
        let codec = TableGroupKeyCodec::new(KEYSPACE_ID, TABLE_GROUP_ID).unwrap();
        let database = DatabaseDescriptor::new(1, 1).unwrap();
        let root = CatalogRoot::new(
            versions(version),
            super::super::records::CatalogCounts {
                databases: 1,
                tables: tables.len() as u16,
                secondary_indexes: tables
                    .iter()
                    .map(|table| table.secondary_index_ids().count())
                    .sum::<usize>() as u16,
            },
            super::super::records::public_manifest_digest(&database, tables).unwrap(),
        )
        .unwrap();

        let mut rows = vec![
            (
                root.key(codec).unwrap().to_raw().unwrap(),
                encode_catalog_record(&root).unwrap(),
            ),
            (
                database.key(codec).unwrap().to_raw().unwrap(),
                encode_catalog_record(&database).unwrap(),
            ),
        ];
        rows.extend(tables.iter().map(|table| {
            (
                table.key(codec).unwrap().to_raw().unwrap(),
                encode_catalog_record(table).unwrap(),
            )
        }));
        rows.sort_by(|left, right| left.0.cmp(&right.0));
        rows
    }

    fn make_builder(
        authority: &CatalogAuthority,
        rows: Vec<KvPair>,
        finish: FinishBehavior,
    ) -> (
        CatalogSnapshotBuilder,
        Arc<Mutex<Vec<ScanRequest>>>,
        Arc<AtomicUsize>,
        Arc<AtomicUsize>,
    ) {
        let scans = Arc::new(Mutex::new(Vec::new()));
        let commits = Arc::new(AtomicUsize::new(0));
        let rollbacks = Arc::new(AtomicUsize::new(0));
        let api = Arc::new(FakeReadApi {
            transactions: Mutex::new(VecDeque::from([FakeReadTransaction {
                pin: pin(authority),
                rows,
                scans: Arc::clone(&scans),
                commits: Arc::clone(&commits),
                rollbacks: Arc::clone(&rollbacks),
                finish,
            }])),
        });
        (
            CatalogSnapshotBuilder::with_api(api),
            scans,
            commits,
            rollbacks,
        )
    }

    fn assert_catalog_error(error: Error, expected: CatalogErrorKind) {
        assert!(matches!(error, Error::Catalog { kind } if kind == expected));
    }

    #[test]
    fn absent_root_is_an_empty_catalog_after_one_read_only_commit() {
        let authority = authority(1, &[]);
        let (builder, scans, commits, rollbacks) =
            make_builder(&authority, Vec::new(), FinishBehavior::Success);
        assert!(block_on(builder.build(&authority)).unwrap().is_none());
        assert_eq!(commits.load(Ordering::Relaxed), 1);
        assert_eq!(rollbacks.load(Ordering::Relaxed), 0);

        let scans = scans.lock().unwrap();
        assert_eq!(scans.len(), 1);
        assert_eq!(scans[0].limit, CATALOG_SCAN_LIMIT);
        assert!(!scans[0].reverse);
        let expected = authority.codec().unwrap().catalog_range().unwrap();
        assert_eq!(&scans[0].start_key, expected.start());
        assert_eq!(&scans[0].end_key, expected.end());
    }

    #[test]
    fn complete_catalog_builds_name_and_id_resolution_after_commit() {
        let tables = [
            public_bundle("warehouse", 2, 2),
            public_bundle("district", 20, 2),
        ];
        let authority = authority(2, &tables);
        let (builder, _, commits, _) =
            make_builder(&authority, rows(2, &tables), FinishBehavior::Success);
        let snapshot = block_on(builder.build(&authority)).unwrap().unwrap();
        assert_eq!(commits.load(Ordering::Relaxed), 1);
        assert_eq!(snapshot.database().name(), TPCC_DATABASE_NAME);
        assert_eq!(snapshot.tables().len(), 2);
        assert_eq!(snapshot.table_by_name("district").unwrap().table_id(), 20);
        assert_eq!(snapshot.table_by_id(2).unwrap().name(), "warehouse");
        assert!(snapshot.table_by_name("missing").is_none());
        assert!(snapshot.operation().is_none());
        assert_eq!(format!("{snapshot:?}"), "CatalogSnapshot(<redacted>)");
    }

    #[test]
    fn mismatch_and_corruption_rollback_without_a_candidate() {
        let table = public_bundle("warehouse", 2, 2);
        let authority = authority(2, std::slice::from_ref(&table));

        let mut wrong_pin = authority.clone();
        wrong_pin.authority_generation += 1;
        let (builder, scans, commits, rollbacks) = make_builder(
            &wrong_pin,
            rows(2, std::slice::from_ref(&table)),
            FinishBehavior::Success,
        );
        assert_catalog_error(
            block_on(builder.build(&authority)).unwrap_err(),
            CatalogErrorKind::VersionConflict,
        );
        assert!(scans.lock().unwrap().is_empty());
        assert_eq!(commits.load(Ordering::Relaxed), 0);
        assert_eq!(rollbacks.load(Ordering::Relaxed), 1);

        let mut corrupt = rows(2, std::slice::from_ref(&table));
        corrupt[0].1.push(b' ');
        let (builder, _, commits, rollbacks) =
            make_builder(&authority, corrupt, FinishBehavior::Success);
        assert_catalog_error(
            block_on(builder.build(&authority)).unwrap_err(),
            CatalogErrorKind::CorruptRecord,
        );
        assert_eq!(commits.load(Ordering::Relaxed), 0);
        assert_eq!(rollbacks.load(Ordering::Relaxed), 1);
    }

    #[test]
    fn membership_version_and_member_mismatches_fail_closed() {
        let table = public_bundle("warehouse", 2, 2);
        let valid_rows = rows(2, std::slice::from_ref(&table));

        let mut wrong_version = authority(2, std::slice::from_ref(&table));
        wrong_version.membership_version = 3;
        let (builder, _, _, rollbacks) =
            make_builder(&wrong_version, valid_rows.clone(), FinishBehavior::Success);
        assert_catalog_error(
            block_on(builder.build(&wrong_version)).unwrap_err(),
            CatalogErrorKind::VersionConflict,
        );
        assert_eq!(rollbacks.load(Ordering::Relaxed), 1);

        let mut wrong_member = authority(2, std::slice::from_ref(&table));
        wrong_member.members[0].table_id += 1;
        let (builder, _, _, rollbacks) =
            make_builder(&wrong_member, valid_rows, FinishBehavior::Success);
        assert_catalog_error(
            block_on(builder.build(&wrong_member)).unwrap_err(),
            CatalogErrorKind::VersionConflict,
        );
        assert_eq!(rollbacks.load(Ordering::Relaxed), 1);
    }

    #[test]
    fn status_only_generation_refresh_preserves_catalog_match() {
        let mut snapshot = Arc::try_unwrap(CatalogSnapshot::for_test()).ok().unwrap();
        let group = PinnedTableGroup::for_test(
            snapshot.authority.keyspace_id,
            snapshot.authority.table_group_id,
            snapshot.authority.metadata_version,
            snapshot.authority.region_id,
        );
        assert!(snapshot.matches_group(&group));

        snapshot.authority.authority_generation += 1;
        assert!(snapshot.matches_group(&group));
    }

    #[test]
    fn fragmented_catalog_matches_data_pin_and_derives_its_fragment_codec() {
        let snapshot = CatalogSnapshot::for_test_with_fragmented_tables(&[]);
        let group = PinnedTableGroup::for_fragment_test(1, 1, 4, 1, 5);

        assert!(!snapshot.matches_group(&group));
        assert!(snapshot.matches_data_group(&group));
        let codec = snapshot.data_codec(&group).unwrap();
        assert!(codec.is_fragmented());
        assert_eq!(codec.fragment_id(), 4);
        assert_eq!(snapshot.codec().unwrap().fragment_id(), 0);
    }

    #[test]
    fn record_count_and_key_order_are_bounded_before_decode() {
        let authority = authority(1, &[]);
        let mut too_many = vec![(vec![1], vec![1]); CATALOG_SCAN_LIMIT];
        for (offset, (key, _)) in too_many.iter_mut().enumerate() {
            *key = (offset as u64).to_be_bytes().to_vec();
        }
        let (builder, _, _, rollbacks) =
            make_builder(&authority, too_many, FinishBehavior::Success);
        assert_catalog_error(
            block_on(builder.build(&authority)).unwrap_err(),
            CatalogErrorKind::ResourceLimit,
        );
        assert_eq!(rollbacks.load(Ordering::Relaxed), 1);

        let mut unordered = rows(1, &[]);
        unordered.reverse();
        let (builder, _, _, rollbacks) =
            make_builder(&authority, unordered, FinishBehavior::Success);
        assert_catalog_error(
            block_on(builder.build(&authority)).unwrap_err(),
            CatalogErrorKind::CorruptRecord,
        );
        assert_eq!(rollbacks.load(Ordering::Relaxed), 1);
    }

    #[test]
    fn failed_commit_never_publishes_a_candidate() {
        let authority = authority(1, &[]);
        let (builder, _, commits, rollbacks) =
            make_builder(&authority, rows(1, &[]), FinishBehavior::InvalidCommit);
        assert!(matches!(
            block_on(builder.build(&authority)),
            Err(Error::LocalTransactionInvariant)
        ));
        assert_eq!(commits.load(Ordering::Relaxed), 1);
        assert_eq!(rollbacks.load(Ordering::Relaxed), 0);
    }

    #[test]
    fn holder_swaps_monotonically_and_old_readers_remain_immutable() {
        let first_authority = authority(1, &[]);
        let (builder, ..) = make_builder(&first_authority, rows(1, &[]), FinishBehavior::Success);
        let first = block_on(builder.build(&first_authority)).unwrap().unwrap();

        let table = public_bundle("warehouse", 2, 2);
        let second_authority = authority(2, std::slice::from_ref(&table));
        let (builder, ..) = make_builder(
            &second_authority,
            rows(2, std::slice::from_ref(&table)),
            FinishBehavior::Success,
        );
        let second = block_on(builder.build(&second_authority)).unwrap().unwrap();

        let holder = CatalogSnapshotHolder::default();
        holder.publish(Arc::clone(&first)).unwrap();
        assert_eq!(holder.publication_count(), 1);
        let old_reader = holder.load().unwrap();
        holder.publish(Arc::clone(&second)).unwrap();
        assert_eq!(holder.publication_count(), 2);
        assert!(!holder.has_invalid_evidence());
        assert!(old_reader.tables().is_empty());
        assert_eq!(holder.load().unwrap().tables().len(), 1);
        assert_catalog_error(
            holder.publish(Arc::clone(&first)).unwrap_err(),
            CatalogErrorKind::VersionConflict,
        );
        assert!(Arc::ptr_eq(&holder.load().unwrap(), &second));
        holder.clear();
        assert!(holder.load().is_none());
    }

    #[test]
    fn snapshot_load_full_meets_exactly_sixteen_reader_p99() {
        const READERS: usize = 16;
        const SAMPLES_PER_READER: usize = 2_000;

        let authority = authority(1, &[]);
        let (builder, ..) = make_builder(&authority, rows(1, &[]), FinishBehavior::Success);
        let snapshot = block_on(builder.build(&authority)).unwrap().unwrap();
        let expected = Arc::as_ptr(&snapshot) as usize;
        let holder = Arc::new(CatalogSnapshotHolder::default());
        holder.publish(snapshot).unwrap();
        let barrier = Arc::new(Barrier::new(READERS));
        let mut readers = Vec::with_capacity(READERS);
        for _ in 0..READERS {
            let holder = Arc::clone(&holder);
            let barrier = Arc::clone(&barrier);
            readers.push(thread::spawn(move || {
                for _ in 0..100 {
                    std::hint::black_box(holder.load().unwrap());
                }
                barrier.wait();
                let mut latencies = Vec::with_capacity(SAMPLES_PER_READER);
                for _ in 0..SAMPLES_PER_READER {
                    let started = Instant::now();
                    let snapshot = holder.load().unwrap();
                    latencies.push(started.elapsed());
                    assert_eq!(Arc::as_ptr(&snapshot) as usize, expected);
                    std::hint::black_box(snapshot);
                }
                latencies
            }));
        }

        let mut latencies = Vec::with_capacity(READERS * SAMPLES_PER_READER);
        for reader in readers {
            latencies.extend(reader.join().unwrap());
        }
        latencies.sort_unstable();
        let p99_index = (latencies.len() * 99).div_ceil(100) - 1;
        let p99 = latencies[p99_index];
        eprintln!(
            "catalog snapshot load_full exactly-16-reader P99 {p99:?} over {} samples",
            latencies.len()
        );
        assert!(
            p99 <= Duration::from_micros(5),
            "catalog snapshot load_full P99 {:?} exceeds 5us",
            p99
        );
    }

    #[test]
    fn snapshot_diagnostics_redact_identity_and_catalog_names() {
        let authority = authority(1, &[]);
        let (builder, ..) = make_builder(&authority, rows(1, &[]), FinishBehavior::Success);
        let snapshot = block_on(builder.build(&authority)).unwrap().unwrap();
        for diagnostic in [
            format!("{authority:?}"),
            format!("{:?}", pin(&authority)),
            format!("{builder:?}"),
            format!("{snapshot:?}"),
            format!("{:?}", CatalogSnapshotHolder::default()),
        ] {
            for forbidden in ["tpcc", "warehouse", "7", "9", "11"] {
                assert!(!diagnostic.contains(forbidden));
            }
        }
        assert_eq!(snapshot.database().name(), TPCC_DATABASE_NAME);
        assert_eq!(snapshot.versions(), versions(1));
        assert_eq!(snapshot.authority, authority);
        assert_eq!(snapshot.authority.metadata_version, 1);
        assert_eq!(snapshot.authority.membership_version, 1);
        assert_eq!(
            format!("{:?}", snapshot.identity()),
            "CatalogIdentity(<redacted>)"
        );
    }
}
