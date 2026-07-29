// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    collections::{BTreeMap, BTreeSet},
    path::PathBuf,
    sync::Arc,
};

use api_version::ApiV2;
use clap::{Args, Subcommand};
use futures::executor::block_on;
use kvproto::{
    metapb,
    table_grouppb::{
        CapacityBudget, CapacityLimitAction, CreateTableGroupRequest, PlacementIntent, SplitPolicy,
        SplitPolicyMode, TableGroup, TableGroupRegionBinding, TableGroupState,
    },
};
use native_br::common::create_pd_client;
use pd_client::PdClient;
use security::SecurityConfig;
use serde_json::{Value, json};
use tikv::storage::table_group_codec::{
    CatalogKey, KeyOwnerKind, TableGroupKeyCodec, public_catalog_manifest_digest,
};
use tikv_client::{Config as ClientConfig, TransactionClient};
use txn_types::Key;

const DEFAULT_SCAN_PAGE_KEYS: u32 = 4096;
const MAX_CATALOG_RECORDS: u32 = 128;
const DEFAULT_PD_ENDPOINT: &str = "http://127.0.0.1:2379";

#[derive(Args)]
pub struct TableGroupCommand {
    #[clap(subcommand)]
    command: Commands,
}

#[derive(Subcommand)]
enum Commands {
    /// Create or replay one Region-bound Table Group authority record.
    Create(CreateArgs),
    /// Show one redacted Table Group authority snapshot as JSON.
    Show(ShowArgs),
    /// Scan and ownership-decode every key in one Table Group as JSON.
    Inspect(InspectArgs),
}

pub fn execute_table_group_command(command: TableGroupCommand) {
    let result = match command.command {
        Commands::Create(args) => execute_create(args),
        Commands::Show(args) => execute_show(args),
        Commands::Inspect(args) => execute_inspect(args),
    };
    if let Err(error) = result {
        eprintln!("{error}");
        std::process::exit(1);
    }
}

#[derive(Clone, Serialize, Deserialize, PartialEq, Debug, Default)]
#[serde(default)]
#[serde(rename_all = "kebab-case")]
struct CommandConfig {
    pd: pd_client::Config,
    security: SecurityConfig,
}

impl CommandConfig {
    fn from_args(path: &PathBuf, pd: Option<&str>) -> Result<Self, String> {
        let mut config = Self::default();
        if path.exists() {
            let data = std::fs::read(path).map_err(|error| error.to_string())?;
            config = toml::from_slice(&data).map_err(|error| error.to_string())?;
        }
        if let Some(pd) = pd {
            config.pd.endpoints = pd.split(',').map(ToOwned::to_owned).collect();
        }
        if config.pd.endpoints.is_empty() {
            config.pd.endpoints = vec![DEFAULT_PD_ENDPOINT.to_owned()];
        }
        config.security.override_from_env();
        Ok(config)
    }

    fn transaction_client_config(&self) -> Result<ClientConfig, String> {
        let paths = (
            &self.security.ca_path,
            &self.security.cert_path,
            &self.security.key_path,
        );
        match paths {
            (ca, cert, key) if ca.is_empty() && cert.is_empty() && key.is_empty() => {
                Ok(ClientConfig::default())
            }
            (ca, cert, key) if !ca.is_empty() && !cert.is_empty() && !key.is_empty() => {
                Ok(ClientConfig::default().with_security(ca.clone(), cert.clone(), key.clone()))
            }
            _ => Err("CA, certificate, and key paths must be configured together".to_owned()),
        }
    }
}

#[derive(Args)]
pub struct CreateArgs {
    /// The path of the TiKV-compatible config file.
    #[clap(long, default_value = "")]
    config: PathBuf,
    /// PD endpoints separated by commas.
    #[clap(long)]
    pd: Option<String>,
    /// Dedicated non-bootstrap keyspace ID.
    #[clap(long)]
    keyspace_id: u32,
    /// Exact whole-keyspace Region ID.
    #[clap(long)]
    region_id: u64,
    /// CSE Shard ID; defaults to the Region ID.
    #[clap(long)]
    shard_id: Option<u64>,
    /// Stable requested Table Group ID, or zero for PD allocation.
    #[clap(long, default_value_t = 0)]
    requested_table_group_id: u64,
    /// Exact 32-byte idempotency token encoded as 64 hex characters.
    #[clap(long)]
    operation_token_hex: String,
    /// Maximum retained data bytes.
    #[clap(long, default_value_t = 2_199_023_255_552_u64)]
    max_data_bytes: u64,
    /// Maximum admitted write bytes per second.
    #[clap(long, default_value_t = 1_073_741_824_u64)]
    max_write_bytes_per_second: u64,
    /// Maximum admitted requests per second.
    #[clap(long, default_value_t = 1_000_000_u64)]
    max_requests_per_second: u64,
    /// Maximum retained Raft-log bytes.
    #[clap(long, default_value_t = 137_438_953_472_u64)]
    max_raft_log_bytes: u64,
    /// Maximum snapshot bytes.
    #[clap(long, default_value_t = 2_199_023_255_552_u64)]
    max_snapshot_bytes: u64,
    /// Maximum estimated recovery time.
    #[clap(long, default_value_t = 3600_u64)]
    max_recovery_seconds: u64,
}

#[derive(Args)]
pub struct ShowArgs {
    /// The path of the TiKV-compatible config file.
    #[clap(long, default_value = "")]
    config: PathBuf,
    /// PD endpoints separated by commas.
    #[clap(long)]
    pd: Option<String>,
    #[clap(long)]
    keyspace_id: u32,
    #[clap(long)]
    table_group_id: u64,
}

#[derive(Args)]
pub struct InspectArgs {
    /// The path of the TiKV-compatible config file.
    #[clap(long, default_value = "")]
    config: PathBuf,
    /// PD endpoints separated by commas.
    #[clap(long)]
    pd: Option<String>,
    #[clap(long)]
    keyspace_id: u32,
    #[clap(long)]
    table_group_id: u64,
    /// Maximum key/value pairs retained by one scan page.
    #[clap(long, default_value_t = DEFAULT_SCAN_PAGE_KEYS)]
    scan_page_keys: u32,
}

fn pd_client(config: &CommandConfig) -> Arc<dyn PdClient> {
    Arc::new(create_pd_client(&config.security, &config.pd))
}

fn execute_create(args: CreateArgs) -> Result<(), String> {
    let config = CommandConfig::from_args(&args.config, args.pd.as_deref())?;
    let client = pd_client(&config);
    let region = block_on(client.get_region_by_id(args.region_id))
        .map_err(|error| error.to_string())?
        .ok_or_else(|| "Region is unavailable".to_owned())?;
    validate_exact_keyspace_region(&region, args.keyspace_id)?;

    let operation_token =
        hex::decode(&args.operation_token_hex).map_err(|error| error.to_string())?;
    if operation_token.len() != 32 {
        return Err("operation token must decode to exactly 32 bytes".to_owned());
    }
    let shard_id = args.shard_id.unwrap_or(args.region_id);
    if shard_id == 0 {
        return Err("Shard ID must be non-zero".to_owned());
    }

    let mut binding = TableGroupRegionBinding::default();
    binding.set_region_id(args.region_id);
    binding.set_region_epoch(region.get_region_epoch().clone());
    binding.set_shard_id(shard_id);

    let mut split_policy = SplitPolicy::default();
    split_policy.set_mode(SplitPolicyMode::SplitPolicyModeForbid);
    let mut capacity = CapacityBudget::default();
    capacity.set_max_data_bytes(args.max_data_bytes);
    capacity.set_max_write_bytes_per_second(args.max_write_bytes_per_second);
    capacity.set_max_requests_per_second(args.max_requests_per_second);
    capacity.set_max_raft_log_bytes(args.max_raft_log_bytes);
    capacity.set_max_snapshot_bytes(args.max_snapshot_bytes);
    capacity.set_max_recovery_seconds(args.max_recovery_seconds);
    capacity.set_limit_action(CapacityLimitAction::CapacityLimitActionReject);
    let mut placement = PlacementIntent::default();
    placement.set_replica_count(1);

    let mut request = CreateTableGroupRequest::default();
    request.set_keyspace_id(args.keyspace_id);
    request.set_requested_table_group_id(args.requested_table_group_id);
    request.set_region_binding(binding);
    request.set_split_policy(split_policy);
    request.set_capacity_budget(capacity);
    request.set_placement_intent(placement);
    request.set_operation_token(operation_token);
    let group = block_on(client.create_table_group(request)).map_err(|error| error.to_string())?;
    println!(
        "{}",
        serde_json::to_string_pretty(&authority_json(&group)).unwrap()
    );
    Ok(())
}

fn execute_show(args: ShowArgs) -> Result<(), String> {
    let config = CommandConfig::from_args(&args.config, args.pd.as_deref())?;
    let group = load_group(&*pd_client(&config), args.keyspace_id, args.table_group_id)?;
    println!(
        "{}",
        serde_json::to_string_pretty(&authority_json(&group)).unwrap()
    );
    Ok(())
}

fn execute_inspect(args: InspectArgs) -> Result<(), String> {
    if args.scan_page_keys == 0 || args.scan_page_keys > DEFAULT_SCAN_PAGE_KEYS {
        return Err("scan-page-keys must be between 1 and 4096".to_owned());
    }
    let config = CommandConfig::from_args(&args.config, args.pd.as_deref())?;
    let pd = pd_client(&config);
    let group = load_group(&*pd, args.keyspace_id, args.table_group_id)?;
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|error| error.to_string())?;
    let inspection = runtime.block_on(inspect_group(&config, &*pd, &group, args.scan_page_keys))?;
    println!("{}", serde_json::to_string_pretty(&inspection).unwrap());
    Ok(())
}

fn load_group(
    client: &dyn PdClient,
    keyspace_id: u32,
    table_group_id: u64,
) -> Result<TableGroup, String> {
    if table_group_id == 0 {
        return Err("Table Group ID must be non-zero".to_owned());
    }
    let mut identity = kvproto::table_grouppb::TableGroupIdentity::default();
    identity.set_keyspace_id(keyspace_id);
    identity.set_table_group_id(table_group_id);
    block_on(client.get_table_group(identity))
        .map_err(|error| error.to_string())?
        .ok_or_else(|| "Table Group is unavailable".to_owned())
}

fn validate_exact_keyspace_region(region: &metapb::Region, keyspace_id: u32) -> Result<(), String> {
    TableGroupKeyCodec::new(keyspace_id, 1).map_err(|error| error.to_string())?;
    let (raw_start, raw_end) = ApiV2::get_txn_keyspace_range(keyspace_id);
    let start = Key::from_raw(&raw_start).into_encoded();
    let end = Key::from_raw(&raw_end).into_encoded();
    if region.get_id() == 0
        || region.get_region_epoch().get_version() == 0
        || region.get_region_epoch().get_conf_ver() == 0
        || region.get_start_key() != start
        || region.get_end_key() != end
    {
        return Err("Region is not the exact complete transaction-keyspace Region".to_owned());
    }
    Ok(())
}

fn authority_json(group: &TableGroup) -> Value {
    let membership = group.get_active_membership();
    let table_members = membership.get_members().len();
    let index_members = membership
        .get_members()
        .iter()
        .map(|member| member.get_index_ids().len())
        .sum::<usize>();
    let binding = group.get_region_binding();
    json!({
        "active_membership_version": membership.get_version(),
        "applied_metadata_version": binding.get_applied_metadata_version(),
        "identity": {
            "keyspace_id": group.get_identity().get_keyspace_id(),
            "table_group_id": group.get_identity().get_table_group_id(),
        },
        "index_members": index_members,
        "metadata_version": group.get_metadata_version(),
        "pending_operation": group.has_pending_operation(),
        "prepared_membership": group.has_prepared_membership(),
        "region_id": binding.get_region_id(),
        "schema_version": "1.0",
        "shard_id": binding.get_shard_id(),
        "state": state_name(group.get_state()),
        "status_version": group.get_status_version(),
        "table_members": table_members,
    })
}

fn state_name(state: TableGroupState) -> &'static str {
    match state {
        TableGroupState::TableGroupStateCreating => "creating",
        TableGroupState::TableGroupStateActive => "active",
        TableGroupState::TableGroupStateUpdatingMembership => "updating_membership",
        TableGroupState::TableGroupStateDeleting => "deleting",
        TableGroupState::TableGroupStateTombstone => "tombstone",
        TableGroupState::TableGroupStateUnspecified => "unspecified",
    }
}

#[derive(Default)]
struct CatalogInspection {
    catalog_records: u64,
    databases: u64,
    ddl_operations: u64,
    pending_operations: u64,
    staged_operations: u64,
    root: Option<Value>,
    database_record: Option<Vec<u8>>,
    table_records: Vec<Vec<u8>>,
    table_names: BTreeMap<u64, String>,
    table_members: BTreeMap<u64, BTreeSet<u64>>,
    secondary_indexes: u64,
}

impl CatalogInspection {
    fn observe(&mut self, key: &CatalogKey, value: &[u8]) -> Result<(), String> {
        let mut parsed: Value = serde_json::from_slice(value).map_err(|error| error.to_string())?;
        canonicalize_json(&mut parsed);
        if serde_json::to_vec(&parsed).map_err(|error| error.to_string())? != value {
            return Err("catalog record is not canonical JSON".to_owned());
        }
        if parsed.get("format_version").and_then(Value::as_u64) != Some(1) {
            return Err("catalog record has an unsupported format version".to_owned());
        }
        checked_increment(&mut self.catalog_records, "catalog record")?;
        match key {
            CatalogKey::Root => {
                if self.root.replace(parsed).is_some() {
                    return Err("catalog contains duplicate roots".to_owned());
                }
            }
            CatalogKey::Database { .. } => {
                if parsed.get("name").and_then(Value::as_str) != Some("tpcc")
                    || parsed.get("visibility").and_then(Value::as_str) != Some("public")
                    || self.database_record.replace(value.to_vec()).is_some()
                {
                    return Err("catalog database record is invalid or duplicated".to_owned());
                }
                self.databases += 1;
            }
            CatalogKey::TableBundle { table_id } => {
                let record_table_id = parsed.get("table_id").and_then(Value::as_u64);
                let name = parsed.get("name").and_then(Value::as_str);
                let indexes = parsed.get("secondary_indexes").and_then(Value::as_array);
                if record_table_id != Some(*table_id)
                    || parsed.get("partition_id").and_then(Value::as_u64) != Some(0)
                    || parsed.get("visibility").and_then(Value::as_str) != Some("public")
                    || parsed.get("staged_operation_digest") != Some(&Value::Null)
                    || name.is_none()
                    || indexes.is_none()
                {
                    return Err("catalog table bundle is not a complete PUBLIC bundle".to_owned());
                }
                let index_ids = indexes
                    .unwrap()
                    .iter()
                    .map(|index| {
                        index
                            .get("object_id")
                            .and_then(Value::as_u64)
                            .filter(|id| *id != 0)
                            .ok_or_else(|| "catalog secondary index ID is invalid".to_owned())
                    })
                    .collect::<Result<BTreeSet<_>, _>>()?;
                if index_ids.len() != indexes.unwrap().len()
                    || self
                        .table_names
                        .insert(*table_id, name.unwrap().to_owned())
                        .is_some()
                    || self.table_members.insert(*table_id, index_ids).is_some()
                {
                    return Err("catalog contains a duplicate table ID".to_owned());
                }
                self.secondary_indexes = self
                    .secondary_indexes
                    .checked_add(indexes.unwrap().len() as u64)
                    .ok_or_else(|| "secondary-index count overflows".to_owned())?;
                self.table_records.push(value.to_vec());
            }
            CatalogKey::DdlOperation { .. } => {
                checked_increment(&mut self.ddl_operations, "DDL operation")?;
                match parsed.get("state").and_then(Value::as_str) {
                    Some("public") | Some("aborted") => {}
                    Some("staged") => {
                        self.pending_operations += 1;
                        self.staged_operations += 1;
                    }
                    Some("needs_restart_recovery") | None => self.pending_operations += 1,
                    Some(_) => return Err("catalog DDL operation has an unknown state".to_owned()),
                }
            }
        }
        Ok(())
    }

    fn validate_manifest(&self) -> Result<bool, String> {
        let root = self
            .root
            .as_ref()
            .ok_or_else(|| "catalog root is missing".to_owned())?;
        let database = self
            .database_record
            .as_ref()
            .ok_or_else(|| "catalog database is missing".to_owned())?;
        let actual = public_catalog_manifest_digest(database, &self.table_records)
            .map_err(|error| error.to_string())?;
        let expected = root
            .get("public_manifest")
            .and_then(Value::as_array)
            .ok_or_else(|| "catalog root manifest is missing".to_owned())?
            .iter()
            .map(|value| {
                value
                    .as_u64()
                    .and_then(|value| u8::try_from(value).ok())
                    .ok_or_else(|| "catalog root manifest byte is invalid".to_owned())
            })
            .collect::<Result<Vec<_>, _>>()?;
        Ok(expected.as_slice() == actual)
    }

    fn validate_authority(&self, group: &TableGroup) -> Result<(), String> {
        let root = self
            .root
            .as_ref()
            .ok_or_else(|| "catalog root is missing".to_owned())?;
        if json_u64(root, "database_count")? != self.databases
            || json_u64(root, "table_count")? != self.table_names.len() as u64
            || json_u64(root, "secondary_index_count")? != self.secondary_indexes
        {
            return Err("catalog root counts do not match decoded records".to_owned());
        }
        if self.databases != 1 || self.ddl_operations > 1 {
            return Err("catalog record cardinality is invalid".to_owned());
        }

        let mut authority_members = BTreeMap::new();
        let mut authority_indexes = BTreeSet::new();
        for member in group.get_active_membership().get_members() {
            let table_id = member.get_table_id();
            let indexes = member
                .get_index_ids()
                .iter()
                .copied()
                .collect::<BTreeSet<_>>();
            if table_id == 0
                || member.get_partition_id() != 0
                || indexes.len() != member.get_index_ids().len()
                || indexes
                    .iter()
                    .any(|id| *id == 0 || !authority_indexes.insert(*id))
                || authority_members.insert(table_id, indexes).is_some()
            {
                return Err(
                    "Table Group membership contains invalid or duplicate members".to_owned(),
                );
            }
        }
        if authority_members != self.table_members {
            return Err("catalog table/index ownership does not match PD membership".to_owned());
        }
        Ok(())
    }
}

fn canonicalize_json(value: &mut Value) {
    match value {
        Value::Array(values) => {
            for value in values {
                canonicalize_json(value);
            }
        }
        Value::Object(fields) => {
            for value in fields.values_mut() {
                canonicalize_json(value);
            }
            fields.sort_keys();
        }
        Value::Null | Value::Bool(_) | Value::Number(_) | Value::String(_) => {}
    }
}

fn checked_increment(value: &mut u64, name: &str) -> Result<(), String> {
    *value = value
        .checked_add(1)
        .ok_or_else(|| format!("{name} count overflows"))?;
    Ok(())
}

async fn inspect_group(
    config: &CommandConfig,
    pd: &dyn PdClient,
    group: &TableGroup,
    page_keys: u32,
) -> Result<Value, String> {
    if group.get_state() != TableGroupState::TableGroupStateActive {
        return Err("Table Group is not ACTIVE".to_owned());
    }
    let identity = group.get_identity();
    let codec = TableGroupKeyCodec::new(identity.get_keyspace_id(), identity.get_table_group_id())
        .map_err(|error| error.to_string())?;
    let range = codec.group_range().map_err(|error| error.to_string())?;
    let (range_start, range_end) = range.into_bounds();
    let raw_start = range_start.to_raw().map_err(|error| error.to_string())?;
    let raw_end = range_end.to_raw().map_err(|error| error.to_string())?;
    let start = range_start.into_encoded();
    let end = range_end.into_encoded();
    let regions = pd
        .scan_regions(start.clone(), end.clone(), 2)
        .await
        .map_err(|error| error.to_string())?;
    let binding = group.get_region_binding();
    if regions.len() != 1 || regions[0].get_region().get_id() != binding.get_region_id() {
        return Err(
            "Table Group key range is not contained by exactly one bound Region".to_owned(),
        );
    }
    let region = &regions[0];
    let region_meta = region.get_region();
    let contains_complete_group_range = region_meta.get_start_key() <= start.as_slice()
        && (region_meta.get_end_key().is_empty() || region_meta.get_end_key() >= end.as_slice());
    if !contains_complete_group_range {
        return Err("bound Region does not contain the complete Table Group key range".to_owned());
    }
    if region_meta.get_region_epoch() != binding.get_region_epoch() {
        return Err("bound Region epoch does not match Table Group authority".to_owned());
    }

    let client = TransactionClient::new_with_config_api_v2_no_prefix(
        config.pd.endpoints.clone(),
        config.transaction_client_config()?,
    )
    .await
    .map_err(|error| error.to_string())?;
    let mut transaction = client
        .begin_optimistic()
        .await
        .map_err(|error| error.to_string())?;
    let inspection = async {
        let catalog_range = codec.catalog_range().map_err(|error| error.to_string())?;
        let (catalog_start, catalog_end) = catalog_range.into_bounds();
        let catalog_start = catalog_start
            .into_raw()
            .map_err(|error| error.to_string())?;
        let catalog_end = catalog_end.into_raw().map_err(|error| error.to_string())?;
        let mut catalog = CatalogInspection::default();
        let catalog_pairs = transaction
            .scan(
                tikv_client::Key::from(catalog_start)..tikv_client::Key::from(catalog_end),
                MAX_CATALOG_RECORDS + 1,
            )
            .await
            .map_err(|error| error.to_string())?
            .collect::<Vec<_>>();
        if catalog_pairs.len() > MAX_CATALOG_RECORDS as usize {
            return Err("catalog record count exceeds the inspection bound".to_owned());
        }
        for pair in catalog_pairs {
            let raw_key = pair.key().as_ref();
            let owner = codec
                .decode_owner(&Key::from_raw(raw_key))
                .map_err(|error| error.to_string())?;
            match owner.into_kind() {
                KeyOwnerKind::Catalog(key) => catalog.observe(&key, pair.value())?,
                KeyOwnerKind::Row { .. } | KeyOwnerKind::SecondaryIndex { .. } => {
                    return Err("catalog range contains a non-catalog key".to_owned());
                }
            }
        }
        catalog.validate_authority(group)?;

        let mut cursor = raw_start;
        let mut row_counts: BTreeMap<u64, u64> = BTreeMap::new();
        let mut catalog_keys = 0_u64;
        let mut row_keys = 0_u64;
        let mut index_keys = 0_u64;
        let mut decoded = 0_u64;
        loop {
            let keys = transaction
                .scan_keys(
                    tikv_client::Key::from(cursor.clone())..tikv_client::Key::from(raw_end.clone()),
                    page_keys,
                )
                .await
                .map_err(|error| error.to_string())?
                .collect::<Vec<_>>();
            if keys.is_empty() {
                break;
            }
            for raw_key in &keys {
                let key = Key::from_raw(raw_key.as_ref());
                let owner = codec
                    .decode_owner(&key)
                    .map_err(|error| error.to_string())?;
                checked_increment(&mut decoded, "decoded key")?;
                match owner.into_kind() {
                    KeyOwnerKind::Catalog(_) => {
                        checked_increment(&mut catalog_keys, "catalog key")?;
                    }
                    KeyOwnerKind::Row {
                        table_id,
                        partition_id,
                        ..
                    } => {
                        if partition_id != 0 || !catalog.table_members.contains_key(&table_id) {
                            return Err("row key has invalid catalog ownership".to_owned());
                        }
                        checked_increment(&mut row_keys, "row key")?;
                        let count = row_counts.entry(table_id).or_default();
                        checked_increment(count, "table row")?;
                    }
                    KeyOwnerKind::SecondaryIndex {
                        table_id,
                        partition_id,
                        index_id,
                        ..
                    } => {
                        if partition_id != 0
                            || !catalog
                                .table_members
                                .get(&table_id)
                                .is_some_and(|indexes| indexes.contains(&index_id))
                        {
                            return Err(
                                "secondary-index key has invalid catalog ownership".to_owned()
                            );
                        }
                        checked_increment(&mut index_keys, "secondary-index key")?;
                    }
                }
            }
            if keys.len() < page_keys as usize {
                break;
            }
            cursor = <tikv_client::Key as AsRef<[u8]>>::as_ref(keys.last().unwrap()).to_vec();
            cursor.push(0);
            if cursor >= raw_end {
                break;
            }
        }
        let root = catalog
            .root
            .as_ref()
            .ok_or_else(|| "catalog root is missing".to_owned())?;
        let rows_by_table = row_counts
            .into_iter()
            .map(|(table_id, count)| {
                catalog
                    .table_names
                    .get(&table_id)
                    .cloned()
                    .map(|name| (name, count))
                    .ok_or_else(|| "row key references an unknown table".to_owned())
            })
            .collect::<Result<BTreeMap<_, _>, _>>()?;
        if catalog_keys != catalog.catalog_records {
            return Err("catalog key count does not match decoded catalog records".to_owned());
        }
        if !catalog.validate_manifest()? {
            return Err("catalog PUBLIC manifest digest does not match records".to_owned());
        }
        let authority = authority_json(group);
        Ok(json!({
            "catalog": {
                "databases": catalog.databases,
                "ddl_operations": catalog.ddl_operations,
                "manifest_valid": true,
                "membership_version": json_u64(root, "active_membership_version")?,
                "metadata_version": json_u64(root, "applied_metadata_version")?,
                "pending_operations": catalog.pending_operations,
                "records": catalog.catalog_records,
                "schema_version": json_u64(root, "schema_version")?,
                "secondary_indexes": catalog.secondary_indexes,
                "staged_operations": catalog.staged_operations,
                "state": "ready",
                "tables": catalog.table_names.len(),
            },
            "identity": authority.get("identity").cloned().unwrap(),
            "keys": {
                "catalog": catalog_keys,
                "decode_rejections": 0,
                "decoded": decoded,
                "outside_region": 0,
                "region_ids": [region_meta.get_id()],
                "rows": row_keys,
                "secondary_indexes": index_keys,
                "total": decoded,
            },
            "membership": authority,
            "region": {
                "contains_complete_group_range": contains_complete_group_range,
                "region_id": region_meta.get_id(),
                "shard_id": group.get_region_binding().get_shard_id(),
                "split_count": regions.len() - 1,
            },
            "rows_by_table": rows_by_table,
            "schema_version": "1.0",
        }))
    }
    .await;
    let rollback = transaction
        .rollback()
        .await
        .map_err(|error| error.to_string());
    finish_read_only_inspection(inspection, rollback)
}

fn finish_read_only_inspection(
    inspection: Result<Value, String>,
    rollback: Result<(), String>,
) -> Result<Value, String> {
    match (inspection, rollback) {
        (Ok(value), Ok(())) => Ok(value),
        (Err(error), Ok(())) => Err(error),
        (Ok(_), Err(error)) => Err(format!("failed to rollback read-only inspection: {error}")),
        (Err(inspection_error), Err(rollback_error)) => Err(format!(
            "{inspection_error}; failed to rollback read-only inspection: {rollback_error}"
        )),
    }
}

fn json_u64(value: &Value, field: &str) -> Result<u64, String> {
    value
        .get(field)
        .and_then(Value::as_u64)
        .ok_or_else(|| format!("catalog root field {field} is missing or invalid"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn authority_json_is_redacted_and_counts_members() {
        let mut group = TableGroup::default();
        group.mut_identity().set_keyspace_id(7);
        group.mut_identity().set_table_group_id(9);
        group.set_metadata_version(3);
        group.set_status_version(4);
        group.set_state(TableGroupState::TableGroupStateActive);
        group.mut_region_binding().set_region_id(11);
        group.mut_region_binding().set_shard_id(11);
        group.mut_region_binding().set_applied_metadata_version(3);
        group.mut_active_membership().set_version(2);
        let member = group.mut_active_membership().mut_members().push_default();
        member.set_table_id(12);
        member.set_index_ids(vec![13, 14]);

        let value = authority_json(&group);
        assert_eq!(value["state"], "active");
        assert_eq!(value["table_members"], 1);
        assert_eq!(value["index_members"], 2);
        let encoded = serde_json::to_string(&value).unwrap();
        assert!(!encoded.contains("token"));
    }

    #[test]
    fn exact_keyspace_region_rejects_partial_range() {
        let keyspace_id = 7;
        let (raw_start, raw_end) = ApiV2::get_txn_keyspace_range(keyspace_id);
        let mut region = metapb::Region::default();
        region.set_id(1);
        region.mut_region_epoch().set_version(1);
        region.mut_region_epoch().set_conf_ver(1);
        region.set_start_key(Key::from_raw(&raw_start).into_encoded());
        region.set_end_key(Key::from_raw(&raw_end).into_encoded());
        validate_exact_keyspace_region(&region, keyspace_id).unwrap();

        region.mut_end_key().push(0);
        assert!(validate_exact_keyspace_region(&region, keyspace_id).is_err());
    }

    #[test]
    fn canonical_json_recursively_sorts_object_keys() {
        let mut value: Value = serde_json::from_str(r#"{"z":{"z":1,"a":2},"a":0}"#).unwrap();
        canonicalize_json(&mut value);

        assert_eq!(
            serde_json::to_string(&value).unwrap(),
            r#"{"a":0,"z":{"a":2,"z":1}}"#
        );
        let mut inspection = CatalogInspection::default();
        assert!(
            inspection
                .observe(&CatalogKey::Root, br#"{"z":0,"format_version":1}"#)
                .is_err()
        );
    }

    #[test]
    fn catalog_authority_requires_exact_table_and_index_ids() {
        let mut group = TableGroup::default();
        group.mut_active_membership().set_version(2);
        let member = group.mut_active_membership().mut_members().push_default();
        member.set_table_id(12);
        member.set_index_ids(vec![13, 14]);

        let inspection = CatalogInspection {
            databases: 1,
            ddl_operations: 1,
            root: Some(json!({
                "database_count": 1,
                "secondary_index_count": 2,
                "table_count": 1,
            })),
            table_names: BTreeMap::from([(12, "warehouse".to_owned())]),
            table_members: BTreeMap::from([(12, BTreeSet::from([13, 14]))]),
            secondary_indexes: 2,
            ..CatalogInspection::default()
        };
        inspection.validate_authority(&group).unwrap();

        group.mut_active_membership().mut_members()[0].set_index_ids(vec![13, 15]);
        assert!(inspection.validate_authority(&group).is_err());
    }

    #[test]
    fn read_only_inspection_preserves_validation_error_after_rollback() {
        let error = finish_read_only_inspection(Err("catalog root is missing".to_owned()), Ok(()))
            .unwrap_err();
        assert_eq!(error, "catalog root is missing");
    }

    #[test]
    fn read_only_inspection_reports_rollback_failure() {
        let error = finish_read_only_inspection(
            Err("catalog root is missing".to_owned()),
            Err("transport unavailable".to_owned()),
        )
        .unwrap_err();
        assert_eq!(
            error,
            "catalog root is missing; failed to rollback read-only inspection: transport unavailable"
        );
    }
}
