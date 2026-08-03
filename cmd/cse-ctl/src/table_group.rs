// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    collections::{BTreeMap, BTreeSet},
    path::PathBuf,
    sync::Arc,
    thread,
    time::{Duration, Instant},
};

use api_version::ApiV2;
use clap::{Args, Subcommand};
use futures::executor::block_on;
use kvproto::{
    metapb, pdpb,
    table_grouppb::{
        CapacityBudget, CapacityLimitAction, CreateTableGroupRequest, PlacementIntent, SplitPolicy,
        SplitPolicyMode, TableGroup, TableGroupFragmentBinding, TableGroupHashAlgorithm,
        TableGroupPartitionMethod, TableGroupPartitioning, TableGroupRegionBinding,
        TableGroupState,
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
const MAX_TABLE_GROUP_PARTITIONS: u32 = 1024;
const MAX_TABLE_GROUP_REPLICAS: u32 = 16;
const REGION_RECONCILE_TIMEOUT: Duration = Duration::from_secs(60);
const REGION_RECONCILE_POLL_INTERVAL: Duration = Duration::from_millis(200);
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
    /// Exact whole-keyspace Region ID for a legacy group. For a partitioned
    /// group, optionally verifies that this Region survives in the chain.
    #[clap(long)]
    region_id: Option<u64>,
    /// CSE Shard ID for a legacy group; defaults to the Region ID.
    #[clap(long)]
    shard_id: Option<u64>,
    /// Hash partition count. One preserves the legacy single-Region format.
    #[clap(long, default_value_t = 1)]
    partitions: u32,
    /// Requested number of Region replicas.
    #[clap(long, default_value_t = 1)]
    replicas: u32,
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
    /// Canonical database name expected in the catalog.
    #[clap(long, default_value = "tpcc")]
    expected_database: String,
    /// Maximum key/value pairs retained by one scan page.
    #[clap(long, default_value_t = DEFAULT_SCAN_PAGE_KEYS)]
    scan_page_keys: u32,
}

fn pd_client(config: &CommandConfig) -> Arc<dyn PdClient> {
    Arc::new(create_pd_client(&config.security, &config.pd))
}

fn execute_create(args: CreateArgs) -> Result<(), String> {
    if !(1..=MAX_TABLE_GROUP_PARTITIONS).contains(&args.partitions) {
        return Err("partitions must be between 1 and 1024".to_owned());
    }
    validate_replica_count(args.replicas)?;
    let operation_token =
        hex::decode(&args.operation_token_hex).map_err(|error| error.to_string())?;
    if operation_token.len() != 32 {
        return Err("operation token must decode to exactly 32 bytes".to_owned());
    }

    let config = CommandConfig::from_args(&args.config, args.pd.as_deref())?;
    let client = pd_client(&config);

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
    placement.set_replica_count(args.replicas);

    let mut request = CreateTableGroupRequest::default();
    request.set_keyspace_id(args.keyspace_id);
    request.set_requested_table_group_id(args.requested_table_group_id);
    request.set_split_policy(split_policy);
    request.set_capacity_budget(capacity);
    request.set_placement_intent(placement);
    request.set_operation_token(operation_token);

    if args.partitions == 1 {
        let region_id = args
            .region_id
            .ok_or_else(|| "region-id is required when partitions is 1".to_owned())?;
        let region = block_on(client.get_region_by_id(region_id))
            .map_err(|error| error.to_string())?
            .ok_or_else(|| "Region is unavailable".to_owned())?;
        validate_exact_keyspace_region(&region, args.keyspace_id)?;
        let shard_id = args.shard_id.unwrap_or(region_id);
        if shard_id == 0 {
            return Err("Shard ID must be non-zero".to_owned());
        }

        let mut binding = TableGroupRegionBinding::default();
        binding.set_region_id(region_id);
        binding.set_region_epoch(region.get_region_epoch().clone());
        binding.set_shard_id(shard_id);
        request.set_region_binding(binding);
    } else {
        if args.requested_table_group_id == 0 {
            return Err(
                "requested-table-group-id must be non-zero for a partitioned group".to_owned(),
            );
        }
        if args.shard_id.is_some() {
            return Err("shard-id is only valid when partitions is 1".to_owned());
        }
        let expectations = fragment_region_expectations(
            args.keyspace_id,
            args.requested_table_group_id,
            args.partitions,
        )?;
        let regions = reconcile_fragment_region_chain(&*client, &expectations)?;
        if args.region_id.is_some_and(|region_id| {
            !regions
                .iter()
                .any(|region| region.get_region().get_id() == region_id)
        }) {
            return Err("region-id is not a member of the reconciled fragment chain".to_owned());
        }

        let mut partitioning = TableGroupPartitioning::default();
        partitioning.set_method(TableGroupPartitionMethod::TableGroupPartitionMethodHash);
        partitioning.set_partition_count(args.partitions);
        partitioning
            .set_hash_algorithm(TableGroupHashAlgorithm::TableGroupHashAlgorithmModuloU64V1);
        let fragments = expectations
            .iter()
            .zip(&regions)
            .map(|(expected, region)| {
                let meta = region.get_region();
                let mut binding = TableGroupRegionBinding::default();
                binding.set_region_id(meta.get_id());
                binding.set_region_epoch(meta.get_region_epoch().clone());
                binding.set_shard_id(meta.get_id());
                let mut fragment = TableGroupFragmentBinding::default();
                fragment.set_fragment_id(expected.fragment_id);
                fragment.set_region_binding(binding);
                fragment
            })
            .collect::<Vec<_>>();
        request.set_partitioning(partitioning);
        request.set_fragment_bindings(fragments.into());
    }

    let group = block_on(client.create_table_group(request)).map_err(|error| error.to_string())?;
    println!(
        "{}",
        serde_json::to_string_pretty(&authority_json(&group)).unwrap()
    );
    Ok(())
}

fn validate_replica_count(replicas: u32) -> Result<(), String> {
    if !(1..=MAX_TABLE_GROUP_REPLICAS).contains(&replicas) {
        return Err(format!(
            "replicas must be between 1 and {MAX_TABLE_GROUP_REPLICAS}"
        ));
    }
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
    if args.expected_database.is_empty() || args.expected_database.len() > 64 {
        return Err("expected-database must be between 1 and 64 bytes".to_owned());
    }
    let config = CommandConfig::from_args(&args.config, args.pd.as_deref())?;
    let pd = pd_client(&config);
    let group = load_group(&*pd, args.keyspace_id, args.table_group_id)?;
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|error| error.to_string())?;
    let inspection = runtime.block_on(inspect_group(
        &config,
        &*pd,
        &group,
        args.scan_page_keys,
        &args.expected_database,
    ))?;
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

struct FragmentRegionExpectation {
    fragment_id: u32,
    codec: TableGroupKeyCodec,
    start: Vec<u8>,
    end: Vec<u8>,
}

fn fragment_region_expectations(
    keyspace_id: u32,
    table_group_id: u64,
    partition_count: u32,
) -> Result<Vec<FragmentRegionExpectation>, String> {
    if !(2..=MAX_TABLE_GROUP_PARTITIONS).contains(&partition_count) {
        return Err("hash partition count must be between 2 and 1024".to_owned());
    }
    let expectations = (0..partition_count)
        .map(|fragment_id| {
            let codec = TableGroupKeyCodec::for_fragment(keyspace_id, table_group_id, fragment_id)
                .map_err(|error| error.to_string())?;
            let (start, end) = codec
                .fragment_region_range(partition_count)
                .map_err(|error| error.to_string())?
                .into_bounds();
            Ok(FragmentRegionExpectation {
                fragment_id,
                codec,
                start: start.into_encoded(),
                end: end.into_encoded(),
            })
        })
        .collect::<Result<Vec<_>, String>>()?;
    if expectations
        .windows(2)
        .any(|pair| pair[0].end != pair[1].start)
    {
        return Err("fragment Region expectations are not contiguous".to_owned());
    }
    Ok(expectations)
}

fn reconcile_fragment_region_chain(
    client: &dyn PdClient,
    expected: &[FragmentRegionExpectation],
) -> Result<Vec<pdpb::Region>, String> {
    if let Ok(regions) = scan_fragment_region_chain(client, expected) {
        return Ok(regions);
    }

    let split_keys = expected
        .iter()
        .skip(1)
        .map(|fragment| fragment.start.clone())
        .collect::<Vec<_>>();
    block_on(client.split_regions_with_retry(split_keys, REGION_RECONCILE_TIMEOUT))
        .map_err(|error| format!("failed to split fragment Region chain: {error}"))?;

    let deadline = Instant::now() + REGION_RECONCILE_TIMEOUT;
    loop {
        let error = match scan_fragment_region_chain(client, expected) {
            Ok(regions) => return Ok(regions),
            Err(error) => error,
        };
        if Instant::now() >= deadline {
            return Err(format!(
                "fragment Region chain did not converge before the timeout: {error}"
            ));
        }
        thread::sleep(REGION_RECONCILE_POLL_INTERVAL);
    }
}

fn scan_fragment_region_chain(
    client: &dyn PdClient,
    expected: &[FragmentRegionExpectation],
) -> Result<Vec<pdpb::Region>, String> {
    let first = expected
        .first()
        .ok_or_else(|| "fragment Region expectations are empty".to_owned())?;
    let last = expected.last().unwrap();
    let regions =
        block_on(client.scan_regions(first.start.clone(), last.end.clone(), expected.len() + 1))
            .map_err(|error| error.to_string())?;
    validate_fragment_region_chain(expected, &regions)?;
    Ok(regions)
}

fn validate_fragment_region_chain(
    expected: &[FragmentRegionExpectation],
    regions: &[pdpb::Region],
) -> Result<(), String> {
    if regions.len() != expected.len() {
        return Err("fragment Region count does not match the partition count".to_owned());
    }
    for (expected, region) in expected.iter().zip(regions) {
        validate_fragment_region(expected, region)?;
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
    let (partitioning, fragments, legacy_binding, schema_version) = if group.has_partitioning() {
        let partitioning = group.get_partitioning();
        let fragments = group
            .get_fragment_bindings()
            .iter()
            .map(|fragment| {
                fragment_binding_json(fragment.get_fragment_id(), fragment.get_region_binding())
            })
            .collect::<Vec<_>>();
        (
            json!({
                "hash_algorithm": hash_algorithm_name(partitioning.get_hash_algorithm()),
                "method": partition_method_name(partitioning.get_method()),
                "partition_count": partitioning.get_partition_count(),
            }),
            fragments,
            None,
            "2.0",
        )
    } else {
        let binding = group.get_region_binding();
        (
            json!({
                "hash_algorithm": "none",
                "method": "single",
                "partition_count": 1,
            }),
            vec![fragment_binding_json(0, binding)],
            Some(binding),
            "1.0",
        )
    };
    json!({
        "active_membership_version": membership.get_version(),
        "applied_metadata_version": legacy_binding.map(|binding| binding.get_applied_metadata_version()),
        "fragments": fragments,
        "identity": {
            "keyspace_id": group.get_identity().get_keyspace_id(),
            "table_group_id": group.get_identity().get_table_group_id(),
        },
        "index_members": index_members,
        "metadata_version": group.get_metadata_version(),
        "pending_operation": group.has_pending_operation(),
        "partitioning": partitioning,
        "prepared_membership": group.has_prepared_membership(),
        "region_id": legacy_binding.map(|binding| binding.get_region_id()),
        "schema_version": schema_version,
        "shard_id": legacy_binding.map(|binding| binding.get_shard_id()),
        "state": state_name(group.get_state()),
        "status_version": group.get_status_version(),
        "table_members": table_members,
    })
}

fn fragment_binding_json(fragment_id: u32, binding: &TableGroupRegionBinding) -> Value {
    json!({
        "applied_metadata_version": binding.get_applied_metadata_version(),
        "fragment_id": fragment_id,
        "region_epoch": {
            "conf_ver": binding.get_region_epoch().get_conf_ver(),
            "version": binding.get_region_epoch().get_version(),
        },
        "region_id": binding.get_region_id(),
        "shard_id": binding.get_shard_id(),
    })
}

fn partition_method_name(method: TableGroupPartitionMethod) -> &'static str {
    match method {
        TableGroupPartitionMethod::TableGroupPartitionMethodSingle => "single",
        TableGroupPartitionMethod::TableGroupPartitionMethodHash => "hash",
        TableGroupPartitionMethod::TableGroupPartitionMethodUnspecified => "unspecified",
    }
}

fn hash_algorithm_name(algorithm: TableGroupHashAlgorithm) -> &'static str {
    match algorithm {
        TableGroupHashAlgorithm::TableGroupHashAlgorithmModuloU64V1 => "modulo_u64_v1",
        TableGroupHashAlgorithm::TableGroupHashAlgorithmUnspecified => "unspecified",
    }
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
    fn observe(
        &mut self,
        key: &CatalogKey,
        value: &[u8],
        expected_database: &str,
    ) -> Result<(), String> {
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
                if parsed.get("name").and_then(Value::as_str) != Some(expected_database)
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

struct BoundFragment {
    expected: FragmentRegionExpectation,
    binding: TableGroupRegionBinding,
}

fn bound_fragments(group: &TableGroup) -> Result<Vec<BoundFragment>, String> {
    let identity = group.get_identity();
    if !group.has_partitioning() {
        if !group.has_region_binding() || !group.get_fragment_bindings().is_empty() {
            return Err("legacy Table Group binding is incomplete".to_owned());
        }
        let codec =
            TableGroupKeyCodec::new(identity.get_keyspace_id(), identity.get_table_group_id())
                .map_err(|error| error.to_string())?;
        let (start, end) = codec
            .fragment_region_range(1)
            .map_err(|error| error.to_string())?
            .into_bounds();
        return Ok(vec![BoundFragment {
            expected: FragmentRegionExpectation {
                fragment_id: 0,
                codec,
                start: start.into_encoded(),
                end: end.into_encoded(),
            },
            binding: group.get_region_binding().clone(),
        }]);
    }

    if group.has_region_binding() {
        return Err("partitioned Table Group contains a legacy binding".to_owned());
    }
    let partitioning = group.get_partitioning();
    if partitioning.get_method() != TableGroupPartitionMethod::TableGroupPartitionMethodHash
        || partitioning.get_hash_algorithm()
            != TableGroupHashAlgorithm::TableGroupHashAlgorithmModuloU64V1
    {
        return Err("partitioned Table Group does not use HASH MODULO_U64_V1".to_owned());
    }
    let expected = fragment_region_expectations(
        identity.get_keyspace_id(),
        identity.get_table_group_id(),
        partitioning.get_partition_count(),
    )?;
    if group.get_fragment_bindings().len() != expected.len() {
        return Err("fragment binding count does not match the partition count".to_owned());
    }

    let mut region_ids = BTreeSet::new();
    let mut shard_ids = BTreeSet::new();
    expected
        .into_iter()
        .zip(group.get_fragment_bindings())
        .map(|(expected, fragment)| {
            let binding = fragment.get_region_binding();
            if fragment.get_fragment_id() != expected.fragment_id
                || !fragment.has_region_binding()
                || binding.get_region_id() == 0
                || binding.get_shard_id() == 0
                || binding.get_region_epoch().get_version() == 0
                || binding.get_region_epoch().get_conf_ver() == 0
                || !region_ids.insert(binding.get_region_id())
                || !shard_ids.insert(binding.get_shard_id())
            {
                return Err("fragment bindings are incomplete, unordered, or duplicated".to_owned());
            }
            Ok(BoundFragment {
                expected,
                binding: binding.clone(),
            })
        })
        .collect()
}

async fn inspect_fragment_regions(
    pd: &dyn PdClient,
    group: &TableGroup,
    fragments: &[BoundFragment],
) -> Result<Vec<pdpb::Region>, String> {
    let first = fragments
        .first()
        .ok_or_else(|| "Table Group contains no fragments".to_owned())?;
    let last = fragments.last().unwrap();
    let regions = pd
        .scan_regions(
            first.expected.start.clone(),
            last.expected.end.clone(),
            fragments.len() + 1,
        )
        .await
        .map_err(|error| error.to_string())?;
    let expected = fragments
        .iter()
        .map(|fragment| &fragment.expected)
        .collect::<Vec<_>>();
    validate_fragment_region_chain_refs(&expected, &regions)?;

    for (fragment, region) in fragments.iter().zip(&regions) {
        let meta = region.get_region();
        let binding = &fragment.binding;
        if meta.get_id() != binding.get_region_id()
            || meta.get_region_epoch() != binding.get_region_epoch()
        {
            return Err("fragment Region identity or epoch does not match authority".to_owned());
        }
        if !meta.has_table_group() {
            return Err("fragment Region mirror is missing".to_owned());
        }
        let mirror = meta.get_table_group();
        if mirror.get_keyspace_id() != group.get_identity().get_keyspace_id()
            || mirror.get_table_group_id() != group.get_identity().get_table_group_id()
            || mirror.get_fragment_id() != fragment.expected.fragment_id
            || mirror.get_applied_metadata_version() != binding.get_applied_metadata_version()
            || binding.get_applied_metadata_version() != group.get_metadata_version()
        {
            return Err("fragment Region mirror does not match ACTIVE authority".to_owned());
        }
    }
    Ok(regions)
}

fn validate_fragment_region_chain_refs(
    expected: &[&FragmentRegionExpectation],
    regions: &[pdpb::Region],
) -> Result<(), String> {
    if regions.len() != expected.len() {
        return Err("fragment Region count does not match the partition count".to_owned());
    }
    for (expected, region) in expected.iter().zip(regions) {
        validate_fragment_region(expected, region)?;
    }
    Ok(())
}

fn validate_fragment_region(
    expected: &FragmentRegionExpectation,
    region: &pdpb::Region,
) -> Result<(), String> {
    let meta = region.get_region();
    if meta.get_id() == 0
        || meta.get_region_epoch().get_version() == 0
        || meta.get_region_epoch().get_conf_ver() == 0
        || meta.get_peers().is_empty()
        || region.get_leader().get_id() == 0
    {
        return Err("fragment Region is not currently eligible".to_owned());
    }
    if meta.get_start_key() != expected.start.as_slice()
        || meta.get_end_key() != expected.end.as_slice()
    {
        return Err("fragment Region boundaries do not match the canonical chain".to_owned());
    }
    Ok(())
}

async fn inspect_group(
    config: &CommandConfig,
    pd: &dyn PdClient,
    group: &TableGroup,
    page_keys: u32,
    expected_database: &str,
) -> Result<Value, String> {
    if group.get_state() != TableGroupState::TableGroupStateActive {
        return Err("Table Group is not ACTIVE".to_owned());
    }
    let fragments = bound_fragments(group)?;
    let regions = inspect_fragment_regions(pd, group, &fragments).await?;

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
        let catalog_codec = fragments[0].expected.codec;
        let catalog_range = catalog_codec
            .catalog_range()
            .map_err(|error| error.to_string())?;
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
            let owner = catalog_codec
                .decode_owner(&Key::from_raw(raw_key))
                .map_err(|error| error.to_string())?;
            match owner.into_kind() {
                KeyOwnerKind::Catalog(key) => {
                    catalog.observe(&key, pair.value(), expected_database)?
                }
                KeyOwnerKind::Row { .. } | KeyOwnerKind::SecondaryIndex { .. } => {
                    return Err("catalog range contains a non-catalog key".to_owned());
                }
            }
        }
        catalog.validate_authority(group)?;

        let mut row_counts: BTreeMap<u64, u64> = BTreeMap::new();
        let mut catalog_keys = 0_u64;
        let mut row_keys = 0_u64;
        let mut index_keys = 0_u64;
        let mut decoded = 0_u64;
        let mut fragment_inspections = Vec::with_capacity(fragments.len());
        for (fragment, region) in fragments.iter().zip(&regions) {
            let codec = fragment.expected.codec;
            let range = if codec.is_fragmented() {
                codec.fragment_range()
            } else {
                codec.group_range()
            }
            .map_err(|error| error.to_string())?;
            let (start, end) = range.into_bounds();
            let mut cursor = start.into_raw().map_err(|error| error.to_string())?;
            let raw_end = end.into_raw().map_err(|error| error.to_string())?;
            let mut fragment_catalog_keys = 0_u64;
            let mut fragment_row_keys = 0_u64;
            let mut fragment_index_keys = 0_u64;
            let mut fragment_decoded = 0_u64;
            loop {
                let keys = transaction
                    .scan_keys(
                        tikv_client::Key::from(cursor.clone())
                            ..tikv_client::Key::from(raw_end.clone()),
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
                    if owner.fragment_id() != fragment.expected.fragment_id {
                        return Err("decoded key belongs to another fragment".to_owned());
                    }
                    checked_increment(&mut decoded, "decoded key")?;
                    checked_increment(&mut fragment_decoded, "fragment decoded key")?;
                    match owner.into_kind() {
                        KeyOwnerKind::Catalog(_) => {
                            checked_increment(&mut catalog_keys, "catalog key")?;
                            checked_increment(&mut fragment_catalog_keys, "fragment catalog key")?;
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
                            checked_increment(&mut fragment_row_keys, "fragment row key")?;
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
                            checked_increment(
                                &mut fragment_index_keys,
                                "fragment secondary-index key",
                            )?;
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
            fragment_inspections.push(json!({
                "contains_complete_fragment_range": true,
                "fragment_id": fragment.expected.fragment_id,
                "keys": {
                    "catalog": fragment_catalog_keys,
                    "decoded": fragment_decoded,
                    "rows": fragment_row_keys,
                    "secondary_indexes": fragment_index_keys,
                    "total": fragment_decoded,
                },
                "region_epoch": {
                    "conf_ver": region.get_region().get_region_epoch().get_conf_ver(),
                    "version": region.get_region().get_region_epoch().get_version(),
                },
                "region_id": region.get_region().get_id(),
                "shard_id": fragment.binding.get_shard_id(),
                "split_count": 0,
            }));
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
        let schema_version = authority.get("schema_version").cloned().unwrap();
        let region_ids = regions
            .iter()
            .map(|region| region.get_region().get_id())
            .collect::<Vec<_>>();
        let legacy_region_id = (fragments.len() == 1).then_some(region_ids[0]);
        let legacy_shard_id = (fragments.len() == 1).then_some(fragments[0].binding.get_shard_id());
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
            "fragments": fragment_inspections,
            "identity": authority.get("identity").cloned().unwrap(),
            "keys": {
                "catalog": catalog_keys,
                "decode_rejections": 0,
                "decoded": decoded,
                "outside_region": 0,
                "region_ids": region_ids,
                "rows": row_keys,
                "secondary_indexes": index_keys,
                "total": decoded,
            },
            "membership": authority,
            "region": {
                "contains_complete_group_range": true,
                "fragment_count": fragments.len(),
                "region_id": legacy_region_id,
                "shard_id": legacy_shard_id,
                "split_count": 0,
            },
            "rows_by_table": rows_by_table,
            "schema_version": schema_version,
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
    use std::{
        collections::VecDeque,
        sync::{
            Mutex,
            atomic::{AtomicUsize, Ordering},
        },
    };

    use security::GetSecurityManager;

    use super::*;

    struct ReconcilePdClient {
        scans: Mutex<VecDeque<Vec<pdpb::Region>>>,
        split_calls: AtomicUsize,
        split_keys: Mutex<Vec<Vec<u8>>>,
    }

    impl ReconcilePdClient {
        fn new(scans: Vec<Vec<pdpb::Region>>) -> Self {
            Self {
                scans: Mutex::new(scans.into()),
                split_calls: AtomicUsize::new(0),
                split_keys: Mutex::new(Vec::new()),
            }
        }
    }

    #[test]
    fn replica_count_must_be_within_supported_range() {
        validate_replica_count(1).unwrap();
        validate_replica_count(MAX_TABLE_GROUP_REPLICAS).unwrap();
        assert_eq!(
            validate_replica_count(0).unwrap_err(),
            "replicas must be between 1 and 16"
        );
        assert_eq!(
            validate_replica_count(MAX_TABLE_GROUP_REPLICAS + 1).unwrap_err(),
            "replicas must be between 1 and 16"
        );
    }

    impl GetSecurityManager for ReconcilePdClient {}

    impl PdClient for ReconcilePdClient {
        fn split_regions_with_retry(
            &self,
            keys: Vec<Vec<u8>>,
            _timeout: Duration,
        ) -> futures::future::BoxFuture<'_, pd_client::Result<Vec<u64>>> {
            self.split_calls.fetch_add(1, Ordering::SeqCst);
            *self.split_keys.lock().unwrap() = keys;
            Box::pin(async { Ok(Vec::new()) })
        }

        fn scan_regions(
            &self,
            _key: Vec<u8>,
            _end_key: Vec<u8>,
            _limit: usize,
        ) -> pd_client::PdFuture<Vec<pdpb::Region>> {
            let mut scans = self.scans.lock().unwrap();
            let regions = if scans.len() > 1 {
                scans.pop_front().unwrap()
            } else {
                scans.front().cloned().unwrap_or_default()
            };
            Box::pin(async move { Ok(regions) })
        }
    }

    fn eligible_region(start: Vec<u8>, end: Vec<u8>, region_id: u64) -> pdpb::Region {
        let mut peer = metapb::Peer::default();
        peer.set_id(100 + region_id);
        peer.set_store_id(1);
        let mut meta = metapb::Region::default();
        meta.set_id(region_id);
        meta.set_start_key(start);
        meta.set_end_key(end);
        meta.mut_region_epoch().set_version(1);
        meta.mut_region_epoch().set_conf_ver(1);
        meta.set_peers(vec![peer.clone()].into());
        let mut region = pdpb::Region::default();
        region.set_region(meta);
        region.set_leader(peer);
        region
    }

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
        assert_eq!(value["schema_version"], "1.0");
        assert_eq!(value["partitioning"]["partition_count"], 1);
    }

    #[test]
    fn authority_json_lists_partitioned_bindings_without_legacy_aliases() {
        let mut group = TableGroup::default();
        group.mut_identity().set_keyspace_id(7);
        group.mut_identity().set_table_group_id(9);
        group.set_metadata_version(3);
        group.set_state(TableGroupState::TableGroupStateActive);
        let mut partitioning = TableGroupPartitioning::default();
        partitioning.set_method(TableGroupPartitionMethod::TableGroupPartitionMethodHash);
        partitioning.set_partition_count(2);
        partitioning
            .set_hash_algorithm(TableGroupHashAlgorithm::TableGroupHashAlgorithmModuloU64V1);
        group.set_partitioning(partitioning);
        let fragments = (0..2)
            .map(|fragment_id| {
                let mut binding = TableGroupRegionBinding::default();
                binding.set_region_id(11 + u64::from(fragment_id));
                binding.set_shard_id(21 + u64::from(fragment_id));
                binding.mut_region_epoch().set_version(4);
                binding.mut_region_epoch().set_conf_ver(2);
                binding.set_applied_metadata_version(3);
                let mut fragment = TableGroupFragmentBinding::default();
                fragment.set_fragment_id(fragment_id);
                fragment.set_region_binding(binding);
                fragment
            })
            .collect::<Vec<_>>();
        group.set_fragment_bindings(fragments.into());

        let value = authority_json(&group);
        assert_eq!(value["schema_version"], "2.0");
        assert_eq!(value["partitioning"]["method"], "hash");
        assert_eq!(value["partitioning"]["hash_algorithm"], "modulo_u64_v1");
        assert_eq!(value["fragments"].as_array().unwrap().len(), 2);
        assert!(value["region_id"].is_null());
        assert!(value["shard_id"].is_null());
    }

    #[test]
    fn fragment_region_expectations_form_an_encoded_full_keyspace_chain() {
        let expectations = fragment_region_expectations(7, 11, 9).unwrap();
        assert_eq!(expectations.len(), 9);
        let (raw_start, raw_end) = ApiV2::get_txn_keyspace_range(7);
        assert_eq!(
            expectations[0].start,
            Key::from_raw(&raw_start).into_encoded()
        );
        assert_eq!(
            expectations.last().unwrap().end,
            Key::from_raw(&raw_end).into_encoded()
        );
        for pair in expectations.windows(2) {
            assert_eq!(pair[0].end, pair[1].start);
        }
        assert!(fragment_region_expectations(7, 11, 1).is_err());
        assert!(fragment_region_expectations(7, 11, 1025).is_err());
    }

    #[test]
    fn fragment_region_chain_rejects_boundary_drift() {
        let expectations = fragment_region_expectations(7, 11, 2).unwrap();
        let regions = expectations
            .iter()
            .enumerate()
            .map(|(index, expected)| {
                eligible_region(
                    expected.start.clone(),
                    expected.end.clone(),
                    10 + index as u64,
                )
            })
            .collect::<Vec<_>>();
        validate_fragment_region_chain(&expectations, &regions).unwrap();

        let mut drifted = regions[1].clone();
        drifted.mut_region().mut_start_key().push(0);
        let mut invalid = regions;
        invalid[1] = drifted;
        assert!(validate_fragment_region_chain(&expectations, &invalid).is_err());
    }

    #[test]
    fn fragment_region_reconciliation_replays_an_exact_chain_without_split() {
        let expectations = fragment_region_expectations(7, 11, 9).unwrap();
        let regions = expectations
            .iter()
            .enumerate()
            .map(|(index, expected)| {
                eligible_region(
                    expected.start.clone(),
                    expected.end.clone(),
                    10 + index as u64,
                )
            })
            .collect::<Vec<_>>();
        let client = ReconcilePdClient::new(vec![regions.clone()]);

        let reconciled = reconcile_fragment_region_chain(&client, &expectations).unwrap();
        assert_eq!(reconciled.len(), 9);
        assert_eq!(client.split_calls.load(Ordering::SeqCst), 0);
        assert!(client.split_keys.lock().unwrap().is_empty());
    }

    #[test]
    fn fragment_region_reconciliation_splits_internal_boundaries_then_converges() {
        let expectations = fragment_region_expectations(7, 11, 9).unwrap();
        let regions = expectations
            .iter()
            .enumerate()
            .map(|(index, expected)| {
                eligible_region(
                    expected.start.clone(),
                    expected.end.clone(),
                    10 + index as u64,
                )
            })
            .collect::<Vec<_>>();
        let whole_region = eligible_region(
            expectations.first().unwrap().start.clone(),
            expectations.last().unwrap().end.clone(),
            1,
        );
        let client = ReconcilePdClient::new(vec![vec![whole_region], regions]);

        let reconciled = reconcile_fragment_region_chain(&client, &expectations).unwrap();
        assert_eq!(reconciled.len(), 9);
        assert_eq!(client.split_calls.load(Ordering::SeqCst), 1);
        assert_eq!(
            *client.split_keys.lock().unwrap(),
            expectations
                .iter()
                .skip(1)
                .map(|fragment| fragment.start.clone())
                .collect::<Vec<_>>()
        );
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
                .observe(&CatalogKey::Root, br#"{"z":0,"format_version":1}"#, "tpcc",)
                .is_err()
        );
    }

    #[test]
    fn catalog_database_validation_uses_the_expected_name() {
        let value = br#"{"format_version":1,"name":"sbtest","visibility":"public"}"#;
        let key = CatalogKey::Database { object_id: 1 };
        let mut inspection = CatalogInspection::default();

        inspection.observe(&key, value, "sbtest").unwrap();
        assert_eq!(inspection.databases, 1);

        let error = CatalogInspection::default()
            .observe(&key, value, "tpcc")
            .unwrap_err();
        assert_eq!(error, "catalog database record is invalid or duplicated");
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
