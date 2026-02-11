// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    collections::HashMap,
    path::{Path, PathBuf},
};

use api_version::ApiV2;
use clap::{Args, Subcommand, ValueEnum};
use cloud_encryption::KeyspaceEncryptionConfig;
use http::{Method, StatusCode, Uri};
use hyper::{header, Body};
use kvengine::{dfs::Dfs, get_shard_property, ENCRYPTION_META_KEY};
use kvenginepb::EncryptionMeta;
use kvproto::metapb::{self, Peer, Region, Store};
use pd_client::PdClient;
use protobuf::Message;
use serde::{Deserialize, Serialize};
use txn_types::Key;

use crate::{
    common::{CommonConfig, CtlContext},
    http::build_uri,
};

const DEFAULT_PD_ENDPOINT: &str = "http://127.0.0.1:2379";
// PD API types
const KEYSPACE_CONFIG_ENCRYPTION_META_CURRENT_FILE_ID: &str = "encryption_meta_current_file_id";
const KEYSPACE_CONFIG_ENCRYPTION_META_NEXT_FILE_ID: &str = "encryption_meta_next_file_id";
const KEYSPACE_CONFIG_ENCRYPTION: &str = "encryption";

fn resolve_pd(config: &Path, pd: &str) -> String {
    if !pd.is_empty() {
        return pd.to_owned();
    }
    // If user explicitly provided a config path, do not override its PD config.
    if !config.as_os_str().is_empty() {
        return String::new();
    }
    DEFAULT_PD_ENDPOINT.to_owned()
}

fn build_ctx(config: &Path, pd: &str) -> CtlContext {
    let pd = resolve_pd(config, pd);
    if !pd.is_empty() {
        println!("Connecting to PD: {}", pd);
    }
    let config = CommonConfig::from_args(config, &pd);
    config.create_context()
}

#[derive(Args)]
pub struct EncryptionCommand {
    #[clap(subcommand)]
    command: Commands,
}

#[derive(Subcommand)]
enum Commands {
    /// Show encryption status for a region or keyspace.
    Show(ShowEncryptionArgs),
    /// Generate the latest encryption meta and update next_file_id in PD.
    GenMeta(GenMetaArgs),
    /// Sync all keyspace regions to PD next_file_id and finalize
    /// current_file_id.
    SyncMeta(SyncMetaArgs),
    /// Show keyspace encryption meta current/next file IDs stored in PD.
    Status(StatusArgs),
}

pub fn execute_encryption_command(cmd: EncryptionCommand) {
    match cmd.command {
        Commands::Show(args) => execute_show_encryption(args),
        Commands::GenMeta(args) => execute_gen_meta(args),
        Commands::SyncMeta(args) => execute_sync_meta(args),
        Commands::Status(args) => execute_status(args),
    }
}

#[derive(Args)]
pub struct ShowEncryptionArgs {
    /// The path of the config file.
    #[clap(long, default_value = "")]
    pub config: PathBuf,
    /// PD endpoints, use `,` to separate multiple PDs.
    #[clap(long, default_value_t = String::new())]
    pub pd: String,
    /// Region ID to query encryption status.
    #[clap(long)]
    pub region_id: Option<u64>,
    /// Keyspace ID to query encryption status.
    #[clap(long)]
    pub keyspace_id: Option<u32>,
    /// Show all regions in the keyspace (only used with --keyspace-id) (may
    /// cost too much time).
    #[clap(long)]
    pub all: bool,
}

#[derive(Args)]
pub struct GenMetaArgs {
    #[clap(long, default_value = "")]
    pub config: PathBuf,
    /// PD endpoints, use `,` to separate multiple PDs
    #[clap(long, default_value_t = String::new())]
    pub pd: String,
    /// The keyspace ID to generate encryption meta for.
    #[clap(long)]
    keyspace_id: u32,
    /// Generation mode.
    #[clap(long, value_enum, default_value_t = GenMetaMode::RotateDataKey)]
    mode: GenMetaMode,
    /// Maximum age of data key in seconds before generating a new data key.
    /// Only valid for `rotate-data-key` mode.
    #[clap(long)]
    max_data_key_age: Option<u64>,
    /// CMEK ID. Required for `enable-cmek` mode.
    #[clap(long)]
    cmek_id: Option<String>,
    /// KMS vendor. Required for `enable-cmek` mode.
    #[clap(long)]
    vendor: Option<String>,
    /// KMS region. Optional for `enable-cmek` mode.
    #[clap(long)]
    region: Option<String>,
    /// KMS endpoint. Optional for `enable-cmek` mode.
    #[clap(long)]
    endpoint: Option<String>,
}

#[derive(Args)]
pub struct SyncMetaArgs {
    #[clap(long, default_value = "")]
    pub config: PathBuf,
    /// PD endpoints, use `,` to separate multiple PDs
    #[clap(long, default_value_t = String::new())]
    pub pd: String,
    /// The keyspace ID to sync encryption meta for.
    #[clap(long)]
    keyspace_id: u32,
    /// Verbose output.
    #[clap(long)]
    verbose: bool,
}

#[derive(Args)]
pub struct StatusArgs {
    #[clap(long, default_value = "")]
    pub config: PathBuf,
    /// PD endpoints, use `,` to separate multiple PDs
    #[clap(long, default_value_t = String::new())]
    pub pd: String,
    /// The keyspace ID to check status.
    #[clap(long)]
    keyspace_id: u32,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct PdEncryptionMetaFileIdState {
    current_file_id: u64,
    next_file_id: u64,
}

#[derive(Debug, Serialize, Deserialize)]
struct PdKeyspaceMeta {
    id: u32,
    name: String,
    #[serde(default)]
    config: HashMap<String, String>,
}

#[derive(Debug, Serialize)]
struct PdUpdateKeyspaceConfigRequest {
    config: HashMap<String, String>,
}

// CSE API types
#[derive(Debug, Serialize, Deserialize)]
struct EncryptionMetaGenRequest {
    keyspace_id: u32,
    region_id: u64,
    #[serde(flatten)]
    mode: EncryptionMetaGenMode,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "mode", rename_all = "snake_case")]
enum EncryptionMetaGenMode {
    RotateDataKey {
        #[serde(skip_serializing_if = "Option::is_none")]
        max_data_key_age: Option<u64>,
    },
    EnableCmek {
        cmek_id: String,
        vendor: String,
        #[serde(skip_serializing_if = "Option::is_none")]
        region: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        endpoint: Option<String>,
    },
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, ValueEnum)]
enum GenMetaMode {
    RotateDataKey,
    EnableCmek,
}

#[derive(Debug, Serialize, Deserialize)]
struct EncryptionMetaGenResponse {
    file_id: u64,
    data_key_id: u32,
    #[serde(skip_serializing_if = "Option::is_none")]
    new_data_key_generated: Option<bool>,
}

#[derive(Debug, Serialize, Deserialize)]
struct EncryptionMetaSyncLatestRequest {
    keyspace_id: u32,
    region_id: u64,
    current_file_id: u64,
    next_file_id: u64,
}

#[derive(Debug, Serialize, Deserialize)]
struct EncryptionMetaSyncLatestResponse {
    file_id: u64,
    data_key_id: u32,
    synced: bool,
}

fn execute_show_encryption(args: ShowEncryptionArgs) {
    let ctx = build_ctx(&args.config, &args.pd);
    let runtime = ctx.s3fs.get_runtime();

    match (args.region_id, args.keyspace_id) {
        (Some(region_id), _) => {
            show_region_encryption(&ctx, runtime, region_id, None);
        }
        (None, Some(keyspace_id)) => {
            if keyspace_id == 0 {
                print_error("SYSTEM keyspace (keyspace_id=0) does not support encryption.");
                std::process::exit(1);
            }
            if args.all {
                show_keyspace_all_regions_encryption(&ctx, runtime, keyspace_id);
            } else {
                show_keyspace_first_region_encryption(&ctx, runtime, keyspace_id);
            }
        }
        (None, None) => {
            print_error("Either --region-id or --keyspace-id must be specified.");
            std::process::exit(1);
        }
    }
}

fn show_region_encryption(
    ctx: &CtlContext,
    runtime: &tokio::runtime::Runtime,
    region_id: u64,
    expected_keyspace_id: Option<u32>,
) {
    let (region, leader) = match get_region_leader(ctx, runtime, region_id) {
        Some(result) => result,
        None => {
            print_error(&format!("Region {} not found or has no leader.", region_id));
            return;
        }
    };

    let store = match ctx.pd_client.get_store(leader.get_store_id()) {
        Ok(store) => store,
        Err(e) => {
            print_error(&format!(
                "Failed to get store {}: {}",
                leader.get_store_id(),
                e
            ));
            return;
        }
    };

    let encryption_meta = match runtime.block_on(fetch_encryption_meta(ctx, &store, region_id)) {
        Ok(meta) => meta,
        Err(e) => {
            print_error(&e);
            return;
        }
    };
    let keyspace_id = extract_keyspace_id(&region);

    // Validate keyspace_id if expected
    if let Some(expected_ks) = expected_keyspace_id {
        if keyspace_id != Some(expected_ks) {
            print_error(&format!("Keyspace {} not found.", expected_ks));
            return;
        }
    }

    print_json_format(region_id, keyspace_id, &leader, &store, encryption_meta);
}

fn show_keyspace_first_region_encryption(
    ctx: &CtlContext,
    runtime: &tokio::runtime::Runtime,
    keyspace_id: u32,
) {
    let ks_start_key = Key::from_raw(&ApiV2::get_keyspace_prefix_by_id(keyspace_id));
    let region = match ctx.pd_client.get_region(ks_start_key.as_encoded()) {
        Ok(region) => region,
        Err(e) => {
            print_error(&format!(
                "Failed to get region for keyspace {}: {}",
                keyspace_id, e
            ));
            return;
        }
    };

    // Validate that the region belongs to the requested keyspace
    let actual_keyspace_id = extract_keyspace_id(&region);
    if actual_keyspace_id != Some(keyspace_id) {
        print_error(&format!("Keyspace {} not found.", keyspace_id));
        return;
    }

    show_region_encryption(ctx, runtime, region.get_id(), Some(keyspace_id));
}

fn show_keyspace_all_regions_encryption(
    ctx: &CtlContext,
    runtime: &tokio::runtime::Runtime,
    keyspace_id: u32,
) {
    let ks_start_key = Key::from_raw(&ApiV2::get_keyspace_prefix_by_id(keyspace_id));
    let next_keyspace_id = match keyspace_id.checked_add(1) {
        Some(id) => id,
        None => {
            print_error(&format!(
                "Invalid keyspace_id {}, cannot compute end range",
                keyspace_id
            ));
            return;
        }
    };
    let ks_end_key = Key::from_raw(&ApiV2::get_keyspace_prefix_by_id(next_keyspace_id));
    let ks_end_encoded = ks_end_key.as_encoded().as_slice();

    let mut current_key = ks_start_key.as_encoded().clone();
    let mut region_count = 0;
    let mut results: Vec<serde_json::Value> = Vec::new();

    while current_key.as_slice() < ks_end_encoded {
        let region = match ctx.pd_client.get_region(&current_key) {
            Ok(region) => region,
            Err(e) => {
                print_error(&format!("Failed to get region: {}", e));
                break;
            }
        };

        // Validate that the region belongs to the requested keyspace
        let actual_keyspace_id = extract_keyspace_id(&region);
        if actual_keyspace_id != Some(keyspace_id) {
            break;
        }

        let region_id = region.get_id();
        let end_key = region.get_end_key().to_vec();

        if let Some(json) = get_region_encryption_json(ctx, runtime, region_id, Some(keyspace_id)) {
            results.push(json);
            region_count += 1;
        }

        if end_key.is_empty() || end_key.as_slice() >= ks_end_encoded {
            break;
        }
        current_key = end_key;
    }

    if region_count == 0 {
        print_error(&format!("Keyspace {} not found.", keyspace_id));
        return;
    }

    let output = serde_json::json!({
        "keyspace_id": keyspace_id,
        "total_regions": region_count,
        "regions": results,
    });
    println!("{}", serde_json::to_string_pretty(&output).unwrap());
}

fn get_region_encryption_json(
    ctx: &CtlContext,
    runtime: &tokio::runtime::Runtime,
    region_id: u64,
    expected_keyspace_id: Option<u32>,
) -> Option<serde_json::Value> {
    let (region, leader) = get_region_leader(ctx, runtime, region_id)?;

    let store = ctx.pd_client.get_store(leader.get_store_id()).ok()?;

    let encryption_meta = match runtime.block_on(fetch_encryption_meta(ctx, &store, region_id)) {
        Ok(meta) => meta,
        Err(e) => {
            eprintln!("Warning: {}", e);
            return None;
        }
    };
    let keyspace_id = extract_keyspace_id(&region);

    // Validate keyspace_id if expected
    if let Some(expected_ks) = expected_keyspace_id {
        if keyspace_id != Some(expected_ks) {
            eprintln!(
                "Warning: region {} does not belong to keyspace {}.",
                region_id, expected_ks
            );
            return None;
        }
    }

    Some(build_json_output(
        region_id,
        keyspace_id,
        &leader,
        &store,
        encryption_meta,
    ))
}

fn get_region_leader(
    ctx: &CtlContext,
    runtime: &tokio::runtime::Runtime,
    region_id: u64,
) -> Option<(Region, Peer)> {
    runtime
        .block_on(ctx.pd_client.get_region_leader_by_id(region_id))
        .ok()
        .flatten()
}

async fn fetch_encryption_meta(
    ctx: &CtlContext,
    store: &Store,
    region_id: u64,
) -> Result<Option<EncryptionMeta>, String> {
    let uri = build_uri(ctx, store, &format!("kvengine/meta/{}", region_id));
    let req = hyper::Request::get(uri)
        .body(Body::empty())
        .map_err(|e| format!("Failed to build request: {}", e))?;

    let resp = ctx.http_client.request(req).await.map_err(|e| {
        format!(
            "Failed to fetch encryption meta for region {}: {}",
            region_id, e
        )
    })?;

    let status = resp.status();
    let body = hyper::body::to_bytes(resp.into_body()).await.map_err(|e| {
        format!(
            "Failed to read response body for region {}: {}",
            region_id, e
        )
    })?;

    if !status.is_success() {
        return Err(format!(
            "Failed to fetch encryption meta for region {}: HTTP {}",
            region_id, status
        ));
    }

    if body.is_empty() {
        return Ok(None);
    }

    let mut changeset = kvenginepb::ChangeSet::default();
    if changeset.merge_from_bytes(&body).is_err() {
        return Err(format!(
            "Failed to parse ChangeSet for region {}",
            region_id
        ));
    }

    let snapshot = changeset.get_snapshot();
    let meta =
        get_shard_property(ENCRYPTION_META_KEY, snapshot.get_properties()).and_then(|bytes| {
            let mut meta = EncryptionMeta::default();
            meta.merge_from_bytes(&bytes).ok()?;
            Some(meta)
        });
    Ok(meta)
}

fn extract_keyspace_id(region: &Region) -> Option<u32> {
    let start_key = region.get_start_key();
    if start_key.len() >= 4 {
        let raw_key = Key::from_encoded_slice(start_key).into_raw().ok()?;
        if raw_key.len() >= 4 {
            return ApiV2::get_u32_keyspace_id_by_key(&raw_key);
        }
    }
    None
}

fn print_error(message: &str) {
    let error_json = serde_json::json!({
        "error": message
    });
    eprintln!("{}", serde_json::to_string_pretty(&error_json).unwrap());
}

fn print_json_format(
    region_id: u64,
    keyspace_id: Option<u32>,
    leader: &Peer,
    store: &Store,
    encryption_meta: Option<EncryptionMeta>,
) {
    let output = build_json_output(region_id, keyspace_id, leader, store, encryption_meta);
    println!("{}", serde_json::to_string_pretty(&output).unwrap());
}

fn build_json_output(
    region_id: u64,
    keyspace_id: Option<u32>,
    leader: &Peer,
    store: &Store,
    encryption_meta: Option<EncryptionMeta>,
) -> serde_json::Value {
    let mut output = serde_json::json!({
        "region_id": region_id,
        "leader_store_id": leader.get_store_id(),
        "leader_address": store.get_address(),
    });

    if let Some(ks_id) = keyspace_id {
        output["keyspace_id"] = serde_json::json!(ks_id);
    }

    match encryption_meta {
        Some(meta) => {
            output["encrypted"] = serde_json::json!(true);

            if meta.has_master_key() {
                let master_key = meta.get_master_key();
                output["master_key"] = serde_json::json!({
                    "vendor": master_key.get_vendor(),
                    "cmek_id": master_key.get_cmek_id(),
                    "region": master_key.get_region(),
                    "endpoint": master_key.get_endpoint(),
                });
            }

            if meta.has_current() {
                let current = meta.get_current();
                output["current_epoch"] = serde_json::json!({
                    "file_id": current.get_file_id(),
                    "data_key_id": current.get_data_key_id(),
                    "created_at": current.get_created_at(),
                });
            }

            let data_keys = meta.get_data_keys();
            output["data_keys"] = serde_json::json!({
                "count": data_keys.len(),
                "key_ids": data_keys.keys().copied().collect::<Vec<u32>>(),
            });

            let history = meta.get_history();
            if !history.is_empty() {
                let history_json: Vec<serde_json::Value> = history
                    .iter()
                    .map(|epoch| {
                        serde_json::json!({
                            "file_id": epoch.get_file_id(),
                            "data_key_id": epoch.get_data_key_id(),
                            "created_at": epoch.get_created_at(),
                        })
                    })
                    .collect();
                output["history"] = serde_json::json!(history_json);
            }
        }
        None => {
            output["encrypted"] = serde_json::json!(false);
        }
    }

    output
}

fn sync_meta_hint(keyspace_id: u32) -> String {
    format!(
        "cse-ctl encryption sync-meta --keyspace-id {} [--config ...] [--pd ...]",
        keyspace_id
    )
}

fn option_non_empty(name: &str, v: &Option<String>) -> Result<Option<String>, String> {
    match v {
        Some(s) => {
            let trimmed = s.trim();
            if trimmed.is_empty() {
                Err(format!("--{} must not be empty", name))
            } else {
                Ok(Some(trimmed.to_owned()))
            }
        }
        None => Ok(None),
    }
}

fn build_gen_meta_mode(args: &GenMetaArgs) -> Result<EncryptionMetaGenMode, String> {
    match args.mode {
        GenMetaMode::RotateDataKey => {
            let mut invalid_flags = Vec::new();
            if args.cmek_id.is_some() {
                invalid_flags.push("--cmek-id");
            }
            if args.vendor.is_some() {
                invalid_flags.push("--vendor");
            }
            if args.region.is_some() {
                invalid_flags.push("--region");
            }
            if args.endpoint.is_some() {
                invalid_flags.push("--endpoint");
            }
            if !invalid_flags.is_empty() {
                return Err(format!(
                    "{} can only be used with --mode enable-cmek",
                    invalid_flags.join(", ")
                ));
            }
            Ok(EncryptionMetaGenMode::RotateDataKey {
                max_data_key_age: args.max_data_key_age,
            })
        }
        GenMetaMode::EnableCmek => {
            if args.max_data_key_age.is_some() {
                return Err(
                    "--max-data-key-age can only be used with --mode rotate-data-key".to_owned(),
                );
            }

            let cmek_id = option_non_empty("cmek-id", &args.cmek_id)?
                .ok_or_else(|| "--cmek-id is required when --mode enable-cmek".to_owned())?;
            let vendor = option_non_empty("vendor", &args.vendor)?
                .ok_or_else(|| "--vendor is required when --mode enable-cmek".to_owned())?;
            let region = option_non_empty("region", &args.region)?;
            let endpoint = option_non_empty("endpoint", &args.endpoint)?;

            Ok(EncryptionMetaGenMode::EnableCmek {
                cmek_id,
                vendor,
                region,
                endpoint,
            })
        }
    }
}

fn gen_meta_mode_name(mode: &EncryptionMetaGenMode) -> &'static str {
    match mode {
        EncryptionMetaGenMode::RotateDataKey { .. } => "rotate_data_key",
        EncryptionMetaGenMode::EnableCmek { .. } => "enable_cmek",
    }
}

fn validate_ids(state: PdEncryptionMetaFileIdState) -> Result<PdEncryptionMetaFileIdState, String> {
    if state.next_file_id == 0 || state.next_file_id > state.current_file_id {
        return Ok(state);
    }
    Err(format!(
        "Invalid PD encryption meta file ID state: current_file_id={}, next_file_id={}. \
next_file_id must be 0 or greater than current_file_id",
        state.current_file_id, state.next_file_id
    ))
}

fn parse_keyspace_config_u64(
    config: &HashMap<String, String>,
    key: &str,
) -> Result<Option<u64>, String> {
    let Some(v) = config.get(key) else {
        return Ok(None);
    };
    let parsed = v.parse::<u64>().map_err(|e| {
        format!(
            "invalid {} in PD keyspace config: value={:?}, err={}",
            key, v, e
        )
    })?;
    Ok(Some(parsed))
}

fn parse_ids(meta: &PdKeyspaceMeta) -> Result<PdEncryptionMetaFileIdState, String> {
    if let Some(invalid_key) = meta.config.keys().find(|k| {
        k.starts_with("encryption_meta_")
            && *k != KEYSPACE_CONFIG_ENCRYPTION_META_CURRENT_FILE_ID
            && *k != KEYSPACE_CONFIG_ENCRYPTION_META_NEXT_FILE_ID
    }) {
        return Err(format!(
            "invalid legacy key in PD keyspace config: {}",
            invalid_key
        ));
    }

    let current_from_new = parse_keyspace_config_u64(
        &meta.config,
        KEYSPACE_CONFIG_ENCRYPTION_META_CURRENT_FILE_ID,
    )?;
    let current_file_id = current_from_new.unwrap_or(0);
    let next_file_id =
        parse_keyspace_config_u64(&meta.config, KEYSPACE_CONFIG_ENCRYPTION_META_NEXT_FILE_ID)?
            .unwrap_or(0);
    validate_ids(PdEncryptionMetaFileIdState {
        current_file_id,
        next_file_id,
    })
}

fn build_ids_config(state: PdEncryptionMetaFileIdState) -> HashMap<String, String> {
    let mut config = HashMap::new();
    config.insert(
        KEYSPACE_CONFIG_ENCRYPTION_META_CURRENT_FILE_ID.to_string(),
        state.current_file_id.to_string(),
    );
    config.insert(
        KEYSPACE_CONFIG_ENCRYPTION_META_NEXT_FILE_ID.to_string(),
        state.next_file_id.to_string(),
    );
    config
}

fn region_current_id(
    region_id: u64,
    meta: Option<EncryptionMeta>,
    keyspace_id: u32,
) -> Result<u64, String> {
    let Some(meta) = meta else {
        // Missing meta is treated as file_id=0 to support first-time enable-cmek.
        return Ok(0);
    };

    if !meta.has_current() {
        return Err(format!(
            "Region {} encryption meta missing current epoch\nPlease run: {}",
            region_id,
            sync_meta_hint(keyspace_id)
        ));
    }
    let file_id = meta.get_current().get_file_id();
    if file_id == 0 {
        return Err(format!(
            "Region {} encryption meta current.file_id is 0\nPlease run: {}",
            region_id,
            sync_meta_hint(keyspace_id)
        ));
    }
    Ok(file_id)
}

fn ensure_non_system_keyspace(keyspace_id: u32) {
    if keyspace_id == 0 {
        eprintln!("SYSTEM keyspace (keyspace_id=0) does not support encryption.");
        std::process::exit(1);
    }
}

fn get_keyspace_range(keyspace_id: u32) -> Result<(Key, Key), String> {
    let start_key = Key::from_raw(&ApiV2::get_keyspace_prefix_by_id(keyspace_id));
    let next_keyspace_id = keyspace_id.checked_add(1).ok_or_else(|| {
        format!(
            "Invalid keyspace_id {}, cannot compute end range",
            keyspace_id
        )
    })?;
    let end_key = Key::from_raw(&ApiV2::get_keyspace_prefix_by_id(next_keyspace_id));
    Ok((start_key, end_key))
}

fn get_first_region_and_leader_store(
    ctx: &CtlContext,
    runtime: &tokio::runtime::Runtime,
    start_key: &Key,
) -> Result<(u64, metapb::Store), String> {
    let first_region_info = ctx
        .pd_client
        .get_region_info(start_key.as_encoded())
        .map_err(|e| format!("Failed to get first region: {}", e))?;

    let first_leader = first_region_info
        .leader
        .as_ref()
        .ok_or_else(|| "No leader found for first region".to_owned())?;

    let leader_store = runtime
        .block_on(ctx.pd_client.get_store_async(first_leader.get_store_id()))
        .map_err(|e| format!("Failed to get leader store: {}", e))?;
    Ok((first_region_info.region.get_id(), leader_store))
}

async fn sync_keyspace_regions(
    ctx: &CtlContext,
    keyspace_id: u32,
    ks_start_key: &Key,
    ks_end_key: &Key,
    pd_current_file_id: u64,
    pd_next_file_id: u64,
    verbose: bool,
) -> (u64, u64) {
    let mut current_key = ks_start_key.as_encoded().to_vec();
    let ks_end_encoded = ks_end_key.as_encoded().to_vec();
    let mut total_success: u64 = 0;
    let mut total_errors: u64 = 0;

    while current_key.as_slice() < ks_end_encoded.as_slice() {
        let region_info = match ctx.pd_client.get_region_info_async(&current_key).await {
            Ok(info) => info,
            Err(e) => {
                eprintln!("Failed to get region: {}", e);
                total_errors += 1;
                break;
            }
        };

        let region_id = region_info.region.get_id();
        let region_end = region_info.region.get_end_key().to_vec();
        let at_keyspace_end =
            !region_end.is_empty() && region_end.as_slice() >= ks_end_encoded.as_slice();

        // Try to sync this region; skip on leader/store lookup failures.
        let leader = match &region_info.leader {
            Some(l) => Some(l.clone()),
            None => {
                eprintln!("No leader for region {}", region_id);
                total_errors += 1;
                None
            }
        };

        if let Some(leader) = leader {
            match ctx.pd_client.get_store_async(leader.get_store_id()).await {
                Ok(store) => {
                    let region_current_file_id =
                        match fetch_encryption_meta(ctx, &store, region_id).await {
                            Ok(meta) => match region_current_id(region_id, meta, keyspace_id) {
                                Ok(id) => Some(id),
                                Err(e) => {
                                    eprintln!("{}", e);
                                    total_errors += 1;
                                    None
                                }
                            },
                            Err(e) => {
                                eprintln!(
                                    "Failed to read current encryption meta for region {}: {}",
                                    region_id, e
                                );
                                total_errors += 1;
                                None
                            }
                        };

                    if let Some(region_current_file_id) = region_current_file_id {
                        if region_current_file_id == pd_next_file_id {
                            if verbose {
                                println!(
                                    "Region {} already synced: current.file_id={}",
                                    region_id, region_current_file_id
                                );
                            }
                            total_success += 1;
                        } else if region_current_file_id < pd_next_file_id
                            && region_current_file_id == pd_current_file_id
                        {
                            let result = sync_region_encryption_meta(
                                ctx,
                                &store,
                                keyspace_id,
                                region_id,
                                pd_current_file_id,
                                pd_next_file_id,
                            )
                            .await;
                            match result {
                                Ok(resp) => {
                                    if resp.file_id != pd_next_file_id {
                                        eprintln!(
                                            "Failed to sync region {}: unexpected response file_id {}, expected {}",
                                            region_id, resp.file_id, pd_next_file_id
                                        );
                                        total_errors += 1;
                                    } else {
                                        if verbose || resp.synced {
                                            println!(
                                                "Region {} synced: file_id={}, synced={}",
                                                region_id, resp.file_id, resp.synced
                                            );
                                        }
                                        total_success += 1;
                                    }
                                }
                                Err(e) => {
                                    eprintln!("Failed to sync region {}: {}", region_id, e);
                                    total_errors += 1;
                                }
                            }
                        } else {
                            eprintln!(
                                "Region {} has incompatible file_id state: region_current_file_id={}, pd_current_file_id={}, pd_next_file_id={}",
                                region_id,
                                region_current_file_id,
                                pd_current_file_id,
                                pd_next_file_id
                            );
                            total_errors += 1;
                        }
                    }
                }
                Err(e) => {
                    eprintln!("Failed to get store for region {}: {}", region_id, e);
                    total_errors += 1;
                }
            }
        }

        // Advance to next region or stop scanning.
        if at_keyspace_end || region_end.is_empty() {
            break;
        }
        if region_end == current_key {
            eprintln!(
                "Region {} end key does not advance scan progress, stop syncing to avoid infinite loop",
                region_id
            );
            total_errors += 1;
            break;
        }
        current_key = region_end;
    }

    (total_success, total_errors)
}

fn execute_status(args: StatusArgs) {
    ensure_non_system_keyspace(args.keyspace_id);

    let ctx = build_ctx(&args.config, &args.pd);
    let runtime = ctx.s3fs.get_runtime();

    let meta = match runtime.block_on(pd_get_keyspace_meta_by_id(&ctx, args.keyspace_id)) {
        Ok(meta) => meta,
        Err(e) => {
            eprintln!(
                "Failed to load keyspace {} from PD: {}",
                args.keyspace_id, e
            );
            std::process::exit(1);
        }
    };

    println!("Keyspace ID: {}", meta.id);
    println!("Keyspace Name: {}", meta.name);

    let encryption_cfg = meta
        .config
        .get(KEYSPACE_CONFIG_ENCRYPTION)
        .and_then(|s| serde_json::from_str::<KeyspaceEncryptionConfig>(s).ok());

    println!(
        "Encryption Enabled: {}",
        encryption_cfg.as_ref().map_or(false, |c| c.enabled)
    );

    let file_id_state = match parse_ids(&meta) {
        Ok(state) => state,
        Err(e) => {
            eprintln!(
                "Invalid encryption meta file id state in PD keyspace config: {}",
                e
            );
            std::process::exit(1);
        }
    };

    if file_id_state.current_file_id == 0 {
        println!("Encryption Meta File ID: (not set)");
    } else {
        println!("Encryption Meta File ID: {}", file_id_state.current_file_id);
    }
    if file_id_state.next_file_id == 0 {
        println!("Encryption Meta Next File ID: (not set)");
    } else {
        println!(
            "Encryption Meta Next File ID: {}",
            file_id_state.next_file_id
        );
    }

    if let Some(cfg) = &encryption_cfg {
        println!("CMEK ID: {}", cfg.cmek_id.as_deref().unwrap_or("(not set)"));
        println!(
            "KMS Vendor: {}",
            cfg.vendor.as_deref().unwrap_or("(not set)")
        );
        println!(
            "KMS Region: {}",
            cfg.region.as_deref().unwrap_or("(not set)")
        );
        println!(
            "KMS Endpoint: {}",
            cfg.endpoint.as_deref().unwrap_or("(not set)")
        );
    }
}

fn execute_gen_meta(args: GenMetaArgs) {
    ensure_non_system_keyspace(args.keyspace_id);

    let ctx = build_ctx(&args.config, &args.pd);
    let runtime = ctx.s3fs.get_runtime();

    let keyspace_id = args.keyspace_id;
    let mode = match build_gen_meta_mode(&args) {
        Ok(mode) => mode,
        Err(e) => {
            eprintln!("Invalid gen-meta arguments: {}", e);
            std::process::exit(1);
        }
    };
    let (ks_start_key, _) = match get_keyspace_range(keyspace_id) {
        Ok(range) => range,
        Err(e) => {
            eprintln!("{}", e);
            std::process::exit(1);
        }
    };
    let pd_file_id_state = match runtime.block_on(pd_get_ids(&ctx, keyspace_id)) {
        Ok(state) => state,
        Err(e) => {
            eprintln!("Failed to check PD keyspace config: {}", e);
            std::process::exit(1);
        }
    };
    if pd_file_id_state.next_file_id != 0 {
        eprintln!(
            "Precheck failed: keyspace {} already has a pending rotation: current_file_id={}, next_file_id={}\nPlease run: {}",
            keyspace_id,
            pd_file_id_state.current_file_id,
            pd_file_id_state.next_file_id,
            sync_meta_hint(keyspace_id)
        );
        std::process::exit(1);
    }

    if let EncryptionMetaGenMode::RotateDataKey { .. } = &mode {
        if pd_file_id_state.current_file_id == 0 {
            eprintln!(
                "Precheck failed: keyspace {} has no current encryption meta (PD current_file_id=0). \
Use --mode enable-cmek first.",
                keyspace_id
            );
            std::process::exit(1);
        }
    }

    let (first_region_id, leader_store) =
        match get_first_region_and_leader_store(&ctx, runtime, &ks_start_key) {
            Ok(result) => result,
            Err(e) => {
                eprintln!("{}", e);
                std::process::exit(1);
            }
        };

    let enable_cmek_params = match &mode {
        EncryptionMetaGenMode::EnableCmek {
            cmek_id,
            vendor,
            region,
            endpoint,
        } => Some((
            cmek_id.clone(),
            vendor.clone(),
            region.clone(),
            endpoint.clone(),
        )),
        _ => None,
    };

    let mode_name = gen_meta_mode_name(&mode);
    println!("Generating new encryption meta with mode={}...", mode_name);
    let gen_resp = runtime.block_on(generate_encryption_meta(
        &ctx,
        &leader_store,
        keyspace_id,
        first_region_id,
        mode,
    ));
    let gen_resp = match gen_resp {
        Ok(resp) => resp,
        Err(e) => {
            eprintln!(
                "Failed to generate encryption meta with mode={}: {}",
                mode_name, e
            );
            std::process::exit(1);
        }
    };

    if gen_resp.file_id == 0 {
        eprintln!("Invalid generated file_id=0");
        std::process::exit(1);
    }

    println!(
        "Generated encryption meta: file_id={}, data_key_id={}",
        gen_resp.file_id, gen_resp.data_key_id
    );

    if gen_resp.new_data_key_generated == Some(false) {
        if gen_resp.file_id != pd_file_id_state.current_file_id {
            eprintln!(
                "Unexpected generated file_id={} when rotation is skipped; expected current_file_id={}",
                gen_resp.file_id, pd_file_id_state.current_file_id
            );
            std::process::exit(1);
        }
        println!(
            "No new data key generated. Data key is still fresh (file_id: {})",
            gen_resp.file_id
        );
        return;
    }

    if gen_resp.file_id <= pd_file_id_state.current_file_id {
        eprintln!(
            "Invalid generated file_id={}: must be greater than PD current_file_id={}",
            gen_resp.file_id, pd_file_id_state.current_file_id
        );
        std::process::exit(1);
    }

    let new_pd_file_id_state = PdEncryptionMetaFileIdState {
        current_file_id: pd_file_id_state.current_file_id,
        next_file_id: gen_resp.file_id,
    };

    let mut extra_config = HashMap::new();
    if let Some((cmek_id, vendor, region, endpoint)) = &enable_cmek_params {
        let encryption_json = match build_encryption_config_value(
            cmek_id,
            vendor,
            region.as_deref(),
            endpoint.as_deref(),
        ) {
            Ok(json) => json,
            Err(e) => {
                eprintln!("Failed to build encryption config: {}", e);
                std::process::exit(1);
            }
        };
        extra_config.insert(KEYSPACE_CONFIG_ENCRYPTION.to_string(), encryption_json);
    }

    println!(
        "Updating PD keyspace config: current_file_id={}, next_file_id={}{}",
        new_pd_file_id_state.current_file_id,
        new_pd_file_id_state.next_file_id,
        if enable_cmek_params.is_some() {
            format!(", {}=enabled", KEYSPACE_CONFIG_ENCRYPTION)
        } else {
            String::new()
        }
    );
    let updated_state = match runtime.block_on(pd_update_ids(
        &ctx,
        keyspace_id,
        pd_file_id_state,
        new_pd_file_id_state,
        extra_config,
    )) {
        Ok(state) => state,
        Err(e) => {
            eprintln!("Failed to update PD keyspace config: {}", e);
            std::process::exit(1);
        }
    };
    println!(
        "Updated PD keyspace config: current_file_id={}, next_file_id={}",
        updated_state.current_file_id, updated_state.next_file_id
    );
    if let Some((cmek_id, ..)) = &enable_cmek_params {
        println!(
            "Updated PD keyspace encryption config: enabled=true, cmek_id={}",
            cmek_id
        );
    }
}

fn execute_sync_meta(args: SyncMetaArgs) {
    ensure_non_system_keyspace(args.keyspace_id);

    let ctx = build_ctx(&args.config, &args.pd);
    let runtime = ctx.s3fs.get_runtime();

    let keyspace_id = args.keyspace_id;
    let verbose = args.verbose;
    let (ks_start_key, ks_end_key) = match get_keyspace_range(keyspace_id) {
        Ok(range) => range,
        Err(e) => {
            eprintln!("{}", e);
            std::process::exit(1);
        }
    };

    if verbose {
        println!(
            "Keyspace range: {:?} - {:?}",
            ks_start_key.as_encoded(),
            ks_end_key.as_encoded()
        );
    }

    let pd_file_id_state = match runtime.block_on(pd_get_ids(&ctx, keyspace_id)) {
        Ok(state) => state,
        Err(e) => {
            eprintln!("Failed to load encryption meta file IDs from PD: {}", e);
            std::process::exit(1);
        }
    };
    if pd_file_id_state.next_file_id == 0 {
        println!(
            "No pending encryption meta rotation for keyspace {} (next_file_id is not set).",
            keyspace_id
        );
        return;
    }

    println!(
        "Syncing all regions from current_file_id={} to next_file_id={} in sequential mode...",
        pd_file_id_state.current_file_id, pd_file_id_state.next_file_id
    );
    let (total_success, total_errors) = runtime.block_on(sync_keyspace_regions(
        &ctx,
        keyspace_id,
        &ks_start_key,
        &ks_end_key,
        pd_file_id_state.current_file_id,
        pd_file_id_state.next_file_id,
        verbose,
    ));
    println!(
        "Sync completed: {} succeeded, {} failed",
        total_success, total_errors
    );

    if total_errors > 0 {
        eprintln!("Some regions failed to sync");
        std::process::exit(1);
    }

    let finalized_state = PdEncryptionMetaFileIdState {
        current_file_id: pd_file_id_state.next_file_id,
        next_file_id: 0,
    };
    let updated_state = match runtime.block_on(pd_update_ids(
        &ctx,
        keyspace_id,
        pd_file_id_state,
        finalized_state,
        HashMap::new(),
    )) {
        Ok(state) => state,
        Err(e) => {
            eprintln!("Failed to finalize PD keyspace file ID state: {}", e);
            std::process::exit(1);
        }
    };
    println!(
        "Sync completed successfully. keyspace_id={}, current_file_id={}, next_file_id={}",
        keyspace_id, updated_state.current_file_id, updated_state.next_file_id
    );
}

async fn generate_encryption_meta(
    ctx: &CtlContext,
    store: &metapb::Store,
    keyspace_id: u32,
    region_id: u64,
    mode: EncryptionMetaGenMode,
) -> Result<EncryptionMetaGenResponse, String> {
    let mode_name = gen_meta_mode_name(&mode);
    let uri = ctx
        .security_mgr
        .build_uri(format!(
            "{}/encryption/gen-meta",
            store.get_status_address()
        ))
        .map_err(|e| format!("Failed to build URI: {}", e))?;

    let req_body = EncryptionMetaGenRequest {
        keyspace_id,
        region_id,
        mode,
    };
    let body_bytes =
        serde_json::to_vec(&req_body).map_err(|e| format!("Serialize failed: {}", e))?;

    let req = hyper::Request::post(uri)
        .body(Body::from(body_bytes))
        .map_err(|e| format!("Failed to build request: {}", e))?;

    let resp = ctx
        .http_client
        .request(req)
        .await
        .map_err(|e| format!("Request failed: {}", e))?;

    let status = resp.status();
    let body = hyper::body::to_bytes(resp.into_body())
        .await
        .map_err(|e| format!("Failed to read response: {}", e))?;

    if !status.is_success() {
        return Err(format!(
            "encryption/gen-meta failed for mode {}: {}",
            mode_name,
            String::from_utf8_lossy(&body)
        ));
    }

    serde_json::from_slice(&body).map_err(|e| format!("Failed to parse response: {}", e))
}

async fn sync_region_encryption_meta(
    ctx: &CtlContext,
    store: &metapb::Store,
    keyspace_id: u32,
    region_id: u64,
    current_file_id: u64,
    next_file_id: u64,
) -> Result<EncryptionMetaSyncLatestResponse, String> {
    let req_body = EncryptionMetaSyncLatestRequest {
        keyspace_id,
        region_id,
        current_file_id,
        next_file_id,
    };
    let body_bytes =
        serde_json::to_vec(&req_body).map_err(|e| format!("Serialize failed: {}", e))?;

    const MAX_ATTEMPTS: usize = 3;
    let mut store = store.clone();

    for attempt in 0..MAX_ATTEMPTS {
        let uri = ctx
            .security_mgr
            .build_uri(format!(
                "{}/encryption/sync-latest",
                store.get_status_address()
            ))
            .map_err(|e| format!("Failed to build URI: {}", e))?;

        let req = hyper::Request::post(uri)
            .body(Body::from(body_bytes.clone()))
            .map_err(|e| format!("Failed to build request: {}", e))?;

        let resp = ctx
            .http_client
            .request(req)
            .await
            .map_err(|e| format!("Request failed: {}", e))?;

        let status = resp.status();
        let body = hyper::body::to_bytes(resp.into_body())
            .await
            .map_err(|e| format!("Failed to read response: {}", e))?;

        if status.is_success() {
            return serde_json::from_slice(&body)
                .map_err(|e| format!("Failed to parse response: {}", e));
        }

        // Retry on conflicts / not found, which are commonly caused by leader changes.
        if (status == StatusCode::CONFLICT || status == StatusCode::NOT_FOUND)
            && attempt + 1 < MAX_ATTEMPTS
        {
            let leader = ctx
                .pd_client
                .get_region_leader_by_id(region_id)
                .await
                .map_err(|e| format!("Failed to get region leader: {}", e))?;
            let (_, leader_peer) =
                leader.ok_or_else(|| format!("Region {} not found in PD", region_id))?;

            store = ctx
                .pd_client
                .get_store_async(leader_peer.get_store_id())
                .await
                .map_err(|e| format!("Failed to get store: {}", e))?;

            continue;
        }

        if status == StatusCode::CONFLICT {
            return Err(format!(
                "Conflict (leader may have changed): {}",
                String::from_utf8_lossy(&body)
            ));
        }

        return Err(format!(
            "encryption/sync-latest failed ({}): {}",
            status,
            String::from_utf8_lossy(&body)
        ));
    }

    Err("unreachable".to_owned())
}

async fn pd_get_keyspace_meta_by_id(
    ctx: &CtlContext,
    keyspace_id: u32,
) -> Result<PdKeyspaceMeta, String> {
    let pd_addr = ctx
        .pd_client
        .get_leader()
        .get_client_urls()
        .first()
        .cloned()
        .ok_or("No PD leader")?;

    let uri: Uri = format!("{}/pd/api/v2/keyspaces/id/{}", pd_addr, keyspace_id)
        .parse()
        .map_err(|e| format!("Invalid URI: {}", e))?;

    let req = hyper::Request::get(uri)
        .body(Body::empty())
        .map_err(|e| format!("Failed to build request: {}", e))?;

    let resp = ctx
        .http_client
        .request(req)
        .await
        .map_err(|e| format!("Request failed: {}", e))?;

    let status = resp.status();
    let body = hyper::body::to_bytes(resp.into_body())
        .await
        .map_err(|e| format!("Failed to read response body: {}", e))?;

    if !status.is_success() {
        return Err(format!(
            "PD load keyspace failed ({}): {}",
            status,
            String::from_utf8_lossy(&body)
        ));
    }

    serde_json::from_slice(&body).map_err(|e| format!("Failed to parse PD response: {}", e))
}

async fn pd_get_ids(
    ctx: &CtlContext,
    keyspace_id: u32,
) -> Result<PdEncryptionMetaFileIdState, String> {
    let meta = pd_get_keyspace_meta_by_id(ctx, keyspace_id).await?;
    parse_ids(&meta)
}

async fn pd_update_ids(
    ctx: &CtlContext,
    keyspace_id: u32,
    expected: PdEncryptionMetaFileIdState,
    target: PdEncryptionMetaFileIdState,
    extra_config: HashMap<String, String>,
) -> Result<PdEncryptionMetaFileIdState, String> {
    let expected = validate_ids(expected)?;
    let target = validate_ids(target)?;

    let current = pd_get_ids(ctx, keyspace_id).await?;
    if current != expected {
        return Err(format!(
            "PD encryption meta file ID state changed concurrently: expected current_file_id={}, next_file_id={}, actual current_file_id={}, next_file_id={}",
            expected.current_file_id,
            expected.next_file_id,
            current.current_file_id,
            current.next_file_id
        ));
    }

    let mut config = build_ids_config(target);
    config.extend(extra_config);
    pd_update_keyspace_config(ctx, keyspace_id, config).await?;

    let updated = pd_get_ids(ctx, keyspace_id).await?;
    if updated != target {
        return Err(format!(
            "PD encryption meta file ID state verification failed after update: expected current_file_id={}, next_file_id={}, actual current_file_id={}, next_file_id={}",
            target.current_file_id,
            target.next_file_id,
            updated.current_file_id,
            updated.next_file_id
        ));
    }
    Ok(updated)
}

async fn pd_update_keyspace_config(
    ctx: &CtlContext,
    keyspace_id: u32,
    config: HashMap<String, String>,
) -> Result<(), String> {
    let pd_addr = ctx
        .pd_client
        .get_leader()
        .get_client_urls()
        .first()
        .cloned()
        .ok_or("No PD leader")?;

    let meta = pd_get_keyspace_meta_by_id(ctx, keyspace_id).await?;
    if meta.name.is_empty() {
        return Err("PD keyspace name is empty".to_string());
    }

    let uri: Uri = format!("{}/pd/api/v2/keyspaces/{}/config", pd_addr, meta.name)
        .parse()
        .map_err(|e| format!("Invalid URI: {}", e))?;

    let req_body = PdUpdateKeyspaceConfigRequest { config };
    let body_bytes =
        serde_json::to_vec(&req_body).map_err(|e| format!("Serialize failed: {}", e))?;

    let req = hyper::Request::builder()
        .method(Method::PATCH)
        .uri(uri)
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(body_bytes))
        .map_err(|e| format!("Failed to build request: {}", e))?;

    let resp = ctx
        .http_client
        .request(req)
        .await
        .map_err(|e| format!("Request failed: {}", e))?;

    let status = resp.status();
    let body = hyper::body::to_bytes(resp.into_body())
        .await
        .map_err(|e| format!("Failed to read response body: {}", e))?;

    if !status.is_success() {
        return Err(format!(
            "PD update keyspace config failed ({}): {}",
            status,
            String::from_utf8_lossy(&body)
        ));
    }

    Ok(())
}

fn build_encryption_config_value(
    cmek_id: &str,
    vendor: &str,
    region: Option<&str>,
    endpoint: Option<&str>,
) -> Result<String, String> {
    let encryption_cfg = KeyspaceEncryptionConfig {
        enabled: true,
        cmek_id: Some(cmek_id.to_owned()),
        vendor: Some(vendor.to_owned()),
        region: region.map(|s| s.to_owned()),
        endpoint: endpoint.map(|s| s.to_owned()),
    };
    serde_json::to_string(&encryption_cfg).map_err(|e| format!("Serialize failed: {}", e))
}

#[cfg(test)]
mod tests {
    use clap::Parser;

    use super::*;

    #[derive(Parser)]
    struct TestGenMetaCli {
        #[clap(flatten)]
        args: GenMetaArgs,
    }

    fn base_gen_meta_args() -> GenMetaArgs {
        GenMetaArgs {
            config: PathBuf::new(),
            pd: String::new(),
            keyspace_id: 1,
            mode: GenMetaMode::RotateDataKey,
            max_data_key_age: None,
            cmek_id: None,
            vendor: None,
            region: None,
            endpoint: None,
        }
    }

    #[test]
    fn test_gen_meta_cli_mode_default_is_rotate_data_key() {
        let parsed = TestGenMetaCli::parse_from(["test", "--keyspace-id", "42"]);
        assert_eq!(parsed.args.mode, GenMetaMode::RotateDataKey);

        match build_gen_meta_mode(&parsed.args).unwrap() {
            EncryptionMetaGenMode::RotateDataKey { max_data_key_age } => {
                assert!(max_data_key_age.is_none());
            }
            EncryptionMetaGenMode::EnableCmek { .. } => panic!("unexpected enable-cmek mode"),
        }
    }

    #[test]
    fn test_build_gen_meta_mode_validation() {
        let mut args = base_gen_meta_args();
        args.cmek_id = Some("key-a".to_string());
        args.vendor = Some("aws".to_string());
        let err = build_gen_meta_mode(&args).unwrap_err();
        assert!(err.contains("--cmek-id"));
        assert!(err.contains("--vendor"));

        args = base_gen_meta_args();
        args.mode = GenMetaMode::EnableCmek;
        let missing_cmek_id = build_gen_meta_mode(&args).unwrap_err();
        assert!(missing_cmek_id.contains("--cmek-id is required"));

        args.cmek_id = Some("k".to_owned());
        let missing_vendor = build_gen_meta_mode(&args).unwrap_err();
        assert!(missing_vendor.contains("--vendor is required"));

        args.vendor = Some("aws".to_owned());
        args.max_data_key_age = Some(10);
        let max_age_err = build_gen_meta_mode(&args).unwrap_err();
        assert!(max_age_err.contains("--max-data-key-age"));
    }

    #[test]
    fn test_build_gen_meta_mode_enable_success() {
        let mut args = base_gen_meta_args();
        args.mode = GenMetaMode::EnableCmek;
        args.cmek_id = Some("k".to_owned());
        args.vendor = Some("aws".to_owned());
        args.region = Some("us-west-2".to_owned());
        args.endpoint = Some("https://kms.example".to_owned());

        match build_gen_meta_mode(&args).unwrap() {
            EncryptionMetaGenMode::EnableCmek {
                cmek_id,
                vendor,
                region,
                endpoint,
            } => {
                assert_eq!(cmek_id, "k");
                assert_eq!(vendor, "aws");
                assert_eq!(region.as_deref(), Some("us-west-2"));
                assert_eq!(endpoint.as_deref(), Some("https://kms.example"));
            }
            EncryptionMetaGenMode::RotateDataKey { .. } => panic!("unexpected rotate mode"),
        }
    }

    #[test]
    fn test_encryption_config_request_body_format() {
        let encryption_cfg = KeyspaceEncryptionConfig {
            enabled: true,
            cmek_id: Some("arn:aws:kms:us-west-2:123456:key/abc-def".to_owned()),
            vendor: Some("aws".to_owned()),
            region: Some("us-west-2".to_owned()),
            endpoint: None,
        };
        let encryption_json = serde_json::to_string(&encryption_cfg).unwrap();

        let mut config = HashMap::new();
        config.insert(
            KEYSPACE_CONFIG_ENCRYPTION.to_string(),
            encryption_json.clone(),
        );
        let req_body = PdUpdateKeyspaceConfigRequest { config };
        let body_bytes = serde_json::to_vec(&req_body).unwrap();

        // Verify the outer structure
        let outer: serde_json::Value = serde_json::from_slice(&body_bytes).unwrap();
        let config_obj = outer.get("config").unwrap().as_object().unwrap();
        let encryption_str = config_obj.get("encryption").unwrap().as_str().unwrap();

        // Verify the encryption JSON value can be deserialized back
        let parsed: KeyspaceEncryptionConfig = serde_json::from_str(encryption_str).unwrap();
        assert!(parsed.enabled);
        assert_eq!(
            parsed.cmek_id.as_deref(),
            Some("arn:aws:kms:us-west-2:123456:key/abc-def")
        );
        assert_eq!(parsed.vendor.as_deref(), Some("aws"));
        assert_eq!(parsed.region.as_deref(), Some("us-west-2"));
        assert_eq!(parsed.endpoint, None);
    }
}
