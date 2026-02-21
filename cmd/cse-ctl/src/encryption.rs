// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::path::{Path, PathBuf};

use api_version::ApiV2;
use chrono::{DateTime, NaiveDateTime, Utc};
use clap::{Args, Subcommand, ValueEnum};
use encryption_conf_change::{
    EncryptionConfChangeManager, EncryptionMetaGenMode, GenMetaRequest, OwnerCheckMode,
    StartRolloutJobRequest,
};
use hyper::Body;
use kvengine::{dfs::Dfs, get_shard_property, ENCRYPTION_META_KEY};
use kvenginepb::EncryptionMeta;
use kvproto::metapb::{Peer, Region, Store};
use pd_client::PdClient;
use protobuf::Message;
use txn_types::Key;

use crate::{
    common::{CommonConfig, CtlContext},
    http::build_uri,
};

const DEFAULT_PD_ENDPOINT: &str = "http://127.0.0.1:2379";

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
    /// Execution mode. `local` runs the job inside cse-ctl; `remote` calls the
    /// owner TiKV status server `/encryption/start_rollout_job` to start the
    /// rollout job.
    #[clap(long, value_enum, default_value_t = SyncMetaMode::Local)]
    mode: SyncMetaMode,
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

#[derive(Clone, Copy, Debug, Eq, PartialEq, ValueEnum)]
enum GenMetaMode {
    RotateDataKey,
    EnableCmek,
    ChangeCmek,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, ValueEnum)]
enum SyncMetaMode {
    Local,
    Remote,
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
                let created_at = current.get_created_at();
                output["current_epoch"] = serde_json::json!({
                    "file_id": current.get_file_id(),
                    "data_key_id": current.get_data_key_id(),
                    "created_at": created_at,
                    "created_at_rfc3339": unix_secs_to_rfc3339(created_at),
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
                        let created_at = epoch.get_created_at();
                        serde_json::json!({
                            "file_id": epoch.get_file_id(),
                            "data_key_id": epoch.get_data_key_id(),
                            "created_at": created_at,
                            "created_at_rfc3339": unix_secs_to_rfc3339(created_at),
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

fn unix_secs_to_rfc3339(unix_secs: u64) -> Option<String> {
    if unix_secs == 0 {
        return None;
    }
    let unix_secs: i64 = unix_secs.try_into().ok()?;
    let dt = NaiveDateTime::from_timestamp_opt(unix_secs, 0)?;
    Some(DateTime::<Utc>::from_utc(dt, Utc).to_rfc3339())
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
                    "{} can only be used with --mode enable-cmek or change-cmek",
                    invalid_flags.join(", ")
                ));
            }
            Ok(EncryptionMetaGenMode::RotateDataKey {
                max_data_key_age: args.max_data_key_age,
            })
        }
        GenMetaMode::EnableCmek | GenMetaMode::ChangeCmek => {
            if args.max_data_key_age.is_some() {
                return Err(
                    "--max-data-key-age can only be used with --mode rotate-data-key".to_owned(),
                );
            }

            let cmek_id = option_non_empty("cmek-id", &args.cmek_id)?
                .ok_or_else(|| "--cmek-id is required for this mode".to_owned())?;
            let vendor = option_non_empty("vendor", &args.vendor)?
                .ok_or_else(|| "--vendor is required for this mode".to_owned())?;
            let region = option_non_empty("region", &args.region)?;
            let endpoint = option_non_empty("endpoint", &args.endpoint)?;

            match args.mode {
                GenMetaMode::EnableCmek => Ok(EncryptionMetaGenMode::EnableCmek {
                    cmek_id,
                    vendor,
                    region,
                    endpoint,
                }),
                GenMetaMode::ChangeCmek => Ok(EncryptionMetaGenMode::ChangeCmek {
                    cmek_id,
                    vendor,
                    region,
                    endpoint,
                }),
                GenMetaMode::RotateDataKey => unreachable!("rotate-data-key handled above"),
            }
        }
    }
}

fn gen_meta_mode_name(mode: &EncryptionMetaGenMode) -> &'static str {
    match mode {
        EncryptionMetaGenMode::RotateDataKey { .. } => "rotate_data_key",
        EncryptionMetaGenMode::EnableCmek { .. } => "enable_cmek",
        EncryptionMetaGenMode::ChangeCmek { .. } => "change_cmek",
    }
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

fn execute_status(args: StatusArgs) {
    ensure_non_system_keyspace(args.keyspace_id);

    let ctx = build_ctx(&args.config, &args.pd);

    let keyspace_id = args.keyspace_id;
    let mgr = EncryptionConfChangeManager::new(ctx.pd_client.clone(), OwnerCheckMode::Disabled);
    let status = match mgr.load_keyspace_encryption_status_from_pd(keyspace_id) {
        Ok(status) => status,
        Err(e) => {
            eprintln!(
                "Failed to load keyspace {} encryption status from PD: {}",
                keyspace_id, e
            );
            std::process::exit(1);
        }
    };

    println!("Keyspace ID: {}", status.keyspace_id);
    println!("Keyspace Name: {}", status.keyspace_name);

    println!(
        "Encryption Enabled: {}",
        status
            .encryption_config
            .as_ref()
            .map_or(false, |c| c.enabled)
    );

    let current_file_id = status.meta_state.current_file_id;
    let next_file_id = status.meta_state.next_file_id;
    if current_file_id == 0 {
        println!("Encryption Meta File ID: (not set)");
    } else {
        println!("Encryption Meta File ID: {}", current_file_id);
    }
    if next_file_id == 0 {
        println!("Encryption Meta Next File ID: (not set)");
    } else {
        println!("Encryption Meta Next File ID: {}", next_file_id);
    }
    if let Some(owner_store_id) = status.encryption_meta_job_owner_store_id {
        println!("Encryption Meta Job Owner Store ID: {}", owner_store_id);
    } else {
        println!("Encryption Meta Job Owner Store ID: (not set)");
    }

    if let Some(cfg) = &status.encryption_config {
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

    let mode_for_print = mode.clone();
    let mode_name = gen_meta_mode_name(&mode_for_print);
    println!("Generating new encryption meta with mode={}...", mode_name);

    let mgr = EncryptionConfChangeManager::new(ctx.pd_client.clone(), OwnerCheckMode::Disabled);
    let result = match runtime.block_on(async {
        mgr.handle_gen_meta(GenMetaRequest { keyspace_id, mode })
            .await
    }) {
        Ok(result) => result,
        Err(e) => {
            eprintln!(
                "Failed to generate encryption meta with mode={}: {}",
                mode_name, e
            );
            std::process::exit(1);
        }
    };

    let gen_resp = result.gen_meta;
    println!(
        "Generated encryption meta: file_id={}, data_key_id={}",
        gen_resp.file_id, gen_resp.data_key_id
    );

    if gen_resp.new_data_key_generated == Some(false) {
        println!(
            "No new data key generated. Data key is still fresh (file_id: {})",
            gen_resp.file_id
        );
        return;
    }

    if result.pd_updated {
        println!(
            "Updated PD keyspace config: current_file_id={}, next_file_id={}, owner_store_id={}",
            result.pd_after.current_file_id,
            result.pd_after.next_file_id,
            result
                .owner_store_id
                .map(|id| id.to_string())
                .unwrap_or_else(|| "(not set)".to_owned()),
        );
    }

    match &mode_for_print {
        EncryptionMetaGenMode::EnableCmek { cmek_id, .. }
        | EncryptionMetaGenMode::ChangeCmek { cmek_id, .. } => {
            println!(
                "Updated PD keyspace encryption config: enabled=true, cmek_id={}",
                cmek_id
            );
        }
        EncryptionMetaGenMode::RotateDataKey { .. } => {}
    }
}

fn execute_sync_meta(args: SyncMetaArgs) {
    ensure_non_system_keyspace(args.keyspace_id);

    let ctx = build_ctx(&args.config, &args.pd);
    let runtime = ctx.s3fs.get_runtime();

    let keyspace_id = args.keyspace_id;
    let verbose = args.verbose;

    let mgr = EncryptionConfChangeManager::new(ctx.pd_client.clone(), OwnerCheckMode::Disabled);
    match args.mode {
        SyncMetaMode::Local => {
            if verbose {
                match get_keyspace_range(keyspace_id) {
                    Ok((ks_start_key, ks_end_key)) => {
                        println!(
                            "Keyspace range: {:?} - {:?}",
                            ks_start_key.as_encoded(),
                            ks_end_key.as_encoded()
                        );
                    }
                    Err(e) => {
                        eprintln!("{}", e);
                        std::process::exit(1);
                    }
                }
            }

            let start_result = match runtime.block_on(async {
                mgr.handle_start_rollout_job(StartRolloutJobRequest { keyspace_id })
                    .await
            }) {
                Ok(result) => result,
                Err(e) => {
                    eprintln!("Failed to start encryption conf-change job: {}", e);
                    std::process::exit(1);
                }
            };

            let resp = start_result.response;
            if !resp.started {
                if resp.running {
                    println!(
                        "Encryption conf-change job is already running for keyspace {}.",
                        keyspace_id
                    );
                } else {
                    println!(
                        "No pending encryption meta rotation for keyspace {} (next_file_id is not set).",
                        keyspace_id
                    );
                }
                return;
            }

            let Some(handle) = start_result.handle else {
                eprintln!("Started encryption conf-change job but missing wait handle");
                std::process::exit(1);
            };

            println!(
                "Syncing all regions from current_file_id={} to next_file_id={} in sequential mode...",
                resp.current_file_id, resp.next_file_id
            );

            let summary = match runtime.block_on(async { handle.wait().await }) {
                Ok(summary) => summary,
                Err(e) => {
                    eprintln!("Sync failed: {}", e);
                    std::process::exit(1);
                }
            };

            println!(
                "Sync completed: {} succeeded, {} failed",
                summary.regions_success, summary.regions_failed
            );
            println!(
                "Sync completed successfully. keyspace_id={}, current_file_id={}, next_file_id=0",
                keyspace_id, resp.next_file_id
            );
        }
        SyncMetaMode::Remote => {
            let resp = match runtime
                .block_on(async { mgr.start_rollout_job_on_owner(keyspace_id).await })
            {
                Ok(resp) => resp,
                Err(e) => {
                    eprintln!("Remote sync failed: {}", e);
                    std::process::exit(1);
                }
            };

            println!("{}", serde_json::to_string_pretty(&resp).unwrap());
        }
    }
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
            EncryptionMetaGenMode::ChangeCmek { .. } => {
                panic!("unexpected change-cmek mode")
            }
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
            EncryptionMetaGenMode::ChangeCmek { .. } => {
                panic!("unexpected change-cmek mode")
            }
        }
    }

    #[test]
    fn test_build_gen_meta_mode_change_cmek_success() {
        let mut args = base_gen_meta_args();
        args.mode = GenMetaMode::ChangeCmek;
        args.cmek_id = Some("k".to_owned());
        args.vendor = Some("aws".to_owned());
        args.region = Some("us-west-2".to_owned());
        args.endpoint = Some("https://kms.example".to_owned());

        match build_gen_meta_mode(&args).unwrap() {
            EncryptionMetaGenMode::ChangeCmek {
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
            EncryptionMetaGenMode::EnableCmek { .. } => panic!("unexpected enable mode"),
            EncryptionMetaGenMode::RotateDataKey { .. } => panic!("unexpected rotate mode"),
        }
    }
}
