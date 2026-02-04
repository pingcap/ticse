// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

use std::path::PathBuf;

use api_version::ApiV2;
use clap::{Args, Subcommand};
use futures::executor::block_on;
use kvengine::{get_shard_property, ENCRYPTION_META_KEY};
use kvenginepb::EncryptionMeta;
use kvproto::metapb::{Peer, Region, Store};
use pd_client::PdClient;
use protobuf::Message;
use txn_types::Key;

use crate::{
    common::{CommonConfig, CtlContext},
    http::{build_uri, send_request},
};

#[derive(Args)]
pub struct EncryptionArgs {
    #[clap(subcommand)]
    pub command: EncryptionCommands,
}

#[derive(Subcommand)]
pub enum EncryptionCommands {
    /// Show encryption status for a region or keyspace.
    Show(ShowEncryptionArgs),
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

pub fn execute_encryption(args: EncryptionArgs) {
    match args.command {
        EncryptionCommands::Show(show_args) => {
            execute_show_encryption(show_args);
        }
    }
}

fn execute_show_encryption(args: ShowEncryptionArgs) {
    let config = CommonConfig::from_args(args.config.as_path(), &args.pd);
    let ctx = config.create_context();

    match (args.region_id, args.keyspace_id) {
        (Some(region_id), _) => {
            show_region_encryption(&ctx, region_id, None);
        }
        (None, Some(keyspace_id)) => {
            if keyspace_id == 0 {
                print_error("SYSTEM keyspace (keyspace_id=0) does not support encryption.");
                std::process::exit(1);
            }
            if args.all {
                show_keyspace_all_regions_encryption(&ctx, keyspace_id);
            } else {
                show_keyspace_first_region_encryption(&ctx, keyspace_id);
            }
        }
        (None, None) => {
            print_error("Either --region-id or --keyspace-id must be specified.");
            std::process::exit(1);
        }
    }
}

fn show_region_encryption(ctx: &CtlContext, region_id: u64, expected_keyspace_id: Option<u32>) {
    let (region, leader) = match get_region_leader(ctx, region_id) {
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

    let encryption_meta = match fetch_encryption_meta(ctx, &store, region_id) {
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
            print_error(&format!(
                "Keyspace {} expected, got {:?}.",
                expected_ks, keyspace_id
            ));
            return;
        }
    }

    print_json_format(region_id, keyspace_id, &leader, &store, encryption_meta);
}

fn show_keyspace_first_region_encryption(ctx: &CtlContext, keyspace_id: u32) {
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
        print_error(&format!(
            "Keyspace {} expected, got {:?}.",
            keyspace_id, actual_keyspace_id
        ));
        return;
    }

    show_region_encryption(ctx, region.get_id(), Some(keyspace_id));
}

fn show_keyspace_all_regions_encryption(ctx: &CtlContext, keyspace_id: u32) {
    let ks_start_key = Key::from_raw(&ApiV2::get_keyspace_prefix_by_id(keyspace_id));
    let ks_end_key = Key::from_raw(&ApiV2::get_keyspace_prefix_by_id(keyspace_id + 1));

    let mut current_key = ks_start_key.as_encoded().clone();
    let mut region_count = 0;
    let mut results: Vec<serde_json::Value> = Vec::new();

    while current_key < *ks_end_key.as_encoded() {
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

        if let Some(json) = get_region_encryption_json(ctx, region_id, Some(keyspace_id)) {
            results.push(json);
            region_count += 1;
        }

        if end_key.is_empty() || end_key >= *ks_end_key.as_encoded() {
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
    region_id: u64,
    expected_keyspace_id: Option<u32>,
) -> Option<serde_json::Value> {
    let (region, leader) = get_region_leader(ctx, region_id)?;

    let store = ctx.pd_client.get_store(leader.get_store_id()).ok()?;

    let encryption_meta = match fetch_encryption_meta(ctx, &store, region_id) {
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
                "Warning: region {} keyspace {} expected, got {:?}.",
                region_id, expected_ks, keyspace_id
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

fn get_region_leader(ctx: &CtlContext, region_id: u64) -> Option<(Region, Peer)> {
    let region = block_on(ctx.pd_client.get_region_by_id(region_id))
        .ok()
        .flatten()?;

    let leader = block_on(ctx.pd_client.get_region_leader_by_id(region_id))
        .ok()
        .flatten()
        .map(|(_, leader)| leader)?;

    Some((region, leader))
}

fn fetch_encryption_meta(
    ctx: &CtlContext,
    store: &Store,
    region_id: u64,
) -> Result<Option<EncryptionMeta>, String> {
    let uri = build_uri(ctx, store, &format!("kvengine/meta/{}", region_id));
    let (status, body) = send_request(ctx, false, uri, "");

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
