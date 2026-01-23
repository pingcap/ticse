// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

use std::{path::PathBuf, time::Instant};

use api_version::ApiV2;
use clap::Args;
use http::StatusCode;
use pd_client::PdClient;
use txn_types::Key;

use crate::{
    common::{CommonConfig, CtlContext},
    http::{build_uri, send_request},
};

#[derive(Args)]
pub struct RotateDataKeyArgs {
    /// The path of the config file.
    #[clap(long, default_value = "")]
    pub config: PathBuf,
    /// PD endpoints, use `,` to separate multiple PDs.
    #[clap(
        long,
        default_value = "http://serverless-cluster-pd.tidb-serverless.svc:2379"
    )]
    pub pd: String,
    /// The keyspace ID.
    #[clap(long)]
    pub keyspace_id: u32,
    /// The max data key age in seconds. Keys older than this will be rotated.
    #[clap(long, default_value = "604800")] // 7 days
    pub max_key_age: u64,
    /// Enable verbose output.
    #[clap(long)]
    pub verbose: bool,
    /// Resume a previous unfinished rotation.
    #[clap(long)]
    pub resume: bool,
}

#[derive(Debug, serde::Deserialize)]
struct EncryptionMetaGenResponse {
    file_id: u64,
    #[allow(dead_code)]
    data_key_id: u64,
    rotated: bool,
    #[allow(dead_code)]
    created_at: u64,
    key_age: u64,
}

#[derive(Debug, serde::Deserialize)]
struct SentinelStatusResponse {
    #[allow(dead_code)]
    region_id: u64,
    #[allow(dead_code)]
    keyspace_id: u32,
    #[allow(dead_code)]
    current_file_id: Option<u64>,
    pending_file_id: Option<u64>,
    is_pending: bool,
}

pub fn execute_rotate_data_key_if_expired(args: RotateDataKeyArgs) {
    let config = CommonConfig::from_args(&args.config, &args.pd);
    let ctx = config.create_context();

    if let Err(e) = rotate_data_key_if_expired_impl(&ctx, &args) {
        eprintln!("Error: {}", e);
        std::process::exit(1);
    }
}

fn rotate_data_key_if_expired_impl(
    ctx: &CtlContext,
    args: &RotateDataKeyArgs,
) -> Result<(), Box<dyn std::error::Error>> {
    let total_start = Instant::now();
    let keyspace_id = args.keyspace_id;

    let step_start = Instant::now();
    let sentinel_status = get_sentinel_status(ctx, args, keyspace_id)?;
    let get_sentinel_duration = step_start.elapsed();

    if args.verbose {
        println!("Sentinel status: {:?}", sentinel_status);
    }

    if sentinel_status.is_pending {
        let pending_file_id = sentinel_status
            .pending_file_id
            .ok_or("is_pending is true but pending_file_id is None")?;

        if args.resume {
            // Resume mode: use the file_id from sentinel region to continue rollout
            println!("Resuming rotation with file_id={}", pending_file_id);

            let step_start = Instant::now();
            complete_rollout_for_all_regions(ctx, args, keyspace_id, pending_file_id)?;
            let rollout_duration = step_start.elapsed();

            let step_start = Instant::now();
            clear_pending_on_sentinel(ctx, args, keyspace_id, pending_file_id)?;
            let clear_pending_duration = step_start.elapsed();

            let total_duration = total_start.elapsed();
            println!(
                "Rotation resumed and completed successfully, file_id={}",
                pending_file_id
            );
            print_timing_stats(
                get_sentinel_duration,
                None,
                None,
                Some(rollout_duration),
                Some(clear_pending_duration),
                total_duration,
            );
            return Ok(());
        } else {
            return Err(format!(
                "Found pending rotation (file_id={}). Use --resume to continue.",
                pending_file_id
            )
            .into());
        }
    }

    let encryption_cfg = ctx.pd_client.get_keyspace_encryption(keyspace_id)?;
    if !encryption_cfg.enabled {
        println!("Encryption is not enabled for keyspace {}", keyspace_id);
        return Ok(());
    }

    if args.verbose {
        println!(
            "Keyspace {} encryption config: {:?}",
            keyspace_id, encryption_cfg
        );
    }

    let step_start = Instant::now();
    let (file_id, rotated) = call_encryption_meta_gen(ctx, args)?;
    let meta_gen_duration = step_start.elapsed();

    if !rotated {
        println!(
            "Keyspace {} data key is not expired, no rotation needed",
            keyspace_id
        );
        print_timing_stats(
            get_sentinel_duration,
            Some(meta_gen_duration),
            None,
            None,
            None,
            total_start.elapsed(),
        );
        return Ok(());
    }

    println!(
        "Keyspace {} data key rotated, new file_id={}",
        keyspace_id, file_id
    );

    let step_start = Instant::now();
    sync_to_sentinel(ctx, args, keyspace_id, file_id)?;
    let sync_sentinel_duration = step_start.elapsed();

    let step_start = Instant::now();
    complete_rollout_for_all_regions(ctx, args, keyspace_id, file_id)?;
    let rollout_duration = step_start.elapsed();

    let step_start = Instant::now();
    clear_pending_on_sentinel(ctx, args, keyspace_id, file_id)?;
    let clear_pending_duration = step_start.elapsed();

    let total_duration = total_start.elapsed();
    println!("Rotation completed successfully, file_id={}", file_id);
    print_timing_stats(
        get_sentinel_duration,
        Some(meta_gen_duration),
        Some(sync_sentinel_duration),
        Some(rollout_duration),
        Some(clear_pending_duration),
        total_duration,
    );
    Ok(())
}

fn print_timing_stats(
    get_sentinel: std::time::Duration,
    meta_gen: Option<std::time::Duration>,
    sync_sentinel: Option<std::time::Duration>,
    rollout: Option<std::time::Duration>,
    clear_pending: Option<std::time::Duration>,
    total: std::time::Duration,
) {
    println!("\n=== Key Rotation Timing Statistics ===");
    println!(
        "  Get sentinel status:    {:>10.3}s",
        get_sentinel.as_secs_f64()
    );
    if let Some(d) = meta_gen {
        println!("  Encryption meta gen:    {:>10.3}s", d.as_secs_f64());
    }
    if let Some(d) = sync_sentinel {
        println!("  Sync to sentinel:       {:>10.3}s", d.as_secs_f64());
    }
    if let Some(d) = rollout {
        println!("  Rollout to all regions: {:>10.3}s", d.as_secs_f64());
    }
    if let Some(d) = clear_pending {
        println!("  Clear pending:          {:>10.3}s", d.as_secs_f64());
    }
    println!("  ─────────────────────────────────────");
    println!("  Total:                  {:>10.3}s", total.as_secs_f64());
    println!("==========================================");
}

fn get_sentinel_status(
    ctx: &CtlContext,
    args: &RotateDataKeyArgs,
    keyspace_id: u32,
) -> Result<SentinelStatusResponse, Box<dyn std::error::Error>> {
    let ks_start_key = ApiV2::get_keyspace_prefix_by_id(keyspace_id);
    let encoded_key = Key::from_raw(&ks_start_key).into_encoded();
    let region_info = ctx.pd_client.get_region_info(&encoded_key)?;

    let leader = region_info
        .leader
        .as_ref()
        .ok_or("No leader found for sentinel region")?;
    let store = ctx.pd_client.get_store(leader.get_store_id())?;

    let path = format!(
        "encryption-meta-sentinel-status?keyspace_id={}",
        keyspace_id
    );
    let uri = build_uri(ctx, &store, &path);

    if args.verbose {
        println!("Getting sentinel status from: {}", uri);
    }

    let (status, body) = send_request(ctx, false, uri, "");
    if status != StatusCode::OK {
        return Err(format!(
            "Failed to get sentinel status: {} - {}",
            status,
            String::from_utf8_lossy(&body)
        )
        .into());
    }

    let resp: SentinelStatusResponse = serde_json::from_slice(&body)?;
    Ok(resp)
}

fn call_encryption_meta_gen(
    ctx: &CtlContext,
    args: &RotateDataKeyArgs,
) -> Result<(u64, bool), Box<dyn std::error::Error>> {
    let keyspace_id = args.keyspace_id;

    let ks_start_key = ApiV2::get_keyspace_prefix_by_id(keyspace_id);
    let encoded_key = Key::from_raw(&ks_start_key).into_encoded();
    let region_info = ctx.pd_client.get_region_info(&encoded_key)?;

    let leader = region_info
        .leader
        .as_ref()
        .ok_or("No leader found for region")?;
    let store = ctx.pd_client.get_store(leader.get_store_id())?;

    let path = format!(
        "encryption-meta-gen?keyspace_id={}&max_key_age={}",
        keyspace_id, args.max_key_age
    );
    let uri = build_uri(ctx, &store, &path);

    if args.verbose {
        println!("Calling encryption-meta-gen: {}", uri);
    }

    let (status, body) = send_request(ctx, true, uri, "");
    if status != StatusCode::OK {
        return Err(format!(
            "Failed to call encryption-meta-gen: {} - {}",
            status,
            String::from_utf8_lossy(&body)
        )
        .into());
    }

    let resp: EncryptionMetaGenResponse = serde_json::from_slice(&body)?;

    if args.verbose {
        println!("encryption-meta-gen response: {:?}", resp);
        println!(
            "Keyspace {} data key age: {} seconds (max: {})",
            keyspace_id, resp.key_age, args.max_key_age
        );
    }

    Ok((resp.file_id, resp.rotated))
}

fn sync_to_sentinel(
    ctx: &CtlContext,
    args: &RotateDataKeyArgs,
    keyspace_id: u32,
    file_id: u64,
) -> Result<(), Box<dyn std::error::Error>> {
    let ks_start_key = ApiV2::get_keyspace_prefix_by_id(keyspace_id);
    let encoded_key = Key::from_raw(&ks_start_key).into_encoded();
    let region_info = ctx.pd_client.get_region_info(&encoded_key)?;

    let leader = region_info
        .leader
        .as_ref()
        .ok_or("No leader found for sentinel region")?;
    let store = ctx.pd_client.get_store(leader.get_store_id())?;
    let region_id = region_info.region.get_id();

    // Sync API without clear_pending - this sets PENDING automatically for sentinel
    let path = format!(
        "encryption-meta-sync-latest?region_id={}&file_id={}",
        region_id, file_id
    );
    let uri = build_uri(ctx, &store, &path);

    if args.verbose {
        println!("Syncing to sentinel region {}: {}", region_id, uri);
    }

    let (status, body) = send_request(ctx, true, uri, "");
    if status != StatusCode::OK {
        return Err(format!(
            "Failed to sync to sentinel region: {} - {}",
            status,
            String::from_utf8_lossy(&body)
        )
        .into());
    }

    if args.verbose {
        println!(
            "Sentinel region {} synced: {}",
            region_id,
            String::from_utf8_lossy(&body)
        );
    }

    Ok(())
}

fn complete_rollout_for_all_regions(
    ctx: &CtlContext,
    args: &RotateDataKeyArgs,
    keyspace_id: u32,
    file_id: u64,
) -> Result<(), Box<dyn std::error::Error>> {
    let start_key = ApiV2::get_keyspace_prefix_by_id(keyspace_id);
    let end_key = ApiV2::get_keyspace_end_by_id(keyspace_id);
    let encoded_start = Key::from_raw(&start_key).into_encoded();
    let encoded_end = Key::from_raw(&end_key).into_encoded();

    // Get sentinel region id to skip it
    let sentinel_region_info = ctx.pd_client.get_region_info(&encoded_start)?;
    let sentinel_region_id = sentinel_region_info.region.get_id();

    let mut next_key = encoded_start;
    let mut region_count = 0;
    let mut success_count = 0;

    while next_key < encoded_end && !next_key.is_empty() {
        let region_info = ctx.pd_client.get_region_info(&next_key)?;
        let region_id = region_info.region.get_id();

        // Skip sentinel region (already synced)
        if region_id == sentinel_region_id {
            next_key = region_info.region.get_end_key().to_vec();
            continue;
        }

        region_count += 1;

        let leader = match region_info.leader.as_ref() {
            Some(l) => l,
            None => {
                eprintln!("No leader found for region {}", region_id);
                next_key = region_info.region.get_end_key().to_vec();
                continue;
            }
        };
        let store = ctx.pd_client.get_store(leader.get_store_id())?;

        // Use file_id parameter instead of relying on PD
        let path = format!(
            "encryption-meta-sync-latest?region_id={}&file_id={}",
            region_id, file_id
        );
        let uri = build_uri(ctx, &store, &path);

        if args.verbose {
            println!("Syncing region {} on store {}", region_id, store.get_id());
        }

        let (status, body) = send_request(ctx, true, uri, "");
        if status == StatusCode::OK {
            success_count += 1;
        } else {
            eprintln!(
                "Failed to sync region {}: {} - {}",
                region_id,
                status,
                String::from_utf8_lossy(&body)
            );
        }

        next_key = region_info.region.get_end_key().to_vec();
    }

    println!(
        "Synced encryption meta to {}/{} regions for keyspace {}",
        success_count, region_count, keyspace_id
    );

    if success_count < region_count {
        return Err(format!("Failed to sync {} regions", region_count - success_count).into());
    }

    Ok(())
}

fn clear_pending_on_sentinel(
    ctx: &CtlContext,
    args: &RotateDataKeyArgs,
    keyspace_id: u32,
    file_id: u64,
) -> Result<(), Box<dyn std::error::Error>> {
    let ks_start_key = ApiV2::get_keyspace_prefix_by_id(keyspace_id);
    let encoded_key = Key::from_raw(&ks_start_key).into_encoded();
    let region_info = ctx.pd_client.get_region_info(&encoded_key)?;

    let leader = region_info
        .leader
        .as_ref()
        .ok_or("No leader found for sentinel region")?;
    let store = ctx.pd_client.get_store(leader.get_store_id())?;
    let region_id = region_info.region.get_id();

    // Sync API with clear_pending=true
    let path = format!(
        "encryption-meta-sync-latest?region_id={}&file_id={}&clear_pending=true",
        region_id, file_id
    );
    let uri = build_uri(ctx, &store, &path);

    if args.verbose {
        println!("Clearing PENDING on sentinel region {}: {}", region_id, uri);
    }

    let (status, body) = send_request(ctx, true, uri, "");
    if status != StatusCode::OK {
        return Err(format!(
            "Failed to clear PENDING on sentinel: {} - {}",
            status,
            String::from_utf8_lossy(&body)
        )
        .into());
    }

    if args.verbose {
        println!(
            "PENDING cleared on sentinel region {}: {}",
            region_id,
            String::from_utf8_lossy(&body)
        );
    }

    Ok(())
}
