// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

use std::path::PathBuf;

use api_version::ApiV2;
use clap::Args;
use cloud_encryption::KeyspaceEncryptionConfig;
use http::{Request, StatusCode, Uri};
use hyper::Body;
use kvengine::dfs::Dfs;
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
    let keyspace_id = args.keyspace_id;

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

    let ks_start_key = ApiV2::get_keyspace_prefix_by_id(keyspace_id);
    let encoded_key = Key::from_raw(&ks_start_key).into_encoded();
    let region_info = ctx.pd_client.get_region_info(&encoded_key)?;

    if args.verbose {
        println!("Region info: {:?}", region_info);
    }

    let leader = region_info
        .leader
        .as_ref()
        .ok_or("No leader found for region")?;
    let store = ctx.pd_client.get_store(leader.get_store_id())?;

    if args.verbose {
        println!("Store: {:?}", store);
    }

    let path = format!(
        "encryption-meta-gen?keyspace_id={}&max_key_age={}",
        keyspace_id, args.max_key_age
    );
    let uri = build_uri(ctx, &store, &path);

    if args.verbose {
        println!("Calling: {}", uri);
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
        println!("Response: {:?}", resp);
        println!(
            "Keyspace {} data key age: {} seconds (max: {})",
            keyspace_id, resp.key_age, args.max_key_age
        );
    }

    if !resp.rotated {
        println!("Keyspace {} data key is not expired, no rotation needed", keyspace_id);
        return Ok(());
    }

    let mut new_cfg = encryption_cfg.clone();
    new_cfg.encryption_meta_file_id = Some(resp.file_id);

    update_keyspace_encryption_via_http(ctx, args, keyspace_id, &new_cfg)?;

    println!(
        "Keyspace {} data key rotated, new file_id={}",
        keyspace_id, resp.file_id
    );

    sync_encryption_meta_to_all_regions(ctx, args, resp.file_id)?;

    Ok(())
}

fn update_keyspace_encryption_via_http(
    ctx: &CtlContext,
    args: &RotateDataKeyArgs,
    keyspace_id: u32,
    cfg: &KeyspaceEncryptionConfig,
) -> Result<(), Box<dyn std::error::Error>> {
    let keyspaces = ctx.pd_client.get_all_keyspaces(Some(keyspace_id), Some(1))?;
    let keyspace_meta = keyspaces
        .first()
        .ok_or_else(|| format!("Keyspace {} not found", keyspace_id))?;
    let keyspace_name = keyspace_meta.get_name();

    if args.verbose {
        println!("Keyspace name: {}", keyspace_name);
    }

    let pd_endpoint = &args.pd.split(',').next().unwrap_or("http://127.0.0.1:2379");
    let encryption_json = serde_json::to_string(cfg)?;
    let body_json = format!(r#"{{"config":{{"encryption":"{}"}}}}"#, encryption_json.replace('"', "\\\""));

    let uri: Uri = format!(
        "{}/pd/api/v2/keyspaces/{}/config",
        pd_endpoint, keyspace_name
    )
    .parse()?;

    if args.verbose {
        println!("Updating keyspace config via: {}", uri);
        println!("Request body: {}", body_json);
    }

    let req = Request::builder()
        .method("PATCH")
        .uri(uri)
        .header("Content-Type", "application/json")
        .body(Body::from(body_json))?;

    let runtime = ctx.s3fs.get_runtime();
    let resp = runtime.block_on(ctx.http_client.request(req))?;
    let status = resp.status();
    let body = runtime.block_on(hyper::body::to_bytes(resp.into_body()))?;

    if status != StatusCode::OK {
        return Err(format!(
            "Failed to update keyspace config: {} - {}",
            status,
            String::from_utf8_lossy(&body)
        )
        .into());
    }

    if args.verbose {
        println!(
            "Keyspace config updated: {}",
            String::from_utf8_lossy(&body)
        );
    }

    Ok(())
}

fn sync_encryption_meta_to_all_regions(
    ctx: &CtlContext,
    args: &RotateDataKeyArgs,
    _file_id: u64,
) -> Result<(), Box<dyn std::error::Error>> {
    let keyspace_id = args.keyspace_id;

    let start_key = ApiV2::get_keyspace_prefix_by_id(keyspace_id);
    let end_key = ApiV2::get_keyspace_end_by_id(keyspace_id);
    let encoded_start = Key::from_raw(&start_key).into_encoded();
    let encoded_end = Key::from_raw(&end_key).into_encoded();

    let mut next_key = encoded_start;
    let mut region_count = 0;
    let mut success_count = 0;

    while next_key < encoded_end && !next_key.is_empty() {
        let region_info = ctx.pd_client.get_region_info(&next_key)?;
        let region_id = region_info.region.get_id();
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

        let path = format!("encryption-meta-sync-latest?region_id={}", region_id);
        let uri = build_uri(ctx, &store, &path);

        if args.verbose {
            println!(
                "Syncing region {} on store {}",
                region_id,
                store.get_id()
            );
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
        return Err(format!(
            "Failed to sync {} regions",
            region_count - success_count
        )
        .into());
    }

    Ok(())
}
