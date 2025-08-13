// Copyright 2024 TiKV Project Authors. Licensed under Apache-2.0.

use std::{path::PathBuf, sync::Arc, thread::current};

use api_version::ApiV2;
use clap::{Args, Subcommand};
use cloud_encryption::EncryptionKeyManager;
use futures::executor::block_on;
use kvengine::{dfs::Dfs, get_shard_property, ENCRYPTION_META_KEY};
use kvproto::metapb::Store;
use pd_client::{
    pd_control::{PdControl, RegionInfo},
    PdClient,
};
use protobuf::Message;
use txn_types::Key;

use crate::{
    common::{CommonConfig, CtlContext},
    http::{build_uri, send_request},
};

#[derive(Args)]
pub struct RecoveryArgs {
    #[clap(subcommand)]
    pub command: RecoveryCommands,
    /// The path of the config file.
    #[clap(long, default_value = "")]
    pub config: PathBuf,
    /// PD endpoints, use `,` to separate multiple PDs
    #[clap(long, default_value_t = String::new())]
    pub pd: String,
    /// Exclude stores to execute the command.
    #[clap(long, default_value_t = String::new())]
    pub exclude_stores: String,
    /// Keyspace IDs to execute the command.
    #[clap(long, default_value_t = String::new())]
    pub keyspace_ids: String,

    #[clap(long)]
    keyspace_id: u32,
}

#[derive(Subcommand)]
pub enum RecoveryCommands {
    Status,
    Enable,
    Disable,
    AddWhiteList,
    AddBlackList,
    RemoveBlackList,
    EncryptionKeyRotate,
}

pub fn execute_recovery(args: RecoveryArgs) {
    let config = CommonConfig::from_args(args.config.as_path(), &args.pd);
    let ctx = config.create_context();
    let stores = ctx.get_tikv_stores(&args.exclude_stores);
    let keyspace_ids = &args.keyspace_ids;

    let keyspace_id = args.keyspace_id;
    match args.command {
        RecoveryCommands::Status => {
            execute_status(&ctx, &stores);
        }
        RecoveryCommands::Enable => {
            execute_mode(&ctx, &stores, true);
        }
        RecoveryCommands::Disable => {
            execute_mode(&ctx, &stores, false);
        }
        RecoveryCommands::AddWhiteList => {
            execute_add_white_list(&ctx, &stores, keyspace_ids);
        }
        RecoveryCommands::AddBlackList => {
            execute_black_list(&ctx, &stores, keyspace_ids, false);
        }
        RecoveryCommands::RemoveBlackList => {
            execute_black_list(&ctx, &stores, keyspace_ids, true);
        }
        RecoveryCommands::EncryptionKeyRotate => {
            encryption_key_rotate(&ctx, keyspace_id);
        }
    }
}

fn encryption_key_rotate(ctx: &CtlContext, keyspace_id: u32) {
    // given a keyspace, find one of its regions, find its leader
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let _enter = runtime.enter();
    let ks_start_key = Key::from_raw(&ApiV2::get_keyspace_prefix_by_id(keyspace_id));
    let ks_end_key = Key::from_raw(&ApiV2::get_keyspace_prefix_by_id(keyspace_id + 1));

    let mut current_region = ctx
        .pd_client
        .get_region(ks_start_key.as_encoded())
        .expect("get region");

    let leader = block_on(ctx.pd_client.get_region_leader_by_id(current_region.id))
        .expect("get_region_leader_by_id API")
        .expect("get leader");
    let leader = leader.1;
    println!("leader is {:?}", leader);

    // query kv engine meta
    let store = ctx.pd_client.get_store(leader.store_id).expect("get store");
    let uri = build_uri(ctx, &store, &format!("kvengine/meta/{}", current_region.id));
    let (status, body) = send_request(ctx, false, uri, "");
    if status.is_success() {
        println!("/kvengine/meta/{}: status: {}", current_region.id, status);
    } else {
        panic!("failed: {}", status);
    }

    // print the encryption meta.
    let mut cs = kvenginepb::ChangeSet::default();
    cs.merge_from_bytes(&body).expect("change set");
    let snapshot = cs.get_snapshot();
    let mut meta = get_shard_property(ENCRYPTION_META_KEY, snapshot.get_properties())
        .map(|exported_key| {
            let mut m = kvenginepb::EncryptionMeta::default();
            m.merge_from_bytes(&exported_key).unwrap();
            m
        })
        .unwrap();
    println!(
        "old encryption meta: {:#?}, data key: {}",
        meta.get_current().get_file_id(),
        meta.get_current().get_data_key_id(),
    );

    // generate a new data key
    let encryption_key_manager = Arc::new(EncryptionKeyManager::new());
    let master_key = encryption_key_manager
        .get_or_decrypt_master_key(&meta)
        .unwrap();
    // println!("i know the master key!! {:?}", master_key.export());

    // generate a new encryption meta
    let new_data_key = master_key.generate_encryption_key();
    assert!(!meta.data_keys.contains_key(&new_data_key.get_key_id()));

    let mut data_key = kvenginepb::DataKey::new();
    data_key.set_ciphertext(new_data_key.export());
    meta.mut_data_keys()
        .insert(new_data_key.get_key_id(), data_key);

    let tso = block_on(ctx.pd_client.batch_get_tso(1 as u32)).unwrap();
    let file_id = tso.into_inner();

    let old_epoch = meta.get_current().clone();
    meta.mut_history().push(old_epoch);

    let mut current = kvenginepb::EncryptionEpoch::default();
    current.set_file_id(file_id);
    current.set_data_key_id(new_data_key.get_key_id());
    current.set_created_at(tikv_util::time::UnixSecs::now().into_inner());
    meta.set_current(current);

    // write a new file to S3.
    let mut opts = kvengine::dfs::Options::default();
    opts.file_type = kvengine::dfs::FileType::EncryptionDict;
    let content = meta.write_to_bytes().unwrap();
    let file_id = meta.current.as_ref().unwrap().get_file_id();

    println!(
        "new encryption meta: {:#?}, data key: {}, key count: {}, meta size: {} bytes",
        meta.get_current().get_file_id(),
        meta.get_current().get_data_key_id(),
        meta.get_data_keys().len(),
        content.len()
    );

    match block_on(ctx.s3fs.create(file_id, content.into(), opts)) {
        Ok(()) => println!("successfully created new meta in s3"),
        _ => println!("failed to create new meta in s3"),
    }

    // propose a change set command to the leader.
    let uri = build_uri(
        ctx,
        &store,
        &format!(
            "encryption_rotate?region_id={}&encryption_file_id={}",
            current_region.id, file_id
        ),
    );
    let (status, body) = send_request(ctx, true, uri, "");
    if status.is_success() {
        // println!("encryption_rotate/{}: status: {}, body:{:?}", current_region.id,
        // status, body);
        println!(
            "encryption_rotate/{}: status: {}",
            current_region.id, status
        );
    } else {
        panic!("failed: {}, body: {:?}", status, body);
    }

    while !current_region.end_key.is_empty() && &current_region.end_key < ks_end_key.as_encoded() {
        current_region = ctx
            .pd_client
            .get_region(&current_region.end_key)
            .expect("get next region");

        let leader = block_on(ctx.pd_client.get_region_leader_by_id(current_region.id))
            .expect("get_region_leader_by_id API")
            .expect("get leader");
        let leader = leader.1;

        // query kv engine meta
        let store = ctx.pd_client.get_store(leader.store_id).expect("get store");

        // propose a change set command to the leader.
        let uri = build_uri(
            ctx,
            &store,
            &format!(
                "encryption_rotate?region_id={}&encryption_file_id={}",
                current_region.id, file_id
            ),
        );
        let (status, body) = send_request(ctx, true, uri.clone(), "");
        if status.is_success() {
            println!("{}: status: {}", uri, status);
        } else {
            panic!("{}: failed: {}, body: {:?}", uri, status, body,);
        }
    }
}

fn execute_status(ctx: &CtlContext, stores: &[Store]) {
    for store in stores {
        println!("store: {}", store.id);
        let uri = build_uri(ctx, store, "recovery/mode");
        let (status, body) = send_request(ctx, false, uri, "");
        if status.is_success() {
            println!("in recovery mode:{}", String::from_utf8_lossy(&body));
        } else {
            println!("failed: {}, {}", status, String::from_utf8_lossy(&body));
        }
        let uri = build_uri(ctx, store, "recovery/rejected");
        let (status, body) = send_request(ctx, false, uri, "");
        if status.is_success() {
            println!("rejected:{}", String::from_utf8_lossy(&body));
        } else {
            println!("failed: {}, {}", status, String::from_utf8_lossy(&body));
        }
        let uri = build_uri(ctx, store, "recovery/white_list");
        let (status, body) = send_request(ctx, false, uri, "");
        if status.is_success() {
            println!("white_list:{}", String::from_utf8_lossy(&body));
        } else {
            println!("failed: {}, {}", status, String::from_utf8_lossy(&body));
        }
        let uri = build_uri(ctx, store, "recovery/black_list");
        let (status, body) = send_request(ctx, false, uri, "");
        if status.is_success() {
            println!("black_list:{}", String::from_utf8_lossy(&body));
        } else {
            println!("failed: {}, {}", status, String::from_utf8_lossy(&body));
        }
    }
}

fn execute_mode(ctx: &CtlContext, stores: &[Store], enable: bool) {
    for store in stores {
        println!("store: {}", store.id);
        let uri = build_uri(ctx, store, &format!("recovery/mode?enable={}", enable));
        let (status, body) = send_request(ctx, true, uri, "");
        let str_body = String::from_utf8_lossy(&body);
        if status.is_success() {
            println!("mode enabled: {}", str_body);
        } else {
            println!("failed: {}, {}", status, str_body);
        }
    }
}

fn execute_add_white_list(ctx: &CtlContext, stores: &[Store], keyspace_ids: &str) {
    for store in stores {
        println!("store: {}", store.id);
        let uri = build_uri(
            ctx,
            store,
            &format!("recovery/white_list?keyspace_ids={}", keyspace_ids),
        );
        let (status, body) = send_request(ctx, true, uri, "");
        let str_body = String::from_utf8_lossy(&body);
        if status.is_success() {
            println!("new white_list: {}", str_body);
        } else {
            println!("failed: {}, {}", status, str_body);
        }
    }
}

fn execute_black_list(ctx: &CtlContext, stores: &[Store], keyspace_ids: &str, remove: bool) {
    for store in stores {
        println!("store: {}", store.id);
        let uri = build_uri(
            ctx,
            store,
            &format!(
                "recovery/black_list?keyspace_ids={}&remove={}",
                keyspace_ids, remove
            ),
        );
        let (status, body) = send_request(ctx, true, uri, "");
        let str_body = String::from_utf8_lossy(&body);
        if status.is_success() {
            println!("new black_list: {}", str_body);
        } else {
            println!("failed: {}, {}", status, str_body);
        }
    }
}
