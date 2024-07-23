// Copyright 2024 TiKV Project Authors. Licensed under Apache-2.0.

use std::{ops::Deref, path::PathBuf, sync::Arc};

use clap::Args;
use futures::executor::block_on;
use grpcio::{ChannelBuilder, EnvBuilder};
use kvengine::{
    dfs,
    dfs::{DFSConfig, Dfs, S3Fs},
    table::{sstable::InMemFile, TxnChunk, TxnChunkIterator},
};
use kvproto::{
    kvrpcpb,
    kvrpcpb::{ResolveLockRequest, TxnInfo},
    tikvpb::TikvClient,
};
use log_wrappers::Value;
use native_br::common::create_pd_client;
use pd_client::PdClient;
use security::SecurityConfig;

use crate::restore::warning_prompt;

#[derive(Args)]
pub struct ShowTxnChunkArgs {
    /// The path of the config file.
    #[clap(long, default_value = "")]
    pub config: PathBuf,
    /// The id of the txn chunk file.
    #[clap(long)]
    pub id: u64,
    /// The path of local txn chunk file.
    ///
    /// If specified, the txn chunk file will be get from the path instead of
    /// DFS.
    #[clap(long)]
    pub local: Option<PathBuf>,
    #[clap(long)]
    pub head: Option<usize>,
}

#[derive(Clone, Serialize, Deserialize, PartialEq, Debug, Default)]
#[serde(default)]
#[serde(rename_all = "kebab-case")]
pub struct ShowTxnChunkConfig {
    pub dfs: DFSConfig,
}

pub fn execute_show_txn_chunk(args: ShowTxnChunkArgs) {
    let mut config = ShowTxnChunkConfig::default();
    if args.config.exists() {
        let data = std::fs::read(args.config.clone()).expect("failed to read config file");
        config = toml::from_slice(&data).unwrap();
    }
    config.dfs.override_from_env();

    let data = match args.local {
        Some(local) => crate::sst::get_file_data_from_local(local),
        None => get_txn_chunk_data_from_dfs(args.id, config),
    };
    let file = Arc::new(InMemFile::new(args.id, data));
    let txn_chunk = TxnChunk::new(file, None, None).expect("failed to create txn chunk");
    print_txn_chunk(&txn_chunk, 0);

    if let Some(mut head) = args.head {
        println!("Head {}:", head);
        let mut iter = TxnChunkIterator::new(txn_chunk, false);
        iter.rewind();
        while iter.valid() && head > 0 {
            println!(
                "{}: {}",
                Value::key(iter.key().deref()),
                Value::value(iter.get_value())
            );
            iter.next();
            head -= 1;
        }
    }
}

fn get_txn_chunk_data_from_dfs(id: u64, config: ShowTxnChunkConfig) -> bytes::Bytes {
    let s3fs = S3Fs::new(
        config.dfs.prefix,
        config.dfs.s3_endpoint,
        config.dfs.s3_key_id,
        config.dfs.s3_secret_key,
        config.dfs.s3_region,
        config.dfs.s3_bucket,
    );

    let runtime = s3fs.get_runtime();
    let opts = dfs::Options::default().with_type(dfs::FileType::TxnChunk);
    runtime
        .block_on(s3fs.read_file(id, opts))
        .expect("failed to read file from dfs")
}

pub(crate) fn print_txn_chunk(txn_chunk: &TxnChunk, indent: usize) {
    let indent = " ".repeat(indent);
    println!("{}size: {}", indent, txn_chunk.size());
    println!("{}inserts: {}", indent, txn_chunk.get_inserts());
    println!(
        "{}check_non_exists: {}",
        indent,
        txn_chunk.get_check_non_exists()
    );
    let chunk_index = txn_chunk.get_index();
    println!("{}num_blocks: {}", indent, chunk_index.num_blocks());
    println!(
        "{}smallest: {}",
        indent,
        log_wrappers::hex_encode_upper(chunk_index.smallest().deref())
    );
    println!(
        "{}biggest: {}",
        indent,
        log_wrappers::hex_encode_upper(chunk_index.biggest().deref())
    );
}

#[derive(Args)]
pub struct RollbackTxnFileLockArgs {
    // Endpoint address of PD.
    #[clap(long)]
    pub pd: String,
    /// The region id of the txn file lock.
    #[clap(long)]
    pub region_id: u64,
    /// The start timestamp of the txn file lock.
    #[clap(long)]
    pub start_ts: u64,
}

pub(crate) fn execute_rollback_txn_file_lock(args: RollbackTxnFileLockArgs) {
    println!(
        "Rollback txn file lock, region_id {}, start_ts {}",
        args.region_id, args.start_ts
    );
    if !warning_prompt("WARNING: the transaction must not be committed", "YES") {
        return;
    }

    let security_conf = SecurityConfig::default();
    let pd_conf = pd_client::Config {
        endpoints: vec![args.pd],
        ..Default::default()
    };
    let pd_client = Arc::new(create_pd_client(&security_conf, &pd_conf));
    let (region, leader) = block_on(pd_client.get_region_leader_by_id(args.region_id))
        .unwrap()
        .unwrap();

    println!("region: {:?}", region);
    println!("leader: {:?}", leader);

    let store = pd_client.get_store(leader.store_id).unwrap();
    let env = Arc::new(EnvBuilder::new().cq_count(1).build());
    let channel = ChannelBuilder::new(env).connect(store.get_address());

    let mut ctx = kvrpcpb::Context::new();
    ctx.set_api_version(kvrpcpb::ApiVersion::V2);
    ctx.set_region_id(args.region_id);
    ctx.set_region_epoch(region.get_region_epoch().clone());
    ctx.set_peer(leader.clone());

    let txn_info = TxnInfo {
        txn: args.start_ts,
        status: 0,
        is_txn_file: true,
        ..Default::default()
    };

    let mut req = ResolveLockRequest::new();
    req.set_context(ctx);
    req.set_txn_infos(vec![txn_info].into());

    let client = TikvClient::new(channel);
    let resp = client.kv_resolve_lock(&req).unwrap();
    println!("response: {:?}", resp);
    assert!(!resp.has_error() && !resp.has_region_error());
}
