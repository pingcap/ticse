// Copyright 2024 TiKV Project Authors. Licensed under Apache-2.0.

use std::path::PathBuf;

use clap::{Args, Subcommand};
use kvproto::metapb::Store;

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
    #[clap(long)]
    pub exclude_stores: Vec<u64>,
}

#[derive(Subcommand)]
pub enum RecoveryCommands {
    Status,
    Enable,
    Disable,
    WhiteList(WhiteListArgs),
    BlackList(BlackListArgs),
}

#[derive(Args)]
pub struct WhiteListArgs {
    #[clap(long)]
    keyspace_ids: Vec<u32>,
}

#[derive(Args)]
pub struct BlackListArgs {
    #[clap(long)]
    keyspace_ids: Vec<u32>,
    #[clap(short, long)]
    remove: bool,
}

pub fn execute_recovery(args: RecoveryArgs) {
    let config = CommonConfig::from_args(args.config.as_path(), &args.pd);
    let ctx = config.create_context();
    let stores = ctx.get_tikv_stores(&args.exclude_stores);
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
        RecoveryCommands::WhiteList(args) => {
            execute_white_list(&ctx, &stores, args);
        }
        RecoveryCommands::BlackList(args) => {
            execute_black_list(&ctx, &stores, args);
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

fn execute_white_list(ctx: &CtlContext, stores: &[Store], args: WhiteListArgs) {
    let keyspace_ids_str = serde_json::to_string(&args.keyspace_ids).unwrap();
    for store in stores {
        println!("store: {}", store.id);
        let uri = build_uri(
            ctx,
            store,
            &format!("recovery/white_list?keyspace_ids={}", keyspace_ids_str),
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

fn execute_black_list(ctx: &CtlContext, stores: &[Store], args: BlackListArgs) {
    let keyspace_ids_str = serde_json::to_string(&args.keyspace_ids).unwrap();
    for store in stores {
        println!("store: {}", store.id);
        let uri = build_uri(
            ctx,
            store,
            &format!(
                "recovery/black_list?keyspace_ids={}&remove={}",
                keyspace_ids_str, args.remove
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
