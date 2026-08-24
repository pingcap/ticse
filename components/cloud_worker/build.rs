// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

use std::{env, fs, path::PathBuf};

const PREPARED_RESULT_PROTO: &str = "src/classic_restore/proto/prepared_result.proto";
const PREPARED_RESULT_PROTO_DIR: &str = "src/classic_restore/proto";

fn main() {
    println!("cargo:rerun-if-changed={PREPARED_RESULT_PROTO}");

    let out_dir = env::var("OUT_DIR").expect("OUT_DIR must be set by Cargo");
    protobuf_codegen_pure::run(protobuf_codegen_pure::Args {
        out_dir: &out_dir,
        input: &[PREPARED_RESULT_PROTO],
        includes: &[PREPARED_RESULT_PROTO_DIR],
        customize: protobuf_codegen_pure::Customize {
            ..Default::default()
        },
    })
    .expect("generate classic restore PreparedResult protobuf");

    // rust-protobuf 2.8 emits crate-level inner attributes. They cannot be
    // expanded by `include!` inside the private wire module, so remove only
    // that generated header. Equivalent lint allowances live on the module.
    let out_dir = PathBuf::from(out_dir);
    let generated_path = out_dir.join("prepared_result.rs");
    let include_path = out_dir.join("classic_restore_prepared_result.rs");
    let generated = fs::read_to_string(&generated_path)
        .unwrap_or_else(|error| panic!("read {}: {error}", generated_path.display()));
    let mut include_ready = String::with_capacity(generated.len());
    let mut reached_generated_items = false;
    for line in generated.lines() {
        if line.starts_with("use protobuf::") {
            reached_generated_items = true;
        }
        if line.starts_with("#![") || line.starts_with("//!") {
            assert!(
                !reached_generated_items,
                "unexpected inner attribute after generated protobuf items"
            );
            continue;
        }
        include_ready.push_str(line);
        include_ready.push('\n');
    }
    fs::write(&include_path, include_ready)
        .unwrap_or_else(|error| panic!("write {}: {error}", include_path.display()));
}
