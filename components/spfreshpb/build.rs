// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{fs, io};

fn main() {
    println!("cargo:rerun-if-changed=src/vector_search.proto");

    protobuf_codegen_pure::run(protobuf_codegen_pure::Args {
        out_dir: "src",
        input: &["src/vector_search.proto"],
        includes: &["src"],
        customize: protobuf_codegen_pure::Customize::default(),
    })
    .expect("protoc");

    // Our CI requires a license header on Rust sources. `rust-protobuf` does
    // not generate one, so we patch it in to keep `make clippy` happy.
    ensure_license_header("src/vector_search.rs").expect("ensure license header");
}

fn ensure_license_header(path: &str) -> io::Result<()> {
    const HEADER: &str = "// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.\n\n";

    let content = fs::read_to_string(path)?;
    if content.starts_with("// Copyright") {
        return Ok(());
    }
    let mut out = String::with_capacity(HEADER.len() + content.len());
    out.push_str(HEADER);
    out.push_str(&content);
    fs::write(path, out)
}
