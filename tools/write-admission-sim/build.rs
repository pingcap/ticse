// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{env, fs, path::PathBuf};

use sha2::{Digest, Sha256};

fn main() {
    println!("cargo:rerun-if-env-changed=CSE_SOURCE_ROOT");
    let root = env::var_os("CSE_SOURCE_ROOT").map_or_else(
        || PathBuf::from(env::var_os("CARGO_MANIFEST_DIR").unwrap()).join("../.."),
        PathBuf::from,
    );
    let source = root.join("src/storage/txn/write_admission/controller.rs");
    let source = source.canonicalize().unwrap_or_else(|_| {
        panic!(
            "missing {}: set CSE_SOURCE_ROOT to a checkout containing write admission",
            source.display()
        )
    });
    let bytes = fs::read(&source).expect("read production controller");
    println!("cargo:rerun-if-changed={}", source.display());
    println!("cargo:rustc-env=CONTROLLER_SOURCE={}", source.display());
    println!(
        "cargo:rustc-env=CONTROLLER_SHA256={:x}",
        Sha256::digest(bytes)
    );
    let manifest = PathBuf::from(env::var_os("CARGO_MANIFEST_DIR").unwrap());
    let mut model_hash = Sha256::new();
    for relative in [
        "build.rs",
        "Cargo.toml",
        "Cargo.lock",
        "src/main.rs",
        "src/config.rs",
        "src/simulation.rs",
        "templates/report.html",
    ] {
        let path = manifest.join(relative);
        println!("cargo:rerun-if-changed={}", path.display());
        model_hash.update(relative.as_bytes());
        model_hash.update([0]);
        model_hash.update(fs::read(path).expect("read simulator source"));
    }
    println!(
        "cargo:rustc-env=SIMULATOR_SHA256={:x}",
        model_hash.finalize()
    );
    // Compile the original file, including its unit tests. Never maintain a
    // simulator copy of the admission algorithm or patch the source checkout.
    let module = format!(
        "#[allow(dead_code)]\n#[path = {:?}]\npub mod controller;\n",
        source.to_str().expect("UTF-8 source path")
    );
    fs::write(
        PathBuf::from(env::var_os("OUT_DIR").unwrap()).join("production.rs"),
        module,
    )
    .expect("write build artifact");
}
