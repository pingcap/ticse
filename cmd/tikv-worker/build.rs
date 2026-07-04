// Copyright 2025 PingCAP, Inc.

fn main() {
    println!(
        "cargo:rustc-env=TIKV_BUILD_TIME={}",
        chrono::Utc::now().format("%Y-%m-%d %H:%M:%S")
    );
}
