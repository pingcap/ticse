// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

use serde::{Deserialize, Serialize};
use tikv_util::config::ReadableSize;

#[derive(Clone, Copy, Serialize, Deserialize, PartialEq, Debug)]
#[serde(default)]
#[serde(rename_all = "kebab-case")]
pub struct FtsBuildOptions {
    pub max_l0_files: usize,
    pub max_l0_sizes: ReadableSize,
}

impl Default for FtsBuildOptions {
    fn default() -> Self {
        Self {
            max_l0_files: 4,
            max_l0_sizes: ReadableSize::mb(192),
        }
    }
}
