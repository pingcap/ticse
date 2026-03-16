// Copyright 2024 TiKV Project Authors. Licensed under Apache-2.0.

use std::io::{self, Result};

pub fn monitor_system_psi<S: Into<String>>(_: S) -> Result<()> {
    Ok(())
}
