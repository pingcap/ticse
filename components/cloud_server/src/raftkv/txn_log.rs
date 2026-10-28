// Copyright 2026 PingCAP, Inc.

//! Checks on the fields actually written to the existing custom-log format.
//! Transaction semantics and duplicate request handling remain with producers.

use std::convert::TryFrom;

use super::{Error, Result};

pub(super) fn invalid(reason: &str) -> Error {
    Error::InvalidRequest(format!("invalid transaction custom log: {reason}"))
}

pub(super) fn check_entry_len(key_len: usize, value_len: usize) -> Result<()> {
    u16::try_from(key_len).map_err(|_| invalid("key exceeds custom-log length limit"))?;
    u32::try_from(value_len).map_err(|_| invalid("value exceeds custom-log length limit"))?;
    Ok(())
}

#[cfg(test)]
mod producer_tests;
#[cfg(test)]
mod tests;
