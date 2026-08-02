// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Closed schema and statement inventory for the pinned Sysbench profile.
//!
//! This module deliberately owns no execution or storage capability. It is the
//! typed preflight boundary used by the catalog and local executor added in
//! later steps.

pub(crate) mod execution;
pub(crate) mod inventory;
pub(crate) mod parser;
pub(crate) mod plan;
pub(crate) mod schema;
