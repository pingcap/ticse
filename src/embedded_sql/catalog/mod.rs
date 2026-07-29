// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::sync::Arc;

use futures::future::BoxFuture;

use self::snapshot::CatalogSnapshot;
use super::{
    error::Result,
    tpcc::{check::CheckPlanId, schema::ValidatedDdl},
};

pub(crate) mod ddl;
pub(crate) mod records;
pub(crate) mod recovery;
pub(crate) mod snapshot;

pub(crate) use ddl::CatalogRuntime;

/// Narrow statement-execution capability for the process catalog runtime.
pub(crate) trait CatalogExecutionApi: Send + Sync {
    fn submit(&self, request: ValidatedDdl) -> BoxFuture<'_, Result<()>>;

    fn snapshot(&self) -> Result<Option<Arc<CatalogSnapshot>>>;

    fn record_insert(&self, rows: u64, mutations: u64);

    fn record_check(&self, plan: CheckPlanId);
}

impl CatalogExecutionApi for CatalogRuntime {
    fn submit(&self, request: ValidatedDdl) -> BoxFuture<'_, Result<()>> {
        Box::pin(CatalogRuntime::submit(self, request))
    }

    fn snapshot(&self) -> Result<Option<Arc<CatalogSnapshot>>> {
        CatalogRuntime::snapshot(self)
    }

    fn record_insert(&self, rows: u64, mutations: u64) {
        CatalogRuntime::record_insert(self, rows, mutations);
    }

    fn record_check(&self, plan: CheckPlanId) {
        CatalogRuntime::record_check(self, plan);
    }
}

pub(crate) type CatalogExecutionHandle = Arc<dyn CatalogExecutionApi>;
