// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Session-owned TPCC transaction identity and execute-time locality guard.

// Run-plan execution is connected in later U7 operator steps.
#![allow(dead_code)]

use super::plan::LocalTpccPlan;
use crate::embedded_sql::{
    catalog::snapshot::CatalogIdentity,
    error::{Error, Result},
    executor::ExecutionTransaction,
    metrics::{TpccRunMetricProof, record_tpcc_run_proof},
    types::CatalogErrorKind,
};

#[derive(Default)]
pub(crate) struct TpccTransactionContext {
    catalog_identity: Option<CatalogIdentity>,
}

impl TpccTransactionContext {
    /// Installs the first plan identity and validates every plan against the
    /// immutable catalog and U4 pin before an operator may access Storage.
    pub(crate) fn validate_plan(
        &mut self,
        transaction: &dyn ExecutionTransaction,
        plan: &LocalTpccPlan,
    ) -> Result<()> {
        let catalog_result = if self
            .catalog_identity
            .as_ref()
            .is_some_and(|identity| identity != plan.catalog_identity())
        {
            Err(catalog_conflict())
        } else {
            plan.validate_catalog(plan.catalog())
        };
        record_tpcc_run_proof(TpccRunMetricProof::Catalog, catalog_result.as_ref().err());
        catalog_result?;

        let group_result = plan
            .catalog()
            .matches_data_group(transaction.group())
            .then_some(())
            .ok_or_else(catalog_conflict);
        record_tpcc_run_proof(TpccRunMetricProof::Group, group_result.as_ref().err());
        group_result?;

        let locality_result = transaction.validate_locality();
        record_tpcc_run_proof(TpccRunMetricProof::Locality, locality_result.as_ref().err());
        locality_result?;
        if self.catalog_identity.is_none() {
            self.catalog_identity = Some(plan.catalog_identity().clone());
        }
        Ok(())
    }

    #[cfg(test)]
    pub(crate) fn catalog_identity(&self) -> Option<&CatalogIdentity> {
        self.catalog_identity.as_ref()
    }
}

fn catalog_conflict() -> Error {
    Error::Catalog {
        kind: CatalogErrorKind::VersionConflict,
    }
}
