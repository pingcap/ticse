// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Bounded MySQL protocol and local SQL execution inside `tikv-server`.
//!
//! This module consumes only the object-safe local transaction API. Storage,
//! MVCC, Raft, engine, PD, and remote-client ownership remain outside this
//! boundary.

mod auth;
mod bootstrap;
mod catalog;
mod config;
mod error;
mod executor;
mod membership;
mod metrics;
mod parser;
mod plan;
mod protocol;
mod server;
mod session;
mod sysbench;
mod tpcc;
mod types;

pub use self::{
    bootstrap::{
        CatalogBootstrapError, CatalogBootstrapErrorKind, CatalogBootstrapReader,
        CatalogBootstrapReaderHandle, CatalogBootstrapRequest, CatalogBootstrapRow,
    },
    config::{Config, SysbenchConfig, TpccConfig},
    error::{Error, Result},
    membership::{
        AbortMembershipRequest, AbortMembershipResponse, CommitMembershipRequest,
        CommitMembershipResponse, GetMembershipRequest, GetMembershipResponse, Membership,
        MembershipApi, MembershipApiHandle, MembershipCallCounts, MembershipCallMetrics,
        MembershipCallOperation, MembershipCallOutcome, MembershipCapacity,
        MembershipCapacityAction, MembershipCapacityDimension, MembershipCapacityState,
        MembershipError, MembershipErrorKind, MembershipFragmentBinding, MembershipIdentity,
        MembershipMember, MembershipOperationToken, MembershipPartitionMethod,
        MembershipPartitioning, MembershipPlacement, MembershipPlacementConstraint,
        MembershipPlacementOperator, MembershipPolicy, MembershipRegionBinding, MembershipResult,
        MembershipSnapshot, MembershipState, PendingMembershipOperation, PrepareMembershipOutcome,
        PrepareMembershipRequest, PrepareMembershipResponse,
    },
    server::EmbeddedSqlServer,
    types::{
        CatalogErrorKind, CatalogLifecycleState, CheckErrorKind, DdlErrorKind, ErrorClass,
        EvidenceSnapshot, RecoveryErrorKind, RowErrorKind, ShutdownReport, TpccEvidenceSnapshot,
    },
};

#[cfg(test)]
mod tests {
    use std::error::Error as StdError;

    use super::*;

    fn assert_public_error(_: Result<()>) {}

    #[test]
    fn embedded_sql_public_boundary_is_minimal_and_redacted() {
        assert_public_error(Ok(()));

        let error = Error::from(std::io::Error::other(
            "sensitive-sql-key-value-and-password",
        ));
        assert!(
            !error
                .to_string()
                .contains("sensitive-sql-key-value-and-password")
        );
        assert!(!format!("{error:?}").contains("sensitive-sql-key-value-and-password"));
        assert!(StdError::source(&error).is_some());
    }
}
