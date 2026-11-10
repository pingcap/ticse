// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

//! Service safe point operations shared by backup schedulers. Callers own
//! renewal timing and decide when successful backups permit advancement.

use std::time::Duration;

use pd_client::PdClient;
use slog_global::info;

use crate::error::{Error, Result};

/// Bounds how long a stopped backup owner can block GC without renewal.
pub const SERVICE_SAFE_POINT_TTL: Duration = Duration::from_secs(12 * 60 * 60);

/// Identifies a backup owner's service barrier in PD. This value owns no task
/// or lease; dropping it does not remove the barrier.
#[derive(Clone, Copy, Debug)]
pub enum GcService {
    /// A cluster-wide service safe point.
    Cluster { name: &'static str },
    /// A service safe point scoped to one keyspace.
    Keyspace {
        name: &'static str,
        keyspace_id: u32,
    },
}

impl GcService {
    /// Pins the earliest available boundary, reclaiming any surviving barrier.
    /// Only initialization adopts PD's newer boundary when history is
    /// unavailable.
    pub async fn pin(self, pd: &dyn PdClient) -> Result<u64> {
        let mut safe_point = match self {
            Self::Cluster { .. } => pd.get_gc_safe_point().await?,
            // Probe from the earliest nonzero timestamp for a keyspace barrier.
            Self::Keyspace { .. } => 1,
        };
        loop {
            match self.update(pd, safe_point).await {
                Ok(()) => {
                    info!("backup service safe point pinned"; "service" => ?self, "safepoint" => safe_point);
                    return Ok(safe_point);
                }
                Err(Error::PdError(pd_client::Error::UnsafeServiceGcSafePoint {
                    current_minimal,
                    ..
                })) => {
                    safe_point = current_minimal.into_inner();
                    info!("backup service safe point advanced before it was pinned";
                        "service" => ?self, "current" => safe_point);
                }
                Err(err) => return Err(err),
            }
        }
    }

    /// Renews or advances a barrier with the shared TTL. A lost boundary is
    /// returned as an error so callers cannot silently accept a history gap.
    pub async fn update(self, pd: &dyn PdClient, safe_point: u64) -> Result<()> {
        self.set(pd, safe_point, SERVICE_SAFE_POINT_TTL).await
    }

    /// Explicitly releases the owner's barrier without affecting other
    /// services.
    pub async fn remove(self, pd: &dyn PdClient) -> Result<()> {
        self.set(pd, u64::MAX, Duration::ZERO).await
    }

    async fn set(self, pd: &dyn PdClient, safe_point: u64, ttl: Duration) -> Result<()> {
        match self {
            Self::Cluster { name } => {
                pd.update_service_safe_point(name.to_owned(), safe_point.into(), ttl)
                    .await?;
            }
            Self::Keyspace { name, keyspace_id } => {
                pd.update_keyspace_service_safe_point(
                    keyspace_id,
                    name.to_owned(),
                    safe_point.into(),
                    ttl,
                )
                .await?;
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use futures::executor::block_on;
    use test_pd_client::TestPdClient;

    #[test]
    fn test_gc_cluster_pin_reclaims_existing_service_boundary() {
        test_util::init_log_for_test();
        let pd = TestPdClient::new(1, false);
        pd.set_bootstrap(true);
        pd.set_gc_safe_point(1000).unwrap();
        let service = super::GcService::Cluster { name: "test_gc" };
        assert_eq!(block_on(service.pin(&pd)).unwrap(), 1000);
        block_on(service.update(&pd, 2000)).unwrap();
        assert_eq!(block_on(service.pin(&pd)).unwrap(), 2000);
    }
}
