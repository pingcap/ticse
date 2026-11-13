// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

//! Records renewal timing and scripts RPC outcomes without implementing a GC
//! model.

use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
    time::Duration,
};

use pd_client::{PdClient, PdFuture};
use security::{GetSecurityManager, SecurityManager};
use txn_types::TimeStamp;

/// The complete observed renewal request, independent of scenario identities.
#[derive(Clone)]
pub struct Renewal {
    pub keyspace: u32,
    pub service: String,
    pub safe_point: u64,
    pub ttl: Duration,
}

#[derive(Default)]
struct Renewals {
    calls: Vec<Renewal>,
    responses: BTreeMap<usize, pd_client::Result<u64>>,
}

/// A timing probe: ordinary renewals succeed, explicitly scripted calls return
/// their RPC result.
#[derive(Default)]
pub struct GcProbe(Mutex<Renewals>);

impl GcProbe {
    /// Overrides the RPC result for a one-based renewal call.
    pub fn respond_on(&self, call: usize, response: pd_client::Result<u64>) {
        self.0.lock().unwrap().responses.insert(call, response);
    }

    /// Returns the observed safe points and TTLs in request order.
    pub fn updates(&self) -> Vec<Renewal> {
        self.0.lock().unwrap().calls.clone()
    }
}

impl GetSecurityManager for GcProbe {
    fn get_security_mgr(&self) -> Arc<SecurityManager> {
        Arc::default()
    }
}

impl PdClient for GcProbe {
    fn update_keyspace_service_safe_point(
        &self,
        keyspace: u32,
        name: String,
        safe_point: TimeStamp,
        ttl: Duration,
    ) -> PdFuture<u64> {
        let mut renewals = self.0.lock().unwrap();
        renewals.calls.push(Renewal {
            keyspace,
            service: name,
            safe_point: safe_point.into_inner(),
            ttl,
        });
        let call = renewals.calls.len();
        let response = renewals
            .responses
            .remove(&call)
            .unwrap_or(Ok(safe_point.into_inner()));
        Box::pin(std::future::ready(response))
    }
}
