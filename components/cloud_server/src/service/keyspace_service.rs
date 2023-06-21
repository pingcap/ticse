// Copyright 2023 TiKV Project Authors. Licensed under Apache-2.0.

use std::sync::Arc;

use pd_client::PdClient;
#[derive(Clone)]
pub struct KeyspaceManagerService {
    pd_client: Arc<dyn PdClient>,
    // record watch revision
}

impl KeyspaceManagerService {
    /// Constructs a new `Service` with `KeyspaceManagerService` and a
    /// `RpcClient`
    pub fn new(pd_client: Arc<dyn PdClient>) -> KeyspaceManagerService {
        KeyspaceManagerService { pd_client }
    }
}

impl KeyspaceManagerService {
    pub async fn watch_gc_safepoint_v2(&mut self) {
        info!("start watch_gc_safepoint_v2");
        self.pd_client.keep_watch_gc_safepoint_v2().await;
    }
}
