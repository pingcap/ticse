// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

use std::{sync::Arc, time::Duration};
use collections::{HashSet};
use pd_client::PdClient;

use crate::ReplicationWorkerConfig;
use crate::{Error, Result};
use crate::util::post_to_ticdc;

/// ServiceSafepointManager manages service safepoints for changefeeds.
///
/// Ref: https://github.com/pingcap/tiflow/blob/release-8.5/pkg/txnutil/gc/doc.go
pub(crate) struct ServiceSafepointManager {
    merged_store_id: u64,
    pd: Arc<dyn PdClient>,
    create_changefeed_ttl: Duration,
    gc_ttl: Duration,
    sync_checkpoint_interval: Duration,

    creating_changefeeds: HashSet<(u32 /* keyspace_id */, String /* changefeed_id */)>,
}

impl ServiceSafepointManager {
    pub(crate) fn new(
        merged_store_id: u64,
        pd: Arc<dyn PdClient>,
        config: &ReplicationWorkerConfig,
    ) -> Self {
        ServiceSafepointManager {
            merged_store_id,
            pd,
            create_changefeed_ttl: config.create_changefeed_gc_ttl.0,
            gc_ttl: config.gc_ttl.0,
            sync_checkpoint_interval: config.sync_changefeed_checkpoint_interval.0,
            creating_changefeeds: HashSet::default(),
        }
    }

    pub(crate) async fn ensure_changefeed_start_ts_safety(
        &mut self,
        keyspace_id: u32,
        changefeed_id: &str,
        start_ts: u64,
    ) -> Result<()> {
        let service_id = self.get_ensure_changefeed_service_id(changefeed_id);
        match self.pd.update_keyspace_service_safe_point(
            keyspace_id,
            service_id,
            start_ts.into(),
            self.create_changefeed_ttl,
        ).await {
            Ok(()) => {
                self.creating_changefeeds.insert((keyspace_id, changefeed_id.to_string()));
                Ok(())
            },
            Err(pd_client::Error::UnsafeServiceGcSafePoint { requested, current_minimal}) => {
                assert_eq!(requested.into_inner(), start_ts);
                Err(Error::StartTsBeforeGc {
                    start_ts,
                    gc_safe_point: current_minimal.into_inner(),
                })
            }
            Err(err) => Err(err.into()),
        }
    }

    pub(crate) async fn collect_checkpoint_ts(pd: Arc<dyn PdClient>, runtime: &tokio::runtime::Handle, cdc_addrs: Vec<(u32 /* keyspace_id */, Vec<String>)>) -> Result<()> {
        let sec_mgr = pd.get_security_mgr();
        let uri = sec_mgr
            .build_uri(format!("{}/api/v2/changefeeds", &cdc_addr))
            .unwrap();
        let res =
            post_to_ticdc(&tag, &client, &new_cdc_task_uri, req_body, crate::worker::is_err_retryable).await;

    }

    fn get_ensure_changefeed_service_id(&self, changefeed_id: &str) -> String {
        format!("rep-worker-{}-creating-{}", self.merged_store_id, changefeed_id)
    }

    fn get_gc_service_id(&self) -> String {
        format!("rep-worker-{}", self.merged_store_id)
    }
}
