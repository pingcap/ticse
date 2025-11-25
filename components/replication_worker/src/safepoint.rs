// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

//! ServiceSafepointManager manages service safepoints for changefeeds.
//!
//! Ref: https://github.com/pingcap/tiflow/blob/release-8.5/pkg/txnutil/gc/doc.go

#![allow(dead_code)]

use std::{fmt, sync::Arc, time::Duration};

use collections::{HashMap, HashMapEntry};
use pd_client::PdClient;
use security::HttpClient;
use tikv_util::{box_err, box_try, box_try_join, error, info, warn, worker::{Runnable, RunnableWithTimer}};
use txn_types::TimeStamp;
use crate::{
    metrics::{REP_KEYSPACE_SERVICE_SAFEPOINT, REP_SYNC_SAFEPOINT_COUNTER},
    ticdc_util::ReplicationTaskList,
    util::read_from_ticdc,
    Error, KeyspaceStates, ReplicationWorkerConfig, Result, SafepointConfig,
};
use crate::ticdc_util::ReplicationTaskItem;

#[derive(Default)]
pub(crate) struct KeyspaceChangefeeds {
    pub(crate) cdc_addr: String,

    /// The `state` is `None` when the changefeed is just created and not synced with TiCDC yet. Also used to remove the "ensure_start_ts" safepoint.
    pub(crate) feeds: HashMap<String /* changefeed_id */, Option<String> /* state */>,
}

impl From<&KeyspaceStates> for KeyspaceChangefeeds {
    fn from(states: &KeyspaceStates) -> Self {
        KeyspaceChangefeeds {
            cdc_addr: states.cdc_addr.clone(),
            feeds: states
                .feeds
                .iter()
                .map(|(k, _)| (k.clone(), None))
                .collect(),
        }
    }
}

pub(crate) struct ServiceSafepointManager {
    config: SafepointConfig,

    merged_store_id: u64,
    pd: Arc<dyn PdClient>,
    runtime: tokio::runtime::Handle,
    http_client: HttpClient,

    keyspaces: HashMap<u32 /* keyspace_id */, KeyspaceChangefeeds>,
}

impl ServiceSafepointManager {
    pub(crate) fn new(
        merged_store_id: u64,
        pd: Arc<dyn PdClient>,
        rep_config: &ReplicationWorkerConfig,
        runtime: tokio::runtime::Handle,
        keyspaces: HashMap<u32 /* keyspace_id */, KeyspaceChangefeeds>,
    ) -> Self {
        let http_client = pd
            .get_security_mgr()
            .http_client(hyper::Client::builder())
            .unwrap();
        ServiceSafepointManager {
            config: rep_config.safepoint.clone(),
            merged_store_id,
            pd,
            runtime,
            http_client,
            keyspaces,
        }
    }

    fn keyspace(&self, keyspace_id: u32) -> &KeyspaceChangefeeds {
        self.keyspaces.get(&keyspace_id).unwrap()
    }

    fn mut_keyspace(&mut self, keyspace_id: u32) -> &mut KeyspaceChangefeeds {
        self.keyspaces.get_mut(&keyspace_id).unwrap()
    }

    pub(crate) fn ensure_changefeed_start_ts_safety(
        &mut self,
        keyspace_id: u32,
        feed_id: &str,
        start_ts: u64,
    ) -> Result<()> {
        let keyspace_str = keyspace_id.to_string();
        let service_id = self.get_ensure_start_ts_service_id(feed_id);
        match self
            .runtime
            .block_on(self.pd.update_keyspace_service_safe_point(
                keyspace_id,
                service_id,
                start_ts.into(),
                self.config.create_changefeed_gc_ttl.0,
            )) {
            Ok(new_safepoint) => {
                self.mut_keyspace(keyspace_id)
                    .feeds
                    .insert(feed_id.into(), None);

                info!("ServiceSafepointManager: ensure_changefeed_start_ts_safety ok";
                    "keyspace" => keyspace_id, "start_ts" => start_ts, "new_safepoint" => new_safepoint);
                REP_SYNC_SAFEPOINT_COUNTER
                    .with_label_values(&[
                        "ok",
                        &keyspace_str,
                        "ensure_start_ts_safepoint",
                    ])
                    .inc();
                Ok(())
            }
            Err(pd_client::Error::UnsafeServiceGcSafePoint {
                requested,
                current_minimal,
            }) => {
                debug_assert_eq!(requested.into_inner(), start_ts);
                warn!("ServiceSafepointManager: ensure_changefeed_start_ts_safety: start_ts before GC";
                    "keyspace" => keyspace_id, "start_ts" => start_ts, "current" => current_minimal);
                REP_SYNC_SAFEPOINT_COUNTER
                    .with_label_values(&[
                        "warn",
                        &keyspace_str,
                        "start_ts_before_gc",
                    ])
                    .inc();
                Err(Error::StartTsBeforeGc {
                    start_ts,
                    gc_safe_point: current_minimal.into_inner(),
                })
            }
            Err(err) => {
                info!("ServiceSafepointManager: ensure_changefeed_start_ts_safety failed: {:?}", err;
                    "keyspace" => keyspace_id, "start_ts" => start_ts);
                REP_SYNC_SAFEPOINT_COUNTER
                    .with_label_values(&[
                        "error",
                        &keyspace_str,
                        "ensure_start_ts_safepoint",
                    ])
                    .inc();
                Err(err.into())
            },
        }
    }

    pub(crate) fn remove_changefeed_safepoint(&mut self, keyspace_id: u32, feed_id: &str) {
        if let Some(state) = self.mut_keyspace(keyspace_id).feeds.remove(feed_id) {
            if state.is_none() {
                self.remove_ensure_start_ts_safepoint(keyspace_id, feed_id);
            }

            if self.keyspace(keyspace_id).feeds.is_empty() {
                self.remove_keyspace_safepoint(keyspace_id);
            }
        }
    }

    pub(crate) fn remove_ensure_start_ts_safepoint(&self, keyspace_id: u32, feed_id: &str) {
        let keyspace_str = keyspace_id.to_string();
        let service_id = self.get_ensure_start_ts_service_id(feed_id);
        match self.runtime.block_on(
            self.pd
                .remove_keyspace_service_safe_point(keyspace_id, service_id.clone()),
        ) {
            Ok(new_safepoint) => {
                info!("ServiceSafepointManager: remove_ensure_start_ts_safepoint ok";
                    "keyspace" => keyspace_id, "changefeed" => feed_id, "service_id" => service_id,
                    "new_safepoint" => new_safepoint);
                REP_SYNC_SAFEPOINT_COUNTER
                    .with_label_values(&[
                        "ok",
                        &keyspace_str,
                        "remove_ensure_start_ts_safepoint",
                    ])
                    .inc();
            }
            Err(err) => {
                // TODO: retry on error.
                warn!("ServiceSafepointManager: remove_ensure_start_ts_safepoint failed: {:?}", err;
                    "keyspace" => keyspace_id, "changefeed" => feed_id, "service_id" => service_id);
                REP_SYNC_SAFEPOINT_COUNTER
                    .with_label_values(&[
                        "warn",
                        &keyspace_str,
                        "remove_ensure_start_ts_safepoint",
                    ])
                    .inc();
            }
        }
    }

    pub(crate) fn remove_keyspace_safepoint(&mut self, keyspace_id: u32) {
        let keyspace_str = keyspace_id.to_string();
        match self.runtime.block_on(
            self.pd
                .remove_keyspace_service_safe_point(keyspace_id, self.get_gc_service_id()),
        ) {
            Ok(new_safepoint) => {
                info!("ServiceSafepointManager: remove_keyspace_safepoint ok";
                    "keyspace" => keyspace_id, "new_safepoint" => new_safepoint);
                REP_SYNC_SAFEPOINT_COUNTER
                    .with_label_values(&[
                        "ok",
                        &keyspace_str,
                        "remove_keyspace_safepoint",
                    ])
                    .inc();
            }
            Err(err) => {
                // TODO: retry on error.
                warn!("ServiceSafepointManager: remove_keyspace_safepoint failed: {:?}", err; "keyspace" => keyspace_id);
                REP_SYNC_SAFEPOINT_COUNTER
                    .with_label_values(&[
                        "warn",
                        &keyspace_str,
                        "remove_keyspace_safepoint",
                    ])
                    .inc();
            }
        }
    }

    async fn update_keyspace_safepoint(
        pd: &dyn PdClient,
        keyspace_id: u32,
        gc_service_id: String,
        min_checkpoint_ts: u64,
        gc_ttl: Duration,
    ) {
        let keyspace_str = keyspace_id.to_string();
        match pd
            .update_keyspace_service_safe_point(
                keyspace_id,
                gc_service_id,
                min_checkpoint_ts.into(),
                gc_ttl,
            )
            .await
        {
            Ok(new_safepoint) => {
                info!("ServiceSafepointManager: update keyspace safepoint ok";
                    "keyspace" => keyspace_id, "min_checkpoint_ts" => min_checkpoint_ts, "new" => new_safepoint);
                REP_SYNC_SAFEPOINT_COUNTER
                    .with_label_values(&[
                        "ok",
                        &keyspace_str,
                        "update_keyspace_safepoint",
                    ])
                    .inc();
                REP_KEYSPACE_SERVICE_SAFEPOINT
                    .with_label_values(&[&keyspace_str])
                    .set(new_safepoint as i64);
            }
            Err(pd_client::Error::UnsafeServiceGcSafePoint {
                    requested, current_minimal
                }) => {
                // TODO: Stop the replication ?
                debug_assert_eq!(requested.into_inner(), min_checkpoint_ts);
                error!("ServiceSafepointManager: unsafe service safepoint";
                    "keyspace" => keyspace_id, "min_checkpoint_ts" => min_checkpoint_ts, "current" => current_minimal);
                REP_SYNC_SAFEPOINT_COUNTER
                    .with_label_values(&[
                        "fatal",
                        &keyspace_str,
                        "unsafe_safepoint",
                    ])
                    .inc();
            }
            Err(err) => {
                warn!("ServiceSafepointManager: update_keyspace_safepoint failed: {:?}", err;
                    "keyspace" => keyspace_id, "min_checkpoint_ts" => min_checkpoint_ts);
                REP_SYNC_SAFEPOINT_COUNTER
                    .with_label_values(&[
                        "warn",
                        &keyspace_str,
                        "update_keyspace_safepoint",
                    ])
                    .inc();
            }
        }
    }

    fn sync_ticdc(&mut self) -> Result<()> {
        let all_feeds = box_try!(
            self.runtime
                .block_on(self.sync_all_changefeeds_from_ticdc())
        );
        let mut created_feeds = vec![];
        for (keyspace_id, feeds) in all_feeds {
            let ks = self.mut_keyspace(keyspace_id);
            for feed in feeds {
                let feed_id = feed.id.clone();
                match ks.feeds.entry(feed_id.clone()) {
                    HashMapEntry::Occupied(mut e) => {
                        let previous = e.get_mut().replace(feed.state);
                        if previous.is_none() {
                            // The changefeed is created and synced now.
                            created_feeds.push((keyspace_id, feed_id));
                        }
                    }
                    HashMapEntry::Vacant(e) => {
                        warn!("ServiceSafepointManager: unknown changefeed: {:?}", feed; "keyspace" => keyspace_id);
                        REP_SYNC_SAFEPOINT_COUNTER
                            .with_label_values(&[
                                "warn",
                                &keyspace_id.to_string(),
                                "unknown_changefeed",
                            ])
                            .inc();
                    }
                }
            }
        }

        for (keyspace_id, feed_id) in created_feeds {
            self.remove_ensure_start_ts_safepoint(keyspace_id, &feed_id);
        }

        Ok(())
    }

    pub(crate) async fn sync_all_changefeeds_from_ticdc(
        &self,
    ) -> Result<
        Vec<(
            u32,         // keyspace_id
            Vec<ReplicationTaskItem>,
        )>,
    > {
        let pd = self.pd.clone();
        let http_client = self.http_client.clone();
        let gc_service_id = self.get_gc_service_id();
        let gc_ttl = self.config.gc_ttl.0;
        let timeout = self.config.sync_ticdc_timeout.0;

        let mut join_set = tokio::task::JoinSet::new();
        let cdc_addrs = self.keyspaces.iter().filter_map(|(&keyspace_id, ks)| {
            (!ks.feeds.is_empty()).then(|| (keyspace_id, ks.cdc_addr.clone()))
        });
        for (keyspace_id, cdc_addr) in cdc_addrs {
            let pd = pd.clone();
            let http_client = http_client.clone();
            let gc_service_id = gc_service_id.clone();
            let sub_task = async move {
                let res_feeds = Self::sync_changefeeds_from_ticdc(
                    pd.as_ref(),
                    keyspace_id,
                    gc_service_id,
                    gc_ttl,
                    &cdc_addr,
                    &http_client,
                    timeout,
                )
                .await;
                (keyspace_id, res_feeds)
            };
            join_set.spawn(sub_task);
        }

        let mut all_feeds = vec![];
        while let Some(res) = join_set.join_next().await {
            let (keyspace_id, res_feeds) = box_try_join!(res);
            match res_feeds {
                Ok(feeds) => {
                    all_feeds.push((keyspace_id, feeds));
                }
                Err(err) => {
                    warn!("ServiceSafepointManager: sync_changefeeds_from_ticdc failed: {:?}", err; "keyspace" => keyspace_id);
                    REP_SYNC_SAFEPOINT_COUNTER
                        .with_label_values(&[
                            "error",
                            &keyspace_id.to_string(),
                            "sync_changefeeds",
                        ])
                        .inc();
                }
            }
        }
        Ok(all_feeds)
    }

    async fn get_changefeeds_from_ticdc(
        pd: &dyn PdClient,
        keyspace_id: u32,
        cdc_addr: &str,
        http_client: &HttpClient,
        timeout: Duration,
    ) -> Result<ReplicationTaskList> {
        let sec_mgr = pd.get_security_mgr();
        let uri = sec_mgr
            .build_uri(format!("{}/api/v2/changefeeds", cdc_addr))
            .unwrap();
        let resp = read_from_ticdc(
            "get_changefeeds_from_ticdc",
            http_client,
            uri,
            timeout,
            Duration::from_millis(200),
            |_| false,
        )
        .await?;
        let changefeed_list =
            serde_json::from_slice::<ReplicationTaskList>(&resp).map_err(|e| -> Error {
                let err_msg = format!("failed to parse changefeeds response: {:?}", e);
                debug_assert!(false, "{}", err_msg);
                box_err!("{}", err_msg)
            })?;
        info!("ServiceSafepointManager: changefeed list: {:?}", changefeed_list; "keyspace_id" => keyspace_id);
        debug_assert_eq!(changefeed_list.items.len(), changefeed_list.total);
        Ok(changefeed_list)
    }


    async fn sync_changefeeds_from_ticdc(
        pd: &dyn PdClient,
        keyspace_id: u32,
        gc_service_id: String,
        gc_ttl: Duration,
        cdc_addr: &str,
        http_client: &HttpClient,
        timeout: Duration,
    ) -> Result<Vec<ReplicationTaskItem>> {
        let keyspace_str = keyspace_id.to_string();
        match Self::get_changefeeds_from_ticdc(pd, keyspace_id, cdc_addr, http_client, timeout)
            .await
        {
            Ok(feeds_list) => {
                let now = TimeStamp::now();
                let (feeds, expired_feeds): (Vec<_>, Vec<_>) = feeds_list.items.into_iter().partition(|x| now.duration_since(TimeStamp::new(x.checkpoint_tso)) <= gc_ttl);

                if !expired_feeds.is_empty() {
                    // TiCDC should stop the changefeed as well.
                    // TODO: Actively stop the changefeed ?
                    warn!("ServiceSafepointManager: expired changefeeds: {:?}", expired_feeds; "keyspace" => keyspace_id);
                    REP_SYNC_SAFEPOINT_COUNTER
                        .with_label_values(&[
                            "warn",
                            &keyspace_str,
                            "changefeed_expired",
                        ])
                        .inc_by(expired_feeds.len() as u64);
                }

                let min_checkpoint_ts_opt = feeds.iter().map(|x| x.checkpoint_tso).min();
                if let Some(min_checkpoint_ts) = min_checkpoint_ts_opt {
                    info!("ServiceSafepointManager: sync_changefeeds";
                        "min_checkpoint_ts" => min_checkpoint_ts, "feeds" => ?feeds, "keyspace" => keyspace_id);
                    Self::update_keyspace_safepoint(
                        pd,
                        keyspace_id,
                        gc_service_id,
                        min_checkpoint_ts,
                        gc_ttl,
                    ).await;
                }
                Ok(feeds)
            }
            Err(err) => {
                warn!("ServiceSafepointManager: get_changefeeds_from_ticdc failed: {:?}", err; "keyspace" => keyspace_id);
                REP_SYNC_SAFEPOINT_COUNTER
                    .with_label_values(&["warn", &keyspace_str, "get_changefeeds_from_ticdc"])
                    .inc();
                Err(err)
            }
        }
    }

    async fn sync_keyspace_safepoint(
        pd: &dyn PdClient,
        keyspace_id: u32,
        cdc_addr: &str,
        gc_service_id: String,
        gc_ttl: Duration,
        http_client: &HttpClient,
        timeout: Duration,
    ) -> Option<Vec<String> /* changefeed_ids */> {
        let res = match Self::get_changefeeds_from_ticdc(
            pd,
            keyspace_id,
            &cdc_addr,
            &http_client,
            timeout,
        )
        .await
        {
            Ok(res) => res,
            Err(err) => {
                error!("ServiceSafepointManager: get_keyspace_changefeeds failed: {:?}", err; "keyspace" => keyspace_id);
                REP_SYNC_SAFEPOINT_COUNTER
                    .with_label_values(&[
                        "error",
                        &keyspace_id.to_string(),
                        "get_keyspace_changefeeds",
                    ])
                    .inc();
                None
            }
        };
        if let Some((min_checkpoint_ts, changefeed_ids)) = res {
            match pd
                .update_keyspace_service_safe_point(
                    keyspace_id,
                    gc_service_id,
                    min_checkpoint_ts.into(),
                    gc_ttl,
                )
                .await
            {
                Ok(_) => {
                    info!("ServiceSafepointManager: update_keyspace_service_safe_point: {}", min_checkpoint_ts; "keyspace" => keyspace_id);
                    REP_SYNC_SAFEPOINT_COUNTER
                        .with_label_values(&["info", &keyspace_id.to_string(), "update_safepoint"])
                        .inc();
                }
                Err(err @ pd_client::Error::UnsafeServiceGcSafePoint { .. }) => {
                    // TODO: Stop the replication ?
                    error!("ServiceSafepointManager: update_keyspace_service_safe_point failed: {:?}", err; "keyspace" => keyspace_id, "min_checkpoint_ts" => min_checkpoint_ts);
                    REP_SYNC_SAFEPOINT_COUNTER
                        .with_label_values(&["fatal", &keyspace_id.to_string(), "unsafe_safepoint"])
                        .inc();
                }
                Err(err) => {
                    error!("ServiceSafepointManager: update_keyspace_service_safe_point failed: {:?}", err; "keyspace" => keyspace_id, "min_checkpoint_ts" => min_checkpoint_ts);
                    REP_SYNC_SAFEPOINT_COUNTER
                        .with_label_values(&["error", &keyspace_id.to_string(), "update_safepoint"])
                        .inc();
                }
            }
            Some(changefeed_ids)
        } else {
            None
        }
    }

    fn get_ensure_start_ts_service_id(&self, changefeed_id: &str) -> String {
        format!(
            "rep-worker-{}-creating-{}",
            self.merged_store_id, changefeed_id
        )
    }

    fn get_gc_service_id(&self) -> String {
        format!("rep-worker-{}", self.merged_store_id)
    }
}

pub(crate) enum ServiceSafepointTask {
    EnsureChangefeedStartTs {
        keyspace_id: u32,
        changefeed_id: String,
        start_ts: u64,
        cb: Box<dyn FnOnce(Result<()>) + Send>,
    },
    RemoveChangefeedSafepoint {
        keyspace_id: u32,
        changefeed_id: String,
    },
    AddKeyspace {
        keyspace_id: u32,
        cdc_addr: String,
    },
    RemoveKeyspace {
        keyspace_id: u32,
    },
}

impl fmt::Display for ServiceSafepointTask {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ServiceSafepointTask::EnsureChangefeedStartTs { .. } => {
                write!(f, "EnsureChangefeedStartTs")
            }
            ServiceSafepointTask::RemoveChangefeedSafepoint { .. } => {
                write!(f, "RemoveChangefeedSafepoint")
            }
            ServiceSafepointTask::AddKeyspace { .. } => write!(f, "AddKeyspace"),
            ServiceSafepointTask::RemoveKeyspace { .. } => write!(f, "RemoveKeyspace"),
        }
    }
}

impl Runnable for ServiceSafepointManager {
    type Task = ServiceSafepointTask;

    fn run(&mut self, task: Self::Task) {
        match task {
            ServiceSafepointTask::AddKeyspace {
                keyspace_id,
                cdc_addr,
            } => {
                if self.keyspaces.contains_key(&keyspace_id) {
                    warn!(
                        "ServiceSafepointManager: add keyspace: keyspace exists: {}",
                        keyspace_id
                    );
                    debug_assert!(false);
                    // Overwrite cdc_addr for safety.
                    self.mut_keyspace(keyspace_id).cdc_addr = cdc_addr;
                    return;
                }
                self.keyspaces.insert(
                    keyspace_id,
                    KeyspaceChangefeeds {
                        cdc_addr,
                        feeds: HashMap::default(),
                    },
                );
            }
            ServiceSafepointTask::RemoveKeyspace { keyspace_id } => {
                let previous = self.keyspaces.remove(&keyspace_id);
                if previous.is_some() {
                    // Remove again for safety.
                    self.remove_keyspace_safepoint(keyspace_id);
                } else {
                    debug_assert!(false, "keyspace not found: {}", keyspace_id);
                }
            }
            ServiceSafepointTask::EnsureChangefeedStartTs {
                keyspace_id,
                changefeed_id,
                start_ts,
                cb,
            } => {
                if !self.keyspaces.contains_key(&keyspace_id) {
                    let err = box_err!("keyspace not found: {}", keyspace_id);
                    cb(Err(err));
                    return;
                }
                let res =
                    self.ensure_changefeed_start_ts_safety(keyspace_id, &changefeed_id, start_ts);
                cb(res);
            }
            ServiceSafepointTask::RemoveChangefeedSafepoint {
                keyspace_id,
                changefeed_id,
            } => {
                if !self.keyspaces.contains_key(&keyspace_id) {
                    warn!(
                        "ServiceSafepointManager: remove changefeed safepoint: keyspace not found: {}",
                        keyspace_id
                    );
                    return;
                }
                self.remove_changefeed_safepoint(keyspace_id, &changefeed_id);
            }
        }
    }
}

impl RunnableWithTimer for ServiceSafepointManager {
    fn on_timeout(&mut self) {
        let _ = self.sync_ticdc();
    }

    fn get_interval(&self) -> Duration {
        self.config.sync_safepoint_interval.0
    }
}
