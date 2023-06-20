// Copyright 2023 TiKV Project Authors. Licensed under Apache-2.0.

use std::{sync::Arc, time::Duration};

use futures::{compat::Future01CompatExt, future, select, FutureExt, StreamExt};
use kvproto::pdpb::EventType;
use pd_client::PdClient;
use tikv_util::{error, timer::GLOBAL_TIMER_HANDLE};
#[derive(Clone)]
pub struct KeyspaceManagerService {
    pd_client: Arc<dyn PdClient>,
    // record watch revision
    revision: i64,
    test_flag: i64,
}

const RETRY_INTERVAL: Duration = Duration::from_secs(1); // to consistent with pd_client

impl KeyspaceManagerService {
    /// Constructs a new `Service` with `KeyspaceManagerService` and a
    /// `RpcClient`
    pub fn new(pd_client: Arc<dyn PdClient>) -> KeyspaceManagerService {
        KeyspaceManagerService {
            pd_client,
            revision: 0,
            test_flag: 0,
        }
    }
}

impl KeyspaceManagerService {
    pub async fn watch_gc_safepoint_v2(&mut self) {
        loop {
            match self.pd_client.watch_gc_safepoint_v2(self.revision) {
                Ok(mut stream) => {
                    while let Some(grpc_response) = stream.next().await {
                        match grpc_response {
                            Ok(r) => {
                                self.revision = r.get_revision();
                                r.get_events().iter()
                                    .for_each(|item| match item.get_type() {
                                        EventType::Put => {
                                            let keyspace_id = item.get_keyspace_id();
                                            let gc_safe_point =item.get_safe_point();
                                            debug!("watch safe point v2 changes, keyspace_id:{},gc_safe_point:{}", keyspace_id,gc_safe_point);
                                            self.pd_client.update_keyspace_gc_safepoint_v2(keyspace_id, gc_safe_point);
                                        },
                                        EventType::Delete => {
                                            let keyspace_id = item.get_keyspace_id();
                                            self.pd_client.remove_keyspace_gc_safepoint_v2(keyspace_id);
                                            debug!("watch safe point v2 deleted, keyspace_id:{}", keyspace_id);
                                        }
                                    });
                            }
                            Err(err) => {
                                error!("watch safe point v2 response error:{:?}", err);
                                let _ = GLOBAL_TIMER_HANDLE
                                    .delay(std::time::Instant::now() + RETRY_INTERVAL)
                                    .compat()
                                    .await;
                            }
                        }
                    }
                    debug!("watch gc safe point v2,done 01");
                }
                Err(err) => {
                    error!("watch safe point v2 error:{:?}", err);
                    let _ = GLOBAL_TIMER_HANDLE
                        .delay(std::time::Instant::now() + RETRY_INTERVAL)
                        .compat()
                        .await;
                }
            }
            debug!("watch gc safe point v2,done");
        }
    }

    pub async fn watch_gc_safepoint_v3(&mut self) {
        let mut is_shutdown = false;
        loop {
            match self.pd_client.watch_gc_safepoint_v2(self.revision) {
                Ok(mut stream) => {
                    loop {
                        select! {
                            result = stream.next().fuse() => {
                                if let Some(result) = result {
                                    match result {
                                        Ok(r) => {
                                            self.revision = r.get_revision();
                                            r.get_events().iter()
                                            .for_each(|item| match item.get_type() {
                                                EventType::Put => {
                                                    let keyspace_id = item.get_keyspace_id();
                                                    let gc_safe_point =item.get_safe_point();
                                                    debug!("watch safe point v2 changes, keyspace_id:{},gc_safe_point:{}", keyspace_id,gc_safe_point);
                                                    self.pd_client.update_keyspace_gc_safepoint_v2(keyspace_id, gc_safe_point);
                                                },
                                                EventType::Delete => {
                                                    let keyspace_id = item.get_keyspace_id();
                                                    self.pd_client.remove_keyspace_gc_safepoint_v2(keyspace_id);
                                                    debug!("watch safe point v2 deleted, keyspace_id:{}", keyspace_id);
                                                }
                                            });
                                            self.test_flag=self.test_flag+1;
                                        },
                                        Err(err) => {
                                            error!("watch safe point v2 response error:{:?}", err);
                                            let _ = GLOBAL_TIMER_HANDLE
                                                .delay(std::time::Instant::now() + RETRY_INTERVAL)
                                                .compat()
                                                .await;
                                        }
                                    }
                                }
                            },
                            _ = future::ready(tikv_util::thread_group::is_shutdown(!cfg!(test))).fuse() => {
                                if  self.test_flag>=3 {
                                    //tikv_util::thread_group::is_shutdown(!cfg!(test))
                                    is_shutdown=true;
                                    break;
                                }
                            }
                        }
                    }
                    debug!("watch gc safe point v2,done 01");
                }
                Err(err) => {
                    error!("watch safe point v2 error:{:?}", err);
                    let _ = GLOBAL_TIMER_HANDLE
                        .delay(std::time::Instant::now() + RETRY_INTERVAL)
                        .compat()
                        .await;
                }
            }
            if is_shutdown {
                debug!("watch gc safe point v2, loop break by server is shutdown.");
                break;
            }
            debug!("watch gc safe point v2,done");
        }
        debug!("watch gc safe point v2, exit.");
    }
}
