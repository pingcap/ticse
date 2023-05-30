// Copyright 2023 TiKV Project Authors. Licensed under Apache-2.0.

use std::{collections::HashSet, sync::Arc, time::Duration};

use futures::{compat::Future01CompatExt, StreamExt};
use kvproto::{pdpb::EventType, resource_manager::ResourceGroup};
use pd_client::{Error as PdError, PdClient, RpcClient};
use tikv_util::{error, timer::GLOBAL_TIMER_HANDLE};

#[derive(Clone)]
pub struct KeyspaceManagerService {
    pd_client: Arc<dyn PdClient>,    
    // record watch revision
    revision: i64,
}

impl KeyspaceManagerService {
    /// Constructs a new `Service` with `KeyspaceManagerService` and a `RpcClient`
    pub fn new(
        pd_client: Arc<dyn PdClient>,
    ) -> KeyspaceManagerService {
        KeyspaceManagerService {
            pd_client,
            revision:0
        }
    }
}

impl KeyspaceManagerService {

    pub async fn watch_global_config(&mut self) {
        let pd_client = self.pd_client.clone();
        match pd_client.watch_global_config(){
                        Ok(mut stream) => {
                            while let Some(grpc_response) = stream.next().await {
                                match grpc_response {
                                    Ok(r) => {
                                        info!("[test-yjy] watch_global_config !!!! OK");
                                        r.get_changes().iter()
                                        .for_each(|item| match item.get_kind() {
                                            EventType::Put => {
                                                info!("[test-yjy]watch_global_config01");
                                            },
                                            EventType::Delete => {
                                                info!("[test-yjy]watch_global_config02");
                                            }
                                        });
                                    },
                                    Err(err) => {
                                        error!("[test-yjy]watch_global_config {:?}", err);
                                    }
                                }
                            }
                        },
                        Err(err) => {
                            error!("[test-yjy]watch_global_config 02 {:?}", err);
                        }
                    }
                    info!("[test-yjy] watch_global_config !!!! DONE");       
    }


    pub async fn watch_gc_safepoint_v2(&mut self) {
        let pd_client = self.pd_client.clone();
        match pd_client.watch_gc_safepoint_v2(self.revision){
                        Ok(mut stream) => {
                            while let Some(grpc_response) = stream.next().await {
                                match grpc_response {
                                    Ok(r) => {
                                        info!("[test-yjy]watch update safe ts v2 !!!! OK");
                                        r.get_events().iter()
                                        .for_each(|item| match item.get_type() {
                                            EventType::Put => {
                                                let ks_id = item.get_keyspace_id();
                                                let ts=item.get_safe_point();
                                                info!("[test-yjy]watch update safe ts v2 !!!! ks_id:{},ts:{}", ks_id,ts);
                                                pd_client.update_keyspace_gc_safepoint_v2(ks_id, ts);
                                            },
                                            EventType::Delete => {
                                                let ks_id = item.get_keyspace_id();
                                                pd_client.remove_keyspace_gc_safepoint_v2(ks_id);
                                                info!("[test-yjy]todo watch delete safe ts v2 !!!! ks_id:{}", ks_id);
                                            }
                                        });
                                    },
                                    Err(err) => {
                                        error!("[test-yjy]failed handle_watch_ks_gc_safepoint 01 {:?}", err);
                                    }
                                }
                            }
                        },
                        Err(err) => {
                            error!("[test-yjy]failed handle_watch_ks_gc_safepoint 02 {:?}", err);
                        }
                    }
                    info!("[test-yjy] watch_gc_safepoint_v2 !!!! DONE"); 
    }

    pub async fn watch_gc_safepoint_v3(&mut self) {
       // let pd_client = self.pd_client.clone();
        loop {
            match self.pd_client.watch_gc_safepoint_v2(self.revision){
                                Ok(mut stream) => {
                                    while let Some(grpc_response) = stream.next().await {
                                        match grpc_response {
                                            Ok(r) => {
                                                self.revision = r.get_revision();
                                                info!("[test-yjy]watch update safe ts v2 !!!! OK");
                                                r.get_events().iter()
                                                .for_each(|item| match item.get_type() {
                                                    EventType::Put => {
                                                        let ks_id = item.get_keyspace_id();
                                                        let ts=item.get_safe_point();
                                                        info!("[test-yjy]watch update safe ts v2 !!!! ks_id:{},ts:{}", ks_id,ts);
                                                        self.pd_client.update_keyspace_gc_safepoint_v2(ks_id, ts);
                                                    },
                                                    EventType::Delete => {
                                                        let ks_id = item.get_keyspace_id();
                                                        self.pd_client.remove_keyspace_gc_safepoint_v2(ks_id);
                                                        info!("[test-yjy]todo watch delete safe ts v2 !!!! ks_id:{}", ks_id);
                                                    }
                                                });
                                            },
                                            Err(err) => {
                                                error!("[test-yjy]failed handle_watch_ks_gc_safepoint 01 {:?}", err);
                                            }
                                        }
                                    }
                                },
                                Err(err) => {
                                    error!("[test-yjy]failed handle_watch_ks_gc_safepoint 02 {:?}", err);
                                }
            }
            info!("[test-yjy] watch_gc_safepoint_v2 !!!! DONE"); 
        }
    }
}