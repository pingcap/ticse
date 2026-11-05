// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

//! Scripted store responses composed with the shared PD implementation.

use std::{
    collections::{BTreeMap, VecDeque},
    sync::{Arc, Mutex},
};

use async_trait::async_trait;
use kvproto::metapb::{Region, Store};
use pd_client::PdClient;

use crate::{
    error::Result,
    raft_group_backup::{
        RaftGroupBackupClient, RaftGroupBackupClientConfig, client::RangeOperation,
    },
};

type Ranges = Vec<(Vec<u8>, Vec<u8>)>;

/// Owns the client, per-store response queues and observed request ranges.
pub struct RangeRequests {
    pd: Arc<dyn PdClient>,
    keyspace: u32,
    client: RaftGroupBackupClient,
    replies: Mutex<BTreeMap<u64, VecDeque<Vec<Region>>>>,
    requests: Mutex<Vec<(u64, Ranges)>>,
}

impl RangeRequests {
    /// Starts a client backed by the shared mock PD.
    pub fn new(pd: Arc<dyn PdClient>, config: RaftGroupBackupClientConfig, keyspace: u32) -> Self {
        let client = RaftGroupBackupClient::new(pd.clone(), config).unwrap();
        Self {
            pd,
            keyspace,
            client,
            replies: Mutex::default(),
            requests: Mutex::default(),
        }
    }

    /// Registers store labels and its successive responses to range requests.
    pub fn store(
        &mut self,
        id: u64,
        labels: &[(&str, &str)],
        replies: impl IntoIterator<Item = Vec<Region>>,
    ) {
        self.pd
            .put_store(Store {
                id,
                labels: labels
                    .iter()
                    .map(|&(key, value)| kvproto::metapb::StoreLabel {
                        key: key.to_owned(),
                        value: value.to_owned(),
                        ..Default::default()
                    })
                    .collect(),
                ..Default::default()
            })
            .unwrap();
        self.replies
            .get_mut()
            .unwrap()
            .insert(id, replies.into_iter().collect());
    }

    /// Returns the successfully covered Region IDs in key order.
    pub async fn run(&self) -> Vec<u64> {
        self.client
            .request_keyspace(self.keyspace, self)
            .await
            .unwrap()
            .into_iter()
            .map(|(region, ())| region.id)
            .collect()
    }

    /// Groups requests by store without changing the retry order within a
    /// store.
    pub fn requests(&self) -> Vec<(u64, Ranges)> {
        let mut requests = self.requests.lock().unwrap().clone();
        requests.sort_by_key(|(store, _)| *store);
        requests
    }
}

#[async_trait]
impl RangeOperation for RangeRequests {
    type Output = ();
    async fn request_batch(
        &self,
        _: &RaftGroupBackupClient,
        store: &Store,
        ranges: &[(Vec<u8>, Vec<u8>)],
    ) -> Result<Vec<(Region, ())>> {
        self.requests
            .lock()
            .unwrap()
            .push((store.id, ranges.to_vec()));
        let response = self
            .replies
            .lock()
            .unwrap()
            .get_mut(&store.id)
            .unwrap()
            .pop_front()
            .expect("unexpected retry after scripted responses");
        Ok(response.into_iter().map(|region| (region, ())).collect())
    }
}
